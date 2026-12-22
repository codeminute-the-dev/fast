//! uTP (BEP 29): BitTorrent's reliable byte stream over UDP. It shares the
//! DHT's UDP port, and its congestion control (LEDBAT) watches queueing
//! delay and backs off before the line clogs, so uploads leave room for
//! everything else.
//!
//! One task reads the socket and hands each packet to its connection; a
//! timer task handles retransmits, keepalives and cleanup. Connection state
//! sits behind a mutex that the stream halves share with those tasks.

use rand::Rng;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};

const ST_DATA: u8 = 0;
const ST_FIN: u8 = 1;
const ST_STATE: u8 = 2;
const ST_RESET: u8 = 3;
const ST_SYN: u8 = 4;
const VERSION: u8 = 1;
const HEADER: usize = 20;
const EXT_SACK: u8 = 1;

/// Whole UDP payload of a full packet; fits any common path MTU (PPPoE
/// and most VPNs included).
const PACKET: usize = 1400;
const PAYLOAD: usize = PACKET - HEADER;
/// Bytes the writer can queue before it has to wait.
const SEND_BUFFER: usize = 256 * 1024;
/// Receive window we advertise.
/// It caps one connection at a window per round trip, so it has to hold a fast
/// line's worth of data from far away (4 MiB: over 500 Mbit/s at 60 ms).
const RECV_WINDOW: usize = 4 * 1024 * 1024;
const MAX_CWND: f64 = 4.0 * 1024.0 * 1024.0;
const MIN_CWND: f64 = PACKET as f64;
/// LEDBAT aims for this much queueing delay, in microseconds.
const TARGET: f64 = 100_000.0;
/// Less queueing delay than this (microseconds) means the line has room.
/// Only then do we grow fast and shrug off stray losses; with a queue
/// building up we may be in someone's way, and go carefully.
const ROOM: f64 = 10_000.0;
/// Most the window grows per round trip outside slow start, in bytes.
const GAIN: f64 = 3000.0;
/// The same while the line has room, as a share of the window. (GAIN alone
/// would take minutes to fill a fast line to a distant peer.)
const GAIN_SHARE: f64 = 0.05;
/// Losing up to this share of packets while no queue builds up is a flaky
/// line (WiFi, mostly), not a full one: slowing down wouldn't help.
const LOSS_OK: f64 = 0.02;
/// What a cut leaves of the window when there was no queue (else half).
const CUT: f64 = 0.7;
/// The loss share is taken over about this many recent packets. It starts
/// from LOSS_PRIOR packets without loss, so one early loss proves nothing.
const LOSS_SPAN: f64 = 1000.0;
const LOSS_PRIOR: f64 = 100.0;
const MIN_RTO: Duration = Duration::from_millis(500);
const MAX_RTO: Duration = Duration::from_secs(10);
const SYN_RTO: Duration = Duration::from_secs(1);
/// Give up when the peer is silent this long while we wait on it.
const SILENT: Duration = Duration::from_secs(20);
/// After we close, wait at most this long for the last data and FIN.
const LINGER: Duration = Duration::from_secs(30);
/// Keep NAT mappings alive on quiet connections.
const KEEPALIVE: Duration = Duration::from_secs(29);
const MAX_CONNS: usize = 4096;
/// Packets in flight at once; far below half the sequence space.
const MAX_FLIGHT: usize = 4096;
/// Selective-ack mask size: 2016 packets (the extension's length is one byte,
/// and a multiple of 4).
const SACK_BYTES: usize = 252;
const TICK: Duration = Duration::from_millis(50);

// ------------------------------------------------------------ wire format

#[derive(Clone, Copy, Debug)]
struct Header {
    kind: u8,
    ext: u8,
    conn_id: u16,
    ts: u32,
    ts_diff: u32,
    wnd: u32,
    seq: u16,
    ack: u16,
}

impl Header {
    fn parse(b: &[u8]) -> Option<Header> {
        if b.len() < HEADER || b[0] & 0x0f != VERSION || b[0] >> 4 > ST_SYN {
            return None;
        }
        let u16_at = |i: usize| u16::from_be_bytes([b[i], b[i + 1]]);
        let u32_at = |i: usize| u32::from_be_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]]);
        Some(Header {
            kind: b[0] >> 4,
            ext: b[1],
            conn_id: u16_at(2),
            ts: u32_at(4),
            ts_diff: u32_at(8),
            wnd: u32_at(12),
            seq: u16_at(16),
            ack: u16_at(18),
        })
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.push(self.kind << 4 | VERSION);
        out.push(self.ext);
        out.extend_from_slice(&self.conn_id.to_be_bytes());
        out.extend_from_slice(&self.ts.to_be_bytes());
        out.extend_from_slice(&self.ts_diff.to_be_bytes());
        out.extend_from_slice(&self.wnd.to_be_bytes());
        out.extend_from_slice(&self.seq.to_be_bytes());
        out.extend_from_slice(&self.ack.to_be_bytes());
    }
}

/// True if a datagram is a uTP packet (the DHT's start with 'd').
pub fn is_utp(b: &[u8]) -> bool {
    Header::parse(b).is_some()
}

/// Walk the extension chain: the selective-ack bitmask, if any, and where
/// the payload starts.
fn extensions(b: &[u8], first: u8) -> Option<(Option<&[u8]>, usize)> {
    let (mut kind, mut at, mut sack) = (first, HEADER, None);
    while kind != 0 {
        let next = *b.get(at)?;
        let len = *b.get(at + 1)? as usize;
        let data = b.get(at + 2..at + 2 + len)?;
        if kind == EXT_SACK && len >= 4 {
            sack = Some(data);
        }
        kind = next;
        at += 2 + len;
    }
    Some((sack, at))
}

/// a <= b in sequence space.
fn seq_le(a: u16, b: u16) -> bool {
    b.wrapping_sub(a) < 0x8000
}

fn seq_lt(a: u16, b: u16) -> bool {
    a != b && seq_le(a, b)
}

// ------------------------------------------------------------ the socket

struct Net {
    sock: Arc<UdpSocket>,
    epoch: Instant,
    conns: Mutex<HashMap<(SocketAddr, u16), Arc<Mutex<Conn>>>>,
    enabled: AtomicBool,
    accept: mpsc::UnboundedSender<(UtpStream, SocketAddr)>,
    /// Tests: drop one incoming packet in this many (0 = none).
    #[cfg(test)]
    lose: std::sync::atomic::AtomicU32,
}

/// Something to send packets with, stamped with one "now".
struct Tx<'a> {
    sock: &'a UdpSocket,
    now: Instant,
    now_us: u32,
    buf: Vec<u8>,
}

impl Net {
    fn tx(&self) -> Tx<'_> {
        let now = Instant::now();
        Tx { sock: &self.sock, now, now_us: now.duration_since(self.epoch).as_micros() as u32, buf: Vec::with_capacity(PACKET + 64) }
    }

    fn reset(&self, tx: &mut Tx, to: SocketAddr, conn_id: u16, ack: u16) {
        let h = Header { kind: ST_RESET, ext: 0, conn_id, ts: tx.now_us, ts_diff: 0, wnd: 0, seq: rand::random(), ack };
        tx.buf.clear();
        h.write(&mut tx.buf);
        let _ = tx.sock.try_send_to(&tx.buf, to);
    }

    fn lookup(&self, addr: SocketAddr, id: u16) -> Option<Arc<Mutex<Conn>>> {
        self.conns.lock().unwrap().get(&(addr, id)).cloned()
    }

    /// Handle one datagram. Returns the connection if it now owes an ack.
    fn on_datagram(self: &Arc<Self>, b: &[u8], from: SocketAddr, tx: &mut Tx) -> Option<Arc<Mutex<Conn>>> {
        let h = Header::parse(b)?;
        let (sack, start) = extensions(b, h.ext)?;
        let payload = &b[start..];
        if h.kind == ST_SYN {
            self.on_syn(&h, from, tx);
            return None;
        }
        let conn = match self.lookup(from, h.conn_id) {
            Some(c) => c,
            None if h.kind == ST_RESET => {
                // A reset may carry either of our two ids.
                for id in [h.conn_id.wrapping_add(1), h.conn_id.wrapping_sub(1)] {
                    if let Some(c) = self.lookup(from, id) {
                        let mut c = c.lock().unwrap();
                        if c.send_id == h.conn_id {
                            c.fail(io::ErrorKind::ConnectionReset);
                        }
                    }
                }
                return None;
            }
            None => {
                if self.enabled.load(Ordering::Relaxed) {
                    self.reset(tx, from, h.conn_id, h.seq);
                }
                return None;
            }
        };
        let owes = {
            let mut c = conn.lock().unwrap();
            c.on_packet(&h, sack, payload, tx);
            c.need_ack
        };
        owes.then_some(conn)
    }

    fn on_syn(self: &Arc<Self>, h: &Header, from: SocketAddr, tx: &mut Tx) {
        let recv_id = h.conn_id.wrapping_add(1);
        if let Some(c) = self.lookup(from, recv_id) {
            // Our answer got lost and they asked again.
            let mut c = c.lock().unwrap();
            if c.send_id == h.conn_id && !c.initiator {
                c.send_ack(tx);
            }
            return;
        }
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }
        if self.conns.lock().unwrap().len() >= MAX_CONNS || self.accept.is_closed() {
            self.reset(tx, from, h.conn_id, h.seq);
            return;
        }
        let mut c = Conn::new(from, recv_id, h.conn_id, false, tx.now);
        c.state = State::Connected;
        c.seq_nr = rand::random();
        c.ack_nr = h.seq;
        c.peer_wnd = h.wnd as usize;
        c.reply_micro = tx.now_us.wrapping_sub(h.ts);
        c.send_ack(tx);
        let conn = Arc::new(Mutex::new(c));
        self.conns.lock().unwrap().insert((from, recv_id), conn.clone());
        let stream = UtpStream::new(conn, self.clone());
        let _ = self.accept.send((stream, from));
    }

    fn tick(&self) {
        let all: Vec<((SocketAddr, u16), Arc<Mutex<Conn>>)> =
            self.conns.lock().unwrap().iter().map(|(k, v)| (*k, v.clone())).collect();
        let mut tx = self.tx();
        let mut dead = vec![];
        for (key, conn) in all {
            let mut c = conn.lock().unwrap();
            c.tick(&mut tx);
            if c.dead {
                dead.push((key, conn.clone()));
            }
        }
        if !dead.is_empty() {
            let mut map = self.conns.lock().unwrap();
            for (key, conn) in dead {
                if map.get(&key).is_some_and(|c| Arc::ptr_eq(c, &conn)) {
                    map.remove(&key);
                }
            }
        }
    }
}

async fn recv_loop(net: Arc<Net>, other: Option<mpsc::Sender<(Vec<u8>, SocketAddr)>>) {
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let first = net.sock.recv_from(&mut buf).await;
        let mut tx = net.tx();
        let mut owe: Vec<Arc<Mutex<Conn>>> = vec![];
        let mut next = first;
        // Take everything already waiting, then send the acks once.
        for _ in 0..512 {
            let (n, from) = match next {
                Ok(x) => x,
                // ICMP errors from earlier sends and the like; keep going.
                Err(_) => break,
            };
            let b = &buf[..n];
            #[cfg(test)]
            let lost = {
                let l = net.lose.load(Ordering::Relaxed);
                l > 0 && rand::random::<u32>() % l == 0
            };
            #[cfg(not(test))]
            let lost = false;
            if lost {
            } else if is_utp(b) && from.is_ipv4() {
                if let Some(c) = net.on_datagram(b, from, &mut tx) {
                    if !owe.iter().any(|o| Arc::ptr_eq(o, &c)) {
                        owe.push(c);
                    }
                }
            } else if let Some(o) = &other {
                let _ = o.try_send((b.to_vec(), from));
            }
            next = net.sock.try_recv_from(&mut buf);
            if next.as_ref().is_err_and(|e| e.kind() == io::ErrorKind::WouldBlock) {
                break;
            }
        }
        for c in owe {
            let mut c = c.lock().unwrap();
            if c.need_ack {
                c.send_ack(&mut tx);
            }
        }
    }
}

// ------------------------------------------------------------ one connection

#[derive(Clone, Copy, PartialEq, Debug)]
enum State {
    SynSent,
    Connected,
    Closed,
}

struct Sent {
    seq: u16,
    kind: u8,
    data: Vec<u8>,
    sent_at: Instant,
    tries: u32,
    /// Counted lost; goes out again when the window allows.
    resend: bool,
    /// Already resent early (on duplicate or selective acks) once; any
    /// further loss is left to the timeout.
    fast_resent: bool,
}

/// Lowest one-way delay seen per minute over the last few minutes: the
/// delay of an empty queue, which later samples are measured against.
#[derive(Default)]
struct DelayBase {
    minutes: VecDeque<(u64, u32)>,
}

impl DelayBase {
    fn add(&mut self, minute: u64, sample: u32) {
        match self.minutes.back_mut() {
            Some((m, v)) if *m == minute => {
                if (sample.wrapping_sub(*v) as i32) < 0 {
                    *v = sample;
                }
            }
            _ => {
                self.minutes.push_back((minute, sample));
                while self.minutes.len() > 3 {
                    self.minutes.pop_front();
                }
            }
        }
    }

    fn base(&self) -> Option<u32> {
        self.minutes.iter().map(|&(_, v)| v).reduce(|a, b| if (b.wrapping_sub(a) as i32) < 0 { b } else { a })
    }
}

struct Conn {
    addr: SocketAddr,
    recv_id: u16,
    send_id: u16,
    initiator: bool,
    state: State,
    created: Instant,
    /// Next sequence number we send.
    seq_nr: u16,
    /// Last sequence number we received in order.
    ack_nr: u16,

    send_buf: VecDeque<u8>,
    flight: VecDeque<Sent>,
    /// Payload bytes out in the network (sent, not acked, not counted lost).
    cur_window: usize,
    cwnd: f64,
    ssthresh: f64,
    slow_start: bool,
    peer_wnd: usize,
    srtt: f64,
    rttvar: f64,
    rto: Duration,
    rto_at: Option<Instant>,
    timeouts: u32,
    dup_acks: u32,
    /// A tail-loss probe went out since we last heard from them.
    probed: bool,
    /// When the most recently sent packet that has been acked went out.
    newest_acked: Option<Instant>,
    last_cut: Instant,
    /// Recent packets, for the share that gets lost: how many were lost, and
    /// how many there were (both fade out, see LOSS_SPAN).
    lost_count: f64,
    packet_count: f64,
    delay_base: DelayBase,
    recent_delay: VecDeque<u32>,
    /// Our measure of their packets' one-way delay, echoed back to them.
    reply_micro: u32,
    probe: bool,

    recv_buf: VecDeque<u8>,
    reorder: HashMap<u16, Vec<u8>>,
    reorder_bytes: usize,
    fin_seq: Option<u16>,
    eof: bool,

    shutdown: bool,
    fin_sent: bool,
    closed_at: Option<Instant>,
    error: Option<io::ErrorKind>,
    dead: bool,
    need_ack: bool,
    last_recv: Instant,
    last_send: Instant,
    last_wnd_sent: usize,

    read_waker: Option<Waker>,
    write_waker: Option<Waker>,
    connected: Option<oneshot::Sender<io::Result<()>>>,
}

impl Conn {
    fn new(addr: SocketAddr, recv_id: u16, send_id: u16, initiator: bool, now: Instant) -> Conn {
        Conn {
            addr,
            recv_id,
            send_id,
            initiator,
            state: State::SynSent,
            created: now,
            seq_nr: 1,
            ack_nr: 0,
            send_buf: VecDeque::new(),
            flight: VecDeque::new(),
            cur_window: 0,
            cwnd: 2.0 * PACKET as f64,
            ssthresh: MAX_CWND,
            slow_start: true,
            peer_wnd: PACKET,
            srtt: 0.0,
            rttvar: 0.0,
            rto: SYN_RTO,
            rto_at: None,
            timeouts: 0,
            dup_acks: 0,
            probed: false,
            newest_acked: None,
            last_cut: now,
            lost_count: 0.0,
            packet_count: LOSS_PRIOR,
            delay_base: DelayBase::default(),
            recent_delay: VecDeque::new(),
            reply_micro: 0,
            probe: false,
            recv_buf: VecDeque::new(),
            reorder: HashMap::new(),
            reorder_bytes: 0,
            fin_seq: None,
            eof: false,
            shutdown: false,
            fin_sent: false,
            closed_at: None,
            error: None,
            dead: false,
            need_ack: false,
            last_recv: now,
            last_send: now,
            last_wnd_sent: RECV_WINDOW,
            read_waker: None,
            write_waker: None,
            connected: None,
        }
    }

    /// Our FIN went out and everything up to it is acked: a selective ack
    /// of the FIN alone doesn't count.
    fn all_acked(&self) -> bool {
        self.fin_sent && self.flight.is_empty()
    }

    fn recv_window(&self) -> usize {
        RECV_WINDOW.saturating_sub(self.recv_buf.len() + self.reorder_bytes)
    }

    fn raw(&self, kind: u8, seq: u16, sack: Option<&[u8]>, payload: &[u8], tx: &mut Tx) -> bool {
        let h = Header {
            kind,
            ext: if sack.is_some() { EXT_SACK } else { 0 },
            conn_id: if kind == ST_SYN { self.recv_id } else { self.send_id },
            ts: tx.now_us,
            ts_diff: self.reply_micro,
            wnd: self.recv_window() as u32,
            seq,
            ack: self.ack_nr,
        };
        tx.buf.clear();
        h.write(&mut tx.buf);
        if let Some(s) = sack {
            tx.buf.push(0);
            tx.buf.push(s.len() as u8);
            tx.buf.extend_from_slice(s);
        }
        tx.buf.extend_from_slice(payload);
        match tx.sock.try_send_to(&tx.buf, self.addr) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => false,
            // Anything else (unreachable and so on) is just a lost packet.
            _ => true,
        }
    }

    /// Note that a packet went out: it carried our ack and window too.
    fn sent(&mut self, tx: &Tx) {
        self.need_ack = false;
        self.last_send = tx.now;
        self.last_wnd_sent = self.recv_window();
    }

    /// Which out-of-order packets we hold, for the selective-ack extension.
    fn sack(&self) -> Option<Vec<u8>> {
        if self.reorder.is_empty() && self.fin_seq.is_none() {
            return None;
        }
        // Packets past the mask are held too; the sender hears of them once
        // the gap closes.
        let base = self.ack_nr.wrapping_add(2);
        let mut mask = [0u8; SACK_BYTES];
        let mut top = 0;
        for seq in self.reorder.keys().copied().chain(self.fin_seq) {
            let off = seq.wrapping_sub(base) as usize;
            if off < SACK_BYTES * 8 {
                mask[off / 8] |= 1 << (off % 8);
                top = top.max(off / 8 + 1);
            }
        }
        if top == 0 {
            return None;
        }
        Some(mask[..top.div_ceil(4) * 4].to_vec())
    }

    fn send_ack(&mut self, tx: &mut Tx) {
        let sack = self.sack();
        if self.raw(ST_STATE, self.seq_nr, sack.as_deref(), &[], tx) {
            self.sent(tx);
        }
    }

    fn can_send(&self, size: usize) -> bool {
        let limit = (self.cwnd as usize).min(self.peer_wnd);
        if self.cur_window + size <= limit {
            return true;
        }
        // Always allow one packet in the network, unless the peer's
        // window is shut; then only a probe now and then.
        self.cur_window == 0 && (self.peer_wnd >= size || self.probe)
    }

    fn arm_timer(&mut self, now: Instant) {
        if self.rto_at.is_none() {
            self.rto_at = Some(now + self.rto);
        }
    }

    /// Send what the windows allow: lost packets first, then new data, then
    /// our FIN once the writer is done.
    fn flush(&mut self, tx: &mut Tx) {
        if self.state != State::Connected {
            return;
        }
        for i in 0..self.flight.len() {
            if !self.flight[i].resend {
                continue;
            }
            let size = self.flight[i].data.len();
            if !self.can_send(size) {
                return;
            }
            let (kind, seq) = (self.flight[i].kind, self.flight[i].seq);
            if !self.raw(kind, seq, None, &self.flight[i].data, tx) {
                return;
            }
            self.sent(tx);
            self.probe = false;
            let p = &mut self.flight[i];
            p.resend = false;
            p.tries += 1;
            p.sent_at = tx.now;
            self.cur_window += size;
            self.arm_timer(tx.now);
        }
        let before = self.send_buf.len();
        while !self.send_buf.is_empty() && self.flight.len() < MAX_FLIGHT {
            let size = self.send_buf.len().min(PAYLOAD);
            if !self.can_send(size) {
                break;
            }
            let data: Vec<u8> = self.send_buf.drain(..size).collect();
            let seq = self.seq_nr;
            let ok = self.raw(ST_DATA, seq, None, &data, tx);
            self.seq_nr = seq.wrapping_add(1);
            self.flight.push_back(Sent { seq, kind: ST_DATA, data, sent_at: tx.now, tries: 1, resend: !ok, fast_resent: false });
            if !ok {
                break;
            }
            self.sent(tx);
            self.probe = false;
            self.cur_window += size;
            self.arm_timer(tx.now);
        }
        if self.shutdown && self.send_buf.is_empty() && !self.fin_sent && self.flight.len() < MAX_FLIGHT {
            let seq = self.seq_nr;
            let ok = self.raw(ST_FIN, seq, None, &[], tx);
            self.seq_nr = seq.wrapping_add(1);
            self.fin_sent = true;
            self.flight.push_back(Sent { seq, kind: ST_FIN, data: vec![], sent_at: tx.now, tries: 1, resend: !ok, fast_resent: false });
            if ok {
                self.sent(tx);
            }
            self.arm_timer(tx.now);
        }
        if self.send_buf.len() < before && self.send_buf.len() < SEND_BUFFER {
            if let Some(w) = self.write_waker.take() {
                w.wake();
            }
        }
    }

    fn fail(&mut self, kind: io::ErrorKind) {
        if self.state != State::Closed {
            self.state = State::Closed;
            if self.error.is_none() && !(self.eof && self.all_acked()) {
                self.error = Some(kind);
            }
        }
        self.dead = true;
        if let Some(c) = self.connected.take() {
            let _ = c.send(Err(kind.into()));
        }
        self.wake_all();
    }

    fn wake_all(&mut self) {
        if let Some(w) = self.read_waker.take() {
            w.wake();
        }
        if let Some(w) = self.write_waker.take() {
            w.wake();
        }
    }

    fn on_packet(&mut self, h: &Header, sack: Option<&[u8]>, payload: &[u8], tx: &mut Tx) {
        if self.state == State::Closed {
            return;
        }
        if h.kind == ST_RESET {
            self.fail(io::ErrorKind::ConnectionReset);
            return;
        }
        self.last_recv = tx.now;
        self.probed = false;
        self.reply_micro = tx.now_us.wrapping_sub(h.ts);
        if self.state == State::SynSent {
            // The answer to our SYN acks it; whatever it is, their next
            // data packet carries its sequence number (a STATE doesn't use one).
            if h.ack != self.seq_nr.wrapping_sub(1) {
                return;
            }
            self.state = State::Connected;
            self.ack_nr = h.seq.wrapping_sub(1);
            if let Some(c) = self.connected.take() {
                let _ = c.send(Ok(()));
            }
        }
        self.peer_wnd = h.wnd as usize;
        let window_before = self.cur_window;
        let (acked, lost) = self.on_ack(h, sack, tx.now);
        if acked > 0 {
            self.on_delay(h.ts_diff, acked, window_before, tx.now);
        }
        self.count_loss(acked, lost);
        if lost > 0 {
            self.on_loss(tx.now);
        }

        match h.kind {
            ST_DATA => self.on_data(h.seq, payload, false),
            ST_FIN => self.on_data(h.seq, &[], true),
            _ => {}
        }
        self.flush(tx);
        if self.closed_at.is_some() && self.all_acked() && self.eof {
            self.dead = true;
        }
    }

    /// Returns bytes newly acked and how many packets look lost.
    fn on_ack(&mut self, h: &Header, sack: Option<&[u8]>, now: Instant) -> (usize, usize) {
        let Some(front) = self.flight.front() else { return (0, 0) };
        let oldest = front.seq;
        let mut acked = 0;
        let mut lost = 0;
        let mut sample = None;
        let mut progressed = false;
        // Cumulative ack: everything up to h.ack (ignore acks for packets
        // we never sent, and stale ones).
        if seq_lt(h.ack, self.seq_nr) && seq_le(oldest.wrapping_sub(1), h.ack) {
            while let Some(p) = self.flight.front() {
                if !seq_le(p.seq, h.ack) {
                    break;
                }
                let p = self.flight.pop_front().unwrap();
                self.count_acked(&p, &mut acked, &mut sample, now);
                progressed = true;
            }
            if !progressed && h.kind == ST_STATE && sack.is_none() && !self.flight.is_empty() {
                self.dup_acks += 1;
                if self.dup_acks == 3 {
                    if let Some(p) = self.flight.front_mut() {
                        if !p.resend && !p.fast_resent {
                            p.resend = true;
                            p.fast_resent = true;
                            self.cur_window = self.cur_window.saturating_sub(p.data.len());
                            lost += 1;
                        }
                    }
                }
            }
        }
        if progressed {
            self.dup_acks = 0;
        }
        if let Some(mask) = sack {
            // Bit i stands for h.ack + 2 + i.
            let base = h.ack.wrapping_add(2);
            let bits = mask.len() * 8;
            let is_set = |seq: u16| {
                let off = seq.wrapping_sub(base) as usize;
                off < bits && mask[off / 8] & (1 << (off % 8)) != 0
            };
            let mut keep = VecDeque::with_capacity(self.flight.len());
            while let Some(p) = self.flight.pop_front() {
                if is_set(p.seq) {
                    self.count_acked(&p, &mut acked, &mut sample, now);
                    progressed = true;
                } else {
                    keep.push_back(p);
                }
            }
            self.flight = keep;
            // A packet with three or more acked after it is lost: send it again.
            // That is every packet before the third-highest bit set.
            let third = (0..bits).rev().filter(|&i| mask[i / 8] & (1 << (i % 8)) != 0).nth(2);
            for p in self.flight.iter_mut() {
                let off = p.seq.wrapping_sub(base) as usize;
                let Some(third) = third else { break };
                if off >= third && p.seq != h.ack.wrapping_add(1) {
                    break;
                }
                if !p.resend && !p.fast_resent {
                    p.resend = true;
                    p.fast_resent = true;
                    self.cur_window = self.cur_window.saturating_sub(p.data.len());
                    lost += 1;
                }
            }
        }
        // A packet we already sent again is lost again when packets sent
        // after it have arrived since (allowing a little reordering):
        // send it once more now rather than waiting for the timer.
        if let Some(newest) = self.newest_acked {
            let reorder = Duration::from_micros((self.srtt / 4.0) as u64).max(Duration::from_millis(2));
            for p in self.flight.iter_mut() {
                if p.fast_resent && !p.resend && p.sent_at + reorder < newest {
                    p.resend = true;
                    self.cur_window = self.cur_window.saturating_sub(p.data.len());
                    lost += 1;
                }
            }
        }
        if let Some(rtt) = sample {
            let r = rtt.as_secs_f64() * 1e6;
            if self.srtt == 0.0 {
                self.srtt = r;
                self.rttvar = r / 2.0;
            } else {
                self.rttvar += ((self.srtt - r).abs() - self.rttvar) / 4.0;
                self.srtt += (r - self.srtt) / 8.0;
            }
            self.rto = Duration::from_micros((self.srtt + 4.0 * self.rttvar) as u64).clamp(MIN_RTO, MAX_RTO);
        }
        if progressed {
            self.timeouts = 0;
            self.rto_at = (!self.flight.is_empty()).then(|| now + self.rto);
        }
        (acked, lost)
    }

    fn count_acked(&mut self, p: &Sent, acked: &mut usize, sample: &mut Option<Duration>, now: Instant) {
        if !p.resend {
            self.cur_window = self.cur_window.saturating_sub(p.data.len());
        }
        *acked += p.data.len();
        if p.tries == 1 {
            *sample = Some(now.duration_since(p.sent_at));
        }
        if !p.resend && self.newest_acked.is_none_or(|t| p.sent_at > t) {
            self.newest_acked = Some(p.sent_at);
        }
    }

    /// LEDBAT: grow the window while queueing delay stays under the
    /// target, shrink it when it goes over.
    fn on_delay(&mut self, ts_diff: u32, acked: usize, window_before: usize, now: Instant) {
        if ts_diff == 0 {
            return;
        }
        let minute = now.duration_since(self.created).as_secs() / 60;
        self.delay_base.add(minute, ts_diff);
        let Some(base) = self.delay_base.base() else { return };
        self.recent_delay.push_back(ts_diff.wrapping_sub(base).min(10_000_000));
        while self.recent_delay.len() > 3 {
            self.recent_delay.pop_front();
        }
        let delay = self.queue_delay().unwrap_or(0.0);
        let acked = acked as f64;
        let window_factor = acked.min(self.cwnd) / self.cwnd.max(acked);
        let delay_factor = (TARGET - delay) / TARGET;
        let most = if delay < ROOM { GAIN.max(self.cwnd * GAIN_SHARE) } else { GAIN };
        let linear = most * window_factor * delay_factor;
        if delay >= TARGET && self.slow_start {
            self.ssthresh = self.cwnd / 2.0;
            self.slow_start = false;
        }
        // Only grow when we were actually using the window.
        let saturated = window_before + PACKET > self.cwnd as usize;
        let gain = if !saturated {
            linear.min(0.0)
        } else if self.slow_start {
            if self.cwnd + acked > self.ssthresh {
                self.slow_start = false;
                linear
            } else {
                linear.max(acked)
            }
        } else {
            linear
        };
        self.cwnd = (self.cwnd + gain).clamp(MIN_CWND, MAX_CWND);
    }

    /// How long packets have been waiting in queues on the way, lately.
    /// None until they have told us.
    fn queue_delay(&self) -> Option<f64> {
        self.recent_delay.iter().min().map(|&d| d as f64)
    }

    /// Keep track of the share of packets that gets lost.
    fn count_loss(&mut self, acked: usize, lost: usize) {
        self.lost_count += lost as f64;
        self.packet_count += acked as f64 / PAYLOAD as f64 + lost as f64;
        if self.packet_count > LOSS_SPAN {
            let fade = LOSS_SPAN / self.packet_count;
            self.lost_count *= fade;
            self.packet_count = LOSS_SPAN;
        }
    }

    /// Packets were lost. A full line shows as a queue building up, or (where
    /// the router keeps no queue) as many losses at once: slow down then. A
    /// loss here and there on a line with room to spare is just sent again.
    fn on_loss(&mut self, now: Instant) {
        // Cut once per round trip, however many packets that round lost.
        let rtt = Duration::from_micros(self.srtt as u64).max(Duration::from_millis(100));
        let just_cut = now.duration_since(self.last_cut) < rtt && !self.slow_start;
        let queueing = self.queue_delay().is_none_or(|d| d >= ROOM);
        if just_cut || (!queueing && self.lost_count <= self.packet_count * LOSS_OK) {
            return;
        }
        self.cwnd = (self.cwnd * if queueing { 0.5 } else { CUT }).max(MIN_CWND);
        self.ssthresh = self.cwnd;
        self.slow_start = false;
        self.last_cut = now;
        // The next cut needs new evidence.
        self.lost_count = 0.0;
        self.packet_count = LOSS_PRIOR;
    }

    fn on_data(&mut self, seq: u16, payload: &[u8], fin: bool) {
        if self.eof {
            self.need_ack = true;
            return;
        }
        let off = seq.wrapping_sub(self.ack_nr.wrapping_add(1));
        if off >= 0x8000 {
            // Already have it; our ack must have been lost.
            self.need_ack = true;
            return;
        }
        if off as usize >= MAX_FLIGHT {
            return;
        }
        if !fin && self.recv_buf.len() + self.reorder_bytes > 2 * RECV_WINDOW {
            // Way past the window we offered; let them send it again later.
            return;
        }
        self.need_ack = true;
        if off != 0 {
            if fin {
                self.fin_seq = Some(seq);
            } else if !self.reorder.contains_key(&seq) {
                self.reorder_bytes += payload.len();
                self.reorder.insert(seq, payload.to_vec());
            }
            return;
        }
        self.ack_nr = seq;
        if fin {
            self.eof = true;
        } else {
            self.deliver(payload);
        }
        while !self.eof {
            let next = self.ack_nr.wrapping_add(1);
            if self.fin_seq == Some(next) {
                self.ack_nr = next;
                self.eof = true;
            } else if let Some(p) = self.reorder.remove(&next) {
                self.reorder_bytes -= p.len();
                self.ack_nr = next;
                self.deliver(&p);
            } else {
                break;
            }
        }
        if self.eof {
            self.reorder.clear();
            self.reorder_bytes = 0;
            self.fin_seq = None;
        }
        if let Some(w) = self.read_waker.take() {
            w.wake();
        }
    }

    fn deliver(&mut self, data: &[u8]) {
        if self.closed_at.is_none() {
            self.recv_buf.extend(data);
        }
    }

    fn tick(&mut self, tx: &mut Tx) {
        let now = tx.now;
        if self.dead {
            return;
        }
        if let Some(t) = self.closed_at {
            let done = self.all_acked() && (self.eof || now.duration_since(t) > Duration::from_secs(5));
            if self.state != State::Connected || done || now.duration_since(t) > LINGER {
                self.dead = true;
                self.state = State::Closed;
                return;
            }
        }
        match self.state {
            State::Closed => {
                self.dead = true;
                return;
            }
            State::SynSent => {
                if self.rto_at.is_some_and(|t| now >= t) {
                    // The caller decides how long to wait; keep asking until then.
                    if self.raw(ST_SYN, self.seq_nr.wrapping_sub(1), None, &[], tx) {
                        self.last_send = now;
                        if self.flight.front().is_some_and(|p| p.tries >= 1) {
                            self.rto = (self.rto * 2).min(MAX_RTO);
                        }
                        if let Some(p) = self.flight.front_mut() {
                            p.tries += 1;
                        }
                        self.rto_at = Some(now + self.rto);
                    } else {
                        self.rto_at = Some(now + TICK);
                    }
                }
                return;
            }
            State::Connected => {}
        }
        // Tail-loss probe: nothing heard for two round trips while packets
        // are out. Most often the ack for a whole burst was lost and the
        // window is full, so both sides would sit until the timer. Sending
        // the newest packet again gets a fresh ack (with its selective acks).
        if !self.probed && self.srtt > 0.0 && !self.flight.is_empty() {
            let pto = Duration::from_micros((2.0 * self.srtt) as u64).max(Duration::from_millis(20));
            let quiet = now.duration_since(self.last_recv).min(now.duration_since(self.flight.back().unwrap().sent_at));
            if quiet >= pto && self.rto_at.is_some_and(|t| t > now + TICK) {
                if let Some(i) = (0..self.flight.len()).rev().find(|&i| !self.flight[i].resend) {
                    let (kind, seq) = (self.flight[i].kind, self.flight[i].seq);
                    if self.raw(kind, seq, None, &self.flight[i].data, tx) {
                        self.sent(tx);
                        let p = &mut self.flight[i];
                        p.tries += 1;
                        p.sent_at = now;
                        self.probed = true;
                    }
                }
            }
        }
        if self.rto_at.is_some_and(|t| now >= t) {
            self.rto_at = None;
            if !self.flight.is_empty() {
                self.on_timeout(now);
                if self.dead {
                    return;
                }
            }
        }
        if self.flight.is_empty() && !self.send_buf.is_empty() && self.peer_wnd < PAYLOAD && now.duration_since(self.last_send) > Duration::from_secs(1) {
            self.probe = true;
        }
        self.flush(tx);
        if self.need_ack || now.duration_since(self.last_send) > KEEPALIVE {
            self.send_ack(tx);
        }
    }

    fn on_timeout(&mut self, now: Instant) {
        self.timeouts += 1;
        if now.duration_since(self.last_recv) > SILENT || self.timeouts > 8 {
            self.fail(io::ErrorKind::TimedOut);
            return;
        }
        // Everything out there counts as lost: start again from one packet.
        self.ssthresh = (self.cwnd / 2.0).max(MIN_CWND * 2.0);
        self.cwnd = MIN_CWND;
        self.slow_start = true;
        for p in self.flight.iter_mut() {
            p.resend = true;
        }
        self.cur_window = 0;
        self.rto = (self.rto * 2).min(MAX_RTO);
        self.last_cut = now;
    }
}

// ------------------------------------------------------------ public API

/// The uTP side of our UDP port.
#[derive(Clone)]
pub struct Utp {
    net: Arc<Net>,
}

impl Utp {
    /// Take over reading `sock`. uTP packets are handled here; everything
    /// else goes to `other` (the DHT). Incoming connections arrive on the
    /// returned channel.
    pub fn start(
        sock: Arc<UdpSocket>,
        other: Option<mpsc::Sender<(Vec<u8>, SocketAddr)>>,
        enabled: bool,
    ) -> (Utp, mpsc::UnboundedReceiver<(UtpStream, SocketAddr)>) {
        let (accept, incoming) = mpsc::unbounded_channel();
        let net = Arc::new(Net {
            sock,
            epoch: Instant::now(),
            conns: Mutex::new(HashMap::new()),
            enabled: AtomicBool::new(enabled),
            accept,
            #[cfg(test)]
            lose: Default::default(),
        });
        tokio::spawn(recv_loop(net.clone(), other));
        let weak = Arc::downgrade(&net);
        tokio::spawn(async move {
            let mut every = tokio::time::interval(TICK);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                match weak.upgrade() {
                    Some(net) => net.tick(),
                    None => return,
                }
            }
        });
        (Utp { net }, incoming)
    }

    pub fn enabled(&self) -> bool {
        self.net.enabled.load(Ordering::Relaxed)
    }

    /// Off stops new connections both ways; open ones carry on.
    pub fn set_enabled(&self, on: bool) {
        self.net.enabled.store(on, Ordering::Relaxed);
    }

    /// Open a connection. Keeps asking until it is answered or the caller
    /// gives up (drops the future); wrap it in a timeout.
    pub async fn connect(&self, addr: SocketAddr) -> io::Result<UtpStream> {
        if !self.enabled() {
            return Err(io::Error::other("uTP is off"));
        }
        let (done, wait) = oneshot::channel();
        let conn = {
            let mut map = self.net.conns.lock().unwrap();
            if map.len() >= MAX_CONNS {
                return Err(io::Error::other("too many uTP connections"));
            }
            let mut recv_id: u16 = rand::random();
            while map.contains_key(&(addr, recv_id)) {
                recv_id = rand::thread_rng().r#gen();
            }
            let mut tx = self.net.tx();
            let mut c = Conn::new(addr, recv_id, recv_id.wrapping_add(1), true, tx.now);
            c.seq_nr = rand::random();
            c.connected = Some(done);
            // The SYN uses a sequence number; the peer acks it.
            let syn = c.seq_nr;
            c.seq_nr = syn.wrapping_add(1);
            // A send that doesn't go out (a fresh socket the event loop
            // hasn't seen yet, a full buffer) is tried again next tick.
            let sent = c.raw(ST_SYN, syn, None, &[], &mut tx);
            let tries = sent as u32;
            c.flight.push_back(Sent { seq: syn, kind: ST_SYN, data: vec![], sent_at: tx.now, tries, resend: false, fast_resent: false });
            c.last_send = tx.now;
            c.rto_at = Some(tx.now + if sent { c.rto } else { TICK });
            let conn = Arc::new(Mutex::new(c));
            map.insert((addr, recv_id), conn.clone());
            conn
        };
        // The stream owns the connection from here: dropping this future
        // (a timeout) closes it.
        let stream = UtpStream::new(conn, self.net.clone());
        match wait.await {
            Ok(Ok(())) => {
                let mut c = stream.conn.lock().unwrap();
                c.rto = MIN_RTO.max(Duration::from_millis(1000));
                c.timeouts = 0;
                drop(c);
                Ok(stream)
            }
            Ok(Err(e)) => Err(e),
            Err(_) => Err(io::ErrorKind::ConnectionAborted.into()),
        }
    }
}

/// Closes the connection when the last handle to it goes.
struct Handle {
    conn: Arc<Mutex<Conn>>,
    net: Arc<Net>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        let mut tx = self.net.tx();
        let mut c = self.conn.lock().unwrap();
        c.closed_at = Some(tx.now);
        c.shutdown = true;
        c.recv_buf = VecDeque::new();
        c.read_waker = None;
        c.write_waker = None;
        if c.state == State::SynSent {
            c.dead = true;
            c.state = State::Closed;
            return;
        }
        c.flush(&mut tx);
    }
}

/// One uTP connection. Clones share it, which is how it splits into a
/// reading half and a writing half; it closes when the last clone drops.
#[derive(Clone)]
pub struct UtpStream {
    conn: Arc<Mutex<Conn>>,
    net: Arc<Net>,
    _handle: Arc<Handle>,
}

impl UtpStream {
    fn new(conn: Arc<Mutex<Conn>>, net: Arc<Net>) -> UtpStream {
        let handle = Arc::new(Handle { conn: conn.clone(), net: net.clone() });
        UtpStream { conn, net, _handle: handle }
    }
}

impl AsyncRead for UtpStream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let mut c = self.conn.lock().unwrap();
        if !c.recv_buf.is_empty() {
            let n = c.recv_buf.len().min(buf.remaining());
            let (a, b) = c.recv_buf.as_slices();
            let from_a = n.min(a.len());
            buf.put_slice(&a[..from_a]);
            buf.put_slice(&b[..n - from_a]);
            c.recv_buf.drain(..n);
            if c.recv_buf.is_empty() && c.recv_buf.capacity() > 256 * 1024 {
                c.recv_buf.shrink_to(64 * 1024);
            }
            // Reading made room the peer doesn't know about: tell it, or a
            // sender stuck on a shut window waits for its next probe.
            let wnd = c.recv_window();
            if c.state == State::Connected && c.last_wnd_sent < RECV_WINDOW / 2 && wnd >= c.last_wnd_sent + RECV_WINDOW / 4 {
                let mut tx = self.net.tx();
                c.send_ack(&mut tx);
            }
            return Poll::Ready(Ok(()));
        }
        if c.eof {
            return Poll::Ready(Ok(()));
        }
        if let Some(e) = c.error {
            return Poll::Ready(Err(e.into()));
        }
        c.read_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl AsyncWrite for UtpStream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, data: &[u8]) -> Poll<io::Result<usize>> {
        let mut c = self.conn.lock().unwrap();
        if let Some(e) = c.error {
            return Poll::Ready(Err(e.into()));
        }
        if c.shutdown || c.state != State::Connected {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let room = SEND_BUFFER.saturating_sub(c.send_buf.len());
        if room == 0 {
            c.write_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        let n = room.min(data.len());
        c.send_buf.extend(&data[..n]);
        let mut tx = self.net.tx();
        c.flush(&mut tx);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Like TCP: once taken, the bytes are ours to deliver.
        match self.conn.lock().unwrap().error {
            Some(e) => Poll::Ready(Err(e.into())),
            None => Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut c = self.conn.lock().unwrap();
        c.shutdown = true;
        let mut tx = self.net.tx();
        c.flush(&mut tx);
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn header_round_trip() {
        let h = Header { kind: ST_DATA, ext: 0, conn_id: 0xBEEF, ts: 7, ts_diff: 8, wnd: 9, seq: 65535, ack: 3 };
        let mut b = vec![];
        h.write(&mut b);
        assert_eq!(b.len(), HEADER);
        assert_eq!(b[0], 0x01);
        let p = Header::parse(&b).unwrap();
        assert_eq!((p.kind, p.conn_id, p.ts, p.ts_diff, p.wnd, p.seq, p.ack), (ST_DATA, 0xBEEF, 7, 8, 9, 65535, 3));
        assert!(!is_utp(b"d1:ad2:id20:"), "DHT messages are not uTP");
        assert!(seq_lt(65535, 0) && seq_le(5, 5) && !seq_lt(5, 5) && !seq_le(10, 3));
    }

    #[test]
    fn extension_chain() {
        let mut b = vec![0u8; HEADER];
        // sack (len 4), then an unknown extension 9 (len 2), then payload.
        b.extend_from_slice(&[9, 4, 0b101, 0, 0, 0, 0, 2, 0xAA, 0xBB, b'h', b'i']);
        let (sack, at) = extensions(&b, EXT_SACK).unwrap();
        assert_eq!(sack.unwrap(), &[0b101, 0, 0, 0]);
        assert_eq!(&b[at..], b"hi");
        assert!(extensions(&b[..HEADER + 3], EXT_SACK).is_none(), "truncated");
    }

    #[test]
    fn delay_base_wraps() {
        let mut d = DelayBase::default();
        d.add(0, u32::MAX - 10);
        d.add(0, 5); // 16 more than the first, past the wrap
        assert_eq!(d.base(), Some(u32::MAX - 10));
        d.add(1, u32::MAX - 20);
        assert_eq!(d.base(), Some(u32::MAX - 20));
    }

    fn connected(cwnd: f64, delay: u32) -> (Conn, Instant) {
        let start = Instant::now();
        let mut c = Conn::new("127.0.0.1:1".parse().unwrap(), 1, 2, true, start);
        c.state = State::Connected;
        c.cwnd = cwnd;
        c.slow_start = false;
        c.srtt = 60_000.0;
        c.recent_delay.push_back(delay);
        (c, start + Duration::from_secs(1))
    }

    #[test]
    fn stray_losses_dont_slow_it_down() {
        let (mut c, now) = connected(1e6, 1000);
        for i in 0..50 {
            c.count_loss(100 * PAYLOAD, 1); // 1%
            c.on_loss(now + Duration::from_secs(i));
        }
        assert_eq!(c.cwnd, 1e6);
    }

    #[test]
    fn a_full_line_slows_it_down() {
        // Many losses at once, no queue: cut, but once per round trip.
        let (mut c, now) = connected(1e6, 1000);
        c.count_loss(500 * PAYLOAD, 50);
        c.on_loss(now);
        assert_eq!(c.cwnd, 1e6 * CUT);
        c.count_loss(500 * PAYLOAD, 50);
        c.on_loss(now + Duration::from_millis(10));
        assert_eq!(c.cwnd, 1e6 * CUT);
        c.on_loss(now + Duration::from_millis(200));
        assert!(c.cwnd < 1e6 * CUT);
        // A queue on the way: one loss is enough.
        let (mut c, now) = connected(1e6, TARGET as u32);
        c.count_loss(500 * PAYLOAD, 1);
        c.on_loss(now);
        assert_eq!(c.cwnd, 1e6 * 0.5);
    }

    /// Two endpoints on loopback; each drops one packet in `lose` on the
    /// way in (0 = none).
    async fn pair(lose: u32) -> (Utp, Utp, mpsc::UnboundedReceiver<(UtpStream, SocketAddr)>, SocketAddr) {
        let a = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let b = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let b_addr = b.local_addr().unwrap();
        let (ua, _) = Utp::start(a, None, true);
        let (ub, inc) = Utp::start(b, None, true);
        ua.net.lose.store(lose, Ordering::Relaxed);
        ub.net.lose.store(lose, Ordering::Relaxed);
        (ua, ub, inc, b_addr)
    }

    async fn transfer(lose: u32, size: usize) {
        let (ua, _ub, mut inc, b_addr) = pair(lose).await;
        let data: Vec<u8> = (0..size).map(|i| (i * 7 + i / 1000) as u8).collect();
        let want = data.clone();
        let server = tokio::spawn(async move {
            let (mut s, _) = inc.recv().await.unwrap();
            let mut got = vec![];
            s.read_to_end(&mut got).await.unwrap();
            // Echo a checksum back, then close.
            let sum: u64 = got.iter().map(|&b| b as u64).sum();
            s.write_all(&sum.to_be_bytes()).await.unwrap();
            s.shutdown().await.unwrap();
            got
        });
        let mut c = tokio::time::timeout(Duration::from_secs(5), ua.connect(b_addr)).await.unwrap().unwrap();
        c.write_all(&data).await.unwrap();
        c.shutdown().await.unwrap();
        let mut sum = [0u8; 8];
        c.read_exact(&mut sum).await.unwrap();
        let got = server.await.unwrap();
        assert_eq!(got.len(), want.len());
        assert!(got == want, "data arrived intact");
        assert_eq!(u64::from_be_bytes(sum), want.iter().map(|&b| b as u64).sum::<u64>());
    }

    #[tokio::test]
    async fn transfers_cleanly() {
        tokio::time::timeout(Duration::from_secs(30), transfer(0, 8 << 20)).await.unwrap();
    }

    #[tokio::test]
    async fn transfers_through_loss() {
        // One packet in 20 lost each way.
        tokio::time::timeout(Duration::from_secs(60), transfer(20, 2 << 20)).await.unwrap();
    }

    #[tokio::test]
    async fn refused_when_off() {
        let (ua, ub, _inc, b_addr) = pair(0).await;
        ub.set_enabled(false);
        let r = tokio::time::timeout(Duration::from_millis(1500), ua.connect(b_addr)).await;
        assert!(r.is_err(), "no answer while off");
        ub.set_enabled(true);
        assert!(tokio::time::timeout(Duration::from_secs(3), ua.connect(b_addr)).await.unwrap().is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn many_at_once() {
        // 100 connections at once, both directions, 2% loss.
        let (ua, _ub, mut inc, b_addr) = pair(50).await;
        let server = tokio::spawn(async move {
            let mut tasks = vec![];
            for _ in 0..100 {
                let (mut s, _) = inc.recv().await.unwrap();
                tasks.push(tokio::spawn(async move {
                    let mut got = vec![];
                    s.read_to_end(&mut got).await.unwrap();
                    s.write_all(&got).await.unwrap();
                    s.shutdown().await.unwrap();
                }));
            }
            for t in tasks {
                t.await.unwrap();
            }
        });
        let mut clients = vec![];
        for i in 0..100u32 {
            let ua = ua.clone();
            clients.push(tokio::spawn(async move {
                let data: Vec<u8> = (0..100_000u32).map(|j| (i ^ j) as u8).collect();
                let s = tokio::time::timeout(Duration::from_secs(10), ua.connect(b_addr)).await.unwrap().unwrap();
                let (mut r, mut w) = (s.clone(), s);
                let d2 = data.clone();
                let writer = tokio::spawn(async move {
                    w.write_all(&d2).await.unwrap();
                    w.shutdown().await.unwrap();
                });
                let mut back = vec![];
                r.read_to_end(&mut back).await.unwrap();
                writer.await.unwrap();
                assert!(back == data);
            }));
        }
        tokio::time::timeout(Duration::from_secs(60), async {
            for c in clients {
                c.await.unwrap();
            }
            server.await.unwrap();
        })
        .await
        .unwrap();
        // Everything closes down and is forgotten.
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(ua.net.conns.lock().unwrap().len(), 0, "client side cleaned up");
    }
}
