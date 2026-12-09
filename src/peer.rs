//! One task per peer connection: connects, handshakes, then pumps messages
//! between the socket and the torrent task.

use crate::fastproto::{self, Caps, Packer, Unpacker};
use crate::metainfo::Hash;
use crate::mse::{self, Encryption, PeerConn, Transport};
use crate::utp::Utp;
use crate::wire::{HANDSHAKE_LEN, Handshake, Message, read_message};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

pub type PeerKey = u64;

#[derive(Debug)]
pub enum PeerEvent {
    /// `backlog`: bytes of blocks handed to `tx` that are not written to the
    /// socket yet (the torrent adds, the writer takes off).
    Connected { handshake: Handshake, tx: mpsc::UnboundedSender<Message>, encrypted: bool, utp: bool, backlog: Arc<AtomicUsize> },
    Msg(Message),
    /// The connection ended; `connected` is false when it never got past
    /// the handshake.
    Closed { connected: bool, #[allow(dead_code)] reason: String },
}

/// Token bucket shared by all connections; rate 0 means unlimited.
pub struct RateLimiter {
    rate: AtomicU64,
    state: Mutex<(f64, Instant)>,
}

impl RateLimiter {
    pub fn new(rate: u64) -> Arc<Self> {
        Arc::new(RateLimiter { rate: AtomicU64::new(rate), state: Mutex::new((0.0, Instant::now())) })
    }

    pub fn set_rate(&self, rate: u64) {
        self.rate.store(rate, Ordering::Relaxed);
    }

    pub fn rate(&self) -> u64 {
        self.rate.load(Ordering::Relaxed)
    }

    pub async fn acquire(&self, n: usize) {
        let rate = self.rate.load(Ordering::Relaxed);
        if rate == 0 {
            return;
        }
        let wait = {
            let mut s = self.state.lock().unwrap();
            let now = Instant::now();
            let burst = rate as f64 / 4.0;
            s.0 = (s.0 + now.duration_since(s.1).as_secs_f64() * rate as f64).min(burst);
            s.1 = now;
            s.0 -= n as f64;
            if s.0 >= 0.0 { None } else { Some(Duration::from_secs_f64(-s.0 / rate as f64)) }
        };
        if let Some(w) = wait {
            tokio::time::sleep(w).await;
        }
    }
}

pub struct Limits {
    pub down: Arc<RateLimiter>,
    pub up: Arc<RateLimiter>,
    /// The session-wide limits a torrent's own limits sit under.
    pub parent: Option<Arc<Limits>>,
}

impl Limits {
    pub fn new(down: u64, up: u64, parent: Option<Arc<Limits>>) -> Arc<Limits> {
        Arc::new(Limits { down: RateLimiter::new(down), up: RateLimiter::new(up), parent })
    }
    pub async fn take_down(&self, n: usize) {
        self.down.acquire(n).await;
        if let Some(p) = &self.parent {
            p.down.acquire(n).await;
        }
    }
    /// The upload limit in force for this torrent: its own or the session's,
    /// whichever is lower (0 = none).
    pub fn up_limit(&self) -> u64 {
        let own = self.up.rate();
        let parent = self.parent.as_ref().map(|p| p.up_limit()).unwrap_or(0);
        match (own, parent) {
            (0, p) => p,
            (o, 0) => o,
            (o, p) => o.min(p),
        }
    }

    pub async fn take_up(&self, n: usize) {
        self.up.acquire(n).await;
        if let Some(p) = &self.parent {
            p.up.acquire(n).await;
        }
    }
}

type Inbox = mpsc::UnboundedSender<(PeerKey, PeerEvent)>;

async fn tcp(addr: SocketAddr) -> Result<TcpStream, String> {
    let stream = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(addr))
        .await
        .map_err(|_| "connect timed out".to_string())?
        .map_err(|e| e.to_string())?;
    stream.set_nodelay(true).ok();
    Ok(stream)
}

/// Reach the peer: TCP first, and uTP if TCP fails and `utp` is given.
/// Once TCP has failed, later dials (the plain retry) go straight to uTP.
async fn dial(addr: SocketAddr, utp: Option<&Utp>, tcp_failed: &mut bool) -> Result<Transport, String> {
    if !*tcp_failed {
        match tcp(addr).await {
            Ok(s) => return Ok(Transport::Tcp(s)),
            Err(e) if utp.is_none() => return Err(e),
            Err(_) => *tcp_failed = true,
        }
    }
    let Some(u) = utp else { return Err("connect failed".to_string()) };
    match tokio::time::timeout(Duration::from_secs(4), u.connect(addr)).await {
        Ok(Ok(s)) => Ok(Transport::Utp(s)),
        Ok(Err(e)) => Err(format!("TCP and uTP failed: {e}")),
        Err(_) => Err("TCP and uTP connects timed out".to_string()),
    }
}

/// Outgoing connection. With encryption on, the BitTorrent handshake goes
/// inside the encrypted one; `Prefer` retries in plain if that fails.
pub async fn connect(
    key: PeerKey,
    addr: SocketAddr,
    ours: Handshake,
    inbox: Inbox,
    limits: Arc<Limits>,
    enc: Encryption,
    utp: Option<Utp>,
) {
    let result = async {
        let hs = ours.encode();
        let mut tcp_failed = false;
        let mut conn = match enc {
            Encryption::Off => None,
            Encryption::Prefer | Encryption::Require => {
                let stream = dial(addr, utp.as_ref(), &mut tcp_failed).await?;
                let attempt = tokio::time::timeout(
                    Duration::from_secs(15),
                    mse::initiate(stream, &ours.info_hash, &hs, enc == Encryption::Prefer),
                )
                .await;
                match attempt {
                    Ok(Ok(c)) => Some(c),
                    _ if enc == Encryption::Prefer => None,
                    Ok(Err(e)) => return Err(format!("encrypted handshake failed: {e}")),
                    Err(_) => return Err("encrypted handshake timed out".to_string()),
                }
            }
        };
        if conn.is_none() {
            let mut c = PeerConn::plain(dial(addr, utp.as_ref(), &mut tcp_failed).await?);
            c.write_all(&hs).await.map_err(|e| e.to_string())?;
            conn = Some(c);
        }
        let mut conn = conn.unwrap();
        let mut buf = [0u8; HANDSHAKE_LEN];
        tokio::time::timeout(Duration::from_secs(15), conn.read_exact(&mut buf))
            .await
            .map_err(|_| "handshake timed out".to_string())?
            .map_err(|e| e.to_string())?;
        let theirs = Handshake::decode(&buf).map_err(|e| e.to_string())?;
        if theirs.info_hash != ours.info_hash {
            return Err("peer sent a different info hash".to_string());
        }
        Ok((conn, theirs))
    }
    .await;
    match result {
        Ok((conn, theirs)) => run(key, conn, theirs, inbox, limits).await,
        Err(reason) => {
            let _ = inbox.send((key, PeerEvent::Closed { connected: false, reason }));
        }
    }
}

/// Incoming connection whose handshake the session already read.
pub async fn accept(key: PeerKey, mut conn: PeerConn, theirs: Handshake, ours: Handshake, inbox: Inbox, limits: Arc<Limits>) {
    conn.set_nodelay();
    if let Err(e) = conn.write_all(&ours.encode()).await {
        let _ = inbox.send((key, PeerEvent::Closed { connected: false, reason: e.to_string() }));
        return;
    }
    run(key, conn, theirs, inbox, limits).await
}

async fn run(key: PeerKey, conn: PeerConn, theirs: Handshake, inbox: Inbox, limits: Arc<Limits>) {
    let encrypted = conn.encrypted;
    let utp = conn.is_utp();
    let (rd, wr) = conn.into_split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
    let backlog = Arc::new(AtomicUsize::new(0));
    let unsent = backlog.clone();
    if inbox.send((key, PeerEvent::Connected { handshake: theirs, tx, encrypted, utp, backlog })).is_err() {
        return;
    }

    // What the other side speaks of the fasT protocol, once its extension
    // handshake arrives.
    let caps = Arc::new(Caps::default());
    let up = limits.clone();
    let their_caps = caps.clone();
    let mut writer = tokio::spawn(async move {
        let mut w = BufWriter::with_capacity(64 * 1024, wr);
        let mut buf = Vec::with_capacity(32 * 1024);
        let mut packer = Packer::default();
        let mut queue: std::collections::VecDeque<Message> = std::collections::VecDeque::new();
        loop {
            if queue.is_empty() {
                match tokio::time::timeout(Duration::from_secs(90), rx.recv()).await {
                    Ok(Some(m)) => queue.push_back(m),
                    Ok(None) => break, // torrent dropped us
                    Err(_) => queue.push_back(Message::KeepAlive),
                }
            }
            while let Ok(m) = rx.try_recv() {
                queue.push_back(m);
            }
            // Chat goes out ahead of blocks waiting for the upload limit.
            let ext = their_caps.ext();
            let is_chat = |m: &Message| {
                matches!(m, Message::Extended { id, payload } if Some(*id) == ext && payload.first() == Some(&fastproto::CHAT))
            };
            let i = queue.iter().position(is_chat).unwrap_or(0);
            let msg = queue.remove(i).unwrap();
            let urgent = is_chat(&msg);
            let block = if let Message::Piece { data, .. } = &msg { data.len() } else { 0 };
            // To a fasT peer a block goes in a fasT frame: hashed, and
            // compressed when that helps.
            let msg = match (msg, their_caps.ext()) {
                (Message::Piece { index, begin, data }, Some(ext)) => {
                    let how = their_caps.compress(fastproto::level_for(up.up_limit()));
                    let (payload, saved) = packer.frame(index, begin, &data, how);
                    fastproto::SAVED_UP.fetch_add(saved as u64, Ordering::Relaxed);
                    up.take_up(payload.len()).await;
                    Message::Extended { id: ext, payload }
                }
                (m, _) => m,
            };
            if let Message::Piece { data, .. } = &msg {
                up.take_up(data.len()).await;
            }
            buf.clear();
            msg.encode(&mut buf);
            if w.write_all(&buf).await.is_err() {
                break;
            }
            if block > 0 {
                unsent.fetch_sub(block, Ordering::Relaxed);
            }
            if (urgent || (queue.is_empty() && rx.is_empty())) && w.flush().await.is_err() {
                break;
            }
        }
        let _ = w.shutdown().await;
    });

    let mut r = BufReader::with_capacity(64 * 1024, rd);
    let mut unpacker = Unpacker::default();
    // Messages wait here, in order, for the download limit. Chat skips the
    // wait: with a slow limit it would sit behind every block already
    // requested (seconds of data). The torrent only asks for so many blocks,
    // so reading ahead still keeps to the limit; the bound stops a peer that
    // sends what nobody asked for.
    let (held_tx, mut held_rx) = mpsc::channel::<(Message, usize)>(256);
    let deliver = {
        let (inbox, limits) = (inbox.clone(), limits.clone());
        tokio::spawn(async move {
            while let Some((msg, size)) = held_rx.recv().await {
                if matches!(msg, Message::Piece { .. }) {
                    limits.take_down(size).await;
                }
                if inbox.send((key, PeerEvent::Msg(msg))).is_err() {
                    break;
                }
            }
        })
    };
    let reason = loop {
        tokio::select! {
            res = tokio::time::timeout(Duration::from_secs(180), read_message(&mut r)) => {
                match res {
                    Err(_) => break "idle for 3 minutes".to_string(),
                    Ok(Err(e)) => break if e.kind() == std::io::ErrorKind::UnexpectedEof { "closed by peer".to_string() } else { e.to_string() },
                    Ok(Ok((msg, size))) => {
                        let msg = match msg {
                            Message::Extended { id: 0, payload } => {
                                if let Ok((v, _)) = crate::bencode::decode_prefix(&payload) {
                                    caps.learn(&v);
                                }
                                Message::Extended { id: 0, payload }
                            }
                            Message::Extended { id: fastproto::OUR_ID, payload } if fastproto::is_block(&payload) => {
                                match unpacker.open(&payload) {
                                    Ok((index, begin, data, saved)) => {
                                        fastproto::SAVED_DOWN.fetch_add(saved as u64, Ordering::Relaxed);
                                        Message::Piece { index, begin, data }
                                    }
                                    Err(e) => break e.to_string(),
                                }
                            }
                            m => m,
                        };
                        let chat = matches!(&msg, Message::Extended { id: fastproto::OUR_ID, payload } if payload.first() == Some(&fastproto::CHAT));
                        if chat {
                            if inbox.send((key, PeerEvent::Msg(msg))).is_err() {
                                break "torrent stopped".to_string();
                            }
                        } else if held_tx.send((msg, size)).await.is_err() {
                            break "torrent stopped".to_string();
                        }
                    }
                }
            }
            _ = &mut writer => break "closed".to_string(),
        }
    };
    writer.abort();
    deliver.abort();
    let _ = inbox.send((key, PeerEvent::Closed { connected: true, reason }));
}

pub fn make_peer_id() -> Hash {
    use rand::Rng;
    let mut id = [0u8; 20];
    let prefix = b"-FA0100-";
    id[..8].copy_from_slice(prefix);
    let mut rng = rand::thread_rng();
    for b in &mut id[8..] {
        *b = b"0123456789abcdefghijklmnopqrstuvwxyz"[rng.gen_range(0..36)];
    }
    id
}

/// Best guess at a client name from an Azureus-style peer id ("-qB4630-...").
pub fn client_name(id: &Hash) -> String {
    if id[0] == b'-' && id[7] == b'-' {
        let code = std::str::from_utf8(&id[1..3]).unwrap_or("??");
        let ver: String = id[3..7].iter().map(|&c| c as char).filter(|c| c.is_ascii_alphanumeric()).collect();
        let name = match code {
            "qB" => "qBittorrent",
            "TR" => "Transmission",
            "UT" => "µTorrent",
            "UM" => "µTorrent Mac",
            "LT" => "libtorrent",
            "lt" => "rTorrent",
            "DE" => "Deluge",
            "BT" => "BitTorrent",
            "AZ" => "Vuze",
            "BI" => "BiglyBT",
            "FA" => "fasT",
            "WW" => "WebTorrent",
            "FD" => "Free Download Manager",
            "TX" => "Tixati",
            "KT" => "KTorrent",
            "BC" => "BitComet",
            "XL" => "Xunlei",
            "SD" => "Thunder",
            "PI" => "PicoTorrent",
            "FX" => "Flud",
            _ => return format!("{code} {ver}"),
        };
        let dotted: Vec<String> = ver.chars().map(|c| c.to_string()).collect();
        return format!("{name} {}", dotted.join("."));
    }
    if id.starts_with(b"M") || id.starts_with(b"T") {
        return String::from_utf8_lossy(&id[..8]).trim_matches('-').to_string();
    }
    "unknown".into()
}
