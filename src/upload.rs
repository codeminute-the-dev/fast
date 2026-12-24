//! The sending half of a peer connection. Messages go out as they come,
//! chat first. The blocks a peer asks for wait as plain requests and are
//! read from disk only shortly before the socket can take them, with the
//! neighbouring blocks of a piece read together in one go. So a slow peer
//! costs little memory, a fast one few disk reads, and nothing is read for
//! a request that is cancelled or dropped by a choke first.

use crate::fastproto::{self, Caps, Packer};
use crate::mse::CryptoWriter;
use crate::peer::Limits;
use crate::storage::Storage;
use crate::wire::Message;
use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinHandle};

/// What the torrent hands a connection's sender.
pub enum Out {
    /// Send this message.
    Msg(Message),
    /// They asked for this block and may have it: send it when its turn comes.
    Serve { storage: Arc<Storage>, index: u32, begin: u32, length: u32 },
    /// They asked for a block they can't have.
    Refuse { index: u32, begin: u32, length: u32 },
    /// They no longer want this block.
    Cancel { index: u32, begin: u32, length: u32 },
}

/// Requests from one peer kept waiting; past this they are ignored (we
/// tell peers to keep at most 500 open).
const MAX_WANTS: usize = 2048;
/// Read the next blocks once fewer than this many bytes are ready to send.
const READ_AHEAD: usize = 256 * 1024;
/// Largest single read: neighbouring blocks of one piece, read together.
const MAX_SPAN: usize = 512 * 1024;
/// Bytes gathered before they go to the socket.
const OUT_CAP: usize = 256 * 1024;

struct Want {
    storage: Arc<Storage>,
    index: u32,
    begin: u32,
    length: u32,
}

struct Block {
    index: u32,
    begin: u32,
    data: Arc<Vec<u8>>,
    off: usize,
    len: usize,
}

/// A disk read under way and the requests it answers, as (begin, length)
/// within `index`.
struct Reading {
    job: JoinHandle<io::Result<Vec<u8>>>,
    index: u32,
    begin: u32,
    wants: Vec<(u32, u32)>,
}

struct Sender {
    w: CryptoWriter,
    /// Encoded messages not yet handed to the socket.
    out: Vec<u8>,
    control: VecDeque<Message>,
    wants: VecDeque<Want>,
    ready: VecDeque<Block>,
    ready_bytes: usize,
    packer: Packer,
    caps: Arc<Caps>,
    limits: Arc<Limits>,
    /// Block bytes sent, for the torrent's meters.
    sent: Arc<AtomicU64>,
    /// Requests the torrent handed over that we haven't taken yet.
    queued: Arc<AtomicUsize>,
}

enum Woke {
    Out(Option<Out>),
    Read(Result<io::Result<Vec<u8>>, JoinError>),
    Idle,
}

/// Run the sender until the torrent drops the connection or the socket fails.
pub async fn run(rx: mpsc::UnboundedReceiver<Out>, w: CryptoWriter, caps: Arc<Caps>, limits: Arc<Limits>, sent: Arc<AtomicU64>, queued: Arc<AtomicUsize>) {
    let mut s = Sender {
        w,
        out: Vec::with_capacity(OUT_CAP + 160 * 1024),
        control: VecDeque::new(),
        wants: VecDeque::new(),
        ready: VecDeque::new(),
        ready_bytes: 0,
        packer: Packer::default(),
        caps,
        limits,
        sent,
        queued,
    };
    if s.pump(rx).await.is_ok() {
        let _ = s.w.shutdown().await;
    }
}

async fn finished(r: &mut Option<Reading>) -> Result<io::Result<Vec<u8>>, JoinError> {
    match r {
        Some(r) => (&mut r.job).await,
        None => std::future::pending().await,
    }
}

impl Sender {
    async fn pump(&mut self, mut rx: mpsc::UnboundedReceiver<Out>) -> io::Result<()> {
        let mut reading: Option<Reading> = None;
        let mut closing = false;
        loop {
            while !closing {
                match rx.try_recv() {
                    Ok(o) => self.take(o, &mut reading),
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => closing = true,
                }
            }
            if closing {
                // The torrent let go of the connection: send what it said
                // last, but no more blocks.
                self.wants.clear();
                self.ready.clear();
                while let Some((m, _)) = self.next_control() {
                    m.encode(&mut self.out);
                }
                return self.write_out(true).await;
            }
            if reading.as_ref().is_some_and(|r| r.job.is_finished()) {
                let res = finished(&mut reading).await;
                let r = reading.take().unwrap();
                self.landed(r.index, r.begin, r.wants, res);
            }
            if reading.is_none() {
                reading = self.start_read();
            }
            if let Some((m, urgent)) = self.next_control() {
                m.encode(&mut self.out);
                if urgent || self.out.len() >= OUT_CAP {
                    self.write_out(urgent).await?;
                }
                continue;
            }
            if let Some(b) = self.ready.pop_front() {
                self.ready_bytes -= b.len;
                self.put_block(b).await?;
                continue;
            }
            // Nothing to send right now: out with what we have, then wait.
            self.write_out(true).await?;
            let woke = tokio::select! {
                o = rx.recv() => Woke::Out(o),
                res = finished(&mut reading) => Woke::Read(res),
                _ = tokio::time::sleep(Duration::from_secs(90)), if reading.is_none() => Woke::Idle,
            };
            match woke {
                Woke::Out(Some(o)) => self.take(o, &mut reading),
                Woke::Out(None) => closing = true,
                Woke::Read(res) => {
                    let r = reading.take().unwrap();
                    self.landed(r.index, r.begin, r.wants, res);
                }
                Woke::Idle => self.control.push_back(Message::KeepAlive),
            }
        }
    }

    /// Tell them a request won't be answered, if they understand that.
    fn refuse(&mut self, index: u32, begin: u32, length: u32) {
        if self.caps.rejects.load(Ordering::Relaxed) {
            self.control.push_back(Message::Reject { index, begin, length });
        }
    }

    fn take(&mut self, o: Out, reading: &mut Option<Reading>) {
        match o {
            Out::Msg(Message::Choke) => {
                // A choke drops everything they asked for (BEP 3).
                self.control.push_back(Message::Choke);
                for b in std::mem::take(&mut self.ready) {
                    self.refuse(b.index, b.begin, b.len as u32);
                }
                self.ready_bytes = 0;
                if let Some(r) = reading {
                    for (begin, length) in std::mem::take(&mut r.wants) {
                        self.refuse(r.index, begin, length);
                    }
                }
                for w in std::mem::take(&mut self.wants) {
                    self.refuse(w.index, w.begin, w.length);
                }
            }
            Out::Msg(Message::Piece { index, begin, data }) => {
                let len = data.len();
                self.ready_bytes += len;
                self.ready.push_back(Block { index, begin, data: Arc::new(data), off: 0, len });
            }
            Out::Msg(m) => self.control.push_back(m),
            Out::Serve { storage, index, begin, length } => {
                self.queued.fetch_sub(1, Ordering::Relaxed);
                if self.wants.len() < MAX_WANTS {
                    self.wants.push_back(Want { storage, index, begin, length });
                } else {
                    self.refuse(index, begin, length);
                }
            }
            Out::Refuse { index, begin, length } => {
                self.queued.fetch_sub(1, Ordering::Relaxed);
                self.refuse(index, begin, length);
            }
            Out::Cancel { index, begin, length } => {
                let waiting = |s: &Sender, r: &Option<Reading>| {
                    s.wants.len() + s.ready.len() + r.as_ref().map_or(0, |r| r.wants.len())
                };
                let before = waiting(self, reading);
                self.wants.retain(|w| (w.index, w.begin, w.length) != (index, begin, length));
                self.ready.retain(|b| (b.index, b.begin, b.len) != (index, begin, length as usize));
                self.ready_bytes = self.ready.iter().map(|b| b.len).sum();
                if let Some(r) = reading.as_mut().filter(|r| r.index == index) {
                    r.wants.retain(|&w| w != (begin, length));
                }
                // Every request gets an answer, a cancelled one too.
                if waiting(self, reading) < before {
                    self.refuse(index, begin, length);
                }
            }
        }
    }

    /// The next message to send, chat first: it must not wait behind
    /// anything. The flag says it is chat.
    fn next_control(&mut self) -> Option<(Message, bool)> {
        let ext = self.caps.ext();
        let is_chat = |m: &Message| {
            matches!(m, Message::Extended { id, payload } if Some(*id) == ext && payload.first() == Some(&fastproto::CHAT))
        };
        match self.control.iter().position(is_chat) {
            Some(i) => self.control.remove(i).map(|m| (m, true)),
            None => self.control.pop_front().map(|m| (m, false)),
        }
    }

    /// Start reading the next requested blocks, if few are ready: the first
    /// waiting request and the ones right after it in the same piece.
    fn start_read(&mut self) -> Option<Reading> {
        if self.ready_bytes >= READ_AHEAD {
            return None;
        }
        let first = self.wants.pop_front()?;
        let start = first.begin as u64;
        let mut end = start + first.length as u64;
        let mut wants = vec![(first.begin, first.length)];
        while let Some(n) = self.wants.front() {
            let next_end = end + n.length as u64;
            if n.index != first.index || n.begin as u64 != end || next_end - start > MAX_SPAN as u64 || !Arc::ptr_eq(&n.storage, &first.storage) {
                break;
            }
            wants.push((n.begin, n.length));
            end = next_end;
            self.wants.pop_front();
        }
        let (storage, index, begin, len) = (first.storage, first.index, first.begin, (end - start) as usize);
        let job = tokio::task::spawn_blocking(move || storage.read(index as usize, begin, len));
        Some(Reading { job, index, begin, wants })
    }

    fn landed(&mut self, index: u32, start: u32, wants: Vec<(u32, u32)>, res: Result<io::Result<Vec<u8>>, JoinError>) {
        let Ok(Ok(data)) = res else {
            // Can't be read: they will ask someone else.
            for (begin, length) in wants {
                self.refuse(index, begin, length);
            }
            return;
        };
        let data = Arc::new(data);
        for (begin, length) in wants {
            let (off, len) = ((begin - start) as usize, length as usize);
            if off + len <= data.len() {
                self.ready_bytes += len;
                self.ready.push_back(Block { index, begin, data: data.clone(), off, len });
            }
        }
    }

    async fn put_block(&mut self, b: Block) -> io::Result<()> {
        let data = &b.data[b.off..b.off + b.len];
        let limit = self.limits.up_limit();
        // To a fasT peer a block goes in a fasT frame: hashed, and
        // compressed when that helps.
        let wire = match self.caps.ext() {
            Some(ext) => {
                let how = self.caps.compress(fastproto::level_for(limit));
                let at = self.out.len();
                self.out.extend_from_slice(&[0, 0, 0, 0, 20, ext]);
                let saved = self.packer.frame_into(b.index, b.begin, data, how, &mut self.out);
                fastproto::SAVED_UP.fetch_add(saved as u64, Ordering::Relaxed);
                let n = self.out.len() - at - 6;
                self.out[at..at + 4].copy_from_slice(&(n as u32 + 2).to_be_bytes());
                n
            }
            None => {
                self.out.extend_from_slice(&(b.len as u32 + 9).to_be_bytes());
                self.out.push(7);
                self.out.extend_from_slice(&b.index.to_be_bytes());
                self.out.extend_from_slice(&b.begin.to_be_bytes());
                self.out.extend_from_slice(data);
                b.len
            }
        };
        self.limits.take_up(wire).await;
        self.sent.fetch_add(b.len as u64, Ordering::Relaxed);
        // Under a limit each block goes out as soon as it may.
        if limit > 0 || self.out.len() >= OUT_CAP {
            self.write_out(limit > 0).await?;
        }
        Ok(())
    }

    async fn write_out(&mut self, flush: bool) -> io::Result<()> {
        if !self.out.is_empty() {
            self.w.write_all(&self.out).await?;
            self.out.clear();
        }
        if flush {
            self.w.flush().await?;
        }
        Ok(())
    }
}
