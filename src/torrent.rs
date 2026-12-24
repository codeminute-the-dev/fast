//! One task per torrent. It owns all of the torrent's state: which pieces we
//! have, the connected peers, what we asked whom for, trackers, and the
//! metadata exchange for magnet links. Peer tasks, disk jobs and tracker
//! announces report back through channels, so nothing here needs locks.

use crate::bencode::{self, Value, dict};
use crate::dht::Dht;
use crate::fastproto;
use crate::metainfo::{self, Hash, Info, hex, sha1};
use crate::peer::{self, Limits, PeerEvent, PeerKey};
use crate::punch;
use crate::storage::Storage;
use crate::tracker::{self, Event};
use crate::upload::Out;
use crate::wire::{Bitfield, Handshake, Message};
use rand::Rng;
use rand::seq::SliceRandom;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};

pub const BLOCK: u32 = 16 * 1024;
const UT_METADATA: u8 = 1;
const UT_PEX: u8 = 2;
const RECEIVED: u8 = 255;
const MAX_CANDIDATES: usize = 1500;
const MAX_WEB_SEEDS_BUSY: usize = 8;
/// Bytes per web seed request: consecutive pieces fetched in one HTTP range.
const WEB_SEED_RUN: u64 = 4 << 20;
/// Dials one torrent may have under way, and how many it starts at a time.
const DIALS: usize = 30;
const DIALS_AT_ONCE: usize = 15;
/// The same for a download that has few peers yet. Most addresses a swarm
/// hands out are dead, and each holds a dial for seconds before it gives up,
/// so finding the live ones quickly takes many dials side by side.
const DIALS_HUNGRY: usize = 100;
const DIALS_HUNGRY_AT_ONCE: usize = 50;
/// With no peers and at most this many addresses, each is dialed again soon.
const LONELY: usize = 8;
const LONELY_RETRY: Duration = Duration::from_secs(18);
/// A download with fewer peers than this dials faster.
const HUNGRY_BELOW: usize = 30;
/// Endgame: with this few blocks left, each may be asked of this many peers.
const LAST_BLOCKS: usize = 256;
const LAST_COPIES: u8 = 4;
const METADATA_PIECE: usize = 16 * 1024;
/// Requests we take from one connection ("reqq" in our extension handshake).
const REQQ: usize = 500;
/// Requests one connection may have handed to its sender that the sender
/// hasn't taken yet: a peer that asks and never reads can't make that grow.
const MAX_QUEUED: usize = REQQ;
/// PEX flag: the peer supports uTP.
const PEX_UTP: u8 = 0x04;

/// Things every torrent shares with the session.
pub struct Shared {
    pub peer_id: Hash,
    pub listen_port: u16,
    pub limits: Arc<Limits>,
    pub http: reqwest::Client,
    pub dht: Option<Dht>,
    /// uTP on our UDP port (None if the port could not be had).
    pub utp: Option<crate::utp::Utp>,
    /// A window is there to show chats, and chat is on.
    pub chat: AtomicBool,
    /// The name we give in chats (empty: peers see our address).
    pub chat_name: std::sync::Mutex<String>,
    /// What we say about ourselves, sent with a chat request or a yes.
    pub chat_about: std::sync::Mutex<String>,
    pub chats: Arc<crate::chat::Chats>,
    pub state_dir: Option<PathBuf>,
    max_peers: AtomicUsize,
    upload_slots: AtomicUsize,
    /// Connection budget for the whole session, shared fairly by active torrents.
    max_conns: AtomicUsize,
    max_half_open: AtomicUsize,
    pub conns: AtomicUsize,
    pub half_open: AtomicUsize,
    /// Running downloads and seeds; they share the connection budget.
    pub active_downloads: AtomicUsize,
    pub active_seeds: AtomicUsize,
    /// Percent of the connection budget seeds get while something downloads.
    pub seed_share: AtomicUsize,
    /// Limits on work that would otherwise stampede with many torrents.
    pub announce_sem: Arc<Semaphore>,
    pub check_sem: Arc<Semaphore>,
    /// The torrent the UI is looking at; only it builds full details.
    pub detail_for: std::sync::Mutex<Option<Hash>>,
    /// New torrents wait for the queue before downloading.
    pub start_queued: bool,
    /// Keep at least this much disk free; downloads that would eat into it stop.
    pub min_free: AtomicU64,
    pub encryption: crate::mse::Encryption,
    /// Finished downloads move here (None = they stay put).
    pub completed_dir: std::sync::Mutex<Option<PathBuf>>,
    next_key: AtomicU64,
}

pub struct Opts {
    pub min_free: u64,
    pub encryption: crate::mse::Encryption,
    pub max_peers: usize,
    pub upload_slots: usize,
    pub max_conns: usize,
    pub start_queued: bool,
}

impl Shared {
    pub fn new(
        peer_id: Hash,
        listen_port: u16,
        limits: Arc<Limits>,
        dht: Option<Dht>,
        utp: Option<crate::utp::Utp>,
        state_dir: Option<PathBuf>,
        o: Opts,
    ) -> Self {
        let http = reqwest::Client::builder()
            .user_agent(concat!("fasT/", env!("CARGO_PKG_VERSION")))
            .redirect(crate::tracker::redirect_policy())
            .connect_timeout(Duration::from_secs(15))
            .pool_max_idle_per_host(4)
            .build()
            .expect("http client");
        Shared {
            peer_id,
            listen_port,
            limits,
            http,
            dht,
            utp,
            chat: AtomicBool::new(false),
            chat_name: std::sync::Mutex::new(String::new()),
            chat_about: std::sync::Mutex::new(String::new()),
            chats: Arc::default(),
            state_dir,
            max_peers: AtomicUsize::new(o.max_peers),
            upload_slots: AtomicUsize::new(o.upload_slots),
            max_conns: AtomicUsize::new(o.max_conns),
            max_half_open: AtomicUsize::new((o.max_conns / 4).clamp(20, 150)),
            conns: AtomicUsize::new(0),
            half_open: AtomicUsize::new(0),
            active_downloads: AtomicUsize::new(0),
            active_seeds: AtomicUsize::new(0),
            seed_share: AtomicUsize::new(30),
            announce_sem: Arc::new(Semaphore::new(24)),
            check_sem: Arc::new(Semaphore::new(1)),
            detail_for: std::sync::Mutex::new(None),
            start_queued: o.start_queued,
            min_free: AtomicU64::new(o.min_free),
            encryption: o.encryption,
            completed_dir: std::sync::Mutex::new(None),
            next_key: AtomicU64::new(1),
        }
    }

    /// Whether we tell fasT peers they may ask us to chat.
    pub fn chat_offered(&self) -> bool {
        self.chat.load(Ordering::Relaxed)
    }

    pub fn next_key(&self) -> PeerKey {
        self.next_key.fetch_add(1, Ordering::Relaxed)
    }

    pub fn max_conns(&self) -> usize {
        self.max_conns.load(Ordering::Relaxed)
    }
    pub fn max_peers(&self) -> usize {
        self.max_peers.load(Ordering::Relaxed)
    }
    pub fn upload_slots(&self) -> usize {
        self.upload_slots.load(Ordering::Relaxed)
    }
    fn max_half_open(&self) -> usize {
        self.max_half_open.load(Ordering::Relaxed)
    }

    /// Connection settings, applied to running torrents as they go.
    pub fn set_tuning(&self, max_conns: usize, max_peers: usize, upload_slots: usize) {
        self.max_conns.store(max_conns, Ordering::Relaxed);
        self.max_half_open.store((max_conns / 4).clamp(20, 150), Ordering::Relaxed);
        self.max_peers.store(max_peers, Ordering::Relaxed);
        self.upload_slots.store(upload_slots.max(1), Ordering::Relaxed);
    }

    /// How many connections one torrent may use right now. Downloads share
    /// most of the budget; seeds share the rest (all of it when nothing
    /// downloads), so a big seeding list can't starve a download.
    fn per_torrent_cap(&self, seeding: bool) -> usize {
        let dl = self.active_downloads.load(Ordering::Relaxed);
        let seeds = self.active_seeds.load(Ordering::Relaxed);
        let max = self.max_conns();
        let seed_pool = if dl == 0 {
            max
        } else if seeds == 0 {
            0
        } else {
            max * self.seed_share.load(Ordering::Relaxed).min(100) / 100
        };
        if seeding {
            (seed_pool / seeds.max(1)).min(self.max_peers() / 2).max(4)
        } else {
            ((max - seed_pool) / dl.max(1)).min(self.max_peers()).max(8)
        }
    }
}

/// One counted connection; dropping it gives the slot back.
struct ConnSlot {
    shared: Arc<Shared>,
    half_open: bool,
}

impl ConnSlot {
    fn new(shared: &Arc<Shared>) -> Self {
        shared.conns.fetch_add(1, Ordering::Relaxed);
        shared.half_open.fetch_add(1, Ordering::Relaxed);
        ConnSlot { shared: shared.clone(), half_open: true }
    }
    fn established(&mut self) {
        if self.half_open {
            self.shared.half_open.fetch_sub(1, Ordering::Relaxed);
            self.half_open = false;
        }
    }
}

impl Drop for ConnSlot {
    fn drop(&mut self) {
        self.shared.conns.fetch_sub(1, Ordering::Relaxed);
        if self.half_open {
            self.shared.half_open.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum State {
    #[default]
    Metadata,
    Checking,
    Downloading,
    Seeding,
    Queued,
    Paused,
    Error,
    /// Its files are being moved to another folder.
    Moving,
}

impl State {
    pub fn label(self) -> &'static str {
        match self {
            State::Metadata => "Metadata",
            State::Checking => "Checking",
            State::Downloading => "Downloading",
            State::Seeding => "Seeding",
            State::Queued => "Queued",
            State::Paused => "Paused",
            State::Error => "Error",
            State::Moving => "Moving",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Tracker,
    Dht,
    Pex,
    Manual,
}

#[derive(Clone, Debug, Default)]
pub struct TrackerSnap {
    pub url: String,
    pub status: String,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    pub peers: usize,
    pub next_in: Option<Duration>,
}

#[derive(Clone, Debug, Default)]
pub struct PeerSnap {
    /// Which connection (for chat commands).
    pub key: PeerKey,
    /// A fasT client that takes chat requests.
    pub can_chat: bool,
    pub chat: crate::chat::State,
    /// How chat shows them.
    pub who: String,
    /// Their profile, as they gave it with a chat request or a yes.
    pub name: String,
    pub about: String,
    pub connected_for: Duration,
    pub addr: String,
    pub client: String,
    pub flags: String,
    pub progress: f64,
    pub down_rate: u64,
    pub up_rate: u64,
    pub downloaded: u64,
    pub uploaded: u64,
}

#[derive(Clone, Debug, Default)]
pub struct FileSnap {
    pub path: String,
    pub size: u64,
    pub done: u64,
    pub wanted: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Snapshot {
    pub info_hash: Hash,
    pub name: String,
    pub state: State,
    pub error: Option<String>,
    pub has_metadata: bool,
    pub total: u64,
    pub wanted: u64,
    pub done: u64,
    pub down_rate: u64,
    pub up_rate: u64,
    pub downloaded: u64,
    pub uploaded: u64,
    pub peers: usize,
    pub seeds: usize,
    /// Peers that connected to us (a sign the port is reachable).
    pub incoming: usize,
    pub connecting: usize,
    pub known_peers: usize,
    pub num_pieces: usize,
    pub pieces_done: usize,
    pub piece_length: u32,
    pub check_progress: f64,
    pub metadata_progress: f64,
    pub save_dir: PathBuf,
    pub private: bool,
    pub magnet: String,
    pub added: u64,
    pub dht_peers: usize,
    pub pex_peers: usize,
    pub web_seeds: usize,
    /// Not paused, no error, not finished: it wants a download slot.
    pub wants_download: bool,
    /// Downloading but getting next to nothing for 2+ minutes.
    pub stalled: bool,
    pub check_queued: bool,
    pub queued: bool,
    pub forced: bool,
    pub sequential: bool,
    /// This torrent's own speed limits (bytes/s, 0 = none).
    pub down_limit: u64,
    pub up_limit: u64,
    /// Detail lists below are filled only for the torrent the UI shows.
    pub trackers: Vec<TrackerSnap>,
    pub peer_list: Vec<PeerSnap>,
    pub files: Vec<FileSnap>,
    pub piece_map: Vec<f32>,
}

impl Snapshot {
    pub fn progress(&self) -> f64 {
        if self.wanted == 0 { if self.has_metadata { 1.0 } else { 0.0 } } else { self.done as f64 / self.wanted as f64 }
    }
    pub fn eta(&self) -> Option<Duration> {
        if self.down_rate == 0 || self.done >= self.wanted {
            return None;
        }
        Some(Duration::from_secs((self.wanted - self.done) / self.down_rate))
    }
    pub fn ratio(&self) -> f64 {
        let base = if self.downloaded > 0 { self.downloaded } else { self.done };
        if base == 0 { 0.0 } else { self.uploaded as f64 / base as f64 }
    }
}

pub enum TorrentMsg {
    Incoming { stream: crate::mse::PeerConn, addr: SocketAddr, handshake: Handshake },
    AddPeers(Vec<SocketAddr>, Source),
    Pause,
    Resume,
    SetQueued(bool),
    /// Run regardless of the download queue.
    SetForced(bool),
    /// Download pieces in order (for watching while it downloads).
    SetSequential(bool),
    Recheck,
    SetFileWanted(usize, bool),
    /// Move the downloaded files to another folder and keep going from there.
    Move(PathBuf),
    /// Speed limits for this torrent alone (bytes/s, 0 = none).
    SetLimits(u64, u64),
    AddTrackers(Vec<String>),
    /// Chat with fasT peers: ask one, answer one's request, write to
    /// everyone we are chatting with, leave a chat.
    ChatAsk(PeerKey),
    ChatAnswer(PeerKey, bool),
    ChatSay(String),
    ChatLeave(PeerKey),
    /// Chat was switched off: end every chat and turn down every request.
    ChatOff,
    /// End the task. `remove` forgets the torrent's saved state; `delete_data` also deletes its files.
    Stop { remove: bool, delete_data: bool, done: oneshot::Sender<()> },
    // Replies from jobs this task started.
    Verified { index: u32, ok: bool, error: Option<String>, contributors: Vec<IpAddr> },
    TrackerDone { idx: usize, result: Result<tracker::Response, String>, event: Event },
    CheckDone { generation: u64, have: Bitfield },
    DhtDone,
    WebSeedDone { idx: usize, pieces: Vec<u32>, result: Result<Vec<u8>, String>, secs: f64 },
    MoveDone(Result<(), String>),
}

/// What a torrent needs to come back after a restart.
#[derive(Clone, Debug, Default)]
pub struct Resume {
    pub have: Option<Vec<u8>>,
    pub stamps: Vec<(u64, i64)>,
    pub uploaded: u64,
    pub downloaded: u64,
    pub paused: bool,
    pub added: u64,
    pub file_wanted: Vec<bool>,
    pub forced: bool,
    pub sequential: bool,
    pub down_limit: u64,
    pub up_limit: u64,
    /// Trackers, including ones added by hand.
    pub trackers: Vec<String>,
}

pub struct TorrentHandle {
    pub info_hash: Hash,
    pub inbox: mpsc::UnboundedSender<TorrentMsg>,
    pub snapshot: watch::Receiver<Arc<Snapshot>>,
}

#[derive(Default)]
struct Meter {
    buckets: [u64; 5],
    idx: usize,
    cur: u64,
    rate: u64,
    /// The last full second.
    last: u64,
}

impl Meter {
    fn add(&mut self, n: usize) {
        self.cur += n as u64;
    }
    fn tick(&mut self) {
        self.buckets[self.idx] = self.cur;
        self.last = self.cur;
        self.cur = 0;
        self.idx = (self.idx + 1) % self.buckets.len();
        self.rate = self.buckets.iter().sum::<u64>() / self.buckets.len() as u64;
    }
    /// The speed as far as it is known right now: the average, or the last
    /// second or the one under way when they are already past it. The average
    /// takes five seconds to catch up with a connection that just started.
    fn quick(&self) -> u64 {
        self.rate.max(self.last).max(self.cur)
    }
}

struct Peer {
    addr: SocketAddr,
    tx: mpsc::UnboundedSender<Out>,
    /// Block bytes its connection has sent and the meters not yet counted.
    sent: Arc<AtomicU64>,
    /// Requests handed to the connection's sender and not yet taken by it.
    queued: Arc<AtomicUsize>,
    /// Blocks its connection may hand us before we have handled them.
    credit: Arc<tokio::sync::Semaphore>,
    id: Hash,
    client: String,
    incoming: bool,
    encrypted: bool,
    utp: bool,
    am_choking: bool,
    am_interested: bool,
    peer_choking: bool,
    peer_interested: bool,
    has: Bitfield,
    has_raw: Option<Vec<u8>>,
    /// They said they have everything before we knew what that is.
    has_all_raw: bool,
    /// Both sides speak the Fast Extension (BEP 6).
    fast_ext: bool,
    /// Pieces they let us fetch while choked.
    allowed: Vec<u32>,
    /// The size of the metadata, as they told it.
    meta_size: Option<usize>,
    haves_pending: Vec<u32>,
    requests: HashSet<(u32, u32)>,
    last_block: Instant,
    snubbed: bool,
    down: Meter,
    up: Meter,
    downloaded: u64,
    uploaded: u64,
    ut_metadata: Option<u8>,
    ut_pex: Option<u8>,
    ut_holepunch: Option<u8>,
    /// Hole punching messages from them this minute.
    punches: u32,
    /// Their id for the fasT protocol extension: a fellow fasT client.
    fast: Option<u8>,
    /// They are a fasT client that takes chat requests.
    chat_ok: bool,
    chat: crate::chat::State,
    chat_name: String,
    chat_about: String,
    chat_rate: crate::chat::Rate,
    /// When the connection was made.
    since: Instant,
    reqq: usize,
    listen_port: Option<u16>,
    pex_sent: HashSet<SocketAddr>,
    /// An extra connection to a fasT peer we already talk to (see
    /// `open_lanes`). It moves data; chat, PEX and the peer list go
    /// through the first connection.
    lane: bool,
    /// Extra lanes they take, from their fasT offer (0: none, not fasT).
    lanes_ok: u8,
    /// No new lane to them before then.
    lane_retry: Option<Instant>,
    _slot: ConnSlot,
}

impl Peer {
    fn send(&self, m: Message) {
        let _ = self.tx.send(Out::Msg(m));
    }
    /// Count what the connection sent since last time.
    fn count_sent(&mut self) -> u64 {
        let n = self.sent.swap(0, Ordering::Relaxed);
        self.up.add(n as usize);
        self.uploaded += n;
        n
    }
    fn send_ext(&self, id: u8, v: &Value, trailer: &[u8]) {
        let mut payload = bencode::encode(v);
        payload.extend_from_slice(trailer);
        self.send(Message::Extended { id, payload });
    }
    fn queue_target(&self) -> usize {
        if self.snubbed {
            return 2;
        }
        (16 + (self.down.quick() / BLOCK as u64) as usize * 2).min(400).min(self.reqq)
    }
    /// PEX flags for this peer: encryption, seed, uTP, reachable.
    fn pex_flags(&self) -> u8 {
        let mut f = 0;
        if self.encrypted {
            f |= 0x01;
        }
        if self.has.all() {
            f |= 0x02;
        }
        if self.utp {
            f |= PEX_UTP;
        }
        if self.ut_holepunch.is_some() {
            f |= punch::PEX_FLAG;
        }
        if !self.incoming {
            f |= 0x10;
        }
        f
    }

    /// The address other peers could connect to.
    fn public_addr(&self) -> Option<SocketAddr> {
        if !self.incoming {
            Some(self.addr)
        } else {
            self.listen_port.filter(|p| *p != 0).map(|p| SocketAddr::new(self.addr.ip(), p))
        }
    }
}

struct Candidate {
    source: Source,
    failures: u32,
    next_try: Instant,
    busy: bool,
    /// A peer connected to it that can help us punch a hole (see `punch`).
    relay: Option<PeerKey>,
}

struct TrackerSt {
    url: String,
    status: String,
    next: Instant,
    seeders: Option<u32>,
    leechers: Option<u32>,
    peers: usize,
    busy: bool,
    failures: u32,
    started: bool,
}

struct Partial {
    size: u32,
    /// Per block: how many requests are out for it (0, 1, 2), or RECEIVED.
    blocks: Vec<u8>,
    data: Vec<u8>,
    received: usize,
    contributors: HashSet<IpAddr>,
    /// Blocks nobody has asked for yet, and where to start looking for one
    /// (every block before `next_free` is asked for or in).
    free: usize,
    next_free: usize,
}

impl Partial {
    /// A piece just started, every block at `state` (0: free, 1: asked for).
    fn new(size: u32, state: u8) -> Self {
        let n = size.div_ceil(BLOCK) as usize;
        Partial {
            size,
            blocks: vec![state; n],
            data: vec![0u8; size as usize],
            received: 0,
            contributors: HashSet::new(),
            free: if state == 0 { n } else { 0 },
            next_free: if state == 0 { 0 } else { n },
        }
    }

    /// Change a block's state, keeping the free count right.
    fn set(&mut self, j: usize, v: u8) {
        let old = self.blocks[j];
        if old == 0 && v != 0 {
            self.free -= 1;
        } else if old != 0 && v == 0 {
            self.free += 1;
            self.next_free = self.next_free.min(j);
        }
        self.blocks[j] = v;
    }

    /// The first block nobody has asked for.
    fn first_free(&mut self) -> Option<usize> {
        if self.free == 0 {
            return None;
        }
        while self.blocks[self.next_free] != 0 {
            self.next_free += 1;
        }
        Some(self.next_free)
    }
}

#[derive(Default)]
struct Picker {
    num: usize,
    piece_length: u32,
    total: u64,
    have: Bitfield,
    need: Bitfield,
    availability: Vec<u16>,
    partial: BTreeMap<u32, Partial>,
    verifying: HashSet<u32>,
    /// Pieces in `partial` or `verifying`: not to be started again.
    started: Bitfield,
    /// Partial pieces that still have blocks nobody asked for. It may hold
    /// stale entries; `pick` drops them as it meets them.
    open: BTreeSet<u32>,
    /// No piece that could be started is rarer than this (counting only
    /// pieces someone has); 0 = not known. Lets the rarest-first scan stop
    /// at the first piece this rare instead of reading every piece.
    rarest: u16,
    /// Lowest piece first instead of rarest first.
    sequential: bool,
}

impl Picker {
    fn piece_size(&self, i: u32) -> u32 {
        let start = i as u64 * self.piece_length as u64;
        (self.total - start).min(self.piece_length as u64) as u32
    }

    fn block(&self, i: u32, j: usize, size: u32) -> (u32, u32, u32) {
        let begin = j as u32 * BLOCK;
        (i, begin, BLOCK.min(size - begin))
    }

    /// A piece may now be rarer than `rarest` says: keep the bound true.
    fn rarity_changed(&mut self, i: usize) {
        let a = self.availability[i];
        if a > 0 && a < self.rarest {
            self.rarest = a;
        }
    }

    fn avail_add(&mut self, i: usize) {
        self.availability[i] = self.availability[i].saturating_add(1);
        self.rarity_changed(i);
    }

    fn avail_sub(&mut self, i: usize) {
        self.availability[i] = self.availability[i].saturating_sub(1);
        self.rarity_changed(i);
    }

    fn add_partial(&mut self, i: u32, part: Partial) {
        self.started.set(i as usize);
        if part.free > 0 {
            self.open.insert(i);
        }
        self.partial.insert(i, part);
    }

    /// Take a piece out of `partial`. It stays started: it goes on to be
    /// verified, or the caller gives it up with `unstart`.
    fn take_partial(&mut self, i: u32) -> Option<Partial> {
        self.open.remove(&i);
        self.partial.remove(&i)
    }

    /// The piece may be started again.
    fn unstart(&mut self, i: u32) {
        if !self.partial.contains_key(&i) && !self.verifying.contains(&i) {
            self.started.clear(i as usize);
            self.rarity_changed(i as usize);
        }
    }

    /// Forget every piece in progress (the ones being verified stay).
    fn clear_partials(&mut self) {
        let keys: Vec<u32> = self.partial.keys().copied().collect();
        self.partial.clear();
        self.open.clear();
        for i in keys {
            self.unstart(i);
        }
    }

    fn pick(&mut self, has: &Bitfield, mine: &HashSet<(u32, u32)>, endgame: bool) -> Option<(u32, u32, u32)> {
        // 1. Finish pieces already started.
        let mut found = None;
        let mut stale = vec![];
        for &i in &self.open {
            let Some(p) = self.partial.get_mut(&i).filter(|p| p.free > 0) else {
                stale.push(i);
                continue;
            };
            if !has.get(i as usize) || !self.need.get(i as usize) {
                continue;
            }
            let j = p.first_free().unwrap();
            p.set(j, 1);
            if p.free == 0 {
                stale.push(i);
            }
            found = Some((i, j, p.size));
            break;
        }
        for i in stale {
            self.open.remove(&i);
        }
        if let Some((i, j, size)) = found {
            return Some(self.block(i, j, size));
        }
        // 2. Start the rarest piece this peer has (random among equals).
        if let Some(i) = self.choose_new(Some(has)) {
            let i = i as u32;
            let size = self.piece_size(i);
            let mut part = Partial::new(size, 0);
            part.set(0, 1);
            self.add_partial(i, part);
            return Some(self.block(i, 0, size));
        }
        // 3. Endgame: ask for blocks others are already fetching.
        if endgame {
            // Two copies at most, more for the very last blocks: there one
            // slow peer holds up the whole download.
            let left: usize = self.partial.values().map(|p| p.blocks.len() - p.received).sum();
            let limits: &[u8] = if left <= LAST_BLOCKS { &[2, LAST_COPIES] } else { &[2] };
            let mut found = None;
            'outer: for &limit in limits {
                for (&i, p) in self.partial.iter_mut() {
                    if !has.get(i as usize) {
                        continue;
                    }
                    for j in 0..p.blocks.len() {
                        let b = p.blocks[j];
                        if b != RECEIVED && b < limit && !mine.contains(&(i, j as u32 * BLOCK)) {
                            p.set(j, b + 1);
                            found = Some((i, j, p.size));
                            break 'outer;
                        }
                    }
                }
            }
            if let Some((i, j, size)) = found {
                return Some(self.block(i, j, size));
            }
        }
        None
    }

    /// A web seed takes a whole unstarted piece at once.
    fn start_whole_piece(&mut self) -> Option<u32> {
        let i = self.choose_new(None)? as u32;
        let size = self.piece_size(i);
        self.add_partial(i, Partial::new(size, 1));
        Some(i)
    }

    /// Endgame for web seeds: a needed piece in progress that at most one
    /// source is fetching; count this web seed as a second one.
    fn steal_for_webseed(&mut self) -> Option<u32> {
        let (&i, p) = self
            .partial
            .iter_mut()
            .filter(|(i, p)| self.need.get(**i as usize) && p.blocks.iter().all(|&b| b == RECEIVED || b < 2))
            .min_by_key(|(_, p)| p.received)?;
        for j in 0..p.blocks.len() {
            if p.blocks[j] != RECEIVED {
                p.set(j, p.blocks[j] + 1);
            }
        }
        Some(i)
    }

    /// Start a specific piece for a web seed run, if it is needed and free.
    fn start_piece_at(&mut self, i: u32) -> bool {
        let iu = i as usize;
        if iu >= self.num || !self.need.get(iu) || self.started.get(iu) {
            return false;
        }
        let size = self.piece_size(i);
        self.add_partial(i, Partial::new(size, 1));
        true
    }

    /// The rarest needed piece nobody has started (among those `has` offers).
    /// It reads the bitfields a byte at a time from a random place and stops
    /// at the first piece as rare as any can be (see `rarest`), so it costs
    /// little even with tens of thousands of pieces.
    fn choose_new(&mut self, has: Option<&Bitfield>) -> Option<usize> {
        let need = self.need.as_bytes();
        let started = self.started.as_bytes();
        let n = need.len();
        if n == 0 {
            return None;
        }
        let has = has.map(|h| h.as_bytes());
        let offered = |bi: usize| has.map_or(0xff, |h| h.get(bi).copied().unwrap_or(0));
        if self.sequential {
            return (0..n).find_map(|bi| {
                let m = need[bi] & !started[bi] & offered(bi);
                (m != 0).then(|| bi * 8 + m.leading_zeros() as usize)
            });
        }
        let first = rand::thread_rng().gen_range(0..n);
        let mut best: Option<(u16, usize)> = None;
        // The rarest of all pieces that could be started, to make `rarest`
        // exact again after a full scan.
        let mut rarest_all = u16::MAX;
        for step in 0..n {
            let bi = if first + step < n { first + step } else { first + step - n };
            let mut free = need[bi] & !started[bi];
            if free == 0 {
                continue;
            }
            let mine = free & offered(bi);
            while free != 0 {
                let bit = free.leading_zeros() as usize;
                free &= !(0x80 >> bit);
                let i = bi * 8 + bit;
                let a = self.availability[i];
                if a > 0 && a < rarest_all {
                    rarest_all = a;
                }
                if mine & (0x80 >> bit) == 0 {
                    continue;
                }
                if a <= self.rarest {
                    return Some(i);
                }
                if best.is_none_or(|b| a < b.0) {
                    best = Some((a, i));
                }
            }
        }
        self.rarest = if rarest_all == u16::MAX { 0 } else { rarest_all };
        best.map(|b| b.1)
    }

    fn release(&mut self, i: u32, begin: u32) {
        if let Some(p) = self.partial.get_mut(&i) {
            let j = (begin / BLOCK) as usize;
            if let Some(&b) = p.blocks.get(j) {
                if b != RECEIVED && b > 0 {
                    p.set(j, b - 1);
                    if p.free > 0 {
                        self.open.insert(i);
                    }
                }
            }
        }
    }

    fn have_bytes(&self) -> u64 {
        if self.num == 0 {
            return 0;
        }
        let mut b = self.have.count() as u64 * self.piece_length as u64;
        if self.have.get(self.num - 1) {
            b -= (self.piece_length - self.piece_size(self.num as u32 - 1)) as u64;
        }
        b
    }

    /// Does `has` contain any piece we still need?
    fn wants_from(&self, has: &Bitfield) -> bool {
        self.need.as_bytes().iter().zip(has.as_bytes()).any(|(n, h)| n & h != 0)
    }

    /// Is every needed piece started (time for endgame)?
    fn all_started(&self) -> bool {
        self.need.as_bytes().iter().zip(self.started.as_bytes()).all(|(n, s)| n & !s == 0)
    }
}

struct MetaFetch {
    size: usize,
    pieces: Vec<Option<Vec<u8>>>,
    requested: Vec<Option<Instant>>,
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum Phase {
    Metadata,
    Checking,
    Ready,
}

pub struct Torrent {
    info_hash: Hash,
    name: String,
    shared: Arc<Shared>,
    save_dir: PathBuf,
    info: Option<Arc<Info>>,
    storage: Option<Arc<Storage>>,
    phase: Phase,
    paused: bool,
    error: Option<String>,
    picker: Picker,
    file_wanted: Vec<bool>,
    peers: HashMap<PeerKey, Peer>,
    connecting: HashMap<PeerKey, (SocketAddr, bool, ConnSlot)>,
    /// Addresses that can't ask to chat again until then (declined, or
    /// hung up without waiting for an answer).
    chat_cooldown: HashMap<IpAddr, Instant>,
    candidates: HashMap<SocketAddr, Candidate>,
    banned: HashSet<IpAddr>,
    hashfails: HashMap<IpAddr, u32>,
    trackers: Vec<TrackerSt>,
    metafetch: Option<MetaFetch>,
    downloaded: u64,
    uploaded: u64,
    down: Meter,
    up: Meter,
    inbox: mpsc::UnboundedSender<TorrentMsg>,
    peer_tx: mpsc::UnboundedSender<(PeerKey, PeerEvent)>,
    snap_tx: watch::Sender<Arc<Snapshot>>,
    /// Lane connections being dialed, and whose they are.
    lane_dials: HashMap<PeerKey, Hash>,
    ticks: u64,
    last_optimistic: Instant,
    optimistic: Option<PeerKey>,
    last_dht: Option<Instant>,
    dht_running: bool,
    check_progress: Arc<AtomicUsize>,
    check_generation: u64,
    added: u64,
    resume: Option<Resume>,
    dirty: bool,
    endgame: bool,
    /// Blocks came free (or endgame began): offer them to every peer on the
    /// next tick, as idle ones only ask when something happens to them.
    refill: bool,
    /// Peers we can fetch from right now, as of the last tick.
    senders: usize,
    magnet_name: Option<String>,
    queued: bool,
    forced: bool,
    sequential: bool,
    slow_since: Option<Instant>,
    check_waiting: Arc<AtomicBool>,
    prog_dirty: bool,
    cached_done: u64,
    cached_wanted: u64,
    web_seeds: Vec<WebSeed>,
    webseed_pieces: HashMap<u32, usize>,
    file_snaps: Vec<FileSnap>,
    limits: Arc<Limits>,
    /// Where the files are being moved to.
    moving: Option<PathBuf>,
    move_running: bool,
}

struct WebSeed {
    url: String,
    busy: bool,
    failures: u32,
    retry_at: Instant,
    down: Meter,
    downloaded: u64,
    status: String,
    /// Speed of the last request (bytes/s); untried mirrors go first.
    speed: Option<u64>,
}

pub enum Source0 {
    Metainfo(metainfo::Metainfo),
    Magnet(metainfo::Magnet),
}

pub fn spawn(source: Source0, save_dir: PathBuf, shared: Arc<Shared>, resume: Option<Resume>) -> TorrentHandle {
    let (inbox, inbox_rx) = mpsc::unbounded_channel();
    let (peer_tx, peer_rx) = mpsc::unbounded_channel();
    let (info_hash, name, info, tracker_urls, magnet_peers, web_seed_urls) = match source {
        Source0::Metainfo(m) => {
            let urls: Vec<String> = m.trackers.into_iter().flatten().collect();
            (m.info_hash, m.info.name.clone(), Some(Arc::new(m.info)), urls, vec![], m.web_seeds)
        }
        Source0::Magnet(m) => {
            let name = m.name.clone().unwrap_or_else(|| hex(&m.info_hash));
            (m.info_hash, name, None, m.trackers, m.peers, m.web_seeds)
        }
    };
    let mut seen = HashSet::new();
    let extra = resume.as_ref().map(|r| r.trackers.clone()).unwrap_or_default();
    let trackers = tracker_urls
        .into_iter()
        .chain(extra)
        .filter(|u| seen.insert(u.clone()))
        .map(|url| TrackerSt {
            url,
            status: "waiting".into(),
            next: Instant::now(),
            seeders: None,
            leechers: None,
            peers: 0,
            busy: false,
            failures: 0,
            started: false,
        })
        .collect();
    let snap = Arc::new(Snapshot { info_hash, name: name.clone(), save_dir: save_dir.clone(), ..Default::default() });
    let (snap_tx, snap_rx) = watch::channel(snap);
    let now = Instant::now();
    let added = resume
        .as_ref()
        .map(|r| r.added)
        .filter(|a| *a > 0)
        .unwrap_or_else(|| SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs());
    let mut t = Torrent {
        info_hash,
        name: name.clone(),
        shared,
        save_dir,
        info: None,
        storage: None,
        phase: Phase::Metadata,
        paused: resume.as_ref().is_some_and(|r| r.paused),
        error: None,
        picker: Picker::default(),
        file_wanted: resume.as_ref().map(|r| r.file_wanted.clone()).unwrap_or_default(),
        peers: HashMap::new(),
        connecting: HashMap::new(),
        lane_dials: HashMap::new(),
        chat_cooldown: HashMap::new(),
        candidates: HashMap::new(),
        banned: HashSet::new(),
        hashfails: HashMap::new(),
        trackers,
        metafetch: None,
        downloaded: resume.as_ref().map_or(0, |r| r.downloaded),
        uploaded: resume.as_ref().map_or(0, |r| r.uploaded),
        down: Meter::default(),
        up: Meter::default(),
        inbox: inbox.clone(),
        peer_tx,
        snap_tx,
        ticks: 0,
        last_optimistic: now,
        optimistic: None,
        last_dht: None,
        dht_running: false,
        check_progress: Arc::new(AtomicUsize::new(0)),
        check_generation: 0,
        added,
        forced: resume.as_ref().is_some_and(|r| r.forced),
        sequential: resume.as_ref().is_some_and(|r| r.sequential),
        resume,
        dirty: true,
        endgame: false,
        refill: false,
        senders: 0,
        magnet_name: None,
        queued: false,
        slow_since: None,
        check_waiting: Arc::new(AtomicBool::new(false)),
        prog_dirty: true,
        cached_done: 0,
        cached_wanted: 0,
        web_seeds: web_seed_urls
            .into_iter()
            .filter(|u| u.starts_with("http://") || u.starts_with("https://"))
            // A torrent from the internet doesn't get to make us fetch pages
            // from devices on the local network.
            .filter(|u| !crate::tracker::is_local_host(&crate::tracker::url_host(u)))
            .map(|url| WebSeed {
                url,
                busy: false,
                failures: 0,
                retry_at: now,
                down: Meter::default(),
                downloaded: 0,
                status: "idle".into(),
                speed: None,
            })
            .collect(),
        webseed_pieces: HashMap::new(),
        file_snaps: vec![],
        limits: Limits::new(0, 0, None),
        moving: None,
        move_running: false,
    };
    t.limits = Limits::new(
        t.resume.as_ref().map_or(0, |r| r.down_limit),
        t.resume.as_ref().map_or(0, |r| r.up_limit),
        Some(t.shared.limits.clone()),
    );
    t.queued = t.shared.start_queued && !t.paused;
    let peers: Vec<SocketAddr> = magnet_peers.iter().filter_map(|p| p.parse().ok()).collect();
    t.add_candidates(peers, Source::Manual);
    tokio::spawn(async move {
        match info {
            Some(info) => t.set_info(info, false),
            None => {
                t.magnet_name = Some(name);
                t.publish();
            }
        }
        t.save_resume();
        t.run(inbox_rx, peer_rx).await
    });
    TorrentHandle { info_hash, inbox, snapshot: snap_rx }
}

impl Torrent {
    async fn run(
        mut self,
        mut inbox: mpsc::UnboundedReceiver<TorrentMsg>,
        mut peer_rx: mpsc::UnboundedReceiver<(PeerKey, PeerEvent)>,
    ) {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                Some(m) = inbox.recv() => {
                    if let TorrentMsg::Stop { remove, delete_data, done } = m {
                        self.stop(remove, delete_data).await;
                        let _ = done.send(());
                        return;
                    }
                    self.on_msg(m);
                }
                Some((k, ev)) = peer_rx.recv() => self.on_peer_event(k, ev),
                _ = tick.tick() => self.on_tick(),
            }
        }
    }

    fn active(&self) -> bool {
        !self.paused && !self.queued && self.error.is_none() && self.moving.is_none()
    }

    /// Stop talking to the swarm (pause, queue, error).
    fn go_inactive(&mut self) {
        self.disconnect_all();
        self.announce_stopped();
        self.slow_since = None;
    }

    /// Start talking to the swarm again.
    fn go_active(&mut self) {
        let now = Instant::now();
        for t in &mut self.trackers {
            t.next = now;
            t.started = false;
            t.failures = 0;
        }
        for c in self.candidates.values_mut() {
            c.next_try = now;
        }
        for w in &mut self.web_seeds {
            w.retry_at = now;
        }
        self.last_dht = None;
        self.slow_since = None;
    }

    fn complete(&self) -> bool {
        self.info.is_some() && self.phase == Phase::Ready && self.picker.need.count() == 0
    }

    fn state(&self) -> State {
        if self.error.is_some() {
            State::Error
        } else if self.moving.is_some() {
            State::Moving
        } else if self.paused {
            State::Paused
        } else if self.queued && self.phase != Phase::Checking {
            State::Queued
        } else {
            match self.phase {
                Phase::Metadata => State::Metadata,
                Phase::Checking => State::Checking,
                Phase::Ready if self.complete() => State::Seeding,
                Phase::Ready => State::Downloading,
            }
        }
    }

    // ---------------------------------------------------------------- setup

    /// We now know the torrent's contents (from the .torrent file or from peers).
    fn set_info(&mut self, info: Arc<Info>, from_peers: bool) {
        self.name = info.name.clone();
        let n = info.num_pieces();
        self.picker = Picker {
            num: n,
            piece_length: info.piece_length,
            total: info.total_length,
            have: Bitfield::new(n),
            need: Bitfield::new(n),
            started: Bitfield::new(n),
            availability: vec![0; n],
            sequential: self.sequential,
            ..Default::default()
        };
        if self.file_wanted.len() != info.files.len() {
            self.file_wanted = vec![true; info.files.len()];
        }
        let storage = Arc::new(Storage::new(self.save_dir.clone(), info.clone()));
        self.storage = Some(storage.clone());
        self.info = Some(info.clone());
        self.metafetch = None;
        self.prog_dirty = true;

        if from_peers {
            self.save_torrent_file();
        }
        // Peers that told us what they have before we knew the piece count.
        for p in self.peers.values_mut() {
            let mut has = Bitfield::from_bytes(p.has_raw.as_deref().unwrap_or(&[]), n);
            if std::mem::take(&mut p.has_all_raw) {
                (0..n).for_each(|i| has.set(i));
            }
            for &i in &p.haves_pending {
                has.set(i as usize);
            }
            p.has = has;
            p.has_raw = None;
            p.haves_pending.clear();
            if !p.lane {
                for i in p.has.iter_set() {
                    self.picker.avail_add(i);
                }
            }
        }

        // Saved state from last time, if the files have not changed since.
        let resume = self.resume.take();
        let stamps = storage.file_stamps();
        if let Some(r) = resume.as_ref().filter(|r| r.have.is_some() && r.stamps == stamps) {
            self.picker.have = Bitfield::from_bytes(r.have.as_deref().unwrap(), n);
            self.finish_check();
        } else if storage.any_file_exists() {
            self.start_check();
        } else {
            self.finish_check();
        }
        self.publish();
    }

    fn save_torrent_file(&self) {
        let (Some(dir), Some(info)) = (&self.shared.state_dir, &self.info) else { return };
        // Keys in sorted order: announce, announce-list, info.
        let mut out = b"d".to_vec();
        let urls: Vec<&String> = self.trackers.iter().map(|t| &t.url).collect();
        if let Some(first) = urls.first() {
            bencode::encode_into(&Value::from("announce"), &mut out);
            bencode::encode_into(&Value::from(first.as_str()), &mut out);
            bencode::encode_into(&Value::from("announce-list"), &mut out);
            let tiers: Vec<Value> = urls.iter().map(|u| Value::List(vec![Value::from(u.as_str())])).collect();
            bencode::encode_into(&Value::List(tiers), &mut out);
        }
        bencode::encode_into(&Value::from("info"), &mut out);
        out.extend_from_slice(&info.raw);
        out.push(b'e');
        let _ = write_atomic(&dir.join(format!("{}.torrent", hex(&self.info_hash))), &out);
    }

    fn start_check(&mut self) {
        let Some(storage) = self.storage.clone() else { return };
        self.phase = Phase::Checking;
        self.check_generation += 1;
        let generation = self.check_generation;
        let progress = self.check_progress.clone();
        progress.store(0, Ordering::Relaxed);
        let tx = self.inbox.clone();
        let n = self.picker.num;
        // Drop pieces in flight; they will be fetched again if needed.
        self.picker.clear_partials();
        for p in self.peers.values_mut() {
            p.requests.clear();
        }
        // One check at a time across the session, so many torrents don't thrash the disk.
        let sem = self.shared.check_sem.clone();
        let waiting = self.check_waiting.clone();
        waiting.store(true, Ordering::Relaxed);
        tokio::spawn(async move {
            let Ok(permit) = sem.acquire_owned().await else { return };
            waiting.store(false, Ordering::Relaxed);
            let _ = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                // A few threads side by side, taking pieces in order: one
                // core hashes slower than an SSD reads.
                let threads = std::thread::available_parallelism().map_or(1, |c| c.get() / 2).clamp(1, 4);
                let next = AtomicUsize::new(0);
                let have = std::sync::Mutex::new(Bitfield::new(n));
                std::thread::scope(|s| {
                    for _ in 0..threads {
                        s.spawn(|| {
                            loop {
                                let i = next.fetch_add(1, Ordering::Relaxed);
                                if i >= n || tx.is_closed() {
                                    return;
                                }
                                if storage.check_piece(i) {
                                    have.lock().unwrap().set(i);
                                }
                                progress.fetch_add(1, Ordering::Relaxed);
                            }
                        });
                    }
                });
                if tx.is_closed() {
                    return;
                }
                let have = have.into_inner().unwrap();
                storage.close_all();
                let _ = tx.send(TorrentMsg::CheckDone { generation, have });
            })
            .await;
        });
    }

    fn finish_check(&mut self) {
        self.phase = Phase::Ready;
        self.prog_dirty = true;
        self.recompute_need();
        self.check_space();
        if let Some(s) = &self.storage {
            if self.picker.need.count() > 0 {
                s.create_empty_files();
            }
        }
        let have = self.picker.have.clone();
        for p in self.peers.values() {
            if have.count() > 0 {
                p.send(Message::Bitfield(have.as_bytes().to_vec()));
            }
        }
        let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
        for k in keys {
            self.update_interest(k);
        }
        self.dirty = true;
        self.connect_more();
    }

    /// Stop with a clear message if the rest of the download won't fit.
    /// Returns false when it stopped.
    fn check_space(&mut self) -> bool {
        if self.info.is_none() || self.phase != Phase::Ready || self.complete() || self.error.is_some() {
            return true;
        }
        if self.prog_dirty {
            self.update_progress(false);
        }
        let left = self.cached_wanted.saturating_sub(self.cached_done);
        let Some(free) = crate::storage::free_space(&self.save_dir) else { return true };
        // Partly written files already hold some of their space; count what is
        // actually allocated so a resumed download isn't refused.
        let allocated: u64 = self.storage.as_ref().map_or(0, |s| s.allocated_bytes());
        let still_needed = left.saturating_sub(allocated.saturating_sub(self.cached_done));
        let min_free = self.shared.min_free.load(Ordering::Relaxed);
        if still_needed + min_free > free {
            let was = self.active();
            self.error = Some(format!(
                "Not enough disk space: {} more needed, {} free (keeping {} spare). Free some space or pick fewer files, then resume.",
                crate::tui::size(still_needed),
                crate::tui::size(free),
                crate::tui::size(min_free)
            ));
            if was {
                self.go_inactive();
            }
            self.save_resume();
            return false;
        }
        true
    }

    /// Move the files to `to`. Waits for a check or piece writes in flight
    /// to finish first; the swarm is left alone meanwhile.
    fn start_move(&mut self, to: PathBuf) {
        if to == self.save_dir || self.moving.is_some() {
            return;
        }
        if self.info.is_none() {
            // Nothing on disk yet.
            self.save_dir = to;
            self.save_resume();
            return;
        }
        let was = self.active();
        self.moving = Some(to);
        if was {
            self.go_inactive();
        }
        self.try_move();
    }

    fn try_move(&mut self) {
        let Some(to) = self.moving.clone() else { return };
        if self.move_running || self.phase == Phase::Checking || !self.picker.verifying.is_empty() {
            return;
        }
        let Some(storage) = self.storage.clone() else { return };
        self.move_running = true;
        let tx = self.inbox.clone();
        tokio::task::spawn_blocking(move || {
            let r = storage.move_to(&to).map_err(|e| e.to_string());
            let _ = tx.send(TorrentMsg::MoveDone(r));
        });
    }

    fn finish_move(&mut self, result: Result<(), String>) {
        self.move_running = false;
        let Some(to) = self.moving.take() else { return };
        match result {
            Ok(()) => {
                self.save_dir = to.clone();
                if let Some(info) = &self.info {
                    self.storage = Some(Arc::new(Storage::new(to, info.clone())));
                }
            }
            Err(e) => self.error = Some(format!("Could not move the files to {}: {e}", to.display())),
        }
        self.save_resume();
        if self.active() {
            self.go_active();
        }
    }

    fn recompute_need(&mut self) {
        let Some(info) = self.info.clone() else { return };
        let pl = info.piece_length as u64;
        let mut wanted = vec![false; self.picker.num];
        for (fi, f) in info.files.iter().enumerate() {
            if f.pad || f.length == 0 || !self.file_wanted.get(fi).copied().unwrap_or(true) {
                continue;
            }
            let first = (f.offset / pl) as usize;
            let last = ((f.offset + f.length - 1) / pl) as usize;
            for w in &mut wanted[first..=last.min(self.picker.num - 1)] {
                *w = true;
            }
        }
        let mut need = Bitfield::new(self.picker.num);
        for (i, w) in wanted.iter().enumerate() {
            if *w && !self.picker.have.get(i) {
                need.set(i);
            }
        }
        self.picker.need = need;
        // Pieces wanted again may be rarer than any before.
        self.picker.rarest = 0;
    }

    // ---------------------------------------------------------- messages

    fn on_msg(&mut self, m: TorrentMsg) {
        match m {
            TorrentMsg::Incoming { stream, addr, handshake } => {
                if !self.active()
                    || self.phase == Phase::Checking
                    || self.banned.contains(&addr.ip())
                    || self.peers.len() + self.connecting.len() >= self.shared.per_torrent_cap(self.complete()) + 10
                    || self.shared.conns.load(Ordering::Relaxed) >= self.shared.max_conns() + 20
                {
                    return;
                }
                let key = self.shared.next_key();
                self.connecting.insert(key, (addr, true, ConnSlot::new(&self.shared)));
                let ours = Handshake::ours(self.info_hash, self.shared.peer_id);
                let tx = self.peer_tx.clone();
                let limits = self.limits.clone();
                tokio::spawn(peer::accept(key, stream, handshake, ours, tx, limits));
            }
            TorrentMsg::AddPeers(addrs, source) => {
                self.add_candidates(addrs, source);
                self.connect_more();
            }
            TorrentMsg::Pause => {
                if !self.paused {
                    let was = self.active();
                    self.paused = true;
                    if was {
                        self.go_inactive();
                    }
                    self.dirty = true;
                    self.save_resume();
                }
            }
            TorrentMsg::Resume => {
                if self.paused || self.error.is_some() {
                    let was = self.active();
                    self.paused = false;
                    self.error = None;
                    if !self.check_space() {
                        return;
                    }
                    if !was && self.active() {
                        self.go_active();
                    }
                    self.dirty = true;
                    self.save_resume();
                }
            }
            TorrentMsg::SetForced(v) => {
                self.forced = v;
                self.save_resume();
            }
            TorrentMsg::SetSequential(v) => {
                self.sequential = v;
                self.picker.sequential = v;
                self.save_resume();
            }
            TorrentMsg::SetQueued(q) => {
                if q != self.queued {
                    let was = self.active();
                    self.queued = q;
                    if was && !self.active() {
                        self.go_inactive();
                    } else if !was && self.active() {
                        self.go_active();
                        // Don't wait for the next tick to get going.
                        self.connect_more();
                        self.announce_due();
                    }
                }
            }
            TorrentMsg::Recheck => {
                if self.info.is_some() && self.phase != Phase::Checking {
                    self.disconnect_all();
                    self.picker.have = Bitfield::new(self.picker.num);
                    self.start_check();
                }
            }
            TorrentMsg::SetFileWanted(i, w) => {
                if i < self.file_wanted.len() && self.file_wanted[i] != w {
                    let was_complete = self.complete();
                    self.file_wanted[i] = w;
                    self.recompute_need();
                    self.prog_dirty = true;
                    if w && !self.check_space() {
                        return;
                    }
                    let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
                    for k in keys {
                        self.update_interest(k);
                        self.fill_requests(k);
                    }
                    if !was_complete && self.complete() {
                        self.on_complete();
                    }
                    self.dirty = true;
                    self.prog_dirty = true;
                }
            }
            TorrentMsg::Move(to) => self.start_move(to),
            TorrentMsg::MoveDone(result) => self.finish_move(result),
            TorrentMsg::SetLimits(down, up) => {
                self.limits.down.set_rate(down);
                self.limits.up.set_rate(up);
                self.save_resume();
            }
            TorrentMsg::AddTrackers(urls) => {
                let mut added = false;
                for url in urls {
                    if self.trackers.iter().any(|t| t.url == url) {
                        continue;
                    }
                    self.trackers.push(TrackerSt {
                        url,
                        status: "waiting".into(),
                        next: Instant::now(),
                        seeders: None,
                        leechers: None,
                        peers: 0,
                        busy: false,
                        failures: 0,
                        started: false,
                    });
                    added = true;
                }
                if added {
                    self.save_resume();
                    if self.active() {
                        self.announce_due();
                    }
                }
            }
            TorrentMsg::ChatAsk(k) => {
                self.chat_ask(k);
                self.chat_changed();
            }
            TorrentMsg::ChatAnswer(k, yes) => {
                self.chat_answer(k, yes);
                self.chat_changed();
            }
            TorrentMsg::ChatSay(text) => self.chat_say(&text),
            TorrentMsg::ChatLeave(k) => {
                self.chat_leave(k);
                self.chat_changed();
            }
            TorrentMsg::ChatOff => {
                use crate::chat::State;
                let keys: Vec<(PeerKey, State)> = self.peers.iter().map(|(k, p)| (*k, p.chat)).collect();
                for (k, st) in keys {
                    match st {
                        State::Invited => {
                            self.shared.chats.drop_invite(self.info_hash, k);
                            if let Some(p) = self.peers.get_mut(&k) {
                                p.chat = State::None;
                            }
                            self.send_chat(k, dict().put("t", "no").build());
                        }
                        State::Open | State::Asked => self.chat_leave(k),
                        State::None => {}
                    }
                }
                self.chat_changed();
            }
            TorrentMsg::Stop { .. } => unreachable!(),
            TorrentMsg::Verified { index, ok, error, contributors } => self.on_verified(index, ok, error, contributors),
            TorrentMsg::TrackerDone { idx, result, event } => self.on_tracker(idx, result, event),
            TorrentMsg::CheckDone { generation, have } => {
                if generation == self.check_generation && self.phase == Phase::Checking {
                    self.picker.have = have;
                    self.finish_check();
                    if self.complete() {
                        self.save_resume();
                    }
                }
            }
            TorrentMsg::DhtDone => self.dht_running = false,
            TorrentMsg::WebSeedDone { idx, pieces, result, secs } => self.on_webseed(idx, pieces, result, secs),
        }
    }

    // ---------------------------------------------------------- peers

    fn add_candidates(&mut self, addrs: Vec<SocketAddr>, source: Source) {
        let now = Instant::now();
        for a in addrs {
            if a.port() == 0 || a.ip().is_unspecified() || a.ip().is_multicast() || self.banned.contains(&a.ip()) {
                continue;
            }
            if self.candidates.len() >= MAX_CANDIDATES {
                break;
            }
            self.candidates.entry(a).or_insert(Candidate { source, failures: 0, next_try: now, busy: false, relay: None });
        }
    }

    fn connect_more(&mut self) {
        if !self.active() || self.phase == Phase::Checking {
            return;
        }
        let max = self.shared.per_torrent_cap(self.complete());
        // A dial is not a peer yet, and few become one while we look for the
        // first: counted in full they would use up the room for real ones.
        let dialing = if !self.complete() && self.peers.len() < HUNGRY_BELOW { self.connecting.len() / 4 } else { self.connecting.len() };
        let active = self.peers.len() + dialing;
        let hungry = !self.complete() && self.peers.len() < HUNGRY_BELOW;
        let (dials, at_once) = if hungry { (DIALS_HUNGRY, DIALS_HUNGRY_AT_ONCE) } else { (DIALS, DIALS_AT_ONCE) };
        if active >= max || self.connecting.len() >= dials {
            return;
        }
        let global = self.shared.max_conns().saturating_sub(self.shared.conns.load(Ordering::Relaxed));
        let half = self.shared.max_half_open().saturating_sub(self.shared.half_open.load(Ordering::Relaxed));
        let room = (max - active).min(at_once).min(dials - self.connecting.len()).min(global).min(half);
        if room == 0 {
            return;
        }
        let now = Instant::now();
        let mut ready: Vec<(u32, SocketAddr)> = self
            .candidates
            .iter()
            .filter(|(_, c)| !c.busy && c.next_try <= now)
            .map(|(a, c)| (c.failures, *a))
            .collect();
        ready.shuffle(&mut rand::thread_rng());
        ready.sort_by_key(|r| r.0);
        let ours = Handshake::ours(self.info_hash, self.shared.peer_id);
        let utp = self.shared.utp.as_ref().filter(|u| u.enabled());
        for (_, addr) in ready.into_iter().take(room) {
            let key = self.shared.next_key();
            if let Some(c) = self.candidates.get_mut(&addr) {
                c.busy = true;
            }
            self.connecting.insert(key, (addr, false, ConnSlot::new(&self.shared)));
            // TCP first; uTP when that fails.
            let utp = utp.cloned();
            tokio::spawn(peer::connect(key, addr, ours.clone(), self.peer_tx.clone(), self.limits.clone(), self.shared.encryption, utp, false));
        }
    }

    fn disconnect_all(&mut self) {
        let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
        for k in keys {
            self.drop_peer(k);
        }
    }

    /// Forget a peer. Dropping its sender ends the connection task.
    fn drop_peer(&mut self, k: PeerKey) {
        self.drop_peer_retry(k, Duration::from_secs(120));
    }

    fn drop_peer_retry(&mut self, k: PeerKey, retry: Duration) {
        let Some(mut p) = self.peers.remove(&k) else { return };
        let sent = p.count_sent();
        self.up.add(sent as usize);
        self.uploaded += sent;
        if p.chat != crate::chat::State::None {
            let chats = &self.shared.chats;
            chats.drop_invite(self.info_hash, k);
            if p.chat == crate::chat::State::Invited {
                // Asked and hung up: no asking again on a fresh connection right away.
                self.chat_cooldown.entry(p.addr.ip()).or_insert(Instant::now() + Duration::from_secs(60));
            }
            if matches!(p.chat, crate::chat::State::Open | crate::chat::State::Asked) {
                chats.note(self.info_hash, &format!("{} disconnected.", crate::chat::who(&p.chat_name, &p.addr)));
            }
        }
        self.refill |= !p.requests.is_empty();
        for &(i, b) in &p.requests {
            self.picker.release(i, b);
        }
        if self.info.is_some() && !p.lane {
            let num = self.picker.num;
            for i in p.has.iter_set().filter(|&i| i < num) {
                self.picker.avail_sub(i);
            }
        }
        if self.optimistic == Some(k) {
            self.optimistic = None;
        }
        // Still talking to them over another lane?
        let sibling = self.peers.iter().filter(|(_, q)| q.id == p.id).map(|(k, q)| (*k, q.lane)).min_by_key(|s| s.1);
        match sibling {
            Some((other, true)) if !p.lane => {
                // The first connection went; a lane takes its place.
                let q = self.peers.get_mut(&other).unwrap();
                q.lane = false;
                q.lane_retry = p.lane_retry;
                if self.info.is_some() {
                    let num = self.picker.num;
                    for i in q.has.iter_set().filter(|&i| i < num) {
                        self.picker.avail_add(i);
                    }
                }
            }
            Some(_) => {
                if p.lane && p.since.elapsed() < Duration::from_secs(10) {
                    // They hung up on a new lane: don't keep trying.
                    if let Some(main) = self.peers.values_mut().find(|q| q.id == p.id && !q.lane) {
                        main.lane_retry = Some(Instant::now() + Duration::from_secs(300));
                    }
                }
            }
            None => {
                for a in [Some(p.addr), p.public_addr()].into_iter().flatten() {
                    if let Some(c) = self.candidates.get_mut(&a) {
                        c.busy = false;
                        c.next_try = Instant::now() + retry;
                    }
                }
            }
        }
    }

    /// The connection that speaks for this peer (lanes only move data).
    fn main_of(&self, k: PeerKey) -> PeerKey {
        let Some(p) = self.peers.get(&k) else { return k };
        if !p.lane {
            return k;
        }
        self.peers.iter().find(|(_, q)| q.id == p.id && !q.lane).map(|(k, _)| *k).unwrap_or(k)
    }

    /// Open extra connections ("lanes") to fasT peers that carry most of a
    /// transfer. One TCP connection is held back by the smallest packet
    /// loss on the way (each loss halves its pace); a few in parallel keep
    /// a fast line full. Only when few peers are involved: with many, the
    /// swarm already gives us parallel connections.
    ///
    /// The downloader opens lanes, and so does an uploader that opened the
    /// first connection: it knows the other side takes incoming ones, which
    /// covers a downloader whose own port can't be reached.
    fn open_lanes(&mut self) {
        if self.phase != Phase::Ready {
            return;
        }
        let complete = self.complete();
        let sending_to_us = self.peers.values().filter(|p| !p.lane && p.am_interested && !p.peer_choking).count();
        let we_send_to = self.peers.values().filter(|p| !p.lane && p.peer_interested && !p.am_choking).count();
        let now = Instant::now();
        let mains: Vec<PeerKey> = self.peers.iter().filter(|(_, p)| !p.lane && p.lanes_ok > 0).map(|(k, _)| *k).collect();
        for k in mains {
            let p = &self.peers[&k];
            if p.lane_retry.is_some_and(|t| t > now) {
                continue;
            }
            let Some(addr) = p.public_addr() else { continue };
            let id = p.id;
            let (down, up) =
                self.peers.values().filter(|q| q.id == id).fold((0, 0), |(d, u), q| (d + q.down.rate, u + q.up.rate));
            let pulling = !complete && p.am_interested && !p.peer_choking && sending_to_us <= 4 && down >= 256 << 10;
            let pushing = !p.incoming && p.peer_interested && !p.am_choking && we_send_to <= 4 && up >= 256 << 10;
            if !pulling && !pushing {
                continue;
            }
            let open = self.peers.values().filter(|q| q.id == id).count() + self.lane_dials.values().filter(|d| **d == id).count();
            if open > p.lanes_ok.min(fastproto::LANES) as usize {
                continue;
            }
            // One at a time, a few seconds apart.
            self.peers.get_mut(&k).unwrap().lane_retry = Some(now + Duration::from_secs(3));
            let key = self.shared.next_key();
            self.connecting.insert(key, (addr, false, ConnSlot::new(&self.shared)));
            self.lane_dials.insert(key, id);
            let ours = Handshake::ours(self.info_hash, self.shared.peer_id);
            tokio::spawn(peer::connect(key, addr, ours, self.peer_tx.clone(), self.limits.clone(), self.shared.encryption, None, false));
        }
    }

    fn on_peer_event(&mut self, k: PeerKey, ev: PeerEvent) {
        match ev {
            PeerEvent::Connected { handshake, tx, sent, queued, credit, encrypted, utp } => {
                let Some((addr, incoming, mut slot)) = self.connecting.remove(&k) else { return };
                self.lane_dials.remove(&k);
                slot.established();
                if !self.active() || handshake.peer_id == self.shared.peer_id {
                    if handshake.peer_id == self.shared.peer_id {
                        // Ourselves, through the router.
                        self.candidates.remove(&addr);
                    }
                    return; // dropping tx closes it
                }
                let mut lane = false;
                if let Some((&old_k, old)) = self.peers.iter().find(|(_, p)| p.id == handshake.peer_id && !p.lane) {
                    let open = self.peers.values().filter(|p| p.id == handshake.peer_id).count();
                    if old.lanes_ok > 0 {
                        // A fasT peer adding a lane to the one we have, unless
                        // that makes too many (both sides can open lanes).
                        if open > fastproto::LANES as usize {
                            return;
                        }
                        lane = true;
                    } else {
                        // We both dialed each other. Both sides must keep the
                        // same connection: the one opened by the smaller peer id.
                        let keep_outgoing = self.shared.peer_id < handshake.peer_id;
                        let new_preferred = !incoming == keep_outgoing;
                        let old_preferred = !old.incoming == keep_outgoing;
                        if new_preferred && !old_preferred {
                            self.drop_peer_retry(old_k, Duration::from_secs(600));
                        } else {
                            return;
                        }
                    }
                }
                let n = self.picker.num;
                let p = Peer {
                    addr,
                    tx,
                    sent,
                    queued,
                    credit,
                    id: handshake.peer_id,
                    client: peer::client_name(&handshake.peer_id),
                    incoming,
                    encrypted,
                    utp,
                    am_choking: true,
                    am_interested: false,
                    peer_choking: true,
                    peer_interested: false,
                    has: Bitfield::new(n),
                    has_raw: None,
                    has_all_raw: false,
                    fast_ext: handshake.supports_fast(),
                    allowed: vec![],
                    meta_size: None,
                    haves_pending: vec![],
                    requests: HashSet::new(),
                    last_block: Instant::now(),
                    snubbed: false,
                    down: Meter::default(),
                    up: Meter::default(),
                    downloaded: 0,
                    uploaded: 0,
                    ut_metadata: None,
                    ut_pex: None,
                    ut_holepunch: None,
                    punches: 0,
                    fast: None,
                    chat_ok: false,
                    chat: crate::chat::State::None,
                    chat_name: String::new(),
                    chat_about: String::new(),
                    chat_rate: Default::default(),
                    since: Instant::now(),
                    reqq: 250,
                    listen_port: None,
                    pex_sent: HashSet::new(),
                    lane,
                    lanes_ok: 0,
                    lane_retry: None,
                    _slot: slot,
                };
                let have = if self.phase == Phase::Ready { self.picker.have.count() } else { 0 };
                if p.fast_ext && have == 0 {
                    p.send(Message::HaveNone);
                } else if p.fast_ext && self.picker.have.all() {
                    p.send(Message::HaveAll);
                } else if have > 0 {
                    p.send(Message::Bitfield(self.picker.have.as_bytes().to_vec()));
                }
                if handshake.supports_extensions() {
                    let mut m = dict().put("ut_metadata", UT_METADATA as i64).put(fastproto::NAME, fastproto::OUR_ID as i64);
                    let private = self.info.as_ref().is_some_and(|i| i.private);
                    if !private {
                        m = m.put("ut_pex", UT_PEX as i64);
                        if self.shared.utp.as_ref().is_some_and(|u| u.enabled()) {
                            m = m.put(punch::NAME, punch::OUR_ID as i64);
                        }
                    }
                    let mut hs = dict()
                        .put("m", m)
                        .put(fastproto::NAME, fastproto::offer(self.shared.chat_offered()))
                        .put("v", concat!("fasT ", env!("CARGO_PKG_VERSION")))
                        .put("p", self.shared.listen_port)
                        .put("reqq", REQQ);
                    if let Some(info) = &self.info {
                        hs = hs.put("metadata_size", info.raw.len());
                    }
                    p.send_ext(0, &hs.build(), &[]);
                }
                if handshake.supports_dht() && self.shared.dht.is_some() {
                    p.send(Message::Port(self.shared.listen_port));
                }
                self.peers.insert(k, p);
            }
            PeerEvent::Closed { connected, .. } => {
                if let Some(id) = self.lane_dials.remove(&k) {
                    // A lane that couldn't connect: try again much later.
                    self.connecting.remove(&k);
                    if let Some(main) = self.peers.values_mut().find(|q| q.id == id && !q.lane) {
                        main.lane_retry = Some(Instant::now() + Duration::from_secs(120));
                    }
                } else if let Some((addr, _, _slot)) = self.connecting.remove(&k) {
                    self.ask_relay(addr);
                    // Hardly anyone around: keep calling, often enough that
                    // our router still remembers the last call when theirs
                    // comes in. When both do this over uTP they get through
                    // to each other without anybody's help.
                    let lonely = self.peers.is_empty() && self.candidates.len() <= LONELY;
                    if let Some(c) = self.candidates.get_mut(&addr) {
                        c.busy = false;
                        c.failures += 1;
                        if lonely && c.failures < 200 {
                            c.next_try = Instant::now() + LONELY_RETRY;
                        } else if c.failures > 4 {
                            self.candidates.remove(&addr);
                        } else {
                            c.next_try = Instant::now() + Duration::from_secs(30 << c.failures);
                        }
                    }
                } else if connected {
                    self.drop_peer(k);
                }
            }
            PeerEvent::Msg(m) => self.on_peer_msg(k, m),
        }
    }

    fn on_peer_msg(&mut self, k: PeerKey, m: Message) {
        let Some(p) = self.peers.get(&k) else { return };
        if matches!(m, Message::Piece { .. }) {
            p.credit.add_permits(1);
        }
        match m {
            Message::KeepAlive | Message::Unknown(_) => {}
            Message::Cancel { index, begin, length } => {
                let _ = self.peers[&k].tx.send(Out::Cancel { index, begin, length });
            }
            Message::Choke => {
                let p = self.peers.get_mut(&k).unwrap();
                p.peer_choking = true;
                let reqs: Vec<(u32, u32)> = p.requests.drain().collect();
                self.refill |= !reqs.is_empty();
                for (i, b) in reqs {
                    self.picker.release(i, b);
                }
            }
            Message::Unchoke => {
                let p = self.peers.get_mut(&k).unwrap();
                p.peer_choking = false;
                p.last_block = Instant::now();
                self.fill_requests(k);
            }
            Message::Interested => {
                let p = self.peers.get_mut(&k).unwrap();
                p.peer_interested = true;
                let id = p.id;
                // Upload slots go to people; their extra lanes share one.
                let owner_unchoked = self.peers.values().any(|q| q.id == id && !q.am_choking);
                let unchoked: HashSet<Hash> = self.peers.values().filter(|q| !q.am_choking).map(|q| q.id).collect();
                if (owner_unchoked || unchoked.len() < self.shared.upload_slots()) && self.phase == Phase::Ready {
                    let p = self.peers.get_mut(&k).unwrap();
                    p.am_choking = false;
                    p.send(Message::Unchoke);
                }
            }
            Message::NotInterested => {
                self.peers.get_mut(&k).unwrap().peer_interested = false;
            }
            Message::Have(i) => {
                let p = self.peers.get_mut(&k).unwrap();
                if self.info.is_none() {
                    if p.haves_pending.len() < 100_000 {
                        p.haves_pending.push(i);
                    }
                    return;
                }
                let i = i as usize;
                if i >= self.picker.num || p.has.get(i) {
                    return;
                }
                p.has.set(i);
                if !p.lane {
                    self.picker.avail_add(i);
                }
                if !p.am_interested && self.picker.need.get(i) && self.phase == Phase::Ready {
                    p.am_interested = true;
                    p.send(Message::Interested);
                }
                if self.drop_if_both_seeds(k) {
                    return;
                }
                self.fill_requests(k);
            }
            Message::Bitfield(_) | Message::HaveAll | Message::HaveNone => {
                let p = self.peers.get_mut(&k).unwrap();
                if self.info.is_none() {
                    p.has_all_raw = m == Message::HaveAll;
                    if let Message::Bitfield(bytes) = m {
                        p.has_raw = Some(bytes);
                    }
                    return;
                }
                let counts = !p.lane;
                if counts {
                    for i in p.has.iter_set() {
                        self.picker.avail_sub(i);
                    }
                }
                p.has = match m {
                    Message::Bitfield(bytes) => Bitfield::from_bytes(&bytes, self.picker.num),
                    Message::HaveAll => {
                        let mut b = Bitfield::new(self.picker.num);
                        (0..self.picker.num).for_each(|i| b.set(i));
                        b
                    }
                    _ => Bitfield::new(self.picker.num),
                };
                if counts {
                    for i in p.has.iter_set() {
                        self.picker.avail_add(i);
                    }
                }
                if self.drop_if_both_seeds(k) {
                    return;
                }
                self.update_interest(k);
            }
            Message::Reject { index, begin, .. } => {
                let p = self.peers.get_mut(&k).unwrap();
                if p.requests.remove(&(index, begin)) {
                    p.allowed.retain(|&i| i != index);
                    self.picker.release(index, begin);
                    // On the next tick, not now: a peer that refuses
                    // everything mustn't get us into a loop.
                    self.refill = true;
                }
            }
            Message::AllowedFast(i) => {
                let p = self.peers.get_mut(&k).unwrap();
                if p.fast_ext && (i as usize) < self.picker.num && p.allowed.len() < 32 && !p.allowed.contains(&i) {
                    p.allowed.push(i);
                    self.fill_requests(k);
                }
            }
            Message::Request { index, begin, length } => self.on_request(k, index, begin, length),
            Message::Piece { index, begin, data } => self.on_block(k, index, begin, data),
            Message::Port(port) => {
                if let (Some(dht), Some(p)) = (&self.shared.dht, self.peers.get(&k)) {
                    if port != 0 {
                        dht.add_node(SocketAddr::new(p.addr.ip(), port));
                    }
                }
            }
            Message::Extended { id, payload } => self.on_extended(k, id, payload),
        }
    }

    fn drop_if_both_seeds(&mut self, k: PeerKey) -> bool {
        let p = &self.peers[&k];
        // Two complete peers that are chatting stay connected for the chat.
        if p.has.all() && self.picker.have.all() && p.chat == crate::chat::State::None {
            // Both of us are complete: nothing to trade. Try again much later.
            self.drop_peer_retry(k, Duration::from_secs(3600));
            return true;
        }
        false
    }

    fn update_interest(&mut self, k: PeerKey) {
        if self.phase != Phase::Ready {
            return;
        }
        let Some(p) = self.peers.get(&k) else { return };
        let want = self.picker.wants_from(&p.has);
        let p = self.peers.get_mut(&k).unwrap();
        if want != p.am_interested {
            p.am_interested = want;
            p.send(if want { Message::Interested } else { Message::NotInterested });
        }
        if want {
            self.fill_requests(k);
        }
    }

    fn fill_requests(&mut self, k: PeerKey) {
        if !self.active() || self.phase != Phase::Ready || self.info.is_none() {
            return;
        }
        // Under a speed limit, only ask for what a few seconds of it can take.
        // Otherwise every peer sends the start of a piece of its own and
        // it takes long until any of them is whole.
        let share = match self.limits.down_limit() {
            0 => usize::MAX,
            limit => {
                let senders = self.senders.max(1) as u64;
                ((limit * 4 / BLOCK as u64 / senders) as usize).max(2)
            }
        };
        let Some(p) = self.peers.get_mut(&k) else { return };
        if !p.am_interested || (p.peer_choking && p.allowed.is_empty()) {
            return;
        }
        // Choked: only the pieces they let us have anyway.
        let mut only = None;
        if p.peer_choking {
            let mut b = Bitfield::new(self.picker.num);
            for &i in p.allowed.iter().filter(|&&i| p.has.get(i as usize)) {
                b.set(i as usize);
            }
            only = Some(b);
        }
        let target = p.queue_target().min(share);
        while p.requests.len() < if self.endgame { target.min(32) } else { target } {
            match self.picker.pick(only.as_ref().unwrap_or(&p.has), &p.requests, self.endgame) {
                Some((index, begin, length)) => {
                    p.requests.insert((index, begin));
                    p.send(Message::Request { index, begin, length });
                }
                // Nothing left to start: endgame, without waiting for the tick.
                None if !self.endgame && self.picker.need.count() > 0 && self.picker.all_started() => {
                    self.endgame = true;
                    self.refill = true;
                }
                None => break,
            }
        }
    }

    fn on_request(&mut self, k: PeerKey, index: u32, begin: u32, length: u32) {
        let (Some(storage), Some(p)) = (self.storage.clone(), self.peers.get_mut(&k)) else { return };
        // More than the requests we said we take (reqq), still waiting for
        // the sender: it isn't keeping up with them, so drop this one.
        if p.queued.load(Ordering::Relaxed) >= MAX_QUEUED {
            return;
        }
        p.queued.fetch_add(1, Ordering::Relaxed);
        if p.am_choking
            || self.phase != Phase::Ready
            || !self.picker.have.get(index as usize)
            || length == 0
            || length > 128 * 1024
            || begin as u64 + length as u64 > self.picker.piece_size(index) as u64
        {
            let _ = p.tx.send(Out::Refuse { index, begin, length });
            return;
        }
        // The connection reads it from disk when its turn to go comes.
        let _ = p.tx.send(Out::Serve { storage, index, begin, length });
    }

    fn on_block(&mut self, k: PeerKey, index: u32, begin: u32, data: Vec<u8>) {
        let n = data.len();
        self.down.add(n);
        self.downloaded += n as u64;
        let p = self.peers.get_mut(&k).unwrap();
        p.down.add(n);
        p.downloaded += n as u64;
        let was_requested = p.requests.remove(&(index, begin));
        if was_requested {
            p.last_block = Instant::now();
            p.snubbed = false;
        }
        let ip = p.addr.ip();
        let Some(part) = self.picker.partial.get_mut(&index) else {
            self.fill_requests(k);
            return;
        };
        let j = (begin / BLOCK) as usize;
        let expected = BLOCK.min(part.size.saturating_sub(begin)) as usize;
        if begin % BLOCK != 0 || j >= part.blocks.len() || n != expected || part.blocks[j] == RECEIVED {
            self.fill_requests(k);
            return;
        }
        part.data[begin as usize..begin as usize + n].copy_from_slice(&data);
        part.set(j, RECEIVED);
        part.received += 1;
        part.contributors.insert(ip);
        let complete = part.received == part.blocks.len();

        if self.endgame {
            for (ok, op) in self.peers.iter_mut() {
                if *ok != k && op.requests.remove(&(index, begin)) {
                    op.send(Message::Cancel { index, begin, length: n as u32 });
                }
            }
        }
        if complete {
            self.finish_piece(index);
        }
        self.fill_requests(k);
    }

    /// All blocks are in: hash the piece and write it out, off the async threads.
    fn finish_piece(&mut self, index: u32) {
        let Some(part) = self.picker.take_partial(index) else { return };
        if self.moving.is_some() {
            self.picker.unstart(index);
            return; // fetched again after the move
        }
        self.picker.verifying.insert(index);
        let storage = self.storage.clone().unwrap();
        let expected = self.info.as_ref().unwrap().pieces[index as usize];
        let tx = self.inbox.clone();
        tokio::task::spawn_blocking(move || {
            let ok = sha1(&part.data) == expected;
            let error = if ok { storage.write_piece(index as usize, &part.data).err().map(|e| e.to_string()) } else { None };
            let contributors = part.contributors.into_iter().collect();
            let _ = tx.send(TorrentMsg::Verified { index, ok, error, contributors });
        });
    }

    // ---------------------------------------------------------- web seeds (BEP 19)

    fn webseed_due(&mut self) {
        if !self.active() || self.phase != Phase::Ready || self.web_seeds.is_empty() || self.picker.need.count() == 0 {
            return;
        }
        let (Some(info), Some(storage)) = (self.info.clone(), self.storage.clone()) else { return };
        let now = Instant::now();
        let mut busy = self.web_seeds.iter().filter(|w| w.busy).count();
        let mut order: Vec<usize> = (0..self.web_seeds.len()).filter(|&i| !self.web_seeds[i].busy && self.web_seeds[i].retry_at <= now).collect();
        order.shuffle(&mut rand::thread_rng());
        order.sort_by_key(|&i| (self.web_seeds[i].failures, std::cmp::Reverse(self.web_seeds[i].speed.unwrap_or(u64::MAX))));
        for idx in order {
            if busy >= MAX_WEB_SEEDS_BUSY {
                break;
            }
            // A run of consecutive pieces, fetched as one byte range. At the
            // very end, also re-fetch a piece a slower source is sitting on.
            let Some(first) = self.picker.start_whole_piece().or_else(|| self.picker.steal_for_webseed()) else { break };
            let mut pieces = vec![first];
            let mut size = self.picker.piece_size(first) as u64;
            while size < WEB_SEED_RUN && !self.endgame {
                let next = *pieces.last().unwrap() + 1;
                if !self.picker.start_piece_at(next) {
                    break;
                }
                size += self.picker.piece_size(next) as u64;
                pieces.push(next);
            }
            busy += 1;
            let ws = &mut self.web_seeds[idx];
            ws.busy = true;
            ws.status = "downloading".into();
            let offset = first as u64 * info.piece_length as u64;
            let segs: Vec<(Option<String>, u64, usize)> = storage
                .segments(offset, size as usize)
                .into_iter()
                .map(|s| {
                    let url = (!info.files[s.file].pad).then(|| webseed_url(&ws.url, &info, s.file));
                    (url, s.file_offset, s.len)
                })
                .collect();
            let http = self.shared.http.clone();
            let tx = self.inbox.clone();
            tokio::spawn(async move {
                let started = Instant::now();
                let result = fetch_ranges(&http, segs, size as usize).await;
                let secs = started.elapsed().as_secs_f64();
                let _ = tx.send(TorrentMsg::WebSeedDone { idx, pieces, result, secs });
            });
        }
    }

    fn on_webseed(&mut self, idx: usize, pieces: Vec<u32>, result: Result<Vec<u8>, String>, secs: f64) {
        let Some(ws) = self.web_seeds.get_mut(idx) else { return };
        ws.busy = false;
        match result {
            Ok(data) => {
                ws.failures = 0;
                ws.status = "working".into();
                ws.speed = Some((data.len() as f64 / secs.max(0.001)) as u64);
                ws.down.add(data.len());
                ws.downloaded += data.len() as u64;
                self.down.add(data.len());
                self.downloaded += data.len() as u64;
                let mut pos = 0usize;
                let mut finished = vec![];
                for &piece in &pieces {
                    let len = self.picker.piece_size(piece) as usize;
                    let chunk = &data[pos..(pos + len).min(data.len())];
                    pos += len;
                    let Some(part) = self.picker.partial.get_mut(&piece) else { continue };
                    if chunk.len() != part.size as usize {
                        continue;
                    }
                    for j in 0..part.blocks.len() {
                        if part.blocks[j] != RECEIVED {
                            let b = j * BLOCK as usize;
                            let e = (b + BLOCK as usize).min(chunk.len());
                            part.data[b..e].copy_from_slice(&chunk[b..e]);
                            part.set(j, RECEIVED);
                            part.received += 1;
                        }
                    }
                    if part.received == part.blocks.len() {
                        finished.push(piece);
                    }
                }
                for piece in finished {
                    self.webseed_pieces.insert(piece, idx);
                    self.finish_piece(piece);
                }
            }
            Err(e) => {
                ws.failures += 1;
                ws.status = e;
                ws.speed = Some(0);
                ws.retry_at = Instant::now() + Duration::from_secs((15u64 << ws.failures.min(7)).min(3600));
                for &piece in &pieces {
                    let blocks = self.picker.partial.get(&piece).map_or(0, |p| p.blocks.len());
                    for j in 0..blocks {
                        self.picker.release(piece, j as u32 * BLOCK);
                    }
                }
            }
        }
        if self.active() {
            self.webseed_due();
        }
    }
    fn on_verified(&mut self, index: u32, ok: bool, error: Option<String>, contributors: Vec<IpAddr>) {
        self.picker.verifying.remove(&index);
        self.picker.unstart(index);
        if let Some(ws) = self.webseed_pieces.remove(&index) {
            if !ok {
                if let Some(w) = self.web_seeds.get_mut(ws) {
                    w.failures += 3;
                    w.status = "sent bad data".into();
                    w.retry_at = Instant::now() + Duration::from_secs(3600);
                }
            }
        }
        if self.phase != Phase::Ready {
            return; // a recheck started meanwhile
        }
        if let Some(e) = error {
            self.error = Some(format!("Could not write to disk: {e}"));
            self.disconnect_all();
            self.announce_stopped();
            return;
        }
        if !ok {
            self.refill = true;
            for ip in contributors {
                let n = self.hashfails.entry(ip).or_insert(0);
                *n += 1;
                if *n >= 3 {
                    self.banned.insert(ip);
                    let bad: Vec<PeerKey> = self.peers.iter().filter(|(_, p)| p.addr.ip() == ip).map(|(k, _)| *k).collect();
                    for k in bad {
                        self.drop_peer(k);
                    }
                }
            }
            return;
        }
        let i = index as usize;
        let was_complete = self.complete();
        self.picker.have.set(i);
        self.picker.need.clear(i);
        self.dirty = true;
        self.prog_dirty = true;
        for p in self.peers.values() {
            p.send(Message::Have(index));
        }
        if !was_complete && self.complete() {
            self.on_complete();
        }
    }

    fn on_complete(&mut self) {
        self.endgame = false;
        let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
        for k in keys {
            self.update_interest(k);
            if self.picker.have.all() {
                self.drop_if_both_seeds(k);
            }
        }
        if self.picker.have.all() {
            self.announce_all(Event::Completed);
        }
        if let Some(s) = &self.storage {
            s.close_all();
        }
        self.save_resume();
        let dest = self.shared.completed_dir.lock().unwrap().clone();
        if let Some(dir) = dest.filter(|d| *d != self.save_dir && self.downloaded > 0) {
            self.start_move(dir);
        }
    }

    // ---------------------------------------------------------- extensions

    fn on_extended(&mut self, k: PeerKey, id: u8, payload: Vec<u8>) {
        match id {
            0 => {
                let Ok(v) = bencode::decode(&payload).or_else(|_| bencode::decode_prefix(&payload).map(|x| x.0)) else {
                    return;
                };
                let p = self.peers.get_mut(&k).unwrap();
                if let Some(m) = v.get("m") {
                    p.ut_metadata = m.int("ut_metadata").filter(|i| (1..=255).contains(i)).map(|i| i as u8);
                    p.ut_pex = m.int("ut_pex").filter(|i| (1..=255).contains(i)).map(|i| i as u8);
                    p.ut_holepunch = m.int(punch::NAME).filter(|i| (1..=255).contains(i)).map(|i| i as u8);
                    p.fast = m.int(fastproto::NAME).filter(|i| (1..=255).contains(i)).map(|i| i as u8);
                }
                p.chat_ok = p.fast.is_some() && v.get(fastproto::NAME).and_then(|f| f.int("chat")) == Some(1);
                p.lanes_ok = if p.fast.is_some() {
                    v.get(fastproto::NAME).and_then(|f| f.int("lanes")).unwrap_or(0).clamp(0, 8) as u8
                } else {
                    0
                };
                if let Some(c) = v.str("v") {
                    p.client = c.chars().take(40).collect();
                }
                if let Some(q) = v.int("reqq") {
                    p.reqq = q.clamp(1, 2000) as usize;
                }
                p.listen_port = v.int("p").filter(|p| (1..=65535).contains(p)).map(|p| p as u16);
                if let Some(lp) = p.public_addr() {
                    if p.incoming {
                        let a = vec![lp];
                        self.add_candidates(a, Source::Pex);
                        if let Some(c) = self.candidates.get_mut(&lp) {
                            c.busy = true; // we are already talking to it
                        }
                    }
                }
                let size = v.int("metadata_size").filter(|s| *s > 0 && *s <= 16 << 20).map(|s| s as usize);
                self.peers.get_mut(&k).unwrap().meta_size = size;
                // A newcomer learns at once who else is here.
                self.send_pex(Some(k));
                if self.info.is_none() && self.peers[&k].ut_metadata.is_some() {
                    if let Some(size) = size {
                        if self.metafetch.as_ref().is_none_or(|m| m.size != size && m.pieces.iter().all(Option::is_none)) {
                            let n = size.div_ceil(METADATA_PIECE);
                            self.metafetch = Some(MetaFetch { size, pieces: vec![None; n], requested: vec![None; n] });
                        }
                        self.request_metadata(k);
                    }
                }
            }
            UT_METADATA => self.on_metadata_msg(k, &payload),
            fastproto::OUR_ID if payload.first() == Some(&fastproto::CHAT) => {
                if let Ok((v, _)) = bencode::decode_prefix(&payload[1..]) {
                    let k = self.main_of(k);
                    self.on_chat(k, &v);
                }
            }
            UT_PEX => {
                if self.info.as_ref().is_some_and(|i| i.private) {
                    return;
                }
                let Ok((v, _)) = bencode::decode_prefix(&payload) else { return };
                let mut addrs: Vec<SocketAddr> = vec![];
                if let Some(b) = v.bytes("added") {
                    addrs.extend(tracker::parse_compact_v4(b).take(100));
                }
                if let Some(b) = v.bytes("added6") {
                    addrs.extend(tracker::parse_compact_v6(b).take(100));
                }
                self.add_candidates(addrs, Source::Pex);
                // Those they say can be reached by hole punching: this peer can help.
                // Except when it sees us at an address nobody can call: other
                // clients pass on the one our TCP call to them came from.
                let p = &self.peers[&k];
                if p.ut_holepunch.is_some() && (p.fast.is_some() || p.utp || p.incoming) {
                    let v4 = tracker::parse_compact_v4(v.bytes("added").unwrap_or(&[])).zip(v.bytes("added.f").unwrap_or(&[]));
                    let v6 = tracker::parse_compact_v6(v.bytes("added6").unwrap_or(&[])).zip(v.bytes("added6.f").unwrap_or(&[]));
                    for (a, _) in v4.chain(v6).filter(|(_, f)| **f & punch::PEX_FLAG != 0) {
                        if let Some(c) = self.candidates.get_mut(&a) {
                            c.relay = Some(k);
                        }
                    }
                }
                self.connect_more();
            }
            punch::OUR_ID => {
                if let Some(m) = punch::Msg::decode(&payload) {
                    self.on_punch(k, m);
                }
            }
            _ => {}
        }
    }

    // ---------------------------------------------------------- chat

    fn send_chat(&self, k: PeerKey, msg: Value) {
        let Some(p) = self.peers.get(&k) else { return };
        let Some(ext) = p.fast else { return };
        let mut payload = vec![fastproto::CHAT];
        payload.extend(bencode::encode(&msg));
        p.send(Message::Extended { id: ext, payload });
    }

    /// Our profile, for a chat request or a yes.
    fn chat_hello(&self, t: &str) -> Value {
        let name = self.shared.chat_name.lock().unwrap().clone();
        let about = self.shared.chat_about.lock().unwrap().clone();
        dict().put("t", t).put("n", name).put("a", about).build()
    }

    /// A chat message from a fasT peer. Requests need our answer; words
    /// count only once both of us agreed.
    fn on_chat(&mut self, k: PeerKey, v: &Value) {
        self.on_chat_msg(k, v);
        self.chat_changed();
    }

    /// Show the new chat state right away, not at the next tick.
    fn chat_changed(&mut self) {
        self.publish();
        self.shared.chats.changed();
    }

    fn on_chat_msg(&mut self, k: PeerKey, v: &Value) {
        use crate::chat::{self, State};
        let ih = self.info_hash;
        let chats = self.shared.chats.clone();
        let offered = self.shared.chat_offered();
        let Some(p) = self.peers.get_mut(&k) else { return };
        if !p.chat_rate.allow(20, 10) {
            return; // flooding
        }
        let kind = v.str("t").unwrap_or("");
        // A profile comes with a request or a yes that counts, nothing else.
        let takes_profile = offered
            && matches!((kind, p.chat), ("ask", State::None | State::Asked) | ("yes", State::Asked))
            && !(kind == "ask" && p.chat == State::None && self.chat_cooldown.get(&p.addr.ip()).is_some_and(|t| *t > Instant::now()));
        if takes_profile {
            p.chat_name = chat::clean(v.str("n").unwrap_or(""), chat::MAX_NAME);
            p.chat_about = chat::clean(v.str("a").unwrap_or(""), chat::MAX_ABOUT);
        }
        let who = chat::who(&p.chat_name, &p.addr);
        let ip = p.addr.ip();
        match (kind, p.chat) {
            ("ask", _) if !offered => self.send_chat(k, dict().put("t", "no").build()),
            ("ask", State::Asked) => {
                // We asked each other: both agreed.
                p.chat = State::Open;
                let yes = self.chat_hello("yes");
                self.send_chat(k, yes);
                chats.note(ih, &format!("You and {who} are chatting."));
            }
            ("ask", State::None) => {
                let now = Instant::now();
                self.chat_cooldown.retain(|_, until| *until > now);
                let pending = self.peers.values().any(|q| q.addr.ip() == ip && q.chat == State::Invited);
                // However many ask at once, only so many requests pile up.
                if self.chat_cooldown.contains_key(&ip) || pending || chats.waiting() >= 10 {
                    self.send_chat(k, dict().put("t", "no").build());
                    return;
                }
                let Some(p) = self.peers.get_mut(&k) else { return };
                p.chat = State::Invited;
                chats.invite(chat::Invite { torrent: ih, torrent_name: self.name.clone(), peer: k, who });
            }
            ("yes", State::Asked) => {
                p.chat = State::Open;
                chats.note(ih, &format!("{who} accepted. You are chatting."));
            }
            ("no", State::Asked) => {
                p.chat = State::None;
                chats.note(ih, &format!("{who} declined."));
            }
            ("say", State::Open) => {
                let text = chat::clean(v.str("x").unwrap_or(""), chat::MAX_TEXT);
                if !text.is_empty() {
                    chats.line(ih, &who, &text, chat::Kind::Theirs);
                }
            }
            ("bye", State::Open | State::Asked | State::Invited) => {
                let was = p.chat;
                p.chat = State::None;
                chats.drop_invite(ih, k);
                if was != State::Invited {
                    chats.note(ih, &format!("{who} left the chat."));
                }
            }
            _ => {} // anything else, out of turn: ignored
        }
    }

    fn chat_ask(&mut self, k: PeerKey) {
        use crate::chat::State;
        let Some(p) = self.peers.get(&k) else { return };
        if !p.chat_ok || !self.shared.chat_offered() {
            return;
        }
        match p.chat {
            State::Invited => self.chat_answer(k, true),
            State::None => {
                let who = crate::chat::who(&p.chat_name, &p.addr);
                let ask = self.chat_hello("ask");
                self.send_chat(k, ask);
                self.peers.get_mut(&k).unwrap().chat = State::Asked;
                self.shared.chats.note(self.info_hash, &format!("Asked {who} to chat. Waiting for them to accept…"));
            }
            _ => {}
        }
    }

    fn chat_answer(&mut self, k: PeerKey, yes: bool) {
        use crate::chat::State;
        let ih = self.info_hash;
        self.shared.chats.drop_invite(ih, k);
        let Some(p) = self.peers.get_mut(&k) else { return };
        if p.chat != State::Invited {
            return;
        }
        let who = crate::chat::who(&p.chat_name, &p.addr);
        if yes {
            p.chat = State::Open;
            let msg = self.chat_hello("yes");
            self.send_chat(k, msg);
            self.shared.chats.note(ih, &format!("You accepted {who}. You are chatting."));
        } else {
            p.chat = State::None;
            let ip = p.addr.ip();
            self.chat_cooldown.insert(ip, Instant::now() + Duration::from_secs(600));
            self.send_chat(k, dict().put("t", "no").build());
        }
    }

    fn chat_say(&mut self, text: &str) {
        use crate::chat::{self, State};
        let text = chat::clean(text, chat::MAX_TEXT);
        if text.is_empty() {
            return;
        }
        let open: Vec<PeerKey> = self.peers.iter().filter(|(_, p)| p.chat == State::Open).map(|(k, _)| *k).collect();
        if open.is_empty() {
            self.shared.chats.note(self.info_hash, "Nobody is in this chat right now, so that wasn't sent.");
            return;
        }
        let msg = dict().put("t", "say").put("x", text.as_str()).build();
        for k in open {
            self.send_chat(k, msg.clone());
        }
        self.shared.chats.line(self.info_hash, "You", &text, chat::Kind::Mine);
    }

    fn chat_leave(&mut self, k: PeerKey) {
        use crate::chat::State;
        let Some(p) = self.peers.get_mut(&k) else { return };
        if !matches!(p.chat, State::Open | State::Asked) {
            return;
        }
        let who = crate::chat::who(&p.chat_name, &p.addr);
        p.chat = State::None;
        self.send_chat(k, dict().put("t", "bye").build());
        self.shared.chats.note(self.info_hash, &format!("You left the chat with {who}."));
    }

    fn request_metadata(&mut self, k: PeerKey) {
        let (Some(mf), Some(p)) = (self.metafetch.as_mut(), self.peers.get(&k)) else { return };
        let Some(ext) = p.ut_metadata else { return };
        let now = Instant::now();
        let mut sent = 0;
        for i in 0..mf.pieces.len() {
            if mf.pieces[i].is_some() {
                continue;
            }
            if mf.requested[i].is_some_and(|t| now.duration_since(t) < Duration::from_secs(3)) {
                continue;
            }
            p.send_ext(ext, &dict().put("msg_type", 0i64).put("piece", i).build(), &[]);
            mf.requested[i] = Some(now);
            sent += 1;
            if sent >= 8 {
                break;
            }
        }
    }

    fn on_metadata_msg(&mut self, k: PeerKey, payload: &[u8]) {
        let Ok((v, used)) = bencode::decode_prefix(payload) else { return };
        let (Some(kind), Some(piece)) = (v.int("msg_type"), v.int("piece")) else { return };
        let piece = piece as usize;
        let p = &self.peers[&k];
        match kind {
            0 => {
                let Some(ext) = p.ut_metadata else { return };
                match &self.info {
                    Some(info) if piece * METADATA_PIECE < info.raw.len() => {
                        let start = piece * METADATA_PIECE;
                        let chunk = &info.raw[start..(start + METADATA_PIECE).min(info.raw.len())];
                        let d = dict().put("msg_type", 1i64).put("piece", piece).put("total_size", info.raw.len()).build();
                        p.send_ext(ext, &d, chunk);
                    }
                    _ => p.send_ext(ext, &dict().put("msg_type", 2i64).put("piece", piece).build(), &[]),
                }
            }
            1 => {
                let Some(mf) = self.metafetch.as_mut() else { return };
                if piece >= mf.pieces.len() || mf.pieces[piece].is_some() {
                    return;
                }
                let data = payload[used..].to_vec();
                let expect = METADATA_PIECE.min(mf.size - piece * METADATA_PIECE);
                if data.len() != expect {
                    return;
                }
                mf.pieces[piece] = Some(data);
                if mf.pieces.iter().all(Option::is_some) {
                    let raw: Vec<u8> = mf.pieces.iter().flat_map(|p| p.as_ref().unwrap().iter().copied()).collect();
                    if sha1(&raw) != self.info_hash {
                        self.metafetch = None; // bad data; start over
                        return;
                    }
                    match Info::parse(&raw) {
                        Ok(info) => self.set_info(Arc::new(info), true),
                        Err(e) => self.error = Some(format!("Bad metadata from peers: {e}")),
                    }
                } else {
                    self.request_metadata(k);
                }
            }
            2 => {
                if let Some(mf) = self.metafetch.as_mut() {
                    if let Some(r) = mf.requested.get_mut(piece) {
                        *r = None;
                    }
                }
            }
            _ => {}
        }
    }

    // ---------------------------------------------------------- hole punching

    /// We couldn't reach `addr`: ask the peer that told us about it to have
    /// both of us call each other at once.
    fn ask_relay(&mut self, addr: SocketAddr) {
        let Some(c) = self.candidates.get_mut(&addr) else { return };
        let Some(relay) = c.relay.take() else { return };
        if self.shared.utp.as_ref().is_none_or(|u| !u.enabled()) {
            return;
        }
        if let Some((p, id)) = self.peers.get(&relay).and_then(|p| Some((p, p.ut_holepunch?))) {
            p.send(Message::Extended { id, payload: punch::Msg::Rendezvous(addr).encode() });
        }
    }

    fn on_punch(&mut self, k: PeerKey, m: punch::Msg) {
        if self.info.as_ref().is_some_and(|i| i.private) {
            return;
        }
        let Some(p) = self.peers.get_mut(&k) else { return };
        p.punches += 1;
        let Some(id) = p.ut_holepunch.filter(|_| p.punches <= punch::PER_MINUTE) else { return };
        match m {
            punch::Msg::Rendezvous(target) => {
                // Where the asker can be called: over uTP that is the address
                // we see, even behind a router that changes ports.
                let from = |p: &Peer| if p.utp { Some(p.addr) } else { p.public_addr() };
                let me = from(p);
                let own = p.id;
                let found = self.peers.values().find(|q| !q.lane && (q.addr == target || q.public_addr() == Some(target)));
                let answer = match (found, me) {
                    (None, _) => punch::Msg::failed(target, punch::Error::NotConnected),
                    (Some(q), _) if q.id == own => punch::Msg::failed(target, punch::Error::NoSelf),
                    (Some(q), Some(me)) if q.ut_holepunch.is_some() => {
                        q.send(Message::Extended { id: q.ut_holepunch.unwrap(), payload: punch::Msg::Connect(me).encode() });
                        // A fasT client calls whatever address we give; others
                        // may expect the one they asked about.
                        let to = if self.peers[&k].fast.is_some() { from(q).unwrap_or(target) } else { target };
                        punch::Msg::Connect(to)
                    }
                    _ => punch::Msg::failed(target, punch::Error::NoSupport),
                };
                self.peers[&k].send(Message::Extended { id, payload: answer.encode() });
            }
            punch::Msg::Connect(addr) => {
                let Some(utp) = self.shared.utp.clone().filter(|u| u.enabled()) else { return };
                let usable = !addr.ip().is_unspecified() && !addr.ip().is_multicast() && !self.banned.contains(&addr.ip());
                let known = self.peers.values().any(|q| q.addr == addr || q.public_addr() == Some(addr));
                let room = self.peers.len() < self.shared.per_torrent_cap(self.complete()) + 10
                    && self.shared.conns.load(Ordering::Relaxed) < self.shared.max_conns() + 20;
                if !self.active() || self.phase == Phase::Checking || !usable || known || !room {
                    return;
                }
                let key = self.shared.next_key();
                self.connecting.insert(key, (addr, false, ConnSlot::new(&self.shared)));
                let ours = Handshake::ours(self.info_hash, self.shared.peer_id);
                tokio::spawn(peer::connect(key, addr, ours, self.peer_tx.clone(), self.limits.clone(), self.shared.encryption, Some(utp), true));
            }
            punch::Msg::Failed(..) => {}
        }
    }

    /// Tell peers (all, or just one that is new) who else we are connected to.
    fn send_pex(&mut self, only: Option<PeerKey>) {
        if self.info.as_ref().is_some_and(|i| i.private) {
            return;
        }
        let current: HashMap<SocketAddr, u8> = self.peers.values().filter_map(|p| Some((p.public_addr()?, p.pex_flags()))).collect();
        for (_, p) in self.peers.iter_mut().filter(|(k, p)| !p.lane && only.is_none_or(|o| o == **k)) {
            let Some(ext) = p.ut_pex else { continue };
            let own = p.public_addr();
            let added: Vec<SocketAddr> =
                current.keys().filter(|a| Some(**a) != own && !p.pex_sent.contains(a)).take(50).copied().collect();
            let dropped: Vec<SocketAddr> = p.pex_sent.iter().filter(|a| !current.contains_key(a)).take(50).copied().collect();
            if added.is_empty() && dropped.is_empty() {
                continue;
            }
            let compact = |list: &[SocketAddr], v6: bool| -> Vec<u8> {
                let mut out = vec![];
                for a in list {
                    match (a.ip(), v6) {
                        (IpAddr::V4(ip), false) => out.extend_from_slice(&ip.octets()),
                        (IpAddr::V6(ip), true) => out.extend_from_slice(&ip.octets()),
                        _ => continue,
                    }
                    out.extend_from_slice(&a.port().to_be_bytes());
                }
                out
            };
            let flags = |v6: bool| -> Vec<u8> { added.iter().filter(|a| a.is_ipv6() == v6).map(|a| current[a]).collect() };
            let d = dict()
                .put("added", compact(&added, false))
                .put("added.f", flags(false))
                .put("added6", compact(&added, true))
                .put("added6.f", flags(true))
                .put("dropped", compact(&dropped, false))
                .put("dropped6", compact(&dropped, true))
                .build();
            p.send_ext(ext, &d, &[]);
            for a in &added {
                p.pex_sent.insert(*a);
            }
            for a in &dropped {
                p.pex_sent.remove(a);
            }
        }
    }

    // ---------------------------------------------------------- trackers & DHT

    fn announce_params(&self, event: Event) -> tracker::Announce {
        let left = match &self.info {
            Some(info) => info.total_length - self.picker.have_bytes(),
            None => 1,
        };
        tracker::Announce {
            info_hash: self.info_hash,
            peer_id: self.shared.peer_id,
            port: self.shared.listen_port,
            uploaded: self.uploaded,
            downloaded: self.downloaded,
            left,
            event,
            num_want: if event == Event::Stopped { 0 } else { 200 },
            key: u32::from_be_bytes(self.shared.peer_id[16..20].try_into().unwrap()),
        }
    }

    fn announce_due(&mut self) {
        if !self.active() || self.phase == Phase::Checking {
            return;
        }
        let now = Instant::now();
        for idx in 0..self.trackers.len() {
            let t = &self.trackers[idx];
            if t.busy || t.next > now {
                continue;
            }
            let event = if t.started { Event::None } else { Event::Started };
            self.trackers[idx].busy = true;
            self.trackers[idx].status = "announcing".into();
            let url = self.trackers[idx].url.clone();
            let params = self.announce_params(event);
            let http = self.shared.http.clone();
            let tx = self.inbox.clone();
            let sem = self.shared.announce_sem.clone();
            tokio::spawn(async move {
                let _permit = sem.acquire_owned().await;
                let result = tracker::announce(&url, &params, &http).await.map_err(|e| e.to_string());
                let _ = tx.send(TorrentMsg::TrackerDone { idx, result, event });
            });
        }
    }

    fn on_tracker(&mut self, idx: usize, result: Result<tracker::Response, String>, event: Event) {
        let short_of_peers = self.peers.len() < 15 && !self.complete();
        let Some(t) = self.trackers.get_mut(idx) else { return };
        t.busy = false;
        match result {
            Ok(r) => {
                if event == Event::Started {
                    t.started = true;
                }
                t.failures = 0;
                t.status = r.warning.clone().unwrap_or_else(|| "working".into());
                t.seeders = r.seeders;
                t.leechers = r.leechers;
                t.peers = r.peers.len();
                // Ask again sooner while we are short of peers.
                let interval = if short_of_peers {
                    r.interval.min(Duration::from_secs(300))
                } else {
                    r.interval
                };
                t.next = Instant::now() + interval;
                self.add_candidates(r.peers, Source::Tracker);
            }
            Err(e) => {
                t.failures += 1;
                t.status = e;
                t.next = Instant::now() + Duration::from_secs((60u64 << t.failures.min(6)).min(3600));
            }
        }
    }

    fn announce_all(&self, event: Event) {
        for t in self.trackers.iter().filter(|t| t.started) {
            let url = t.url.clone();
            let params = self.announce_params(event);
            let http = self.shared.http.clone();
            tokio::spawn(async move {
                let _ = tokio::time::timeout(Duration::from_secs(5), tracker::announce(&url, &params, &http)).await;
            });
        }
    }

    fn announce_stopped(&mut self) {
        self.announce_all(Event::Stopped);
        for t in &mut self.trackers {
            t.started = false;
        }
    }

    fn dht_due(&mut self) {
        let Some(dht) = &self.shared.dht else { return };
        if !self.active() || self.dht_running || self.phase == Phase::Checking {
            return;
        }
        if self.info.as_ref().is_some_and(|i| i.private) {
            return;
        }
        let every = if self.complete() || self.peers.len() >= 15 {
            15 * 60
        } else if self.candidates.is_empty() {
            10 // nothing found at all: the DHT may only just be starting up
        } else {
            60
        };
        if self.last_dht.is_some_and(|t| t.elapsed() < Duration::from_secs(every)) {
            return;
        }
        self.last_dht = Some(Instant::now());
        self.dht_running = true;
        let mut rx = dht.get_peers(self.info_hash, Some(self.shared.listen_port));
        let tx = self.inbox.clone();
        tokio::spawn(async move {
            while let Some(batch) = rx.recv().await {
                if tx.send(TorrentMsg::AddPeers(batch, Source::Dht)).is_err() {
                    return;
                }
            }
            let _ = tx.send(TorrentMsg::DhtDone);
        });
    }

    // ---------------------------------------------------------- timers

    fn on_tick(&mut self) {
        self.ticks += 1;
        let mut sent = 0;
        for p in self.peers.values_mut() {
            sent += p.count_sent();
        }
        self.up.add(sent as usize);
        self.uploaded += sent;
        self.down.tick();
        self.up.tick();
        for p in self.peers.values_mut() {
            p.down.tick();
            p.up.tick();
        }
        for w in &mut self.web_seeds {
            w.down.tick();
        }
        // Remember how long a download has been crawling, for the queue.
        let downloading = self.active() && matches!(self.state(), State::Downloading | State::Metadata);
        if downloading && self.down.rate < 2048 {
            self.slow_since.get_or_insert_with(Instant::now);
        } else {
            self.slow_since = None;
        }
        if self.ticks % 30 == 0 {
            if let Some(s) = &self.storage {
                s.close_idle(Duration::from_secs(60));
            }
            if self.active() {
                self.check_space();
            }
        }
        self.senders = self.peers.values().filter(|p| p.am_interested && !p.peer_choking).count();
        if self.active() {
            self.check_stalls();
            if self.phase == Phase::Ready {
                self.endgame = self.picker.need.count() > 0 && self.picker.all_started();
            }
            self.connect_more();
            if self.ticks % 2 == 0 {
                self.open_lanes();
            }
            self.announce_due();
            self.dht_due();
            self.webseed_due();
            if self.ticks % 10 == 0 {
                self.run_choker();
            }
            if self.ticks % 60 == 0 {
                self.peers.values_mut().for_each(|p| p.punches = 0);
            }
            if self.ticks % 60 == 30 {
                self.send_pex(None);
            }
            if self.ticks % 60 == 45 && self.picker.have.all() {
                // Complete peers kept for a chat that has since ended.
                let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
                for k in keys {
                    self.drop_if_both_seeds(k);
                }
            }
            if self.ticks % 5 == 0 || std::mem::take(&mut self.refill) {
                let keys: Vec<PeerKey> = self.peers.keys().copied().collect();
                for k in keys {
                    self.update_interest(k);
                    self.fill_requests(k);
                }
            }
            if self.info.is_none() {
                if self.metafetch.is_none() {
                    // What came last time was bad: start over, with the size
                    // any one peer gives (the one before may have lied).
                    let sizes: Vec<usize> = self.peers.values().filter(|p| p.ut_metadata.is_some()).filter_map(|p| p.meta_size).collect();
                    if let Some(&size) = sizes.choose(&mut rand::thread_rng()) {
                        let n = size.div_ceil(METADATA_PIECE);
                        self.metafetch = Some(MetaFetch { size, pieces: vec![None; n], requested: vec![None; n] });
                    }
                }
                // In any order, so a peer that never answers isn't asked again each time.
                let mut keys: Vec<PeerKey> = self.peers.keys().copied().collect();
                keys.shuffle(&mut rand::thread_rng());
                for k in keys {
                    self.request_metadata(k);
                }
            }
        }
        if self.moving.is_some() {
            self.try_move();
        }
        if self.ticks % 30 == 0 && self.dirty {
            self.save_resume();
        }
        self.publish();
    }

    fn check_stalls(&mut self) {
        if self.phase != Phase::Ready {
            return;
        }
        let now = Instant::now();
        let mut stalled = vec![];
        let mut dead = vec![];
        for (k, p) in &self.peers {
            if p.requests.is_empty() {
                continue;
            }
            let idle = now.duration_since(p.last_block);
            if idle > Duration::from_secs(120) {
                dead.push(*k);
            } else if idle > Duration::from_secs(if self.endgame { 10 } else { 30 }) && !p.snubbed {
                stalled.push(*k);
            }
        }
        for k in stalled {
            let p = self.peers.get_mut(&k).unwrap();
            p.snubbed = true;
            let reqs: Vec<(u32, u32)> = p.requests.drain().collect();
            for (i, b) in reqs {
                self.picker.release(i, b);
            }
            // Other peers can now take those blocks.
            self.refill = true;
        }
        for k in dead {
            self.drop_peer(k);
        }
    }

    fn run_choker(&mut self) {
        if self.phase != Phase::Ready {
            return;
        }
        let seeding = self.complete();
        // Slots go to people, not connections: a fasT peer's extra lanes
        // share its slot and count towards its rate.
        let mut people: HashMap<Hash, (u64, bool, PeerKey)> = HashMap::new();
        for (k, p) in &self.peers {
            let e = people.entry(p.id).or_insert((0, false, *k));
            e.0 += if seeding { p.up.rate } else { p.down.rate };
            e.1 |= p.peer_interested;
            if !p.lane {
                e.2 = *k;
            }
        }
        let mut ranked: Vec<(u64, PeerKey)> = people.values().filter(|v| v.1).map(|v| (v.0, v.2)).collect();
        ranked.sort_by(|a, b| b.0.cmp(&a.0));
        let slots = self.shared.upload_slots().max(1);
        let mut unchoke: HashSet<PeerKey> = ranked.iter().take(slots).map(|r| r.1).collect();
        if self.optimistic.is_none() || self.last_optimistic.elapsed() > Duration::from_secs(30) {
            let rest: Vec<PeerKey> = ranked.iter().skip(slots).map(|r| r.1).collect();
            self.optimistic = rest.choose(&mut rand::thread_rng()).copied();
            self.last_optimistic = Instant::now();
        }
        if let Some(o) = self.optimistic {
            unchoke.insert(o);
        }
        let chosen: HashSet<Hash> = unchoke.iter().filter_map(|k| self.peers.get(k)).map(|p| p.id).collect();
        for p in self.peers.values_mut() {
            let want = chosen.contains(&p.id);
            if want && p.am_choking {
                p.am_choking = false;
                p.send(Message::Unchoke);
            } else if !want && !p.am_choking {
                p.am_choking = true;
                p.send(Message::Choke);
            }
        }
    }

    // ---------------------------------------------------------- persistence

    fn resume_data(&self) -> Value {
        let mut d = dict()
            .put("info_hash", self.info_hash.to_vec())
            .put("name", self.name.as_str())
            .put("save_dir", self.save_dir.to_string_lossy().into_owned())
            .put("paused", self.paused as i64)
            .put("forced", self.forced as i64)
            .put("sequential", self.sequential as i64)
            .put("down_limit", self.limits.down.rate())
            .put("up_limit", self.limits.up.rate())
            .put("added", self.added)
            .put("uploaded", self.uploaded)
            .put("downloaded", self.downloaded)
            .put("trackers", self.trackers.iter().map(|t| Value::from(t.url.as_str())).collect::<Vec<_>>())
            .put("file_wanted", self.file_wanted.iter().map(|w| Value::Int(*w as i64)).collect::<Vec<_>>());
        if self.info.is_some() && self.phase == Phase::Ready {
            d = d.put("have", self.picker.have.as_bytes().to_vec());
            if let Some(s) = &self.storage {
                let stamps: Vec<Value> = s
                    .file_stamps()
                    .into_iter()
                    .map(|(len, mt)| Value::List(vec![Value::Int(len as i64), Value::Int(mt)]))
                    .collect();
                d = d.put("stamps", stamps);
            }
        }
        d.build()
    }

    fn save_resume(&mut self) {
        self.dirty = false;
        let Some(dir) = &self.shared.state_dir else { return };
        let data = bencode::encode(&self.resume_data());
        let _ = write_atomic(&dir.join(format!("{}.resume", hex(&self.info_hash))), &data);
    }

    async fn stop(&mut self, remove: bool, delete_data: bool) {
        self.disconnect_all();
        self.check_generation += 1;
        if !self.paused {
            self.announce_all(Event::Stopped);
        }
        if remove {
            self.shared.chats.forget(self.info_hash);
            if let Some(dir) = &self.shared.state_dir {
                let h = hex(&self.info_hash);
                let _ = std::fs::remove_file(dir.join(format!("{h}.resume")));
                let _ = std::fs::remove_file(dir.join(format!("{h}.torrent")));
            }
        } else {
            self.save_resume();
        }
        if delete_data {
            if let Some(s) = self.storage.clone() {
                // Let piece writes already in flight land first.
                tokio::time::sleep(Duration::from_millis(300)).await;
                let _ = tokio::task::spawn_blocking(move || s.delete_files()).await;
            }
        }
    }

    // ---------------------------------------------------------- snapshot

    /// Bytes done and wanted, per file and in total. O(pieces), so only
    /// redone when something changed or the UI is looking at this torrent.
    fn update_progress(&mut self, with_files: bool) {
        self.prog_dirty = false;
        let Some(info) = self.info.clone() else { return };
        let pl = info.piece_length as u64;
        let (mut done_all, mut wanted_all) = (0u64, 0u64);
        let mut files = Vec::with_capacity(if with_files { info.files.len() } else { 0 });
        for (fi, f) in info.files.iter().enumerate() {
            if f.pad {
                continue;
            }
            let mut done = 0u64;
            if f.length > 0 {
                let first = f.offset / pl;
                let last = (f.offset + f.length - 1) / pl;
                for pi in first..=last {
                    if self.picker.have.get(pi as usize) {
                        let ps = pi * pl;
                        let pe = ps + self.picker.piece_size(pi as u32) as u64;
                        done += pe.min(f.offset + f.length) - ps.max(f.offset);
                    }
                }
            }
            let wanted = self.file_wanted.get(fi).copied().unwrap_or(true);
            if wanted {
                wanted_all += f.length;
                done_all += done;
            }
            if with_files {
                files.push(FileSnap { path: f.path.to_string_lossy().into_owned(), size: f.length, done, wanted });
            }
        }
        self.cached_done = done_all;
        self.cached_wanted = wanted_all;
        if with_files {
            self.file_snaps = files;
        }
    }

    fn publish(&mut self) {
        let detail = *self.shared.detail_for.lock().unwrap() == Some(self.info_hash);
        if self.prog_dirty || detail {
            self.update_progress(detail);
        }
        let info = self.info.as_deref();
        let mut s = Snapshot {
            info_hash: self.info_hash,
            name: self.name.clone(),
            state: self.state(),
            error: self.error.clone(),
            has_metadata: info.is_some(),
            downloaded: self.downloaded,
            uploaded: self.uploaded,
            down_rate: self.down.rate,
            up_rate: self.up.rate,
            peers: self.peers.values().filter(|p| !p.lane).count(),
            // People, like `peers`: a fasT peer's extra lanes don't count again.
            seeds: self.peers.values().filter(|p| !p.lane && p.has.all()).count(),
            incoming: self.peers.values().filter(|p| p.incoming).map(|p| p.id).collect::<HashSet<_>>().len(),
            connecting: self.connecting.len().saturating_sub(self.lane_dials.len()),
            known_peers: self.candidates.len(),
            save_dir: self.save_dir.clone(),
            added: self.added,
            magnet: metainfo::magnet_link(
                &self.info_hash,
                &self.name,
                &[self.trackers.iter().map(|t| t.url.clone()).collect::<Vec<_>>()],
            ),
            web_seeds: self.web_seeds.len(),
            wants_download: !self.paused && self.error.is_none() && !self.complete(),
            stalled: self.slow_since.is_some_and(|t| t.elapsed() > Duration::from_secs(120)),
            check_queued: self.phase == Phase::Checking && self.check_waiting.load(Ordering::Relaxed),
            queued: self.queued,
            forced: self.forced,
            sequential: self.sequential,
            down_limit: self.limits.down.rate(),
            up_limit: self.limits.up.rate(),
            done: self.cached_done,
            wanted: self.cached_wanted,
            ..Default::default()
        };
        if detail {
            s.dht_peers = self.candidates.values().filter(|c| c.source == Source::Dht).count();
            s.pex_peers = self.candidates.values().filter(|c| c.source == Source::Pex).count();
        }
        if let Some(info) = info {
            s.total = info.total_length;
            s.num_pieces = info.num_pieces();
            s.pieces_done = self.picker.have.count();
            s.piece_length = info.piece_length;
            s.private = info.private;
            if detail {
                s.files = self.file_snaps.clone();
            }
            if self.phase == Phase::Checking {
                s.check_progress = self.check_progress.load(Ordering::Relaxed) as f64 / info.num_pieces().max(1) as f64;
            }
            let cells = if detail { info.num_pieces().min(200) } else { 0 };
            for c in 0..cells {
                let a = c * info.num_pieces() / cells;
                let b = ((c + 1) * info.num_pieces() / cells).max(a + 1);
                let have = (a..b).filter(|&i| self.picker.have.get(i)).count();
                s.piece_map.push(have as f32 / (b - a) as f32);
            }
        } else if let Some(mf) = &self.metafetch {
            s.metadata_progress = mf.pieces.iter().filter(|p| p.is_some()).count() as f64 / mf.pieces.len() as f64;
        }
        if !detail {
            let _ = self.snap_tx.send(Arc::new(s));
            return;
        }
        let now = Instant::now();
        s.trackers = self
            .trackers
            .iter()
            .map(|t| TrackerSnap {
                url: t.url.clone(),
                status: t.status.clone(),
                seeders: t.seeders,
                leechers: t.leechers,
                peers: t.peers,
                next_in: (!t.busy && self.active()).then(|| t.next.saturating_duration_since(now)),
            })
            .collect();
        let n = self.picker.num.max(1);
        // Extra lanes show as part of their peer's row.
        let mut lanes: HashMap<Hash, (u32, u64, u64, u64, u64)> = HashMap::new();
        for p in self.peers.values().filter(|p| p.lane) {
            let e = lanes.entry(p.id).or_default();
            *e = (e.0 + 1, e.1 + p.down.rate, e.2 + p.up.rate, e.3 + p.downloaded, e.4 + p.uploaded);
        }
        let mut peers: Vec<PeerSnap> = self
            .peers
            .iter()
            .filter(|(_, p)| !p.lane)
            .map(|(&key, p)| {
                let extra = lanes.get(&p.id).copied().unwrap_or_default();
                let mut flags = String::new();
                if !p.peer_choking && p.am_interested {
                    flags.push('D');
                } else if p.am_interested {
                    flags.push('d');
                }
                if !p.am_choking && p.peer_interested {
                    flags.push('U');
                } else if p.peer_interested {
                    flags.push('u');
                }
                if p.incoming {
                    flags.push('I');
                }
                if p.encrypted {
                    flags.push('E');
                }
                if p.utp {
                    flags.push('P');
                }
                if p.fast.is_some() {
                    flags.push('F');
                }
                if p.snubbed {
                    flags.push('S');
                }
                if extra.0 > 0 {
                    flags.push('L');
                }
                PeerSnap {
                    key,
                    can_chat: p.chat_ok && self.shared.chat_offered(),
                    chat: p.chat,
                    who: crate::chat::who(&p.chat_name, &p.addr),
                    name: p.chat_name.clone(),
                    about: p.chat_about.clone(),
                    connected_for: p.since.elapsed(),
                    addr: p.addr.to_string(),
                    client: p.client.clone(),
                    flags,
                    progress: p.has.count() as f64 / n as f64,
                    down_rate: p.down.rate + extra.1,
                    up_rate: p.up.rate + extra.2,
                    downloaded: p.downloaded + extra.3,
                    uploaded: p.uploaded + extra.4,
                }
            })
            .collect();
        for w in &self.web_seeds {
            let host = w.url.split("://").nth(1).unwrap_or(&w.url).split('/').next().unwrap_or("").to_string();
            peers.push(PeerSnap {
                key: 0,
                can_chat: false,
                chat: crate::chat::State::None,
                who: String::new(),
                name: String::new(),
                about: String::new(),
                connected_for: Duration::ZERO,
                addr: format!("web {host}"),
                client: format!("web seed ({})", w.status),
                flags: if w.busy { "W".into() } else { String::new() },
                progress: 1.0,
                down_rate: w.down.rate,
                up_rate: 0,
                downloaded: w.downloaded,
                uploaded: 0,
            });
        }
        peers.sort_by(|a, b| (b.down_rate + b.up_rate).cmp(&(a.down_rate + a.up_rate)).then(a.addr.cmp(&b.addr)));
        s.peer_list = peers;
        let _ = self.snap_tx.send(Arc::new(s));
    }
}

/// BEP 19: single-file torrents fetch the URL itself (or URL + name when it
/// ends in '/'); multi-file torrents fetch URL/name/path/to/file.
fn webseed_url(base: &str, info: &Info, file: usize) -> String {
    let enc = |p: &std::path::Path| {
        p.components().map(|c| metainfo::percent_encode(c.as_os_str().to_string_lossy().as_bytes())).collect::<Vec<_>>().join("/")
    };
    if !info.multi_file {
        if base.ends_with('/') { format!("{base}{}", enc(std::path::Path::new(&info.name))) } else { base.to_string() }
    } else {
        let sep = if base.ends_with('/') { "" } else { "/" };
        format!("{base}{sep}{}", enc(&info.files[file].path))
    }
}

/// Fetch a piece's byte ranges with HTTP Range requests. `None` URLs are
/// padding and come back as zeros.
async fn fetch_ranges(http: &reqwest::Client, segs: Vec<(Option<String>, u64, usize)>, size: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(size);
    for (url, off, len) in segs {
        let Some(url) = url else {
            out.resize(out.len() + len, 0);
            continue;
        };
        let resp = http
            .get(&url)
            .header("Range", format!("bytes={}-{}", off, off + len as u64 - 1))
            .timeout(Duration::from_secs(90))
            .send()
            .await
            .map_err(|e| if e.is_timeout() { "timed out".to_string() } else { "could not connect".to_string() })?;
        let status = resp.status().as_u16();
        match status {
            206 => {
                let body = crate::tracker::body_capped(resp, len).await?;
                if body.len() != len {
                    return Err(format!("got {} bytes, wanted {len}", body.len()));
                }
                out.extend_from_slice(&body);
            }
            200 => {
                // Server ignored the range; only accept small files.
                if resp.content_length().is_some_and(|l| l > (off + len as u64).max(4 << 20)) {
                    return Err("server does not support range requests".into());
                }
                let body = crate::tracker::body_capped(resp, (off as usize + len).max(4 << 20)).await?;
                let (a, b) = (off as usize, off as usize + len);
                if body.len() < b {
                    return Err("file on server is too short".into());
                }
                out.extend_from_slice(&body[a..b]);
            }
            s => return Err(format!("HTTP {s}")),
        }
    }
    Ok(out)
}

pub fn write_atomic(path: &std::path::Path, data: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, data)?;
    std::fs::rename(&tmp, path)
}

/// Read a resume file back.
pub fn parse_resume(v: &Value) -> Resume {
    Resume {
        have: v.bytes("have").map(|b| b.to_vec()),
        stamps: v
            .get("stamps")
            .and_then(Value::as_list)
            .unwrap_or(&[])
            .iter()
            .map(|s| {
                let l = s.as_list().unwrap_or(&[]);
                (
                    l.first().and_then(Value::as_int).unwrap_or(0) as u64,
                    l.get(1).and_then(Value::as_int).unwrap_or(0),
                )
            })
            .collect(),
        uploaded: v.int("uploaded").unwrap_or(0) as u64,
        downloaded: v.int("downloaded").unwrap_or(0) as u64,
        paused: v.int("paused") == Some(1),
        added: v.int("added").unwrap_or(0) as u64,
        forced: v.int("forced") == Some(1),
        sequential: v.int("sequential") == Some(1),
        down_limit: v.int("down_limit").unwrap_or(0).max(0) as u64,
        up_limit: v.int("up_limit").unwrap_or(0).max(0) as u64,
        trackers: v
            .get("trackers")
            .and_then(Value::as_list)
            .unwrap_or(&[])
            .iter()
            .filter_map(|t| t.as_str().map(str::to_string))
            .collect(),
        file_wanted: v
            .get("file_wanted")
            .and_then(Value::as_list)
            .unwrap_or(&[])
            .iter()
            .map(|w| w.as_int() != Some(0))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn picker(num: usize, piece_length: u32) -> Picker {
        let mut need = Bitfield::new(num);
        (0..num).for_each(|i| need.set(i));
        Picker {
            num,
            piece_length,
            total: num as u64 * piece_length as u64,
            have: Bitfield::new(num),
            need,
            started: Bitfield::new(num),
            availability: vec![1; num],
            ..Default::default()
        }
    }

    fn all(num: usize) -> Bitfield {
        let mut b = Bitfield::new(num);
        (0..num).for_each(|i| b.set(i));
        b
    }

    #[test]
    fn picker_hands_out_each_block_once() {
        let mut p = picker(100, 4 * BLOCK);
        let has = all(100);
        let mine = HashSet::new();
        let mut seen = HashSet::new();
        while let Some((i, begin, len)) = p.pick(&has, &mine, false) {
            assert_eq!(len, BLOCK);
            assert!(seen.insert((i, begin)), "block {i}/{begin} handed out twice");
        }
        assert_eq!(seen.len(), 400);
        assert!(p.all_started());
        // Blocks given back are handed out again, and only those.
        p.release(17, 2 * BLOCK);
        p.release(80, 0);
        let mut again: Vec<(u32, u32)> = std::iter::from_fn(|| p.pick(&has, &mine, false).map(|b| (b.0, b.1))).collect();
        again.sort();
        assert_eq!(again, vec![(17, 2 * BLOCK), (80, 0)]);
        // Endgame: a second request for blocks already out, not a third
        // while there are this many.
        let extra = std::iter::from_fn(|| p.pick(&has, &mine, true)).count();
        assert_eq!(extra, 400);
    }

    #[test]
    fn endgame_asks_more_peers_for_the_last_blocks() {
        let mut p = picker(4, 4 * BLOCK);
        let has = all(4);
        let mine = HashSet::new();
        assert_eq!(std::iter::from_fn(|| p.pick(&has, &mine, false)).count(), 16);
        assert_eq!(std::iter::from_fn(|| p.pick(&has, &mine, true)).count(), 16 * (LAST_COPIES as usize - 1));
    }

    #[test]
    fn picker_prefers_rare_pieces() {
        let mut p = picker(5000, BLOCK);
        p.availability = vec![5; 5000];
        p.availability[3777] = 2;
        let has = all(5000);
        assert_eq!(p.choose_new(Some(&has)), Some(3777));
        p.add_partial(3777, Partial::new(BLOCK, 1));
        // The rest are equal: any will do, but not the one already started.
        let i = p.choose_new(Some(&has)).unwrap();
        assert_ne!(i, 3777);
        // Peers leave: a piece only one peer has now comes first.
        for _ in 0..4 {
            p.avail_sub(12);
        }
        assert_eq!(p.choose_new(Some(&has)), Some(12));
        // Only what this peer has.
        let mut some = Bitfield::new(5000);
        some.set(4321);
        assert_eq!(p.choose_new(Some(&some)), Some(4321));
        // A piece given up can start again.
        p.take_partial(3777);
        p.unstart(3777);
        assert_eq!(p.choose_new(Some(&has)), Some(12));
        p.add_partial(12, Partial::new(BLOCK, 1));
        assert_eq!(p.choose_new(Some(&has)), Some(3777));
    }

    #[test]
    fn picker_in_order_when_sequential() {
        let mut p = picker(64, BLOCK);
        p.sequential = true;
        let has = all(64);
        p.need.clear(0);
        assert_eq!(p.choose_new(Some(&has)), Some(1));
        p.add_partial(1, Partial::new(BLOCK, 1));
        assert_eq!(p.choose_new(Some(&has)), Some(2));
    }
}
