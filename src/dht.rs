//! Mainline DHT (BEP 5), IPv4. Finds peers for an info hash without a
//! tracker, and answers other nodes' queries so we are a good citizen.

use crate::bencode::{self, Value, dict};
use crate::metainfo::{Hash, sha1};
use crate::tracker::parse_compact_v4;
use rand::Rng;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};

const K: usize = 8;
const ALPHA: usize = 6;
const QUERY_TIMEOUT: Duration = Duration::from_secs(4);
/// A lookup asks the next node when one hasn't answered for this long; the
/// answer still counts if it comes.
const SLOW_QUERY: Duration = Duration::from_millis(1000);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(40);
const ROUTERS: &[&str] = &[
    "router.bittorrent.com:6881",
    "router.utorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "dht.libtorrent.org:25401",
];

#[derive(Clone)]
pub struct Dht {
    tx: mpsc::UnboundedSender<Cmd>,
    nodes: Arc<AtomicUsize>,
    pub id: Hash,
}

enum Cmd {
    GetPeers { info_hash: Hash, port: Option<u16>, out: mpsc::UnboundedSender<Vec<SocketAddr>> },
    AddNode(SocketAddr),
    Export(oneshot::Sender<Vec<SocketAddr>>),
}

impl Dht {
    /// Start the node in the background. It sends on `sock`, which it
    /// shares with uTP, and gets the packets meant for it on `incoming`.
    pub fn start(
        sock: Arc<UdpSocket>,
        incoming: mpsc::Receiver<(Vec<u8>, SocketAddr)>,
        id: Option<Hash>,
        saved_nodes: Vec<SocketAddr>,
    ) -> Dht {
        let id = id.unwrap_or_else(|| rand::thread_rng().r#gen());
        let (tx, rx) = mpsc::unbounded_channel();
        let nodes = Arc::new(AtomicUsize::new(0));
        let node = Node::new(id, sock, nodes.clone());
        tokio::spawn(node.run(rx, incoming, saved_nodes));
        Dht { tx, nodes, id }
    }

    /// Look up peers; they arrive in batches on the returned channel, which
    /// closes when the lookup ends. With `port`, we also announce ourselves.
    pub fn get_peers(&self, info_hash: Hash, port: Option<u16>) -> mpsc::UnboundedReceiver<Vec<SocketAddr>> {
        let (out, rx) = mpsc::unbounded_channel();
        let _ = self.tx.send(Cmd::GetPeers { info_hash, port, out });
        rx
    }

    pub fn add_node(&self, addr: SocketAddr) {
        let _ = self.tx.send(Cmd::AddNode(addr));
    }

    pub fn node_count(&self) -> usize {
        self.nodes.load(Ordering::Relaxed)
    }

    pub async fn export_nodes(&self) -> Vec<SocketAddr> {
        let (tx, rx) = oneshot::channel();
        let _ = self.tx.send(Cmd::Export(tx));
        rx.await.unwrap_or_default()
    }
}

fn distance(a: &Hash, b: &Hash) -> Hash {
    let mut d = [0u8; 20];
    for i in 0..20 {
        d[i] = a[i] ^ b[i];
    }
    d
}

fn compact_node(id: &Hash, addr: &SocketAddr) -> Option<Vec<u8>> {
    match addr {
        SocketAddr::V4(a) => {
            let mut v = id.to_vec();
            v.extend_from_slice(&a.ip().octets());
            v.extend_from_slice(&a.port().to_be_bytes());
            Some(v)
        }
        _ => None,
    }
}

fn parse_nodes(b: &[u8]) -> Vec<(Hash, SocketAddr)> {
    b.chunks_exact(26)
        .map(|c| {
            let id: Hash = c[..20].try_into().unwrap();
            let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(c[20], c[21], c[22], c[23]), u16::from_be_bytes([c[24], c[25]])));
            (id, addr)
        })
        .filter(|(_, a)| a.port() != 0 && !a.ip().is_unspecified())
        .collect()
}

#[derive(Clone)]
struct Entry {
    id: Hash,
    addr: SocketAddr,
    last_seen: Instant,
    fails: u32,
}

struct Table {
    own: Hash,
    buckets: Vec<Vec<Entry>>,
}

impl Table {
    fn bucket(&self, id: &Hash) -> usize {
        let d = distance(&self.own, id);
        let mut lz = 0;
        for b in d {
            if b == 0 {
                lz += 8;
            } else {
                lz += b.leading_zeros() as usize;
                break;
            }
        }
        lz.min(159)
    }

    fn insert(&mut self, id: Hash, addr: SocketAddr) {
        if id == self.own {
            return;
        }
        let b = self.bucket(&id);
        let bucket = &mut self.buckets[b];
        if let Some(e) = bucket.iter_mut().find(|e| e.id == id || e.addr == addr) {
            e.id = id;
            e.addr = addr;
            e.last_seen = Instant::now();
            e.fails = 0;
            return;
        }
        let entry = Entry { id, addr, last_seen: Instant::now(), fails: 0 };
        if bucket.len() < K {
            bucket.push(entry);
            return;
        }
        // Replace a node that stopped answering or that we have not heard from in a while.
        if let Some(worst) = bucket
            .iter_mut()
            .filter(|e| e.fails > 0 || e.last_seen.elapsed() > Duration::from_secs(15 * 60))
            .max_by_key(|e| (e.fails, e.last_seen.elapsed()))
        {
            *worst = entry;
        }
    }

    fn fail(&mut self, addr: &SocketAddr) {
        for bucket in &mut self.buckets {
            if let Some(pos) = bucket.iter().position(|e| &e.addr == addr) {
                bucket[pos].fails += 1;
                if bucket[pos].fails >= 3 {
                    bucket.remove(pos);
                }
                return;
            }
        }
    }

    fn closest(&self, target: &Hash, n: usize) -> Vec<Entry> {
        let mut all: Vec<&Entry> = self.buckets.iter().flatten().filter(|e| e.fails < 2).collect();
        all.sort_by_key(|e| distance(&e.id, target));
        all.into_iter().take(n).cloned().collect()
    }

    fn len(&self) -> usize {
        self.buckets.iter().map(Vec::len).sum()
    }
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum NState {
    New,
    Asked,
    /// Asked, and taking so long that it no longer holds a slot.
    Slow,
    Answered,
    Failed,
}

struct LNode {
    addr: SocketAddr,
    state: NState,
    token: Option<Vec<u8>>,
}

struct Lookup {
    target: Hash,
    get_peers: bool,
    announce_port: Option<u16>,
    out: Option<mpsc::UnboundedSender<Vec<SocketAddr>>>,
    /// Keyed by (distance, address) so nodes with unknown ids can sit at the end.
    nodes: BTreeMap<(Hash, SocketAddr), LNode>,
    seen: HashSet<SocketAddr>,
    peers: HashSet<SocketAddr>,
    inflight: usize,
    started: Instant,
}

enum Pending {
    Ping,
    Lookup(u64, (Hash, SocketAddr)),
    Announce,
}

struct Node {
    id: Hash,
    sock: Arc<UdpSocket>,
    table: Table,
    count: Arc<AtomicUsize>,
    pending: HashMap<u16, (SocketAddr, Instant, Pending)>,
    next_tid: u16,
    lookups: HashMap<u64, Lookup>,
    next_lookup: u64,
    secret: [u8; 16],
    old_secret: [u8; 16],
    stored: HashMap<Hash, Vec<(SocketAddr, Instant)>>,
    routers: Vec<SocketAddr>,
    /// Queries per address this second: answers are bigger than questions,
    /// so we mustn't become a megaphone for someone faking a victim's address.
    asked: HashMap<std::net::IpAddr, u32>,
    asked_second: Instant,
}

impl Node {
    fn new(id: Hash, sock: Arc<UdpSocket>, count: Arc<AtomicUsize>) -> Self {
        let secret = rand::thread_rng().r#gen();
        Node {
            id,
            sock,
            table: Table { own: id, buckets: vec![Vec::new(); 160] },
            count,
            asked: HashMap::new(),
            asked_second: Instant::now(),
            pending: HashMap::new(),
            next_tid: rand::thread_rng().r#gen(),
            lookups: HashMap::new(),
            next_lookup: 1,
            secret,
            old_secret: secret,
            stored: HashMap::new(),
            routers: Vec::new(),
        }
    }

    async fn run(
        mut self,
        mut rx: mpsc::UnboundedReceiver<Cmd>,
        mut incoming: mpsc::Receiver<(Vec<u8>, SocketAddr)>,
        saved: Vec<SocketAddr>,
    ) {
        // Look the routers up in the background, all at once. Lookups wait
        // until we know somebody to ask: a router, or a node from last time.
        let (routers_tx, mut routers) = mpsc::unbounded_channel::<Vec<SocketAddr>>();
        for r in ROUTERS {
            let tx = routers_tx.clone();
            tokio::spawn(async move {
                if let Ok(Ok(addrs)) = tokio::time::timeout(Duration::from_secs(10), tokio::net::lookup_host(r)).await {
                    let _ = tx.send(addrs.filter(|a| a.is_ipv4()).take(2).collect());
                }
            });
        }
        drop(routers_tx);
        let mut resolving = true;
        let mut waiting: Vec<Cmd> = vec![];
        let mut started = false;
        for a in saved.into_iter().take(200) {
            self.ping(a);
        }
        let own = self.id;

        let mut slow = tokio::time::interval(Duration::from_millis(250));
        slow.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        let mut ticks = 0u64;
        loop {
            if !started && (self.table.len() >= K || !self.routers.is_empty() || !resolving) {
                started = true;
                self.start_lookup(own, false, None, None);
                for c in waiting.drain(..) {
                    if let Cmd::GetPeers { info_hash, port, out } = c {
                        self.start_lookup(info_hash, true, port, Some(out));
                    }
                }
            }
            tokio::select! {
                r = routers.recv(), if resolving => match r {
                    Some(r) => self.add_routers(r),
                    None => resolving = false,
                },
                _ = slow.tick() => self.pass_slow(),
                p = incoming.recv() => match p {
                    Some((data, from)) => self.on_packet(&data, from),
                    None => return,
                },
                cmd = rx.recv() => match cmd {
                    None => return,
                    Some(c @ Cmd::GetPeers { .. }) if !started => waiting.push(c),
                    Some(Cmd::GetPeers { info_hash, port, out }) => self.start_lookup(info_hash, true, port, Some(out)),
                    Some(Cmd::AddNode(a)) => if a.is_ipv4() { self.ping(a) },
                    Some(Cmd::Export(tx)) => {
                        let nodes = self.table.buckets.iter().flatten().filter(|e| e.fails == 0).map(|e| e.addr).collect();
                        let _ = tx.send(nodes);
                    }
                },
                _ = tick.tick() => {
                    ticks += 1;
                    self.expire();
                    if ticks % 300 == 0 {
                        self.old_secret = self.secret;
                        self.secret = rand::thread_rng().r#gen();
                        let cutoff = Duration::from_secs(30 * 60);
                        self.stored.retain(|_, v| { v.retain(|(_, t)| t.elapsed() < cutoff); !v.is_empty() });
                    }
                    // Keep the table filled.
                    if ticks % 120 == 0 || (self.table.len() < 20 && ticks % 15 == 0) {
                        let mut target = self.id;
                        let r: [u8; 18] = rand::thread_rng().r#gen();
                        target[2..].copy_from_slice(&r);
                        self.start_lookup(target, false, None, None);
                    }
                    self.count.store(self.table.len(), Ordering::Relaxed);
                }
            }
        }
    }

    /// Some of the routers are often dead, so lookups that started with the
    /// first one to resolve get the others as they come in.
    fn add_routers(&mut self, addrs: Vec<SocketAddr>) {
        let mut touched = vec![];
        for (id, l) in self.lookups.iter_mut().filter(|(_, l)| l.nodes.len() < K) {
            for &a in &addrs {
                if l.seen.insert(a) {
                    l.nodes.insert(([0xff; 20], a), LNode { addr: a, state: NState::New, token: None });
                }
            }
            touched.push(*id);
        }
        self.routers.extend(addrs);
        for id in touched {
            self.advance(id);
        }
    }

    fn tid(&mut self) -> u16 {
        self.next_tid = self.next_tid.wrapping_add(1);
        self.next_tid
    }

    fn send_query(&mut self, addr: SocketAddr, q: &str, args: Value, kind: Pending) {
        let tid = self.tid();
        let msg = dict()
            .put("t", tid.to_be_bytes().to_vec())
            .put("y", "q")
            .put("q", q)
            .put("a", args)
            .put("v", b"FA01".to_vec())
            .build();
        self.pending.insert(tid, (addr, Instant::now(), kind));
        let _ = self.sock.try_send_to(&bencode::encode(&msg), addr);
    }

    fn ping(&mut self, addr: SocketAddr) {
        let args = dict().put("id", self.id.to_vec()).build();
        self.send_query(addr, "ping", args, Pending::Ping);
    }

    fn start_lookup(&mut self, target: Hash, get_peers: bool, port: Option<u16>, out: Option<mpsc::UnboundedSender<Vec<SocketAddr>>>) {
        let id = self.next_lookup;
        self.next_lookup += 1;
        let mut l = Lookup {
            target,
            get_peers,
            announce_port: port,
            out,
            nodes: BTreeMap::new(),
            seen: HashSet::new(),
            peers: HashSet::new(),
            inflight: 0,
            started: Instant::now(),
        };
        for e in self.table.closest(&target, 16) {
            l.seen.insert(e.addr);
            l.nodes.insert((distance(&e.id, &target), e.addr), LNode { addr: e.addr, state: NState::New, token: None });
        }
        if l.nodes.len() < K {
            for r in &self.routers {
                if l.seen.insert(*r) {
                    l.nodes.insert(([0xff; 20], *r), LNode { addr: *r, state: NState::New, token: None });
                }
            }
        }
        self.lookups.insert(id, l);
        self.advance(id);
    }

    fn advance(&mut self, id: u64) {
        let Some(l) = self.lookups.get_mut(&id) else { return };
        let mut to_ask = vec![];
        let mut considered = 0;
        let mut closest_done = true;
        for (key, n) in l.nodes.iter_mut() {
            if n.state == NState::Failed {
                continue;
            }
            considered += 1;
            if considered > K * 2 {
                break;
            }
            match n.state {
                NState::New => {
                    closest_done = false;
                    if l.inflight + to_ask.len() < ALPHA {
                        n.state = NState::Asked;
                        to_ask.push((*key, n.addr));
                    }
                }
                NState::Asked | NState::Slow => closest_done = false,
                _ => {}
            }
        }
        let finished = (closest_done && l.inflight == 0 && to_ask.is_empty()) || l.started.elapsed() > LOOKUP_TIMEOUT;
        if finished {
            self.finish_lookup(id);
            return;
        }
        let (target, get_peers) = (l.target, l.get_peers);
        for (key, addr) in to_ask {
            self.lookups.get_mut(&id).unwrap().inflight += 1;
            let args = if get_peers {
                dict().put("id", self.id.to_vec()).put("info_hash", target.to_vec()).build()
            } else {
                dict().put("id", self.id.to_vec()).put("target", target.to_vec()).build()
            };
            self.send_query(addr, if get_peers { "get_peers" } else { "find_node" }, args, Pending::Lookup(id, key));
        }
    }

    fn finish_lookup(&mut self, id: u64) {
        let Some(l) = self.lookups.remove(&id) else { return };
        if let Some(port) = l.announce_port {
            let targets: Vec<(SocketAddr, Vec<u8>)> = l
                .nodes
                .values()
                .filter(|n| n.state == NState::Answered && n.token.is_some())
                .take(K)
                .map(|n| (n.addr, n.token.clone().unwrap()))
                .collect();
            for (addr, token) in targets {
                let args = dict()
                    .put("id", self.id.to_vec())
                    .put("info_hash", l.target.to_vec())
                    .put("port", port)
                    .put("implied_port", 0i64)
                    .put("token", token)
                    .build();
                self.send_query(addr, "announce_peer", args, Pending::Announce);
            }
        }
        // Dropping `out` tells the torrent the lookup is over.
    }

    /// Lookups stop holding a slot for nodes that are slow to answer.
    fn pass_slow(&mut self) {
        let mut touched = HashSet::new();
        for (_, at, kind) in self.pending.values() {
            let Pending::Lookup(id, key) = kind else { continue };
            if at.elapsed() < SLOW_QUERY {
                continue;
            }
            let Some(l) = self.lookups.get_mut(id) else { continue };
            if let Some(n) = l.nodes.get_mut(key).filter(|n| n.state == NState::Asked) {
                n.state = NState::Slow;
                l.inflight = l.inflight.saturating_sub(1);
                touched.insert(*id);
            }
        }
        for id in touched {
            self.advance(id);
        }
    }

    fn expire(&mut self) {
        let now = Instant::now();
        let expired: Vec<u16> =
            self.pending.iter().filter(|(_, (_, t, _))| now.duration_since(*t) > QUERY_TIMEOUT).map(|(k, _)| *k).collect();
        for tid in expired {
            let (addr, _, kind) = self.pending.remove(&tid).unwrap();
            self.table.fail(&addr);
            if let Pending::Lookup(id, key) = kind {
                if let Some(l) = self.lookups.get_mut(&id) {
                    if let Some(n) = l.nodes.get_mut(&key) {
                        if n.state == NState::Asked {
                            l.inflight = l.inflight.saturating_sub(1);
                        }
                        n.state = NState::Failed;
                    }
                }
                self.advance(id);
            }
        }
        let stale: Vec<u64> =
            self.lookups.iter().filter(|(_, l)| l.started.elapsed() > LOOKUP_TIMEOUT).map(|(k, _)| *k).collect();
        for id in stale {
            self.finish_lookup(id);
        }
    }

    fn on_packet(&mut self, data: &[u8], from: SocketAddr) {
        let Ok(v) = bencode::decode(data) else { return };
        match v.str("y") {
            Some("q") => self.on_query(&v, from),
            Some("r") | Some("e") => self.on_reply(&v, from),
            _ => {}
        }
    }

    fn on_reply(&mut self, v: &Value, from: SocketAddr) {
        let Some(t) = v.bytes("t").filter(|t| t.len() == 2) else { return };
        let tid = u16::from_be_bytes([t[0], t[1]]);
        let Some((addr, _, kind)) = self.pending.remove(&tid) else { return };
        if addr != from {
            self.pending.insert(tid, (addr, Instant::now(), kind));
            return;
        }
        let r = v.get("r");
        let rid: Option<Hash> = r.and_then(|r| r.bytes("id")).and_then(|b| b.try_into().ok());
        if let Some(id) = rid {
            self.table.insert(id, from);
        }
        let Pending::Lookup(lid, key) = kind else { return };
        let Some(l) = self.lookups.get_mut(&lid) else { return };
        if l.nodes.get(&key).is_some_and(|n| n.state == NState::Asked) {
            l.inflight = l.inflight.saturating_sub(1);
        }
        let Some(r) = r else {
            if let Some(n) = l.nodes.get_mut(&key) {
                n.state = NState::Failed;
            }
            self.advance(lid);
            return;
        };
        // Re-key nodes whose id we did not know (bootstrap routers).
        let mut node = l.nodes.remove(&key).unwrap_or(LNode { addr: from, state: NState::Asked, token: None });
        node.state = NState::Answered;
        node.token = r.bytes("token").map(|t| t.to_vec());
        let new_key = match rid {
            Some(id) if key.0 == [0xff; 20] => (distance(&id, &l.target), from),
            _ => key,
        };
        l.nodes.insert(new_key, node);

        if let Some(nodes) = r.bytes("nodes") {
            for (id, addr) in parse_nodes(nodes) {
                if l.seen.len() < 2000 && l.seen.insert(addr) {
                    l.nodes.insert((distance(&id, &l.target), addr), LNode { addr, state: NState::New, token: None });
                }
            }
        }
        if let Some(values) = r.get("values").and_then(Value::as_list) {
            let mut batch = vec![];
            for v in values {
                if let Some(b) = v.as_bytes() {
                    for p in parse_compact_v4(b) {
                        if l.peers.insert(p) {
                            batch.push(p);
                        }
                    }
                }
            }
            if !batch.is_empty() {
                if let Some(out) = &l.out {
                    let _ = out.send(batch);
                }
            }
        }
        self.advance(lid);
    }

    fn token_for(&self, ip: &IpAddr, secret: &[u8; 16]) -> Vec<u8> {
        let mut d = secret.to_vec();
        match ip {
            IpAddr::V4(a) => d.extend_from_slice(&a.octets()),
            IpAddr::V6(a) => d.extend_from_slice(&a.octets()),
        }
        sha1(&d)[..8].to_vec()
    }

    fn on_query(&mut self, v: &Value, from: SocketAddr) {
        if self.asked_second.elapsed() >= Duration::from_secs(1) || self.asked.len() > 50_000 {
            self.asked.clear();
            self.asked_second = Instant::now();
        }
        let n = self.asked.entry(from.ip()).or_insert(0);
        *n += 1;
        if *n > 20 {
            return; // more than any honest node asks
        }
        let (Some(t), Some(q), Some(a)) = (v.bytes("t"), v.str("q"), v.get("a")) else { return };
        let Some(qid) = a.bytes("id").and_then(|b| <Hash>::try_from(b).ok()) else { return };
        let mut r = dict().put("id", self.id.to_vec());
        let closest_nodes = |table: &Table, target: &Hash| -> Vec<u8> {
            table.closest(target, K).iter().filter_map(|e| compact_node(&e.id, &e.addr)).flatten().collect()
        };
        match q {
            "ping" => {}
            "find_node" => {
                let Some(target) = a.bytes("target").and_then(|b| <Hash>::try_from(b).ok()) else { return };
                r = r.put("nodes", closest_nodes(&self.table, &target));
            }
            "get_peers" => {
                let Some(ih) = a.bytes("info_hash").and_then(|b| <Hash>::try_from(b).ok()) else { return };
                r = r.put("token", self.token_for(&from.ip(), &self.secret));
                match self.stored.get(&ih) {
                    Some(list) if !list.is_empty() => {
                        let values: Vec<Value> = list
                            .iter()
                            .take(50)
                            .filter_map(|(a, _)| match a {
                                SocketAddr::V4(a) => {
                                    let mut c = a.ip().octets().to_vec();
                                    c.extend_from_slice(&a.port().to_be_bytes());
                                    Some(Value::Bytes(c))
                                }
                                _ => None,
                            })
                            .collect();
                        r = r.put("values", values);
                    }
                    _ => r = r.put("nodes", closest_nodes(&self.table, &ih)),
                }
            }
            "announce_peer" => {
                let Some(ih) = a.bytes("info_hash").and_then(|b| <Hash>::try_from(b).ok()) else { return };
                let token = a.bytes("token").unwrap_or(&[]);
                if token != self.token_for(&from.ip(), &self.secret).as_slice()
                    && token != self.token_for(&from.ip(), &self.old_secret).as_slice()
                {
                    self.send_error(t, from, 203, "bad token");
                    return;
                }
                let port = if a.int("implied_port") == Some(1) { from.port() } else { a.int("port").unwrap_or(0) as u16 };
                if port != 0 && (self.stored.len() < 2000 || self.stored.contains_key(&ih)) {
                    let peer = SocketAddr::new(from.ip(), port);
                    let list = self.stored.entry(ih).or_default();
                    list.retain(|(p, _)| *p != peer);
                    if list.len() < 100 {
                        list.push((peer, Instant::now()));
                    }
                }
            }
            _ => {
                self.send_error(t, from, 204, "method unknown");
                return;
            }
        }
        self.table.insert(qid, from);
        let msg = dict().put("t", t.to_vec()).put("y", "r").put("r", r).put("v", b"FA01".to_vec()).build();
        let _ = self.sock.try_send_to(&bencode::encode(&msg), from);
    }

    fn send_error(&self, t: &[u8], to: SocketAddr, code: i64, msg: &str) {
        let m = dict().put("t", t.to_vec()).put("y", "e").put("e", vec![Value::Int(code), Value::from(msg)]).build();
        let _ = self.sock.try_send_to(&bencode::encode(&m), to);
    }
}
