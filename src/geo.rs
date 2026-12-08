//! Where peers are: their country and network (usually the ISP), from DB-IP's
//! free "lite" databases in the MaxMind DB format. fasT downloads them about
//! once a month; lookups happen on this computer, so peer addresses are never
//! sent anywhere.
//!
//! IP data by DB-IP.com (https://db-ip.com), licensed under CC BY 4.0.

use anyhow::{Context, Result, bail};
use std::cell::Cell;
use std::collections::HashMap;
use std::io::Read;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

/// The two databases, by the name DB-IP gives them.
const KINDS: [&str; 2] = ["country", "asn"];
/// Download caps: today's files are about 5 MB packed and 10 MB unpacked.
const MAX_PACKED: usize = 64 << 20;
const MAX_UNPACKED: usize = 256 << 20;
/// Files older than this are fetched again (DB-IP publishes monthly).
const MAX_AGE: Duration = Duration::from_secs(30 * 24 * 3600);
const DOWNLOADS: &str = "https://download.db-ip.com/free";

// ------------------------------------------------------------ the format

/// A value from the database's data section.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Map(Vec<(String, Value)>),
    Array(Vec<Value>),
    Str(String),
    UInt(u64),
    Int(i64),
    Double(f64),
    Bool(bool),
    Bytes(Vec<u8>),
}

impl Value {
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Map(m) => m.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }
    pub fn path(&self, keys: &[&str]) -> Option<&Value> {
        keys.iter().try_fold(self, |v, k| v.get(k))
    }
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Value::UInt(n) => Some(*n),
            Value::Int(n) => u64::try_from(*n).ok(),
            _ => None,
        }
    }
}

fn be(b: &[u8]) -> usize {
    b.iter().fold(0usize, |n, &x| (n << 8) | x as usize)
}

/// Reads values from a data section. Pointers are offsets into `buf`.
struct Decoder<'a> {
    buf: &'a [u8],
    /// Values left to decode, so a damaged file cannot make a lookup run away.
    budget: Cell<u32>,
}

impl Decoder<'_> {
    fn new(buf: &[u8]) -> Decoder<'_> {
        Decoder { buf, budget: Cell::new(50_000) }
    }
    fn byte(&self, at: usize) -> Result<u8> {
        self.buf.get(at).copied().context("damaged record")
    }
    fn bytes(&self, at: usize, n: usize) -> Result<&[u8]> {
        at.checked_add(n).and_then(|end| self.buf.get(at..end)).context("damaged record")
    }

    /// The value at `at`, and where the next one starts.
    fn decode(&self, at: usize, depth: u32) -> Result<(Value, usize)> {
        if depth > 32 || self.budget.get() == 0 {
            bail!("damaged record");
        }
        self.budget.set(self.budget.get() - 1);
        let ctrl = self.byte(at)?;
        let mut p = at + 1;
        let mut kind = ctrl >> 5;
        if kind == 1 {
            // A pointer to a value stored once and shared.
            let small = (ctrl & 7) as usize;
            let (target, len) = match (ctrl >> 3) & 3 {
                0 => ((small << 8) | self.byte(p)? as usize, 1),
                1 => (((small << 16) | be(self.bytes(p, 2)?)) + 2048, 2),
                2 => (((small << 24) | be(self.bytes(p, 3)?)) + 526_336, 3),
                _ => (be(self.bytes(p, 4)?), 4),
            };
            let (v, _) = self.decode(target, depth + 1)?;
            return Ok((v, p + len));
        }
        if kind == 0 {
            kind = 7 + self.byte(p)?;
            p += 1;
        }
        let mut size = (ctrl & 0x1f) as usize;
        match size {
            29 => {
                size = 29 + self.byte(p)? as usize;
                p += 1;
            }
            30 => {
                size = 285 + be(self.bytes(p, 2)?);
                p += 2;
            }
            31 => {
                size = 65_821 + be(self.bytes(p, 3)?);
                p += 3;
            }
            _ => {}
        }
        Ok(match kind {
            2 => (Value::Str(String::from_utf8_lossy(self.bytes(p, size)?).into_owned()), p + size),
            3 if size == 8 => (Value::Double(f64::from_be_bytes(self.bytes(p, 8)?.try_into()?)), p + 8),
            4 => (Value::Bytes(self.bytes(p, size)?.to_vec()), p + size),
            // uint16, uint32, uint64, uint128 (the low 64 bits are plenty here)
            5 | 6 | 9 | 10 if size <= 16 => {
                let b = self.bytes(p, size)?;
                (Value::UInt(be(&b[b.len().saturating_sub(8)..]) as u64), p + size)
            }
            7 => {
                let mut pairs = Vec::with_capacity(size.min(64));
                let mut q = p;
                for _ in 0..size {
                    let (k, after_key) = self.decode(q, depth + 1)?;
                    let Value::Str(k) = k else { bail!("damaged record") };
                    let (v, after_value) = self.decode(after_key, depth + 1)?;
                    pairs.push((k, v));
                    q = after_value;
                }
                (Value::Map(pairs), q)
            }
            11 => {
                let mut items = Vec::with_capacity(size.min(64));
                let mut q = p;
                for _ in 0..size {
                    let (v, next) = self.decode(q, depth + 1)?;
                    items.push(v);
                    q = next;
                }
                (Value::Array(items), q)
            }
            8 if size <= 4 => {
                let n = be(self.bytes(p, size)?) as u32;
                let n = if size == 4 { n as i32 as i64 } else { n as i64 };
                (Value::Int(n), p + size)
            }
            14 => (Value::Bool(size != 0), p),
            15 if size == 4 => (Value::Double(f32::from_be_bytes(self.bytes(p, 4)?.try_into()?) as f64), p + 4),
            _ => bail!("damaged record"),
        })
    }
}

/// A whole file mapped read-only into memory: only the parts lookups touch
/// take up RAM. Files are only ever replaced by renaming a new one over them,
/// so a mapped file never changes underneath.
#[cfg(unix)]
struct FileMap {
    ptr: *const u8,
    len: usize,
}

// The mapping is read-only and lives as long as the FileMap.
#[cfg(unix)]
unsafe impl Send for FileMap {}
#[cfg(unix)]
unsafe impl Sync for FileMap {}

#[cfg(unix)]
impl FileMap {
    fn open(path: &Path) -> Result<FileMap> {
        use std::os::fd::AsRawFd;
        let f = std::fs::File::open(path).with_context(|| format!("cannot open {}", path.display()))?;
        let len = f.metadata()?.len() as usize;
        if len == 0 {
            bail!("{} is empty", path.display());
        }
        // SAFETY: a fresh private read-only mapping of an open file, checked below.
        let ptr = unsafe { libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ, libc::MAP_PRIVATE, f.as_raw_fd(), 0) };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error()).context("cannot map the file");
        }
        Ok(FileMap { ptr: ptr as *const u8, len })
    }
    fn bytes(&self) -> &[u8] {
        // SAFETY: ptr..ptr+len is mapped readable until drop.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

#[cfg(unix)]
impl Drop for FileMap {
    fn drop(&mut self) {
        // SAFETY: unmaps exactly what open mapped.
        unsafe {
            libc::munmap(self.ptr as *mut libc::c_void, self.len);
        }
    }
}

/// Windows: the file read into memory (a few MB).
#[cfg(not(unix))]
struct FileMap(Vec<u8>);

#[cfg(not(unix))]
impl FileMap {
    fn open(path: &Path) -> Result<FileMap> {
        let data = std::fs::read(path).with_context(|| format!("cannot open {}", path.display()))?;
        if data.is_empty() {
            bail!("{} is empty", path.display());
        }
        Ok(FileMap(data))
    }
    fn bytes(&self) -> &[u8] {
        &self.0
    }
}

/// One MaxMind DB file: a binary tree over address bits whose leaves point
/// into a data section.
pub struct Mmdb {
    map: FileMap,
    node_count: usize,
    record_bits: usize,
    ip_version: u64,
    data_start: usize,
    data_end: usize,
    /// The node IPv4 addresses start from (::/96 in an IPv6 tree).
    ipv4_start: usize,
}

const META_MARKER: &[u8] = b"\xAB\xCD\xEFMaxMind.com";

impl Mmdb {
    pub fn open(path: &Path) -> Result<Mmdb> {
        let map = FileMap::open(path)?;
        let b = map.bytes();
        let tail = b.len().saturating_sub(128 * 1024);
        let marker = b[tail..]
            .windows(META_MARKER.len())
            .rposition(|w| w == META_MARKER)
            .map(|i| i + tail)
            .with_context(|| format!("{} is not a MaxMind DB file", path.display()))?;
        let (meta, _) = Decoder::new(&b[marker + META_MARKER.len()..]).decode(0, 0)?;
        let num = |k: &str| meta.get(k).and_then(Value::as_u64).with_context(|| format!("no {k} in the file's metadata"));
        let node_count = num("node_count")? as usize;
        let record_bits = num("record_size")? as usize;
        let ip_version = num("ip_version")?;
        if !matches!(record_bits, 24 | 28 | 32) || !matches!(ip_version, 4 | 6) {
            bail!("unsupported MaxMind DB layout");
        }
        let tree_size = node_count.checked_mul(record_bits / 4).context("damaged file")?;
        let data_start = tree_size + 16;
        if data_start > marker {
            bail!("damaged file");
        }
        let mut db = Mmdb { map, node_count, record_bits, ip_version, data_start, data_end: marker, ipv4_start: 0 };
        if ip_version == 6 {
            let mut node = 0;
            for _ in 0..96 {
                if node >= node_count {
                    break;
                }
                node = db.record(node, 0).context("damaged file")?;
            }
            db.ipv4_start = node;
        }
        Ok(db)
    }

    /// The left (bit 0) or right (bit 1) record of a tree node.
    fn record(&self, node: usize, bit: usize) -> Option<usize> {
        let b = self.map.bytes();
        match self.record_bits {
            24 => {
                let o = node * 6 + bit * 3;
                Some(be(b.get(o..o + 3)?))
            }
            28 => {
                let s = b.get(node * 7..node * 7 + 7)?;
                Some(if bit == 0 {
                    ((s[3] as usize & 0xf0) << 20) | be(&s[0..3])
                } else {
                    ((s[3] as usize & 0x0f) << 24) | be(&s[4..7])
                })
            }
            _ => {
                let o = node * 8 + bit * 4;
                Some(be(b.get(o..o + 4)?))
            }
        }
    }

    /// The record for an address, if the database has one.
    pub fn lookup(&self, ip: IpAddr) -> Option<Value> {
        let ip = match ip {
            IpAddr::V6(a) => a.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(ip),
            v4 => v4,
        };
        let (bytes, mut node) = match ip {
            IpAddr::V4(a) => (a.octets().to_vec(), self.ipv4_start),
            IpAddr::V6(_) if self.ip_version == 4 => return None,
            IpAddr::V6(a) => (a.octets().to_vec(), 0),
        };
        for i in 0..bytes.len() * 8 {
            if node >= self.node_count {
                break;
            }
            node = self.record(node, ((bytes[i / 8] >> (7 - i % 8)) & 1) as usize)?;
        }
        // node_count itself means "no data"; below it, the address ran out of bits.
        let offset = node.checked_sub(self.node_count + 16)?;
        let data = self.map.bytes().get(self.data_start..self.data_end)?;
        Decoder::new(data).decode(offset, 0).ok().map(|(v, _)| v)
    }
}

// ------------------------------------------------------------ lookups

/// What fasT shows about a peer.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PeerGeo {
    /// ISO 3166 code, e.g. "RS"; empty when not known.
    pub code: String,
    /// The country's English name.
    pub country: String,
    /// Who runs the network the address is on: usually the ISP.
    pub network: String,
    /// Its autonomous system number (0 = not known).
    pub asn: u64,
}

impl PeerGeo {
    /// "🇳🇱 Netherlands", or "" when not known.
    pub fn country_label(&self) -> String {
        match (flag(&self.code), self.country.is_empty()) {
            (_, true) => String::new(),
            (Some(f), false) => format!("{f} {}", self.country),
            (None, false) => self.country.clone(),
        }
    }
}

/// The flag emoji for a two-letter country code.
pub fn flag(code: &str) -> Option<String> {
    let b = code.as_bytes();
    if b.len() != 2 || !b.iter().all(u8::is_ascii_alphabetic) {
        return None;
    }
    b.iter().map(|c| char::from_u32(0x1F1E6 + (c.to_ascii_uppercase() - b'A') as u32)).collect()
}

/// Addresses no database knows: this machine and private networks.
fn is_local(ip: IpAddr) -> bool {
    match ip {
        // 100.64.0.0/10 is the carrier-grade NAT range.
        IpAddr::V4(a) => a.is_loopback() || a.is_private() || a.is_link_local() || a.is_unspecified() || (a.octets()[0] == 100 && a.octets()[1] & 0xc0 == 64),
        IpAddr::V6(a) => match a.to_ipv4_mapped() {
            Some(v4) => is_local(IpAddr::V4(v4)),
            None => a.is_loopback() || a.is_unspecified() || a.segments()[0] & 0xfe00 == 0xfc00 || a.segments()[0] & 0xffc0 == 0xfe80,
        },
    }
}

/// The loaded databases (either may be missing) and a cache of answers.
#[derive(Default)]
pub struct Geo {
    country: Option<Mmdb>,
    asn: Option<Mmdb>,
    cache: Mutex<HashMap<IpAddr, Arc<PeerGeo>>>,
}

impl Geo {
    /// Whatever databases are in `dir`.
    pub fn open(dir: &Path) -> Geo {
        let open = |kind| Mmdb::open(&file(dir, kind)).ok();
        Geo { country: open("country"), asn: open("asn"), cache: Mutex::default() }
    }

    pub fn ready(&self) -> bool {
        self.country.is_some() || self.asn.is_some()
    }

    pub fn lookup(&self, ip: IpAddr) -> Arc<PeerGeo> {
        let ip = match ip {
            IpAddr::V6(a) => a.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(ip),
            v4 => v4,
        };
        if let Some(g) = self.cache.lock().unwrap().get(&ip) {
            return g.clone();
        }
        let mut g = PeerGeo::default();
        if is_local(ip) {
            g.network = "Local network".into();
        } else {
            if let Some(v) = self.country.as_ref().and_then(|db| db.lookup(ip)) {
                let code = v.path(&["country", "iso_code"]).and_then(Value::as_str).unwrap_or("");
                // DB-IP marks addresses it cannot place as "ZZ".
                if code != "ZZ" {
                    g.code = code.to_string();
                    g.country = v.path(&["country", "names", "en"]).and_then(Value::as_str).unwrap_or(code).to_string();
                }
            }
            if let Some(v) = self.asn.as_ref().and_then(|db| db.lookup(ip)) {
                g.network = v.get("autonomous_system_organization").and_then(Value::as_str).unwrap_or("").to_string();
                g.asn = v.get("autonomous_system_number").and_then(Value::as_u64).unwrap_or(0);
            }
        }
        let g = Arc::new(g);
        let mut cache = self.cache.lock().unwrap();
        if cache.len() > 20_000 {
            cache.clear();
        }
        cache.insert(ip, g.clone());
        g
    }

    /// For a peer address as the snapshots give it ("1.2.3.4:5678", "[::1]:80").
    pub fn lookup_addr(&self, addr: &str) -> Option<Arc<PeerGeo>> {
        let ip = addr.parse::<SocketAddr>().map(|a| a.ip()).or_else(|_| addr.parse::<IpAddr>()).ok()?;
        Some(self.lookup(ip))
    }
}

// ------------------------------------------------------------ updates

fn file(dir: &Path, kind: &str) -> PathBuf {
    dir.join(format!("dbip-{kind}-lite.mmdb"))
}

/// A database is missing or more than a month old.
pub fn stale(dir: &Path) -> bool {
    KINDS.iter().any(|k| {
        std::fs::metadata(file(dir, k))
            .and_then(|m| m.modified())
            .map(|t| SystemTime::now().duration_since(t).unwrap_or_default() > MAX_AGE)
            .unwrap_or(true)
    })
}

/// This month and last month, (year, month) in UTC.
fn months() -> [(i64, u32); 2] {
    let days = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs() as i64 / 86_400;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    let prev = if m == 1 { (y - 1, 12) } else { (y, m - 1) };
    [(y, m), prev]
}

async fn fetch(http: &reqwest::Client, base: &str, kind: &str) -> Result<Vec<u8>> {
    // A new month's file appears in its first days; until then, last month's.
    for (y, m) in months() {
        let url = format!("{base}/dbip-{kind}-lite-{y}-{m:02}.mmdb.gz");
        let mut r = http.get(&url).send().await.context("cannot reach download.db-ip.com")?;
        if r.status() == reqwest::StatusCode::NOT_FOUND {
            continue;
        }
        if !r.status().is_success() {
            bail!("download.db-ip.com answered {}", r.status());
        }
        let mut body = Vec::new();
        while let Some(chunk) = r.chunk().await.context("the download broke off")? {
            body.extend_from_slice(&chunk);
            if body.len() > MAX_PACKED {
                bail!("the {kind} file is far bigger than expected");
            }
        }
        return Ok(body);
    }
    bail!("DB-IP has no {kind} file for this month or last month")
}

/// Unpacks a download, checks it opens, and puts it in place.
fn install(dir: &Path, kind: &str, packed: &[u8]) -> Result<()> {
    let mut data = Vec::new();
    flate2::read::GzDecoder::new(packed).take(MAX_UNPACKED as u64 + 1).read_to_end(&mut data).context("the download is damaged")?;
    if data.len() > MAX_UNPACKED {
        bail!("the {kind} file is far bigger than expected");
    }
    std::fs::create_dir_all(dir)?;
    let part = dir.join(format!("dbip-{kind}-lite.mmdb.part"));
    std::fs::write(&part, &data)?;
    if let Err(e) = Mmdb::open(&part) {
        let _ = std::fs::remove_file(&part);
        return Err(e.context("the download is not a usable database"));
    }
    std::fs::rename(&part, file(dir, kind))?;
    Ok(())
}

/// Downloads whichever databases are missing or old.
pub async fn update(dir: &Path) -> Result<()> {
    update_from(dir, DOWNLOADS).await
}

async fn update_from(dir: &Path, base: &str) -> Result<()> {
    let http = reqwest::Client::builder()
        .user_agent(concat!("fasT/", env!("CARGO_PKG_VERSION")))
        .redirect(crate::tracker::redirect_policy())
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(300))
        .build()?;
    for kind in KINDS {
        let fresh = std::fs::metadata(file(dir, kind))
            .and_then(|m| m.modified())
            .is_ok_and(|t| SystemTime::now().duration_since(t).unwrap_or_default() <= MAX_AGE);
        if fresh {
            continue;
        }
        let packed = fetch(&http, base, kind).await?;
        let dir = dir.to_owned();
        tokio::task::spawn_blocking(move || install(&dir, kind, &packed)).await??;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_and_local_addresses() {
        assert_eq!(flag("rs").as_deref(), Some("🇷🇸"));
        assert_eq!(flag("ZZZ"), None);
        let g = Geo::default();
        for a in ["127.0.0.1", "192.168.1.5", "10.1.2.3", "::1", "fd00::1", "::ffff:192.168.0.1", "100.64.0.1"] {
            assert_eq!(g.lookup(a.parse().unwrap()).network, "Local network", "{a}");
        }
        assert_eq!(g.lookup("8.8.8.8".parse().unwrap()).network, "");
        assert!(g.lookup_addr("[2001:db8::1]:6881").is_some());
    }

    #[test]
    fn months_roll_over() {
        let [(y, m), (py, pm)] = months();
        assert!(y >= 2026 && (1..=12).contains(&m));
        assert_eq!((py, pm), if m == 1 { (y - 1, 12) } else { (y, m - 1) });
    }

    /// A tiny hand-made IPv4 database: 1.0.0.0/8 has a record, the rest none.
    #[test]
    fn reads_a_handmade_database() {
        let mut db = Vec::new();
        // 1.x.x.x starts with the bits 0000 0001: nodes 0 to 6 go left to the
        // next node, node 7 goes right to the data (node count + 16 = offset 0).
        // Every other branch is "no data" (the node count).
        let nodes = 8usize;
        for i in 0..nodes {
            let (l, r) = if i == 7 { (nodes, nodes + 16) } else { (i + 1, nodes) };
            for v in [l, r] {
                db.extend_from_slice(&(v as u32).to_be_bytes()[1..]);
            }
        }
        db.extend_from_slice(&[0; 16]);
        // {"country": {"iso_code": "AU"}}
        db.push(0xe1);
        db.extend_from_slice(&[0x47]);
        db.extend_from_slice(b"country");
        db.push(0xe1);
        db.extend_from_slice(&[0x48]);
        db.extend_from_slice(b"iso_code");
        db.extend_from_slice(&[0x42]);
        db.extend_from_slice(b"AU");
        db.extend_from_slice(META_MARKER);
        // {"node_count": 8, "record_size": 24, "ip_version": 4}
        db.push(0xe3);
        db.push(0x4a);
        db.extend_from_slice(b"node_count");
        db.extend_from_slice(&[0xc1, 8]);
        db.push(0x4b);
        db.extend_from_slice(b"record_size");
        db.extend_from_slice(&[0xa1, 24]);
        db.push(0x4a);
        db.extend_from_slice(b"ip_version");
        db.extend_from_slice(&[0xa1, 4]);
        let path = std::env::temp_dir().join(format!("fast-geo-test-{}.mmdb", std::process::id()));
        std::fs::write(&path, &db).unwrap();
        let m = Mmdb::open(&path).unwrap();
        let hit = m.lookup("1.2.3.4".parse().unwrap()).unwrap();
        assert_eq!(hit.path(&["country", "iso_code"]).and_then(Value::as_str), Some("AU"));
        assert_eq!(m.lookup("2.2.3.4".parse().unwrap()), None);
        assert!(m.lookup("::ffff:1.0.0.1".parse().unwrap()).is_some());
        drop(m);
        let _ = std::fs::remove_file(&path);
    }
}

#[cfg(test)]
mod real_files {
    use super::*;

    /// Against downloaded databases: FAST_GEO_DIR=<folder> cargo test real_files -- --nocapture
    #[test]
    fn known_addresses() {
        let Some(dir) = std::env::var_os("FAST_GEO_DIR") else { return };
        let g = Geo::open(Path::new(&dir));
        assert!(g.ready());
        for ip in ["8.8.8.8", "1.1.1.1", "79.101.110.1", "46.4.0.1", "2a00:1450:4001:80e::200e", "213.180.204.62", "203.0.113.9"] {
            let p = g.lookup(ip.parse().unwrap());
            println!("{ip:28} {:24} {} (AS{})", p.country_label(), p.network, p.asn);
        }
        let google = g.lookup("8.8.8.8".parse().unwrap());
        assert_eq!(google.code, "US");
        assert!(google.network.contains("Google"), "{}", google.network);
        assert_eq!(google.asn, 15169);
    }

    /// The downloader against a local stand-in for download.db-ip.com that only
    /// has last month's files, made from the databases in FAST_GEO_DIR.
    #[tokio::test]
    async fn downloads_and_installs() {
        use std::io::Write;
        let Some(src) = std::env::var_os("FAST_GEO_DIR") else { return };
        let [_, (y, m)] = months();
        let mut files = HashMap::new();
        for kind in KINDS {
            let raw = std::fs::read(Path::new(&src).join(format!("dbip-{kind}-lite.mmdb"))).unwrap();
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            gz.write_all(&raw).unwrap();
            files.insert(format!("/free/dbip-{kind}-lite-{y}-{m:02}.mmdb.gz"), gz.finish().unwrap());
        }
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/free", server.local_addr().unwrap());
        let asked = Arc::new(Mutex::new(Vec::new()));
        let log = asked.clone();
        std::thread::spawn(move || {
            for conn in server.incoming() {
                let mut conn = conn.unwrap();
                let mut req = [0u8; 2048];
                let n = conn.read(&mut req).unwrap();
                let line = String::from_utf8_lossy(&req[..n]).lines().next().unwrap_or("").to_string();
                let path = line.split(' ').nth(1).unwrap_or("").to_string();
                log.lock().unwrap().push(path.clone());
                match files.get(&path) {
                    Some(body) => {
                        let _ = write!(conn, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                        let _ = conn.write_all(body);
                    }
                    None => {
                        let _ = conn.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    }
                }
            }
        });
        let dir = std::env::temp_dir().join(format!("fast-geo-dl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        assert!(stale(&dir));
        update_from(&dir, &base).await.unwrap();
        assert!(!stale(&dir));
        let asked = asked.lock().unwrap().clone();
        println!("requests: {asked:?}");
        assert_eq!(asked.len(), 4, "this month (missing), then last month, for each file");
        for kind in KINDS {
            let got = std::fs::read(file(&dir, kind)).unwrap();
            let want = std::fs::read(Path::new(&src).join(format!("dbip-{kind}-lite.mmdb"))).unwrap();
            assert!(got == want, "{kind} differs");
        }
        assert_eq!(Geo::open(&dir).lookup("8.8.8.8".parse().unwrap()).code, "US");
        // Fresh files are not fetched again.
        update_from(&dir, &base).await.unwrap();
        assert_eq!(asked.len(), 4);
        // A damaged download is refused and leaves nothing behind.
        assert!(install(&dir, "country", b"not gzip").is_err());
        assert!(install(&dir, "asn", &{
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            gz.write_all(b"not a database").unwrap();
            gz.finish().unwrap()
        })
        .is_err());
        assert!(!dir.join("dbip-asn-lite.mmdb.part").exists());
        assert_eq!(Geo::open(&dir).lookup("8.8.8.8".parse().unwrap()).network, "Google LLC");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
