//! .torrent files (BEP 3), magnet links (BEP 9) and torrent creation.

use crate::bencode::{self, Value, dict};
use anyhow::{Context, Result, anyhow, bail};
use sha1::{Digest, Sha1};
use std::path::{Path, PathBuf};

pub type Hash = [u8; 20];

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub fn sha1(data: &[u8]) -> Hash {
    let mut h = Sha1::new();
    h.update(data);
    h.finalize().into()
}

#[derive(Clone, Debug)]
pub struct FileEntry {
    /// Path relative to the download directory (multi-file torrents
    /// include the torrent's folder name as the first component).
    pub path: PathBuf,
    pub length: u64,
    /// Byte offset of this file inside the torrent's concatenated data.
    pub offset: u64,
    /// BEP 47 padding file: never written to disk.
    pub pad: bool,
}

#[derive(Clone, Debug)]
pub struct Info {
    pub name: String,
    pub piece_length: u32,
    pub pieces: Vec<Hash>,
    pub files: Vec<FileEntry>,
    pub total_length: u64,
    pub private: bool,
    pub multi_file: bool,
    /// The bencoded info dictionary exactly as received; served to peers
    /// that ask for metadata (BEP 9).
    pub raw: Vec<u8>,
}

impl Info {
    pub fn num_pieces(&self) -> usize {
        self.pieces.len()
    }

    pub fn piece_size(&self, index: usize) -> u32 {
        let start = index as u64 * self.piece_length as u64;
        (self.total_length - start).min(self.piece_length as u64) as u32
    }

    /// Parse a raw bencoded info dictionary.
    pub fn parse(raw: &[u8]) -> Result<Info> {
        let v = bencode::decode(raw)?;
        let name = v
            .bytes("name.utf-8")
            .or_else(|| v.bytes("name"))
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .ok_or_else(|| anyhow!("info has no name"))?;
        let name = sanitize_component(&name);
        let piece_length = v.int("piece length").ok_or_else(|| anyhow!("no piece length"))?;
        if !(1024..=256 * 1024 * 1024).contains(&piece_length) {
            bail!("unreasonable piece length {piece_length}");
        }
        let piece_bytes = match v.bytes("pieces") {
            Some(p) => p,
            None if v.get("file tree").is_some() => {
                bail!("this is a BitTorrent v2-only torrent; fasT supports v1 and hybrid torrents")
            }
            None => bail!("torrent has no piece hashes"),
        };
        if piece_bytes.len() % 20 != 0 {
            bail!("pieces field is not a multiple of 20 bytes");
        }
        let pieces: Vec<Hash> = piece_bytes.chunks(20).map(|c| c.try_into().unwrap()).collect();

        let mut files = Vec::new();
        let mut offset = 0u64;
        if let Some(list) = v.get("files").and_then(Value::as_list) {
            for f in list {
                let length = f.int("length").filter(|l| *l >= 0).ok_or_else(|| anyhow!("file without length"))? as u64;
                let parts = f
                    .get("path.utf-8")
                    .or_else(|| f.get("path"))
                    .and_then(Value::as_list)
                    .ok_or_else(|| anyhow!("file without path"))?;
                let mut path = PathBuf::from(&name);
                for p in parts {
                    let s = String::from_utf8_lossy(p.as_bytes().unwrap_or(b"_"));
                    path.push(sanitize_component(&s));
                }
                let pad = f.str("attr").is_some_and(|a| a.contains('p'));
                files.push(FileEntry { path, length, offset, pad });
                // Huge lengths must not wrap around to a small total.
                offset = offset.checked_add(length).ok_or_else(|| anyhow!("file sizes add up to more than any disk holds"))?;
            }
            if files.is_empty() {
                bail!("torrent has an empty file list");
            }
        } else {
            let length = v.int("length").filter(|l| *l >= 0).ok_or_else(|| anyhow!("no length"))? as u64;
            files.push(FileEntry { path: PathBuf::from(&name), length, offset: 0, pad: false });
            offset = length;
        }
        let total_length = offset;
        let expected = total_length.div_ceil(piece_length as u64);
        if expected != pieces.len() as u64 {
            bail!("piece count {} does not match total size (expected {expected})", pieces.len());
        }
        Ok(Info {
            name,
            piece_length: piece_length as u32,
            pieces,
            files,
            total_length,
            private: v.int("private") == Some(1),
            multi_file: v.get("files").is_some(),
            raw: raw.to_vec(),
        })
    }
}

/// Make one path component safe: no separators, no "." / "..", no empty
/// names, nothing that could escape the download directory.
pub fn sanitize_component(s: &str) -> String {
    let cleaned: String = s
        .chars()
        .map(|c| if c == '/' || c == '\\' || c == '\0' || c.is_control() { '_' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    let name = match trimmed {
        "" | "." | ".." => "_".to_string(),
        t => t.chars().take(240).collect(),
    };
    #[cfg(windows)]
    let name = windows_safe(name);
    name
}

/// Windows refuses some names and characters, and quietly drops trailing
/// dots and spaces (so "a." would land on "a"). Make them plain names.
#[cfg_attr(not(windows), allow(dead_code))]
fn windows_safe(name: String) -> String {
    let mut t: String = name.chars().map(|c| if "<>:\"|?*".contains(c) { '_' } else { c }).collect();
    while t.ends_with('.') || t.ends_with(' ') {
        t.pop();
    }
    if t.is_empty() {
        return "_".to_string();
    }
    let stem = t.split('.').next().unwrap_or("").trim_end().to_ascii_uppercase();
    let reserved = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$")
        || ((stem.starts_with("COM") || stem.starts_with("LPT"))
            && stem.chars().count() == 4
            && matches!(stem.chars().nth(3), Some('0'..='9' | '¹' | '²' | '³')));
    if reserved {
        t.insert(0, '_');
    }
    t
}

#[derive(Clone, Debug)]
pub struct Metainfo {
    pub info_hash: Hash,
    pub info: Info,
    /// Tiers of tracker URLs (BEP 12).
    pub trackers: Vec<Vec<String>>,
    pub comment: Option<String>,
    /// HTTP mirrors of the content (BEP 19 "url-list").
    pub web_seeds: Vec<String>,
}

impl Metainfo {
    pub fn parse(data: &[u8]) -> Result<Metainfo> {
        let mut d = bencode::Decoder::capturing(data, b"info");
        let v = d.value().context("not a valid .torrent file")?;
        let (s, e) = d.captured.ok_or_else(|| anyhow!("torrent has no info dictionary"))?;
        let raw = &data[s..e];
        let info = Info::parse(raw)?;
        let mut trackers: Vec<Vec<String>> = Vec::new();
        if let Some(tiers) = v.get("announce-list").and_then(Value::as_list) {
            for tier in tiers {
                let urls: Vec<String> = tier
                    .as_list()
                    .unwrap_or(&[])
                    .iter()
                    .filter_map(|u| u.as_str().map(str::to_string))
                    .filter(|u| !u.is_empty())
                    .collect();
                if !urls.is_empty() {
                    trackers.push(urls);
                }
            }
        }
        if trackers.is_empty() {
            if let Some(a) = v.str("announce").filter(|a| !a.is_empty()) {
                trackers.push(vec![a.to_string()]);
            }
        }
        let web_seeds = match v.get("url-list") {
            Some(Value::Bytes(b)) => vec![String::from_utf8_lossy(b).into_owned()],
            Some(Value::List(l)) => l.iter().filter_map(|u| u.as_str().map(str::to_string)).collect(),
            _ => vec![],
        };
        let web_seeds = web_seeds.into_iter().filter(|u| !u.is_empty()).take(64).collect();
        Ok(Metainfo { info_hash: sha1(raw), info, trackers, comment: v.str("comment").map(str::to_string), web_seeds })
    }
}

#[derive(Clone, Debug)]
pub struct Magnet {
    pub info_hash: Hash,
    pub name: Option<String>,
    pub trackers: Vec<String>,
    pub peers: Vec<String>,
    pub web_seeds: Vec<String>,
}

impl Magnet {
    pub fn parse(uri: &str) -> Result<Magnet> {
        let rest = uri.strip_prefix("magnet:?").ok_or_else(|| anyhow!("not a magnet link"))?;
        let mut info_hash = None;
        let mut name = None;
        let mut trackers = Vec::new();
        let mut peers = Vec::new();
        let mut web_seeds = Vec::new();
        let mut v2_only = false;
        for pair in rest.split('&') {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let v = percent_decode(v);
            match k {
                "xt" => {
                    if let Some(h) = v.strip_prefix("urn:btih:") {
                        info_hash = Some(parse_btih(h)?);
                    } else if v.starts_with("urn:btmh:") {
                        v2_only = true;
                    }
                }
                "dn" => name = Some(v),
                "tr" => trackers.push(v),
                "x.pe" => peers.push(v),
                "ws" => web_seeds.push(v),
                _ if k.starts_with("tr.") => trackers.push(v),
                _ => {}
            }
        }
        let info_hash = info_hash.ok_or_else(|| {
            if v2_only {
                anyhow!("this magnet link is BitTorrent v2-only; fasT supports v1 and hybrid torrents")
            } else {
                anyhow!("magnet link has no BitTorrent info hash (urn:btih)")
            }
        })?;
        Ok(Magnet { info_hash, name, trackers, peers, web_seeds })
    }
}

fn parse_btih(s: &str) -> Result<Hash> {
    let bytes = match s.len() {
        // Byte slicing below needs plain ASCII (a link can hold anything).
        40 if !s.bytes().all(|c| c.is_ascii_hexdigit()) => bail!("bad hex info hash"),
        40 => (0..40)
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16))
            .collect::<Result<Vec<u8>, _>>()
            .map_err(|_| anyhow!("bad hex info hash"))?,
        32 => base32_decode(s).ok_or_else(|| anyhow!("bad base32 info hash"))?,
        _ => bail!("info hash has the wrong length"),
    };
    Ok(bytes.try_into().unwrap())
}

fn base32_decode(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = 0u64;
    let mut bits = 0;
    for c in s.bytes() {
        let v = match c.to_ascii_uppercase() {
            b'A'..=b'Z' => c.to_ascii_uppercase() - b'A',
            b'2'..=b'7' => c - b'2' + 26,
            _ => return None,
        };
        buf = (buf << 5) | v as u64;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    Some(out)
}

pub fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let hexval = |c: u8| (c as char).to_digit(16);
            if let (Some(h), Some(l)) = (hexval(b[i + 1]), hexval(b[i + 2])) {
                out.push((h * 16 + l) as u8);
                i += 3;
                continue;
            }
        }
        out.push(if b[i] == b'+' { b' ' } else { b[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub fn percent_encode(b: &[u8]) -> String {
    let mut s = String::new();
    for &c in b {
        if c.is_ascii_alphanumeric() || b"-_.~".contains(&c) {
            s.push(c as char);
        } else {
            s.push_str(&format!("%{c:02X}"));
        }
    }
    s
}

pub fn magnet_link(info_hash: &Hash, name: &str, trackers: &[Vec<String>]) -> String {
    let mut s = format!("magnet:?xt=urn:btih:{}&dn={}", hex(info_hash), percent_encode(name.as_bytes()));
    for t in trackers.iter().flatten() {
        s.push_str("&tr=");
        s.push_str(&percent_encode(t.as_bytes()));
    }
    s
}

/// Build a .torrent for a file or a directory.
pub fn create_torrent(
    path: &Path,
    trackers: &[String],
    piece_length: Option<u32>,
    private: bool,
    comment: Option<&str>,
    mut progress: impl FnMut(u64, u64),
) -> Result<Vec<u8>> {
    use std::io::Read;
    let path = path.canonicalize().with_context(|| format!("cannot open {}", path.display()))?;
    let name = path.file_name().ok_or_else(|| anyhow!("path has no name"))?.to_string_lossy().into_owned();

    // Collect files (sorted, so the torrent is reproducible).
    let mut files: Vec<(PathBuf, Vec<String>, u64)> = Vec::new();
    if path.is_dir() {
        fn walk(dir: &Path, rel: &mut Vec<String>, out: &mut Vec<(PathBuf, Vec<String>, u64)>) -> Result<()> {
            let mut entries: Vec<_> = std::fs::read_dir(dir)?.collect::<Result<_, _>>()?;
            entries.sort_by_key(|e| e.file_name());
            for e in entries {
                let ft = e.file_type()?;
                let n = e.file_name().to_string_lossy().into_owned();
                if ft.is_dir() {
                    rel.push(n);
                    walk(&e.path(), rel, out)?;
                    rel.pop();
                } else if ft.is_file() {
                    let mut r = rel.clone();
                    r.push(n);
                    out.push((e.path(), r, e.metadata()?.len()));
                }
            }
            Ok(())
        }
        walk(&path, &mut Vec::new(), &mut files)?;
        if files.is_empty() {
            bail!("directory has no files");
        }
    } else {
        let len = std::fs::metadata(&path)?.len();
        files.push((path.clone(), vec![], len));
    }
    let total: u64 = files.iter().map(|f| f.2).sum();
    if total == 0 {
        bail!("nothing to share: total size is 0 bytes");
    }
    // Aim for roughly 1000-2000 pieces, between 16 KiB and 16 MiB.
    let piece_length = piece_length.unwrap_or_else(|| {
        let mut pl: u64 = 16 * 1024;
        while total / pl > 2000 && pl < 16 * 1024 * 1024 {
            pl *= 2;
        }
        pl as u32
    });

    let mut pieces = Vec::new();
    let mut hasher = Sha1::new();
    let mut in_piece = 0u64;
    let mut done = 0u64;
    let mut buf = vec![0u8; 1 << 20];
    for (fpath, _, _) in &files {
        let mut f = std::fs::File::open(fpath).with_context(|| format!("cannot read {}", fpath.display()))?;
        loop {
            let want = ((piece_length as u64 - in_piece) as usize).min(buf.len());
            let n = f.read(&mut buf[..want])?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            in_piece += n as u64;
            done += n as u64;
            if in_piece == piece_length as u64 {
                pieces.extend_from_slice(&hasher.finalize_reset());
                in_piece = 0;
                progress(done, total);
            }
        }
    }
    if in_piece > 0 {
        pieces.extend_from_slice(&hasher.finalize_reset());
    }
    progress(total, total);

    let mut info = dict().put("name", name.as_str()).put("piece length", piece_length).put("pieces", pieces);
    if path.is_dir() {
        let list: Vec<Value> = files
            .iter()
            .map(|(_, rel, len)| {
                dict()
                    .put("length", *len)
                    .put("path", rel.iter().map(|p| Value::from(p.as_str())).collect::<Vec<_>>())
                    .build()
            })
            .collect();
        info = info.put("files", list);
    } else {
        info = info.put("length", total);
    }
    if private {
        info = info.put("private", 1i64);
    }
    let mut top = dict()
        .put("info", info)
        .put("created by", concat!("fasT/", env!("CARGO_PKG_VERSION")))
        .put("creation date", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs());
    if let Some(first) = trackers.first() {
        top = top.put("announce", first.as_str());
        if trackers.len() > 1 {
            let tiers: Vec<Value> = trackers.iter().map(|t| Value::List(vec![t.as_str().into()])).collect();
            top = top.put("announce-list", tiers);
        }
    }
    if let Some(c) = comment {
        top = top.put("comment", c);
    }
    Ok(bencode::encode(&top.build()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn magnet_hex_and_base32() {
        let m = Magnet::parse(
            "magnet:?xt=urn:btih:c9e15763f722f23e98a29decdfae341b98d53056&dn=Cosmos+Laundromat&tr=udp%3A%2F%2Fexplodie.org%3A6969",
        )
        .unwrap();
        assert_eq!(hex(&m.info_hash), "c9e15763f722f23e98a29decdfae341b98d53056");
        assert_eq!(m.name.as_deref(), Some("Cosmos Laundromat"));
        assert_eq!(m.trackers, vec!["udp://explodie.org:6969"]);
        let b32 = Magnet::parse("magnet:?xt=urn:btih:ZHQVOY7XELZD5GFCTXWN7LRUDOMNKMCW").unwrap();
        assert_eq!(b32.info_hash, m.info_hash);
    }

    #[test]
    fn odd_magnet_hashes_are_errors_not_crashes() {
        // 40 bytes, but "é" straddles a two-byte boundary.
        let h = format!("a{}{}", "é", "0".repeat(37));
        assert_eq!(h.len(), 40);
        assert!(Magnet::parse(&format!("magnet:?xt=urn:btih:{h}")).is_err());
        assert!(Magnet::parse(&format!("magnet:?xt=urn:btih:a%C3%A9{}", "0".repeat(37))).is_err());
        // A sign is not a hex digit.
        assert!(Magnet::parse(&format!("magnet:?xt=urn:btih:+f{}", "0".repeat(38))).is_err());
    }

    #[test]
    fn windows_names() {
        assert_eq!(windows_safe("CON".into()), "_CON");
        assert_eq!(windows_safe("nul.txt".into()), "_nul.txt");
        assert_eq!(windows_safe("com1".into()), "_com1");
        assert_eq!(windows_safe("COM¹".into()), "_COM¹");
        assert_eq!(windows_safe("lpt³.txt".into()), "_lpt³.txt");
        assert_eq!(windows_safe("console.txt".into()), "console.txt");
        assert_eq!(windows_safe("a:b?.mkv".into()), "a_b_.mkv");
        assert_eq!(windows_safe("name. . ".into()), "name");
        assert_eq!(windows_safe("...".into()), "_");
    }

    #[test]
    fn file_sizes_that_wrap_around_are_refused() {
        let file = |len: i64| dict().put("length", len).put("path", vec![Value::from("f")]).build();
        let info = dict()
            .put("name", "x")
            .put("piece length", 16384i64)
            .put("pieces", vec![0u8; 20])
            .put("files", vec![file(i64::MAX), file(i64::MAX), file(16386)])
            .build();
        assert!(Info::parse(&bencode::encode(&info)).is_err());
    }

    #[test]
    fn sanitizes_paths() {
        assert_eq!(sanitize_component(".."), "_");
        assert_eq!(sanitize_component("a/b"), "a_b");
        assert_eq!(sanitize_component(""), "_");
    }

    #[test]
    fn create_and_parse() {
        let dir = std::env::temp_dir().join(format!("fast-test-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        std::fs::write(dir.join("a.bin"), vec![7u8; 40000]).unwrap();
        std::fs::write(dir.join("sub/b.bin"), vec![9u8; 1234]).unwrap();
        let t = create_torrent(&dir, &["http://t/announce".into()], Some(16384), false, None, |_, _| {}).unwrap();
        let m = Metainfo::parse(&t).unwrap();
        assert_eq!(m.info.total_length, 41234);
        assert_eq!(m.info.num_pieces(), 3);
        assert_eq!(m.info.piece_size(2), 41234 - 32768);
        assert_eq!(m.info.files[1].offset, 40000);
        assert!(m.info.files[1].path.ends_with("sub/b.bin"));
        assert_eq!(m.trackers, vec![vec!["http://t/announce".to_string()]]);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
