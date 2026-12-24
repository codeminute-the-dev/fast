//! The fasT protocol: what two fasT clients add on top of BitTorrent when
//! they meet. It travels as a BitTorrent extension (BEP 10) named "fasT",
//! so other clients never see it and keep working as before.
//!
//! Between fasT peers every block goes in a fasT frame that carries a
//! 64-bit hash (XXH3, seeded with the block's place in the torrent), checked
//! the moment it arrives, and is zstd-compressed whenever that makes it
//! noticeably smaller. Data that doesn't compress (video, archives) is
//! noticed after a few blocks and sent as it is, so no CPU goes to waste.
//! The piece hashes from the .torrent are still checked as always; the
//! block hash catches damage early and pins it on one block.
//!
//! Version 2 keeps one compression stream per connection: each block is
//! compressed against the blocks sent before it on that connection (up to
//! 1 MiB back), which compresses about twice as well as block by block.
//! Blocks still go one by one, each flushed and hashed on its own; a
//! connection is ordered, so the other side's decoder keeps the same history.
//! Version 1 peers get blocks compressed one at a time, as before.
//!
//! Frame: [1][codec][index u32][begin u32][raw length u32][hash u64][body]
//! Chat: [16][bencoded dict], see the chat code in torrent.rs.

use crate::bencode::{Value, dict};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};

/// Our local id for the extension (the peer picks its own).
pub const OUR_ID: u8 = 3;
pub const NAME: &str = "fasT";
const VERSION: i64 = 2;
/// History each side keeps for the per-connection stream: 1 MiB.
const WINDOW_LOG: u32 = 20;

const BLOCK: u8 = 1;
pub const CHAT: u8 = 16;
const RAW: u8 = 0;
/// zstd, this block alone.
const ZSTD: u8 = 1;
/// zstd, continuing the connection's stream.
const ZSTREAM: u8 = 2;
const HEAD: usize = 22;
/// Largest block a frame may carry (BitTorrent blocks are 16 KiB).
const MAX_BLOCK: usize = 128 * 1024;
/// zstd level: fast enough to keep up with a gigabit link per connection.
const LEVEL: i32 = 3;

/// Squeeze harder when the upload is slow: CPU is cheap next to the line.
pub fn level_for(up_limit: u64) -> i32 {
    match up_limit {
        0 => LEVEL,
        l if l <= 1 << 20 => 9,
        l if l <= 8 << 20 => 6,
        _ => LEVEL,
    }
}

/// Bytes compression kept off the wire this run, both ways.
pub static SAVED_UP: AtomicU64 = AtomicU64::new(0);
pub static SAVED_DOWN: AtomicU64 = AtomicU64::new(0);
/// Blocks that arrived in fasT frames and passed their hash check.
pub static BLOCKS_CHECKED: AtomicU64 = AtomicU64::new(0);

/// What we offer, for our extension handshake.
/// Extra connections ("lanes") we take from one fasT peer, besides the first.
/// One TCP connection slows to a crawl on a line that drops even a few
/// packets in ten thousand; several share the work and the losses.
pub const LANES: u8 = 3;

pub fn offer(chat: bool) -> Value {
    dict()
        .put("v", VERSION)
        .put("zstd", 1i64)
        .put("zs", WINDOW_LOG as i64)
        .put("chat", chat as i64)
        .put("lanes", LANES as i64)
        .build()
}

/// What the other side of one connection supports, learned from its
/// extension handshake. Shared by the connection's reader and writer.
#[derive(Default)]
pub struct Caps {
    /// Their id for the fasT extension; 0 = not a fasT peer (yet).
    ext: AtomicU8,
    zstd: AtomicBool,
    /// The stream history they keep (window log); 0 = no streams (version 1).
    zs: AtomicU8,
    /// Both sides speak the Fast Extension: a request we won't answer gets
    /// told so instead of being dropped in silence.
    pub rejects: AtomicBool,
}

impl Caps {
    /// Read their extension handshake.
    pub fn learn(&self, hs: &Value) {
        let id = hs.get("m").and_then(|m| m.int(NAME)).filter(|i| (1..=255).contains(i)).unwrap_or(0) as u8;
        let zstd = hs.get(NAME).and_then(|f| f.int("zstd")).is_some_and(|z| z == 1);
        let zs = hs.get(NAME).and_then(|f| f.int("zs")).filter(|w| (17..=WINDOW_LOG as i64).contains(w)).unwrap_or(0);
        self.zstd.store(zstd, Ordering::Relaxed);
        self.zs.store(if zstd { zs as u8 } else { 0 }, Ordering::Relaxed);
        self.ext.store(id, Ordering::Relaxed);
    }

    pub fn ext(&self) -> Option<u8> {
        Some(self.ext.load(Ordering::Relaxed)).filter(|&i| i != 0)
    }

    /// They take zstd-compressed blocks.
    pub fn zstd(&self) -> bool {
        self.zstd.load(Ordering::Relaxed)
    }

    /// How blocks to them may be compressed.
    pub fn compress(&self, level: i32) -> Compress {
        match (self.zstd(), self.zs.load(Ordering::Relaxed)) {
            (false, _) => Compress::Off,
            (true, 0) => Compress::Block,
            (true, w) => Compress::Stream { window_log: w as u32, level },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Compress {
    Off,
    /// Each block on its own (version 1 peers).
    Block,
    /// One stream per connection.
    Stream { window_log: u32, level: i32 },
}

/// Builds frames for one connection, deciding as it goes whether
/// compression is paying off.
pub struct Packer {
    z: Option<zstd::bulk::Compressor<'static>>,
    stream: Option<zstd::stream::raw::Encoder<'static>>,
    /// The stream failed: the other side's history can't follow any more,
    /// so blocks go one by one from here.
    stream_dead: bool,
    misses: u32,
    skip: u32,
    backoff: u32,
}

impl Default for Packer {
    fn default() -> Self {
        Packer { z: None, stream: None, stream_dead: false, misses: 0, skip: 0, backoff: 16 }
    }
}

fn hash(index: u32, begin: u32, data: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64_with_seed(data, (index as u64) << 32 | begin as u64)
}

impl Packer {
    /// The frame for one block, and how many bytes compression saved.
    #[cfg(test)]
    pub fn frame(&mut self, index: u32, begin: u32, data: &[u8], how: Compress) -> (Vec<u8>, usize) {
        let mut out = Vec::new();
        let saved = self.frame_into(index, begin, data, how, &mut out);
        (out, saved)
    }

    /// Append the frame for one block to `out`; returns how many bytes
    /// compression saved.
    pub fn frame_into(&mut self, index: u32, begin: u32, data: &[u8], how: Compress, out: &mut Vec<u8>) -> usize {
        let h = hash(index, begin, data);
        let mut body = None;
        let mut codec = RAW;
        let how = if self.stream_dead && matches!(how, Compress::Stream { .. }) { Compress::Block } else { how };
        if how != Compress::Off && data.len() >= 512 {
            if self.skip > 0 {
                self.skip -= 1;
            } else {
                let out = match how {
                    Compress::Stream { window_log, level } => {
                        // Once a block is in the stream it has to be sent as
                        // such, worth it or not: the other side's history
                        // must match ours.
                        let c = stream_compress(&mut self.stream, window_log, level, data);
                        if let Ok(c) = &c {
                            body = Some(c.clone());
                            codec = ZSTREAM;
                        }
                        c
                    }
                    _ => {
                        let z = self.z.get_or_insert_with(|| zstd::bulk::Compressor::new(LEVEL).expect("zstd"));
                        z.compress(data)
                    }
                };
                match out {
                    // Worth it only if it saves at least 1/16.
                    Ok(c) if c.len() + data.len() / 16 <= data.len() => {
                        self.misses = 0;
                        self.backoff = 16;
                        if codec == RAW {
                            body = Some(c);
                            codec = ZSTD;
                        }
                    }
                    Err(_) if codec == RAW && matches!(how, Compress::Stream { .. }) => {
                        // The stream broke: carry on without it.
                        self.stream = None;
                        self.stream_dead = true;
                    }
                    _ => {
                        // Three misses in a row: stop trying for a while,
                        // longer each time it still doesn't compress.
                        self.misses += 1;
                        if self.misses >= 3 {
                            self.misses = 0;
                            self.skip = self.backoff;
                            self.backoff = (self.backoff * 2).min(1024);
                        }
                    }
                }
            }
        }
        let payload = match &body {
            Some(c) => &c[..],
            None => {
                codec = RAW;
                data
            }
        };
        out.reserve(HEAD + payload.len());
        out.push(BLOCK);
        out.push(codec);
        out.extend_from_slice(&index.to_be_bytes());
        out.extend_from_slice(&begin.to_be_bytes());
        out.extend_from_slice(&(data.len() as u32).to_be_bytes());
        out.extend_from_slice(&h.to_be_bytes());
        out.extend_from_slice(payload);
        // A block that didn't compress can come out a little larger.
        data.len().saturating_sub(payload.len())
    }
}

/// Compress one block onto the connection's stream and flush it, so the
/// other side can decode it whole.
fn stream_compress(
    enc: &mut Option<zstd::stream::raw::Encoder<'static>>,
    window_log: u32,
    level: i32,
    data: &[u8],
) -> std::io::Result<Vec<u8>> {
    use zstd::stream::raw::{CParameter, Encoder, InBuffer, Operation, OutBuffer};
    if enc.is_none() {
        let mut e = Encoder::new(level)?;
        e.set_parameter(CParameter::WindowLog(window_log))?;
        e.set_parameter(CParameter::ChecksumFlag(false))?;
        *enc = Some(e);
    }
    let e = enc.as_mut().unwrap();
    let mut res = Vec::with_capacity(data.len() / 2 + 64);
    let mut tmp = vec![0u8; 32 * 1024];
    let mut input = InBuffer::around(data);
    while input.pos() < data.len() {
        let mut out = OutBuffer::around(&mut tmp[..]);
        e.run(&mut input, &mut out)?;
        res.extend_from_slice(out.as_slice());
    }
    loop {
        let mut out = OutBuffer::around(&mut tmp[..]);
        let left = e.flush(&mut out)?;
        res.extend_from_slice(out.as_slice());
        if left == 0 {
            return Ok(res);
        }
    }
}

/// True if this payload of our extension is a block frame.
pub fn is_block(payload: &[u8]) -> bool {
    payload.first() == Some(&BLOCK)
}

/// Opens block frames for one connection.
#[derive(Default)]
pub struct Unpacker {
    z: Option<zstd::bulk::Decompressor<'static>>,
    stream: Option<zstd::stream::raw::Decoder<'static>>,
}

impl Unpacker {
    /// The block in a frame: (index, begin, data, bytes compression saved).
    /// Errors if it is damaged or its hash doesn't match.
    pub fn open(&mut self, f: &[u8]) -> Result<(u32, u32, Vec<u8>, usize), &'static str> {
        if f.len() < HEAD || f[0] != BLOCK {
            return Err("short fasT frame");
        }
        let u32_at = |i: usize| u32::from_be_bytes(f[i..i + 4].try_into().unwrap());
        let (codec, index, begin, len) = (f[1], u32_at(2), u32_at(6), u32_at(10) as usize);
        let want = u64::from_be_bytes(f[14..22].try_into().unwrap());
        let body = &f[HEAD..];
        if len > MAX_BLOCK {
            return Err("fasT frame block too big");
        }
        let data = match codec {
            RAW => body.to_vec(),
            ZSTD => {
                let z = match &mut self.z {
                    Some(z) => z,
                    None => self.z.insert(zstd::bulk::Decompressor::new().map_err(|_| "zstd")?),
                };
                z.decompress(body, len).map_err(|_| "fasT frame does not decompress")?
            }
            ZSTREAM => self.stream_open(body, len)?,
            _ => return Err("unknown fasT codec"),
        };
        if data.len() != len {
            return Err("fasT frame has the wrong length");
        }
        if hash(index, begin, &data) != want {
            return Err("block failed its fasT hash check");
        }
        BLOCKS_CHECKED.fetch_add(1, Ordering::Relaxed);
        let saved = len.saturating_sub(body.len());
        Ok((index, begin, data, saved))
    }

    /// The next block of the connection's stream: exactly `len` bytes, no
    /// more (the output buffer is that size), and never a history bigger
    /// than we offered.
    fn stream_open(&mut self, body: &[u8], len: usize) -> Result<Vec<u8>, &'static str> {
        use zstd::stream::raw::{DParameter, Decoder, InBuffer, Operation, OutBuffer};
        if self.stream.is_none() {
            let mut d = Decoder::new().map_err(|_| "zstd")?;
            d.set_parameter(DParameter::WindowLogMax(WINDOW_LOG)).map_err(|_| "zstd")?;
            self.stream = Some(d);
        }
        let d = self.stream.as_mut().unwrap();
        let mut data = vec![0u8; len];
        let mut input = InBuffer::around(body);
        let mut out = OutBuffer::around(&mut data[..]);
        loop {
            let before = (input.pos(), out.pos());
            d.run(&mut input, &mut out).map_err(|_| "fasT stream does not decompress")?;
            if input.pos() == body.len() && out.pos() == len {
                break;
            }
            if (input.pos(), out.pos()) == before {
                return Err("fasT stream frame has the wrong length");
            }
        }
        Ok(data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compresses_text_and_checks_hashes() {
        let text: Vec<u8> = (0..16384).map(|i| b"the quick brown fox jumps over the lazy dog\n"[i % 44]).collect();
        let mut p = Packer::default();
        let mut u = Unpacker::default();
        let (f, saved) = p.frame(7, 16384, &text, Compress::Block);
        assert!(saved > 15000, "text shrinks a lot ({saved})");
        assert_eq!(f[1], ZSTD);
        let (i, b, d, s) = u.open(&f).unwrap();
        assert_eq!((i, b, s), (7, 16384, saved));
        assert_eq!(d, text);

        // Any damage is caught: in the body, or in where the block claims to go.
        let mut bad = f.clone();
        let last = bad.len() - 1;
        bad[last] ^= 1;
        assert!(u.open(&bad).is_err());
        let mut moved = f.clone();
        moved[9] ^= 1; // begin
        assert_eq!(u.open(&moved), Err("block failed its fasT hash check"));
    }

    #[test]
    fn stops_trying_on_random_data() {
        use rand::RngCore;
        let mut p = Packer::default();
        let mut u = Unpacker::default();
        let mut tried = 0;
        for i in 0..100u32 {
            let mut block = vec![0u8; 16384];
            rand::thread_rng().fill_bytes(&mut block);
            let skipping = p.skip > 0;
            let (f, saved) = p.frame(i, 0, &block, Compress::Block);
            assert_eq!(saved, 0);
            assert_eq!(f[1], RAW);
            if !skipping {
                tried += 1;
            }
            assert_eq!(u.open(&f).unwrap().2, block);
        }
        assert!(tried < 20, "gave up compressing random data ({tried} tries in 100 blocks)");
    }

    fn text_blocks(n: usize) -> Vec<Vec<u8>> {
        let words = ["piece", "peer", "swarm", "tracker", "seed", "block", "hash", "fasT", "chat", "the", "and", "of"];
        let mut x = 7u64;
        (0..n)
            .map(|_| {
                let mut b = Vec::with_capacity(16384);
                while b.len() < 16384 {
                    x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    b.extend_from_slice(words[(x >> 33) as usize % words.len()].as_bytes());
                    b.push(if x % 9 == 0 { b'\n' } else { b' ' });
                }
                b.truncate(16384);
                b
            })
            .collect()
    }

    const STREAM: Compress = Compress::Stream { window_log: WINDOW_LOG, level: LEVEL };

    #[test]
    fn streams_compress_better_and_stay_in_step() {
        use rand::RngCore;
        let mut blocks = text_blocks(40);
        // Incompressible data in the middle: the packer gives up for a while
        // and sends it raw, outside the stream; the stream carries on after.
        for _ in 0..6 {
            let mut r = vec![0u8; 16384];
            rand::thread_rng().fill_bytes(&mut r);
            blocks.insert(20, r);
        }
        blocks.extend(text_blocks(40));
        let (mut ps, mut pb) = (Packer::default(), Packer::default());
        let (mut us, mut ub) = (Unpacker::default(), Unpacker::default());
        let (mut stream_bytes, mut block_bytes) = (0, 0);
        for (i, b) in blocks.iter().enumerate() {
            let (f, _) = ps.frame(i as u32, 0, b, STREAM);
            stream_bytes += f.len();
            assert_eq!(&us.open(&f).unwrap().2, b, "block {i} through the stream");
            let (f, _) = pb.frame(i as u32, 0, b, Compress::Block);
            block_bytes += f.len();
            assert_eq!(&ub.open(&f).unwrap().2, b);
        }
        assert!(stream_bytes * 10 < block_bytes * 9, "the stream compresses clearly better ({stream_bytes} vs {block_bytes} bytes)");
    }

    #[test]
    fn stream_frames_count_on_order() {
        let blocks = text_blocks(6);
        let mut p = Packer::default();
        let frames: Vec<Vec<u8>> = blocks.iter().enumerate().map(|(i, b)| p.frame(i as u32, 0, b, STREAM).0).collect();
        assert!(frames.iter().all(|f| f[1] == ZSTREAM));
        let mut u = Unpacker::default();
        u.open(&frames[0]).unwrap();
        // Frame 1 never arrives: frame 2 can't be read against the wrong history.
        assert!(u.open(&frames[2]).is_err());
    }

    #[test]
    fn refuses_a_bigger_history_than_offered() {
        let blocks = text_blocks(2);
        let mut p = Packer::default();
        let greedy = Compress::Stream { window_log: 27, level: LEVEL };
        let (f, _) = p.frame(0, 0, &blocks[0], greedy);
        assert_eq!(f[1], ZSTREAM);
        assert!(Unpacker::default().open(&f).is_err(), "a 128 MiB window is refused, not allocated");
    }

    /// Sizes on real files: `cargo test --release ratio_on_files -- --ignored --nocapture`
    /// with FASTPROTO_FILES=path1:path2 (pieces of 256 KiB sent in a shuffled order).
    #[test]
    #[ignore]
    fn ratio_on_files() {
        use rand::seq::SliceRandom;
        for path in std::env::var("FASTPROTO_FILES").unwrap_or_default().split(':').filter(|p| !p.is_empty()) {
            let data = std::fs::read(path).unwrap();
            let mut pieces: Vec<&[u8]> = data.chunks(256 * 1024).collect();
            pieces.shuffle(&mut rand::thread_rng());
            for (name, how) in [("block", Compress::Block), ("stream", STREAM), ("stream level 9", Compress::Stream { window_log: WINDOW_LOG, level: 9 })] {
                let (mut p, mut u, mut out) = (Packer::default(), Unpacker::default(), 0usize);
                let t = std::time::Instant::now();
                for (i, piece) in pieces.iter().enumerate() {
                    for (j, b) in piece.chunks(16384).enumerate() {
                        let (f, _) = p.frame(i as u32, j as u32 * 16384, b, how);
                        out += f.len();
                        assert_eq!(u.open(&f).unwrap().2, b);
                    }
                }
                println!("{path}: {name}: {:.2}x smaller, {:.0} MB/s", data.len() as f64 / out as f64, data.len() as f64 / t.elapsed().as_secs_f64() / 1e6);
            }
        }
    }

    #[test]
    fn learns_caps() {
        let hs = dict()
            .put("m", dict().put("ut_metadata", 1i64).put(NAME, 9i64).build())
            .put(NAME, offer(true))
            .build();
        let c = Caps::default();
        assert_eq!(c.ext(), None);
        c.learn(&hs);
        assert_eq!(c.ext(), Some(9));
        assert!(c.zstd.load(Ordering::Relaxed));
        c.learn(&dict().put("m", dict().build()).build());
        assert_eq!(c.ext(), None, "a plain client");
    }
}
