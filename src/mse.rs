//! Message stream encryption (MSE/PE): the obfuscated handshake most clients
//! call "protocol encryption". A Diffie-Hellman exchange over a 768-bit prime
//! gives both sides a shared secret; the rest of the connection is RC4.
//!
//! Spec: https://wiki.vuze.com/w/Message_Stream_Encryption

use crate::metainfo::Hash;
use rand::Rng;
use sha1::{Digest, Sha1};
use std::io;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;

/// When to encrypt peer connections.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encryption {
    /// Plain connections only.
    Off,
    /// Try encrypted first, fall back to plain; accept both.
    Prefer,
    /// Encrypted connections only, both ways.
    Require,
}

impl Encryption {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" | "no" | "false" | "0" | "disabled" => Some(Encryption::Off),
            "prefer" | "yes" | "on" | "true" | "1" | "enabled" => Some(Encryption::Prefer),
            "require" | "required" | "forced" | "force" => Some(Encryption::Require),
            _ => None,
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Encryption::Off => "off",
            Encryption::Prefer => "prefer",
            Encryption::Require => "require",
        }
    }
}

// ------------------------------------------------------------------ RC4

#[derive(Clone)]
pub struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    fn raw(key: &[u8]) -> Self {
        let mut s = [0u8; 256];
        for (i, x) in s.iter_mut().enumerate() {
            *x = i as u8;
        }
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        Rc4 { s, i: 0, j: 0 }
    }

    /// RC4 with the first 1024 bytes of keystream thrown away, as MSE says.
    pub fn new(key: &[u8]) -> Self {
        let mut r = Rc4::raw(key);
        r.apply(&mut [0u8; 1024]);
        r
    }

    pub fn apply(&mut self, buf: &mut [u8]) {
        let (mut i, mut j) = (self.i, self.j);
        let s = &mut self.s;
        let mut next = || {
            i = i.wrapping_add(1);
            let si = s[i as usize];
            j = j.wrapping_add(si);
            let sj = s[j as usize];
            s[i as usize] = sj;
            s[j as usize] = si;
            s[si.wrapping_add(sj) as usize]
        };
        // Eight bytes of keystream at a time, applied as one word: about
        // 1.6 times faster than byte by byte.
        let mut words = buf.chunks_exact_mut(8);
        for w in &mut words {
            let mut ks = 0u64;
            for k in 0..8 {
                ks |= (next() as u64) << (8 * k);
            }
            let v = u64::from_le_bytes((&*w).try_into().unwrap()) ^ ks;
            w.copy_from_slice(&v.to_le_bytes());
        }
        for b in words.into_remainder() {
            *b ^= next();
        }
        self.i = i;
        self.j = j;
    }
}

// ------------------------------------------------- 768-bit Diffie-Hellman

const LIMBS: usize = 24; // 24 x 32 bits = 768
type Big = [u32; LIMBS]; // least significant limb first

const PRIME_HEX: &str = "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563";

struct Group {
    p: Big,
    /// -p^-1 mod 2^32, for Montgomery reduction.
    n0: u32,
    /// R^2 mod p where R = 2^768.
    r2: Big,
}

fn group() -> &'static Group {
    static G: OnceLock<Group> = OnceLock::new();
    G.get_or_init(|| {
        let bytes: Vec<u8> =
            (0..PRIME_HEX.len()).step_by(2).map(|i| u8::from_str_radix(&PRIME_HEX[i..i + 2], 16).unwrap()).collect();
        let p = from_be(&bytes);
        let mut inv = 1u32;
        for _ in 0..5 {
            inv = inv.wrapping_mul(2u32.wrapping_sub(p[0].wrapping_mul(inv)));
        }
        let mut r2 = [0u32; LIMBS];
        r2[0] = 1;
        for _ in 0..2 * 32 * LIMBS {
            let carry = shl1(&mut r2);
            if carry || geq(&r2, &p) {
                sub(&mut r2, &p);
            }
        }
        Group { p, n0: inv.wrapping_neg(), r2 }
    })
}

fn from_be(b: &[u8]) -> Big {
    let mut x = [0u32; LIMBS];
    for (k, chunk) in b.rchunks(4).enumerate().take(LIMBS) {
        let mut v = 0u32;
        for &byte in chunk {
            v = (v << 8) | byte as u32;
        }
        x[k] = v;
    }
    x
}

fn to_be(x: &Big) -> [u8; 96] {
    let mut out = [0u8; 96];
    for k in 0..LIMBS {
        out[96 - 4 * (k + 1)..96 - 4 * k].copy_from_slice(&x[k].to_be_bytes());
    }
    out
}

fn geq(a: &Big, b: &Big) -> bool {
    for k in (0..LIMBS).rev() {
        if a[k] != b[k] {
            return a[k] > b[k];
        }
    }
    true
}

fn sub(a: &mut Big, b: &Big) {
    let mut borrow = 0i64;
    for k in 0..LIMBS {
        let d = a[k] as i64 - b[k] as i64 - borrow;
        a[k] = d as u32;
        borrow = (d < 0) as i64;
    }
}

fn shl1(a: &mut Big) -> bool {
    let mut carry = 0u32;
    for x in a.iter_mut() {
        let next = *x >> 31;
        *x = (*x << 1) | carry;
        carry = next;
    }
    carry != 0
}

/// a * b / R mod p (Montgomery multiplication, CIOS form).
fn mont_mul(a: &Big, b: &Big, g: &Group) -> Big {
    let p = &g.p;
    let mut t = [0u32; LIMBS + 2];
    for i in 0..LIMBS {
        let mut c = 0u64;
        for j in 0..LIMBS {
            let s = t[j] as u64 + a[j] as u64 * b[i] as u64 + c;
            t[j] = s as u32;
            c = s >> 32;
        }
        let s = t[LIMBS] as u64 + c;
        t[LIMBS] = s as u32;
        t[LIMBS + 1] = (s >> 32) as u32;
        let m = t[0].wrapping_mul(g.n0);
        let mut c = (t[0] as u64 + m as u64 * p[0] as u64) >> 32;
        for j in 1..LIMBS {
            let s = t[j] as u64 + m as u64 * p[j] as u64 + c;
            t[j - 1] = s as u32;
            c = s >> 32;
        }
        let s = t[LIMBS] as u64 + c;
        t[LIMBS - 1] = s as u32;
        t[LIMBS] = t[LIMBS + 1] + (s >> 32) as u32;
    }
    let mut r = [0u32; LIMBS];
    r.copy_from_slice(&t[..LIMBS]);
    if t[LIMBS] != 0 || geq(&r, p) {
        sub(&mut r, p);
    }
    r
}

/// base^exp mod p, with exp as big-endian bytes.
fn modpow(base: &Big, exp: &[u8]) -> Big {
    let g = group();
    let mut one = [0u32; LIMBS];
    one[0] = 1;
    let b = mont_mul(base, &g.r2, g);
    let mut acc = mont_mul(&one, &g.r2, g);
    for byte in exp {
        for bit in (0..8).rev() {
            acc = mont_mul(&acc, &acc, g);
            if byte >> bit & 1 == 1 {
                acc = mont_mul(&acc, &b, g);
            }
        }
    }
    mont_mul(&acc, &one, g)
}

/// A fresh key pair: (private exponent, public value).
fn keypair() -> ([u8; 20], [u8; 96]) {
    let private: [u8; 20] = rand::thread_rng().r#gen();
    let mut two = [0u32; LIMBS];
    two[0] = 2;
    (private, to_be(&modpow(&two, &private)))
}

fn shared_secret(their_public: &[u8; 96], private: &[u8; 20]) -> io::Result<[u8; 96]> {
    let y = from_be(their_public);
    let mut one = [0u32; LIMBS];
    one[0] = 1;
    // Reject 0, 1 and anything not below p.
    if geq(&y, &group().p) || geq(&one, &y) {
        return Err(bad("peer sent an invalid key"));
    }
    Ok(to_be(&modpow(&y, private)))
}

// ------------------------------------------------------------- handshake

const VC: [u8; 8] = [0; 8];
const CRYPTO_PLAIN: u32 = 1;
const CRYPTO_RC4: u32 = 2;
const MAX_PAD: usize = 512;

fn hash(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    h.finalize().into()
}

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

fn random_pad() -> Vec<u8> {
    let mut rng = rand::thread_rng();
    let n = rng.gen_range(0..=128);
    (0..n).map(|_| rng.r#gen()).collect()
}

async fn read_more(stream: &mut Transport, buf: &mut Vec<u8>) -> io::Result<()> {
    let mut tmp = [0u8; 2048];
    let n = stream.read(&mut tmp).await?;
    if n == 0 {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    buf.extend_from_slice(&tmp[..n]);
    Ok(())
}

async fn fill(stream: &mut Transport, buf: &mut Vec<u8>, n: usize) -> io::Result<()> {
    while buf.len() < n {
        read_more(stream, buf).await?;
    }
    Ok(())
}

/// Read until `pattern` shows up within `limit` bytes; drop everything up
/// to and including it.
async fn sync(stream: &mut Transport, buf: &mut Vec<u8>, pattern: &[u8], limit: usize) -> io::Result<()> {
    loop {
        if let Some(pos) = buf.windows(pattern.len()).position(|w| w == pattern) {
            buf.drain(..pos + pattern.len());
            return Ok(());
        }
        if buf.len() >= limit + pattern.len() {
            return Err(bad("encrypted handshake did not line up"));
        }
        read_more(stream, buf).await?;
    }
}

/// Take `n` bytes off the front of `buf` (reading more if needed), decrypted.
async fn take(stream: &mut Transport, buf: &mut Vec<u8>, n: usize, rc4: &mut Rc4) -> io::Result<Vec<u8>> {
    fill(stream, buf, n).await?;
    let mut out: Vec<u8> = buf.drain(..n).collect();
    rc4.apply(&mut out);
    Ok(out)
}

/// Outgoing: run the encrypted handshake. `initial` (our BitTorrent
/// handshake) rides along, so the caller should not send it again.
pub async fn initiate(mut stream: Transport, info_hash: &Hash, initial: &[u8], allow_plain: bool) -> io::Result<PeerConn> {
    let (private, public) = keypair();
    let mut out = public.to_vec();
    out.extend(random_pad());
    stream.write_all(&out).await?;

    let mut buf = Vec::new();
    fill(&mut stream, &mut buf, 96).await?;
    let their_public: [u8; 96] = buf[..96].try_into().unwrap();
    buf.drain(..96);
    let s = shared_secret(&their_public, &private)?;
    let mut enc = Rc4::new(&hash(&[b"keyA", &s, info_hash]));
    let mut dec = Rc4::new(&hash(&[b"keyB", &s, info_hash]));

    let mut msg = hash(&[b"req1", &s]).to_vec();
    let req2 = hash(&[b"req2", info_hash]);
    let req3 = hash(&[b"req3", &s]);
    msg.extend(req2.iter().zip(req3).map(|(a, b)| a ^ b));
    let mut tail = VC.to_vec();
    let provide = if allow_plain { CRYPTO_RC4 | CRYPTO_PLAIN } else { CRYPTO_RC4 };
    tail.extend(provide.to_be_bytes());
    tail.extend(0u16.to_be_bytes()); // no padding C
    tail.extend((initial.len() as u16).to_be_bytes());
    tail.extend_from_slice(initial);
    enc.apply(&mut tail);
    msg.extend(tail);
    stream.write_all(&msg).await?;

    // Their reply starts after up to 512 bytes of padding with an encrypted VC.
    let mut vc = VC;
    dec.clone().apply(&mut vc);
    sync(&mut stream, &mut buf, &vc, MAX_PAD).await?;
    dec.apply(&mut [0u8; 8]);
    let head = take(&mut stream, &mut buf, 6, &mut dec).await?;
    let select = u32::from_be_bytes(head[..4].try_into().unwrap());
    let pad_d = u16::from_be_bytes(head[4..6].try_into().unwrap()) as usize;
    if pad_d > MAX_PAD {
        return Err(bad("encrypted handshake padding too long"));
    }
    take(&mut stream, &mut buf, pad_d, &mut dec).await?;
    match select {
        CRYPTO_RC4 => {
            dec.apply(&mut buf);
            Ok(PeerConn { stream, enc: Some(enc), dec: Some(dec), pending: buf, encrypted: true })
        }
        CRYPTO_PLAIN if allow_plain => Ok(PeerConn { stream, enc: None, dec: None, pending: buf, encrypted: false }),
        _ => Err(bad("peer chose an encryption method we did not offer")),
    }
}

/// True if these first bytes start a plain BitTorrent handshake.
pub fn looks_plain(first: &[u8]) -> bool {
    first.first() == Some(&19) && first.get(1..20).is_none_or(|p| p == &b"BitTorrent protocol"[..p.len()])
}

/// Incoming: answer an encrypted handshake. `buf` holds bytes already read.
/// Returns the connection and which of `info_hashes` the peer asked for.
pub async fn respond(
    mut stream: Transport,
    mut buf: Vec<u8>,
    info_hashes: &[Hash],
    allow_plain: bool,
) -> io::Result<(PeerConn, Hash)> {
    fill(&mut stream, &mut buf, 96).await?;
    let their_public: [u8; 96] = buf[..96].try_into().unwrap();
    buf.drain(..96);
    let (private, public) = keypair();
    let mut out = public.to_vec();
    out.extend(random_pad());
    stream.write_all(&out).await?;
    let s = shared_secret(&their_public, &private)?;

    sync(&mut stream, &mut buf, &hash(&[b"req1", &s]), MAX_PAD).await?;
    fill(&mut stream, &mut buf, 20).await?;
    let req3 = hash(&[b"req3", &s]);
    let req2: Vec<u8> = buf.drain(..20).zip(req3).map(|(a, b)| a ^ b).collect();
    let info_hash = *info_hashes
        .iter()
        .find(|ih| hash(&[b"req2", &ih[..]])[..] == req2[..])
        .ok_or_else(|| bad("peer asked for a torrent we don't have"))?;
    let mut dec = Rc4::new(&hash(&[b"keyA", &s, &info_hash]));
    let mut enc = Rc4::new(&hash(&[b"keyB", &s, &info_hash]));

    let head = take(&mut stream, &mut buf, 14, &mut dec).await?;
    if head[..8] != VC {
        return Err(bad("bad verification bytes"));
    }
    let provide = u32::from_be_bytes(head[8..12].try_into().unwrap());
    let pad_c = u16::from_be_bytes(head[12..14].try_into().unwrap()) as usize;
    if pad_c > MAX_PAD {
        return Err(bad("encrypted handshake padding too long"));
    }
    take(&mut stream, &mut buf, pad_c, &mut dec).await?;
    let ia_len = u16::from_be_bytes(take(&mut stream, &mut buf, 2, &mut dec).await?[..].try_into().unwrap()) as usize;
    let initial = take(&mut stream, &mut buf, ia_len, &mut dec).await?;

    let select = if provide & CRYPTO_RC4 != 0 {
        CRYPTO_RC4
    } else if provide & CRYPTO_PLAIN != 0 && allow_plain {
        CRYPTO_PLAIN
    } else {
        return Err(bad("no encryption method in common"));
    };
    let mut reply = VC.to_vec();
    reply.extend(select.to_be_bytes());
    reply.extend(0u16.to_be_bytes());
    enc.apply(&mut reply);
    stream.write_all(&reply).await?;

    let rc4 = select == CRYPTO_RC4;
    if rc4 {
        dec.apply(&mut buf);
    }
    let mut pending = initial;
    pending.extend(buf);
    let conn = PeerConn {
        stream,
        enc: rc4.then_some(enc),
        dec: rc4.then_some(dec),
        pending,
        encrypted: rc4,
    };
    Ok((conn, info_hash))
}

// ------------------------------------------------------------ the stream

type BoxRead = Box<dyn AsyncRead + Send + Unpin>;
type BoxWrite = Box<dyn AsyncWrite + Send + Unpin>;

/// The socket under a peer connection: TCP, or uTP over our UDP port.
pub enum Transport {
    Tcp(TcpStream),
    Utp(crate::utp::UtpStream),
}

impl Transport {
    pub fn is_utp(&self) -> bool {
        matches!(self, Transport::Utp(_))
    }

    fn into_split(self) -> (BoxRead, BoxWrite) {
        match self {
            Transport::Tcp(s) => {
                let (r, w) = s.into_split();
                (Box::new(r), Box::new(w))
            }
            Transport::Utp(s) => (Box::new(s.clone()), Box::new(s)),
        }
    }
}

impl AsyncRead for Transport {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Transport::Tcp(s) => Pin::new(s).poll_read(cx, buf),
            Transport::Utp(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Transport {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Transport::Tcp(s) => Pin::new(s).poll_write(cx, buf),
            Transport::Utp(s) => Pin::new(s).poll_write(cx, buf),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Transport::Tcp(s) => Pin::new(s).poll_flush(cx),
            Transport::Utp(s) => Pin::new(s).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Transport::Tcp(s) => Pin::new(s).poll_shutdown(cx),
            Transport::Utp(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// A peer connection, plain or RC4-encrypted, before it is split in two.
pub struct PeerConn {
    stream: Transport,
    enc: Option<Rc4>,
    dec: Option<Rc4>,
    /// Bytes already received (decrypted) that the reader has not seen yet.
    pending: Vec<u8>,
    pub encrypted: bool,
}

impl PeerConn {
    pub fn plain(stream: Transport) -> Self {
        PeerConn { stream, enc: None, dec: None, pending: Vec::new(), encrypted: false }
    }

    pub fn set_nodelay(&self) {
        if let Transport::Tcp(s) = &self.stream {
            s.set_nodelay(true).ok();
        }
    }

    pub fn is_utp(&self) -> bool {
        self.stream.is_utp()
    }

    pub async fn read_exact(&mut self, out: &mut [u8]) -> io::Result<()> {
        let n = self.pending.len().min(out.len());
        out[..n].copy_from_slice(&self.pending[..n]);
        self.pending.drain(..n);
        if n < out.len() {
            self.stream.read_exact(&mut out[n..]).await?;
            if let Some(d) = &mut self.dec {
                d.apply(&mut out[n..]);
            }
        }
        Ok(())
    }

    pub async fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        match &mut self.enc {
            Some(e) => {
                let mut v = data.to_vec();
                e.apply(&mut v);
                self.stream.write_all(&v).await
            }
            None => self.stream.write_all(data).await,
        }
    }

    pub fn into_split(self) -> (CryptoReader, CryptoWriter) {
        let (rd, wr) = self.stream.into_split();
        (
            CryptoReader { inner: rd, dec: self.dec, pending: self.pending, pos: 0 },
            CryptoWriter { inner: wr, enc: self.enc, out: Vec::new(), pos: 0 },
        )
    }
}

pub struct CryptoReader {
    inner: BoxRead,
    dec: Option<Rc4>,
    pending: Vec<u8>,
    pos: usize,
}

impl AsyncRead for CryptoReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let me = &mut *self;
        if me.pos < me.pending.len() {
            let n = (me.pending.len() - me.pos).min(buf.remaining());
            buf.put_slice(&me.pending[me.pos..me.pos + n]);
            me.pos += n;
            if me.pos == me.pending.len() {
                me.pending = Vec::new();
                me.pos = 0;
            }
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        ready!(Pin::new(&mut me.inner).poll_read(cx, buf))?;
        if let Some(d) = &mut me.dec {
            d.apply(&mut buf.filled_mut()[before..]);
        }
        Poll::Ready(Ok(()))
    }
}

pub struct CryptoWriter {
    inner: BoxWrite,
    enc: Option<Rc4>,
    /// Encrypted bytes accepted from the caller but not yet on the socket.
    out: Vec<u8>,
    pos: usize,
}

impl CryptoWriter {
    fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.pos < self.out.len() {
            let n = ready!(Pin::new(&mut self.inner).poll_write(cx, &self.out[self.pos..]))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.pos += n;
        }
        self.out.clear();
        self.pos = 0;
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for CryptoWriter {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let me = &mut *self;
        if me.enc.is_none() {
            return Pin::new(&mut me.inner).poll_write(cx, buf);
        }
        ready!(me.poll_drain(cx))?;
        me.out.extend_from_slice(buf);
        me.enc.as_mut().unwrap().apply(&mut me.out);
        // Start sending now; whatever is left goes out on the next write or flush.
        if let Poll::Ready(Ok(n)) = Pin::new(&mut me.inner).poll_write(cx, &me.out) {
            me.pos = n;
        }
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_drain(cx))?;
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        ready!(self.poll_drain(cx))?;
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rc4_known_answer() {
        let mut data = *b"Plaintext";
        Rc4::raw(b"Key").apply(&mut data);
        assert_eq!(data, [0xBB, 0xF3, 0x16, 0xE8, 0xD9, 0x40, 0xAF, 0x0A, 0xD3]);
    }

    #[test]
    fn rc4_matches_rfc_6229_and_any_chunking() {
        // RFC 6229, 40-bit key 0x0102030405, keystream bytes 0..16
        let mut ks = [0u8; 16];
        Rc4::raw(&[1, 2, 3, 4, 5]).apply(&mut ks);
        assert_eq!(ks, [0xb2, 0x39, 0x63, 0x05, 0xf0, 0x3d, 0xc0, 0x27, 0xcc, 0xc3, 0x52, 0x4a, 0x0a, 0x11, 0x18, 0xa8]);
        // The word-at-a-time path gives the same stream as plain RC4,
        // however the data is cut up.
        let mut s: Vec<u8> = (0..=255).collect();
        let key = b"chunking key";
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let (mut i, mut j) = (0u8, 0u8);
        let reference: Vec<u8> = (0..20_000)
            .map(|_| {
                i = i.wrapping_add(1);
                j = j.wrapping_add(s[i as usize]);
                s.swap(i as usize, j as usize);
                s[s[i as usize].wrapping_add(s[j as usize]) as usize]
            })
            .collect();
        let mut rc4 = Rc4::raw(key);
        let mut got = vec![0u8; 20_000];
        let mut at = 0;
        for n in [1, 7, 8, 9, 15, 16, 17, 100, 3, 4096, 5, 15_000].iter().cycle() {
            let end = (at + n).min(got.len());
            rc4.apply(&mut got[at..end]);
            at = end;
            if at == got.len() {
                break;
            }
        }
        assert_eq!(got, reference);
    }

    #[test]
    fn modpow_matches_reference() {
        // pow(2, 0x0102...14, P) computed independently (Python).
        let exp: Vec<u8> = (1..=20).collect();
        let mut two = [0u32; LIMBS];
        two[0] = 2;
        let got = to_be(&modpow(&two, &exp));
        let want = "96e112dab29e8c5272accb9b17b26887ce54a144a4e3b697c7d159b7a817e556b0918db2b4c658e02a87f7e5fb14b18a553e084cbf3dad2d30f16596ccb982d406258c61b30c5c1dae2ddc60bdbd48d79896312aad63238c39e1a633821eb693";
        let got_hex: String = got.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(got_hex, want);
    }

    #[test]
    fn dh_agrees() {
        let (a, ya) = keypair();
        let (b, yb) = keypair();
        assert_eq!(shared_secret(&yb, &a).unwrap(), shared_secret(&ya, &b).unwrap());
    }

    #[tokio::test]
    async fn handshake_both_ways() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ih: Hash = [7u8; 20];
        let other: Hash = [9u8; 20];
        let server = tokio::spawn(async move {
            let (s, _) = listener.accept().await.unwrap();
            let mut s = Transport::Tcp(s);
            let mut first = vec![0u8; 20];
            s.read_exact(&mut first).await.unwrap();
            assert!(!looks_plain(&first));
            let (mut conn, found) = respond(s, first, &[other, ih], true).await.unwrap();
            assert_eq!(found, ih);
            let mut hello = [0u8; 5];
            conn.read_exact(&mut hello).await.unwrap();
            assert_eq!(&hello, b"hello");
            let (mut r, mut w) = conn.into_split();
            w.write_all(b"reply over the split writer").await.unwrap();
            w.flush().await.unwrap();
            let mut more = vec![0u8; 100_000];
            r.read_exact(&mut more).await.unwrap();
            assert!(more.iter().enumerate().all(|(i, b)| *b == (i % 251) as u8));
        });
        let s = Transport::Tcp(TcpStream::connect(addr).await.unwrap());
        let conn = initiate(s, &ih, b"hello", false).await.unwrap();
        assert!(conn.encrypted);
        let (mut r, mut w) = conn.into_split();
        let mut reply = vec![0u8; 27];
        r.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"reply over the split writer");
        let big: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
        w.write_all(&big).await.unwrap();
        w.flush().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn handshake_over_utp() {
        use crate::utp::Utp;
        use std::sync::Arc;
        let a = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let b = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let b_addr = b.local_addr().unwrap();
        let (ua, _) = Utp::start(a, None, true);
        let (_ub, mut incoming) = Utp::start(b, None, true);
        let ih: Hash = [3u8; 20];
        let server = tokio::spawn(async move {
            let (s, _) = incoming.recv().await.unwrap();
            let mut s = Transport::Utp(s);
            let mut first = vec![0u8; 20];
            s.read_exact(&mut first).await.unwrap();
            let (mut conn, found) = respond(s, first, &[ih], true).await.unwrap();
            assert_eq!(found, ih);
            assert!(conn.is_utp() && conn.encrypted);
            let mut hello = [0u8; 5];
            conn.read_exact(&mut hello).await.unwrap();
            let (mut r, mut w) = conn.into_split();
            w.write_all(&hello).await.unwrap();
            let mut more = vec![0u8; 300_000];
            r.read_exact(&mut more).await.unwrap();
            assert!(more.iter().enumerate().all(|(i, b)| *b == (i % 253) as u8));
        });
        let s = Transport::Utp(ua.connect(b_addr).await.unwrap());
        let conn = initiate(s, &ih, b"hello", false).await.unwrap();
        let (mut r, mut w) = conn.into_split();
        let mut echo = [0u8; 5];
        r.read_exact(&mut echo).await.unwrap();
        assert_eq!(&echo, b"hello");
        let big: Vec<u8> = (0..300_000).map(|i| (i % 253) as u8).collect();
        w.write_all(&big).await.unwrap();
        w.flush().await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(10), server).await.unwrap().unwrap();
    }
}
