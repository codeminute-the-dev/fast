//! Peer wire protocol (BEP 3) with the extension protocol bit (BEP 10)
//! and DHT port message (BEP 5).

use crate::metainfo::Hash;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};

pub const PSTR: &[u8] = b"BitTorrent protocol";
pub const HANDSHAKE_LEN: usize = 68;
/// Largest message we accept (a 16 KiB block is about 16 KiB + 13, bitfields
/// for huge torrents can reach a few hundred KiB).
pub const MAX_MSG: usize = 4 << 20;

#[derive(Clone, Debug)]
pub struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: Hash,
    pub peer_id: Hash,
}

impl Handshake {
    pub fn ours(info_hash: Hash, peer_id: Hash) -> Self {
        let mut reserved = [0u8; 8];
        reserved[5] |= 0x10; // extension protocol
        reserved[7] |= 0x01; // DHT
        reserved[7] |= 0x04; // Fast Extension (BEP 6)
        Handshake { reserved, info_hash, peer_id }
    }

    pub fn encode(&self) -> [u8; HANDSHAKE_LEN] {
        let mut b = [0u8; HANDSHAKE_LEN];
        b[0] = 19;
        b[1..20].copy_from_slice(PSTR);
        b[20..28].copy_from_slice(&self.reserved);
        b[28..48].copy_from_slice(&self.info_hash);
        b[48..68].copy_from_slice(&self.peer_id);
        b
    }

    pub fn decode(b: &[u8; HANDSHAKE_LEN]) -> io::Result<Self> {
        if b[0] != 19 || &b[1..20] != PSTR {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "not a BitTorrent handshake"));
        }
        Ok(Handshake {
            reserved: b[20..28].try_into().unwrap(),
            info_hash: b[28..48].try_into().unwrap(),
            peer_id: b[48..68].try_into().unwrap(),
        })
    }

    pub fn supports_extensions(&self) -> bool {
        self.reserved[5] & 0x10 != 0
    }

    pub fn supports_fast(&self) -> bool {
        self.reserved[7] & 0x04 != 0
    }

    pub fn supports_dht(&self) -> bool {
        self.reserved[7] & 0x01 != 0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    KeepAlive,
    Choke,
    Unchoke,
    Interested,
    NotInterested,
    Have(u32),
    Bitfield(Vec<u8>),
    Request { index: u32, begin: u32, length: u32 },
    Piece { index: u32, begin: u32, data: Vec<u8> },
    Cancel { index: u32, begin: u32, length: u32 },
    Port(u16),
    // The Fast Extension (BEP 6).
    HaveAll,
    HaveNone,
    /// They won't answer this request.
    Reject { index: u32, begin: u32, length: u32 },
    /// We may ask for this piece even while choked.
    AllowedFast(u32),
    Extended { id: u8, payload: Vec<u8> },
    Unknown(u8),
}

impl Message {
    pub fn encode(&self, out: &mut Vec<u8>) {
        fn frame(out: &mut Vec<u8>, id: u8, parts: &[&[u8]]) {
            let len: usize = 1 + parts.iter().map(|p| p.len()).sum::<usize>();
            out.extend_from_slice(&(len as u32).to_be_bytes());
            out.push(id);
            for p in parts {
                out.extend_from_slice(p);
            }
        }
        match self {
            Message::KeepAlive => out.extend_from_slice(&[0, 0, 0, 0]),
            Message::Choke => frame(out, 0, &[]),
            Message::Unchoke => frame(out, 1, &[]),
            Message::Interested => frame(out, 2, &[]),
            Message::NotInterested => frame(out, 3, &[]),
            Message::Have(i) => frame(out, 4, &[&i.to_be_bytes()]),
            Message::Bitfield(b) => frame(out, 5, &[b]),
            Message::Request { index, begin, length } => {
                frame(out, 6, &[&index.to_be_bytes(), &begin.to_be_bytes(), &length.to_be_bytes()])
            }
            Message::Piece { index, begin, data } => frame(out, 7, &[&index.to_be_bytes(), &begin.to_be_bytes(), data]),
            Message::Cancel { index, begin, length } => {
                frame(out, 8, &[&index.to_be_bytes(), &begin.to_be_bytes(), &length.to_be_bytes()])
            }
            Message::Port(p) => frame(out, 9, &[&p.to_be_bytes()]),
            Message::HaveAll => frame(out, 14, &[]),
            Message::HaveNone => frame(out, 15, &[]),
            Message::Reject { index, begin, length } => {
                frame(out, 16, &[&index.to_be_bytes(), &begin.to_be_bytes(), &length.to_be_bytes()])
            }
            Message::AllowedFast(i) => frame(out, 17, &[&i.to_be_bytes()]),
            Message::Extended { id, payload } => frame(out, 20, &[&[*id], payload]),
            Message::Unknown(_) => {}
        }
    }

    pub fn decode(id: u8, mut p: Vec<u8>) -> io::Result<Message> {
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "malformed message");
        let u32_at = |p: &[u8], i: usize| -> io::Result<u32> {
            p.get(i..i + 4).map(|s| u32::from_be_bytes(s.try_into().unwrap())).ok_or_else(bad)
        };
        Ok(match id {
            0 => Message::Choke,
            1 => Message::Unchoke,
            2 => Message::Interested,
            3 => Message::NotInterested,
            4 => Message::Have(u32_at(&p, 0)?),
            5 => Message::Bitfield(p),
            6 | 8 => {
                let (index, begin, length) = (u32_at(&p, 0)?, u32_at(&p, 4)?, u32_at(&p, 8)?);
                if id == 6 { Message::Request { index, begin, length } } else { Message::Cancel { index, begin, length } }
            }
            7 => {
                let (index, begin) = (u32_at(&p, 0)?, u32_at(&p, 4)?);
                let data = p.split_off(8);
                Message::Piece { index, begin, data }
            }
            9 => Message::Port(p.get(0..2).map(|s| u16::from_be_bytes([s[0], s[1]])).ok_or_else(bad)?),
            14 => Message::HaveAll,
            15 => Message::HaveNone,
            16 => Message::Reject { index: u32_at(&p, 0)?, begin: u32_at(&p, 4)?, length: u32_at(&p, 8)? },
            17 => Message::AllowedFast(u32_at(&p, 0)?),
            20 => {
                if p.is_empty() {
                    return Err(bad());
                }
                let payload = p.split_off(1);
                Message::Extended { id: p[0], payload }
            }
            other => Message::Unknown(other),
        })
    }
}

/// Read one length-prefixed message. Returns the message and its size on the wire.
pub async fn read_message<R: AsyncRead + Unpin>(r: &mut R) -> io::Result<(Message, usize)> {
    let len = r.read_u32().await? as usize;
    if len == 0 {
        return Ok((Message::KeepAlive, 4));
    }
    if len > MAX_MSG {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "message too large"));
    }
    let id = r.read_u8().await?;
    let mut payload = vec![0u8; len - 1];
    r.read_exact(&mut payload).await?;
    Ok((Message::decode(id, payload)?, len + 4))
}

/// Bitfield with the wire layout: bit 0 is the high bit of byte 0.
#[derive(Clone, Debug, Default)]
pub struct Bitfield {
    bits: Vec<u8>,
    len: usize,
    ones: usize,
}

impl Bitfield {
    pub fn new(len: usize) -> Self {
        Bitfield { bits: vec![0; len.div_ceil(8)], len, ones: 0 }
    }

    pub fn from_bytes(bytes: &[u8], len: usize) -> Self {
        let mut b = Bitfield::new(len);
        for i in 0..len.min(bytes.len() * 8) {
            if bytes[i / 8] & (0x80 >> (i % 8)) != 0 {
                b.set(i);
            }
        }
        b
    }

    pub fn count(&self) -> usize {
        self.ones
    }
    pub fn all(&self) -> bool {
        self.len > 0 && self.ones == self.len
    }
    pub fn get(&self, i: usize) -> bool {
        i < self.len && self.bits[i / 8] & (0x80 >> (i % 8)) != 0
    }
    pub fn set(&mut self, i: usize) {
        if i < self.len && !self.get(i) {
            self.bits[i / 8] |= 0x80 >> (i % 8);
            self.ones += 1;
        }
    }
    pub fn clear(&mut self, i: usize) {
        if self.get(i) {
            self.bits[i / 8] &= !(0x80 >> (i % 8));
            self.ones -= 1;
        }
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.bits
    }
    pub fn iter_set(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.len).filter(|&i| self.get(i))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn message_roundtrip() {
        let msgs = vec![
            Message::KeepAlive,
            Message::Unchoke,
            Message::Have(7),
            Message::Bitfield(vec![0xff, 0x80]),
            Message::Request { index: 1, begin: 16384, length: 16384 },
            Message::Piece { index: 3, begin: 0, data: vec![1, 2, 3] },
            Message::Port(6881),
            Message::HaveAll,
            Message::HaveNone,
            Message::Reject { index: 1, begin: 16384, length: 16384 },
            Message::AllowedFast(9),
            Message::Extended { id: 0, payload: b"de".to_vec() },
        ];
        let mut buf = Vec::new();
        for m in &msgs {
            m.encode(&mut buf);
        }
        let mut r = &buf[..];
        for m in &msgs {
            let (got, _) = read_message(&mut r).await.unwrap();
            assert_eq!(&got, m);
        }
    }

    #[test]
    fn bitfield() {
        let mut b = Bitfield::new(10);
        b.set(0);
        b.set(9);
        assert_eq!(b.as_bytes(), &[0x80, 0x40]);
        assert_eq!(b.count(), 2);
        let c = Bitfield::from_bytes(&[0xff, 0xff], 10);
        assert!(c.all());
    }
}
