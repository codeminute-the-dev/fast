//! uTP hole punching (BEP 55). Two peers whose routers both turn incoming
//! connections away can still meet if a third peer, connected to both, tells
//! them to call each other at the same moment: each call opens the caller's
//! own router for the other's.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

pub const NAME: &str = "ut_holepunch";
/// Our id for the extension.
pub const OUR_ID: u8 = 4;
/// PEX flag: this peer can be reached by hole punching.
pub const PEX_FLAG: u8 = 0x08;
/// Messages taken from one peer per minute.
pub const PER_MINUTE: u32 = 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    // 1 is "no such peer", for an address that makes no sense.
    NotConnected = 2,
    NoSupport = 3,
    NoSelf = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Msg {
    /// "Put me in touch with this peer."
    Rendezvous(SocketAddr),
    /// "Call this peer now, over uTP."
    Connect(SocketAddr),
    /// "I can't put you in touch with this peer."
    Failed(SocketAddr, u32),
}

impl Msg {
    pub fn failed(addr: SocketAddr, e: Error) -> Msg {
        Msg::Failed(addr, e as u32)
    }

    pub fn encode(&self) -> Vec<u8> {
        let (kind, addr, err) = match *self {
            Msg::Rendezvous(a) => (0, a, None),
            Msg::Connect(a) => (1, a, None),
            Msg::Failed(a, e) => (2, a, Some(e)),
        };
        let mut out = vec![kind];
        match addr.ip() {
            IpAddr::V4(ip) => {
                out.push(0);
                out.extend_from_slice(&ip.octets());
            }
            IpAddr::V6(ip) => {
                out.push(1);
                out.extend_from_slice(&ip.octets());
            }
        }
        out.extend_from_slice(&addr.port().to_be_bytes());
        if let Some(e) = err {
            out.extend_from_slice(&e.to_be_bytes());
        }
        out
    }

    pub fn decode(b: &[u8]) -> Option<Msg> {
        let (ip, rest): (IpAddr, &[u8]) = match b.get(1)? {
            0 => (Ipv4Addr::from(<[u8; 4]>::try_from(b.get(2..6)?).ok()?).into(), &b[6..]),
            1 => (Ipv6Addr::from(<[u8; 16]>::try_from(b.get(2..18)?).ok()?).into(), &b[18..]),
            _ => return None,
        };
        let port = u16::from_be_bytes(rest.get(..2)?.try_into().ok()?);
        if port == 0 {
            return None;
        }
        let addr = SocketAddr::new(ip, port);
        Some(match b[0] {
            0 => Msg::Rendezvous(addr),
            1 => Msg::Connect(addr),
            2 => Msg::Failed(addr, rest.get(2..6).map_or(0, |e| u32::from_be_bytes(e.try_into().unwrap()))),
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_roundtrip() {
        let v4: SocketAddr = "1.2.3.4:6881".parse().unwrap();
        let v6: SocketAddr = "[2001:db8::1]:51413".parse().unwrap();
        for m in [Msg::Rendezvous(v4), Msg::Connect(v6), Msg::failed(v4, Error::NoSupport)] {
            assert_eq!(Msg::decode(&m.encode()), Some(m));
        }
        assert_eq!(Msg::Rendezvous(v4).encode(), [0, 0, 1, 2, 3, 4, 0x1a, 0xe1]);
        // Anything cut short, of an unknown kind or without a port is refused.
        let whole = Msg::Connect(v6).encode();
        assert!((0..whole.len()).all(|n| Msg::decode(&whole[..n]).is_none()));
        assert_eq!(Msg::decode(&[9, 0, 1, 2, 3, 4, 0, 1]), None);
        assert_eq!(Msg::decode(&[1, 0, 1, 2, 3, 4, 0, 0]), None);
    }
}
