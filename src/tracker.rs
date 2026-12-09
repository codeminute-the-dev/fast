//! Tracker announces over HTTP(S) (BEP 3, BEP 23 compact peers) and UDP (BEP 15).

use crate::bencode;
use crate::metainfo::{Hash, percent_encode};
use anyhow::{Context, Result, anyhow, bail};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::time::timeout;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    None,
    Started,
    Completed,
    Stopped,
}

#[derive(Clone, Debug)]
pub struct Announce {
    pub info_hash: Hash,
    pub peer_id: Hash,
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: Event,
    pub num_want: u32,
    pub key: u32,
}

#[derive(Clone, Debug, Default)]
pub struct Response {
    pub interval: Duration,
    pub peers: Vec<SocketAddr>,
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    pub warning: Option<String>,
}

/// Read at most `max` bytes of a response body; anything bigger is an error,
/// so a hostile server can't make us buffer gigabytes.
pub async fn body_capped(mut resp: reqwest::Response, max: usize) -> std::result::Result<Vec<u8>, String> {
    if resp.content_length().is_some_and(|l| l > max as u64) {
        return Err("reply too big".into());
    }
    let mut out = Vec::new();
    while let Some(c) = resp.chunk().await.map_err(|e| if e.is_timeout() { "timed out".to_string() } else { "reply broke off".to_string() })? {
        if out.len() + c.len() > max {
            return Err("reply too big".into());
        }
        out.extend_from_slice(&c);
    }
    Ok(out)
}

/// The host part of a URL, without brackets around an IPv6 address. Read
/// the way the HTTP client reads it: "http://127.1/" and "http://0x7f.0.0.1/"
/// both go to 127.0.0.1.
pub fn url_host(url: &str) -> String {
    if let Some(h) = reqwest::Url::parse(url).ok().and_then(|u| u.host_str().map(str::to_string)) {
        return h.trim_start_matches('[').trim_end_matches(']').to_string();
    }
    let rest = url.split_once("://").map(|(_, r)| r).unwrap_or(url);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let hostport = authority.rsplit_once('@').map(|(_, h)| h).unwrap_or(authority);
    if let Some(v6) = hostport.strip_prefix('[') {
        return v6.split(']').next().unwrap_or("").to_string();
    }
    hostport.split(':').next().unwrap_or("").to_string()
}

/// True for hosts on this computer or the local network: loopback, private
/// and link-local addresses, and names only a local network resolves.
pub fn is_local_host(host: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return match ip {
            std::net::IpAddr::V4(a) => {
                a.is_loopback() || a.is_private() || a.is_link_local() || a.is_unspecified() || a.is_broadcast()
                    || (a.octets()[0] == 100 && (64..128).contains(&a.octets()[1])) // carrier-grade NAT
            }
            std::net::IpAddr::V6(a) => {
                let s = a.segments();
                a.is_loopback() || a.is_unspecified() || (s[0] & 0xfe00) == 0xfc00 || (s[0] & 0xffc0) == 0xfe80
                    || a.to_ipv4_mapped().is_some_and(|v4| is_local_host(&v4.to_string()))
            }
        };
    }
    host.is_empty()
        || !host.contains('.')
        || ["localhost", ".localhost", ".local", ".lan", ".home", ".internal", ".home.arpa", ".localdomain"]
            .iter()
            .any(|s| if s.starts_with('.') { host.ends_with(s) } else { host == *s })
}

/// Redirects: at most 5, and never from the internet onto the local network
/// (a tracker or web seed must not be able to aim us at a router's pages).
pub fn redirect_policy() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|attempt| {
        if attempt.previous().len() >= 5 {
            return attempt.error("too many redirects");
        }
        let local = |u: &reqwest::Url| is_local_host(&url_host(u.as_str()));
        let to_local = local(attempt.url());
        let from_local = attempt.previous().first().is_some_and(local);
        if to_local && !from_local {
            attempt.error("redirect onto the local network refused")
        } else {
            attempt.follow()
        }
    })
}

/// A torrent comes from anywhere, so its trackers may only reach a device on
/// the local network in the usual way: a path ending in /announce. That keeps
/// local trackers working and stops crafted links to other local pages.
pub fn tracker_allowed(url: &str) -> bool {
    if !(url.starts_with("http://") || url.starts_with("https://")) || !is_local_host(&url_host(url)) {
        return true;
    }
    let rest = url.split_once("://").map(|(_, r)| r).unwrap_or("");
    let path = rest.find('/').map(|i| &rest[i..]).unwrap_or("/");
    let path = path.split(['?', '#']).next().unwrap_or("");
    path.to_ascii_lowercase().ends_with("/announce") && !url.contains('?') && !url.contains('#')
}

pub async fn announce(url: &str, a: &Announce, http: &reqwest::Client) -> Result<Response> {
    if !tracker_allowed(url) {
        bail!("a tracker on the local network must be a plain …/announce address");
    }
    if url.starts_with("udp://") {
        timeout(Duration::from_secs(30), udp_announce(url, a)).await.map_err(|_| anyhow!("timed out"))?
    } else if url.starts_with("http://") || url.starts_with("https://") {
        http_announce(url, a, http).await
    } else {
        bail!("unsupported tracker type")
    }
}

async fn http_announce(url: &str, a: &Announce, http: &reqwest::Client) -> Result<Response> {
    let mut q = format!(
        "{}{}info_hash={}&peer_id={}&port={}&uploaded={}&downloaded={}&left={}&compact=1&no_peer_id=1&numwant={}&key={:08x}",
        url,
        if url.contains('?') { '&' } else { '?' },
        percent_encode(&a.info_hash),
        percent_encode(&a.peer_id),
        a.port,
        a.uploaded,
        a.downloaded,
        a.left,
        a.num_want,
        a.key
    );
    match a.event {
        Event::Started => q.push_str("&event=started"),
        Event::Completed => q.push_str("&event=completed"),
        Event::Stopped => q.push_str("&event=stopped"),
        Event::None => {}
    }
    let resp = http.get(&q).timeout(Duration::from_secs(30)).send().await.map_err(|e| anyhow!("{}", short_err(&e)))?;
    let status = resp.status();
    let body = body_capped(resp, 2 << 20).await.map_err(|e| anyhow!("{e}"))?;
    if !status.is_success() && body.first() != Some(&b'd') {
        bail!("HTTP {}", status.as_u16());
    }
    let v = bencode::decode(&body).or_else(|_| bencode::decode_prefix(&body).map(|(v, _)| v)).context("bad tracker reply")?;
    if let Some(reason) = v.bytes("failure reason") {
        bail!("{}", String::from_utf8_lossy(reason));
    }
    let mut r = Response {
        interval: Duration::from_secs(v.int("interval").unwrap_or(1800).clamp(60, 3 * 3600) as u64),
        seeders: v.int("complete").map(|n| n as u32),
        leechers: v.int("incomplete").map(|n| n as u32),
        warning: v.bytes("warning message").map(|w| String::from_utf8_lossy(w).into_owned()),
        ..Default::default()
    };
    match v.get("peers") {
        Some(bencode::Value::Bytes(b)) => r.peers.extend(parse_compact_v4(b)),
        Some(bencode::Value::List(list)) => {
            for p in list {
                if let (Some(ip), Some(port)) = (p.str("ip"), p.int("port")) {
                    if let Ok(ip) = ip.parse::<IpAddr>() {
                        r.peers.push(SocketAddr::new(ip, port as u16));
                    }
                }
            }
        }
        _ => {}
    }
    if let Some(b) = v.bytes("peers6") {
        r.peers.extend(parse_compact_v6(b));
    }
    Ok(r)
}

fn short_err(e: &reqwest::Error) -> String {
    if e.is_timeout() {
        "timed out".into()
    } else if e.is_connect() {
        "could not connect".into()
    } else {
        let mut s = e.to_string();
        let mut src = std::error::Error::source(e);
        while let Some(inner) = src {
            s = inner.to_string();
            src = inner.source();
        }
        s
    }
}

pub fn parse_compact_v4(b: &[u8]) -> impl Iterator<Item = SocketAddr> + '_ {
    b.chunks_exact(6).map(|c| {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(c[0], c[1], c[2], c[3])), u16::from_be_bytes([c[4], c[5]]))
    })
}

pub fn parse_compact_v6(b: &[u8]) -> impl Iterator<Item = SocketAddr> + '_ {
    b.chunks_exact(18).map(|c| {
        let ip: [u8; 16] = c[..16].try_into().unwrap();
        SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip)), u16::from_be_bytes([c[16], c[17]]))
    })
}

fn host_port(url: &str) -> Result<String> {
    let rest = url.splitn(2, "://").nth(1).ok_or_else(|| anyhow!("bad url"))?;
    let hp = rest.split(['/', '?']).next().unwrap_or("");
    if hp.is_empty() {
        bail!("bad url");
    }
    Ok(hp.to_string())
}

async fn udp_announce(url: &str, a: &Announce) -> Result<Response> {
    let hp = host_port(url)?;
    let addr = tokio::net::lookup_host(&hp)
        .await
        .map_err(|_| anyhow!("cannot resolve host"))?
        .find(|a| a.is_ipv4())
        .ok_or_else(|| anyhow!("no IPv4 address"))?;
    let sock = UdpSocket::bind("0.0.0.0:0").await?;
    sock.connect(addr).await?;

    // Connect: obtain a connection id.
    let tid: u32 = rand::random();
    let mut req = Vec::with_capacity(16);
    req.extend_from_slice(&0x41727101980u64.to_be_bytes());
    req.extend_from_slice(&0u32.to_be_bytes());
    req.extend_from_slice(&tid.to_be_bytes());
    let mut buf = vec![0u8; 8192];
    let n = udp_roundtrip(&sock, &req, &mut buf, tid).await?;
    if n < 16 {
        bail!("short connect reply");
    }
    let conn_id = &buf[8..16].to_vec();

    let tid: u32 = rand::random();
    let mut req = Vec::with_capacity(98);
    req.extend_from_slice(conn_id);
    req.extend_from_slice(&1u32.to_be_bytes());
    req.extend_from_slice(&tid.to_be_bytes());
    req.extend_from_slice(&a.info_hash);
    req.extend_from_slice(&a.peer_id);
    req.extend_from_slice(&a.downloaded.to_be_bytes());
    req.extend_from_slice(&a.left.to_be_bytes());
    req.extend_from_slice(&a.uploaded.to_be_bytes());
    let ev: u32 = match a.event {
        Event::None => 0,
        Event::Completed => 1,
        Event::Started => 2,
        Event::Stopped => 3,
    };
    req.extend_from_slice(&ev.to_be_bytes());
    req.extend_from_slice(&0u32.to_be_bytes());
    req.extend_from_slice(&a.key.to_be_bytes());
    req.extend_from_slice(&(a.num_want as i32).to_be_bytes());
    req.extend_from_slice(&a.port.to_be_bytes());
    let n = udp_roundtrip(&sock, &req, &mut buf, tid).await?;
    if n < 20 {
        bail!("short announce reply");
    }
    let rd = |i: usize| u32::from_be_bytes(buf[i..i + 4].try_into().unwrap());
    Ok(Response {
        interval: Duration::from_secs((rd(8) as u64).clamp(60, 3 * 3600)),
        leechers: Some(rd(12)),
        seeders: Some(rd(16)),
        peers: parse_compact_v4(&buf[20..n]).collect(),
        warning: None,
    })
}

async fn udp_roundtrip(sock: &UdpSocket, req: &[u8], buf: &mut [u8], tid: u32) -> Result<usize> {
    for attempt in 0..3 {
        sock.send(req).await?;
        let wait = Duration::from_secs(4 << attempt);
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            match tokio::time::timeout_at(deadline, sock.recv(buf)).await {
                Err(_) => break,
                Ok(Err(e)) => bail!("{e}"),
                Ok(Ok(n)) => {
                    if n < 8 || buf[4..8] != tid.to_be_bytes() {
                        continue;
                    }
                    let action = u32::from_be_bytes(buf[0..4].try_into().unwrap());
                    if action == 3 {
                        bail!("{}", String::from_utf8_lossy(&buf[8..n]));
                    }
                    return Ok(n);
                }
            }
        }
    }
    bail!("timed out")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_torrents_off_the_local_network() {
        for h in ["127.0.0.1", "192.168.1.1", "10.0.0.5", "172.20.1.1", "169.254.1.1", "100.64.0.1", "::1", "fe80::1", "fd00::1", "localhost", "router", "nas.local", "printer.lan"] {
            assert!(is_local_host(h), "{h} is local");
        }
        for h in ["8.8.8.8", "tracker.opentrackr.org", "2606:4700::1111", "172.32.0.1"] {
            assert!(!is_local_host(h), "{h} is not local");
        }
        assert_eq!(url_host("http://user@[fe80::1]:8080/a"), "fe80::1");
        assert_eq!(url_host("https://example.org:443/announce?x"), "example.org");
        assert!(tracker_allowed("http://127.0.0.1:8000/announce"), "local test trackers still work");
        assert!(tracker_allowed("https://tracker.example.org/x.php?passkey=1"), "public trackers are untouched");
        assert!(!tracker_allowed("http://192.168.1.1/apply.cgi"));
        assert!(!tracker_allowed("http://192.168.1.1/announce?reboot=1"));
        assert!(!tracker_allowed("http://router/cgi-bin/announce/../reset"));
        assert!(tracker_allowed("udp://192.168.1.1:6969/announce"));
        // Short and hex ways to write a local address are still local.
        for u in ["http://127.1:8080/apply.cgi", "http://0x7f.0.0.1/x", "http://192.168.1/apply.cgi", "http://0xc0a80101/x", "http://[::ffff:192.168.1.1]/x"] {
            assert!(!tracker_allowed(u), "{u} reaches the local network");
            assert!(is_local_host(&url_host(u)), "{u} is local");
        }
    }
}
