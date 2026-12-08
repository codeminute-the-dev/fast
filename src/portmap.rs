//! Opens our listening port on the home router so other peers can connect
//! in: NAT-PMP (RFC 6886) first, then UPnP IGD. Mappings are leased and
//! renewed, and removed again on shutdown.

use anyhow::{Result, anyhow, bail};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::UdpSocket;

const LEASE_SECS: u32 = 7200;
const RENEW: Duration = Duration::from_secs(30 * 60);

#[derive(Clone, Debug)]
enum Method {
    NatPmp(Ipv4Addr),
    Upnp { control: String, service: String },
}

#[derive(Default)]
struct Inner {
    status: String,
    open: bool,
    method: Option<Method>,
}

#[derive(Clone, Default)]
pub struct PortMap {
    inner: Arc<Mutex<Inner>>,
    port: u16,
}

impl PortMap {
    /// Start mapping `port` (TCP for peers, UDP for the DHT) in the background.
    pub fn start(port: u16) -> PortMap {
        let pm = PortMap { inner: Arc::new(Mutex::new(Inner { status: "looking for the router...".into(), ..Default::default() })), port };
        let me = pm.clone();
        tokio::spawn(async move {
            loop {
                let wait = match me.map_once().await {
                    Ok(()) => RENEW,
                    Err(e) => {
                        let mut i = me.inner.lock().unwrap();
                        i.open = false;
                        i.method = None;
                        i.status = format!("not forwarded ({e})");
                        Duration::from_secs(10 * 60)
                    }
                };
                tokio::time::sleep(wait).await;
            }
        });
        pm
    }

    /// One line for the UI, and whether the port is open.
    pub fn status(&self) -> (String, bool) {
        let i = self.inner.lock().unwrap();
        (i.status.clone(), i.open)
    }

    async fn map_once(&self) -> Result<()> {
        let gw = gateway()?;
        let local = local_ip_towards(gw).await?;
        let port = self.port;
        // NAT-PMP is one UDP packet each way; try it first.
        if let Ok(ext) = natpmp_external(gw).await {
            let tcp = natpmp_map(gw, 2, port, LEASE_SECS).await;
            let udp = natpmp_map(gw, 1, port, LEASE_SECS).await;
            if let Ok(ext_port) = tcp {
                let mut i = self.inner.lock().unwrap();
                i.open = true;
                i.method = Some(Method::NatPmp(gw));
                i.status = describe("NAT-PMP", ext, ext_port, port, udp.is_ok());
                return Ok(());
            }
        }
        let (control, service) = upnp_discover().await?;
        for proto in ["TCP", "UDP"] {
            upnp_add(&control, &service, proto, port, local).await?;
        }
        let ext = upnp_external(&control, &service).await.unwrap_or(Ipv4Addr::UNSPECIFIED);
        let mut i = self.inner.lock().unwrap();
        i.open = true;
        i.method = Some(Method::Upnp { control, service });
        i.status = describe("UPnP", ext, port, port, true);
        Ok(())
    }

    /// Remove our mappings (best effort, on exit).
    pub async fn remove(&self) {
        let method = self.inner.lock().unwrap().method.take();
        let port = self.port;
        let job = async {
            match method {
                Some(Method::NatPmp(gw)) => {
                    let _ = natpmp_map(gw, 2, port, 0).await;
                    let _ = natpmp_map(gw, 1, port, 0).await;
                }
                Some(Method::Upnp { control, service }) => {
                    for proto in ["TCP", "UDP"] {
                        let args = format!(
                            "<NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort><NewProtocol>{proto}</NewProtocol>"
                        );
                        let _ = soap(&control, &service, "DeletePortMapping", &args).await;
                    }
                }
                None => {}
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(3), job).await;
    }
}

fn describe(how: &str, ext: Ipv4Addr, ext_port: u16, port: u16, udp: bool) -> String {
    let mut s = format!("open via {how}");
    if ext_port != port {
        s.push_str(&format!(" as external port {ext_port}"));
    }
    if ext.is_private() {
        s.push_str(&format!(" (router's outside address {ext} is private: another router in front must forward to it, e.g. DMZ)"));
    }
    if !udp {
        s.push_str(", DHT port not mapped");
    }
    s
}

#[cfg(windows)]
fn gateway() -> Result<Ipv4Addr> {
    crate::platform::gateway().ok_or_else(|| anyhow!("no default gateway"))
}

/// Default IPv4 gateway from the kernel routing table.
#[cfg(not(windows))]
fn gateway() -> Result<Ipv4Addr> {
    let table = std::fs::read_to_string("/proc/net/route")?;
    for line in table.lines().skip(1) {
        let f: Vec<&str> = line.split_whitespace().collect();
        if f.len() > 3 && f[1] == "00000000" {
            let flags = u32::from_str_radix(f[3], 16).unwrap_or(0);
            if flags & 2 != 0 {
                let g = u32::from_str_radix(f[2], 16)?;
                return Ok(Ipv4Addr::from(g.to_le_bytes()));
            }
        }
    }
    bail!("no default gateway")
}

async fn local_ip_towards(gw: Ipv4Addr) -> Result<Ipv4Addr> {
    let s = UdpSocket::bind("0.0.0.0:0").await?;
    s.connect((gw, 5351)).await?;
    match s.local_addr()? {
        SocketAddr::V4(a) => Ok(*a.ip()),
        _ => bail!("no IPv4 address"),
    }
}

async fn natpmp_request(gw: Ipv4Addr, req: &[u8], want: usize) -> Result<Vec<u8>> {
    let s = UdpSocket::bind("0.0.0.0:0").await?;
    s.connect((gw, 5351)).await?;
    let mut buf = [0u8; 64];
    for attempt in 0..4 {
        s.send(req).await?;
        let wait = Duration::from_millis(250 << attempt);
        if let Ok(Ok(n)) = tokio::time::timeout(wait, s.recv(&mut buf)).await {
            if n >= want && buf[1] == req[1] + 128 {
                let code = u16::from_be_bytes([buf[2], buf[3]]);
                if code != 0 {
                    bail!("router refused (NAT-PMP code {code})");
                }
                return Ok(buf[..n].to_vec());
            }
        }
    }
    bail!("no NAT-PMP answer")
}

async fn natpmp_external(gw: Ipv4Addr) -> Result<Ipv4Addr> {
    let r = natpmp_request(gw, &[0, 0], 12).await?;
    Ok(Ipv4Addr::new(r[8], r[9], r[10], r[11]))
}

/// op 1 = UDP, 2 = TCP. Lifetime 0 deletes. Returns the external port.
async fn natpmp_map(gw: Ipv4Addr, op: u8, port: u16, lifetime: u32) -> Result<u16> {
    let mut req = vec![0, op, 0, 0];
    req.extend_from_slice(&port.to_be_bytes());
    req.extend_from_slice(&(if lifetime == 0 { 0 } else { port }).to_be_bytes());
    req.extend_from_slice(&lifetime.to_be_bytes());
    let r = natpmp_request(gw, &req, 16).await?;
    Ok(u16::from_be_bytes([r[10], r[11]]))
}

const IGD_SERVICES: &[&str] = &[
    "urn:schemas-upnp-org:service:WANIPConnection:2",
    "urn:schemas-upnp-org:service:WANIPConnection:1",
    "urn:schemas-upnp-org:service:WANPPPConnection:1",
];

/// Find the router's port mapping service: (control URL, service type).
async fn upnp_discover() -> Result<(String, String)> {
    let s = UdpSocket::bind("0.0.0.0:0").await?;
    let msg = "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\n\
               ST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n";
    let mut buf = vec![0u8; 2048];
    let mut location = None;
    for _ in 0..2 {
        s.send_to(msg.as_bytes(), "239.255.255.250:1900").await?;
        if let Ok(Ok((n, _))) = tokio::time::timeout(Duration::from_secs(2), s.recv_from(&mut buf)).await {
            let text = String::from_utf8_lossy(&buf[..n]);
            location = text
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("location:"))
                .map(|l| l[9..].trim().to_string());
            if location.is_some() {
                break;
            }
        }
    }
    let location = location.ok_or_else(|| anyhow!("router does not answer UPnP or NAT-PMP"))?;
    let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build()?;
    let resp = http.get(&location).send().await?;
    let xml = String::from_utf8_lossy(&crate::tracker::body_capped(resp, 1 << 20).await.map_err(|e| anyhow!("{e}"))?).into_owned();
    let base = {
        let after = location.splitn(2, "://").nth(1).unwrap_or("");
        let host = after.split('/').next().unwrap_or("");
        format!("{}://{host}", location.split("://").next().unwrap_or("http"))
    };
    for svc in IGD_SERVICES {
        if let Some(pos) = xml.find(&format!("<serviceType>{svc}</serviceType>")) {
            let rest = &xml[pos..];
            let end = rest.find("</service>").unwrap_or(rest.len());
            if let Some(ctl) = tag(&rest[..end], "controlURL") {
                let control = if ctl.starts_with("http") {
                    ctl.to_string()
                } else {
                    format!("{base}{}{ctl}", if ctl.starts_with('/') { "" } else { "/" })
                };
                return Ok((control, svc.to_string()));
            }
        }
    }
    bail!("router has no UPnP port mapping service")
}

fn tag<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&format!("</{name}>"))? + start;
    Some(xml[start..end].trim())
}

async fn soap(control: &str, service: &str, action: &str, args: &str) -> Result<String> {
    let body = format!(
        "<?xml version=\"1.0\"?>\r\n<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" \
         s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body>\
         <u:{action} xmlns:u=\"{service}\">{args}</u:{action}></s:Body></s:Envelope>\r\n"
    );
    let http = reqwest::Client::builder().timeout(Duration::from_secs(5)).build()?;
    let resp = http
        .post(control)
        .header("Content-Type", "text/xml; charset=\"utf-8\"")
        .header("SOAPAction", format!("\"{service}#{action}\""))
        .body(body)
        .send()
        .await?;
    let ok = resp.status().is_success();
    let text = String::from_utf8_lossy(&crate::tracker::body_capped(resp, 1 << 20).await.map_err(|e| anyhow!("{e}"))?).into_owned();
    if !ok {
        let code = tag(&text, "errorCode").unwrap_or("?");
        let desc = tag(&text, "errorDescription").unwrap_or("error");
        bail!("UPnP {action} failed: {desc} ({code})");
    }
    Ok(text)
}

async fn upnp_add(control: &str, service: &str, proto: &str, port: u16, local: Ipv4Addr) -> Result<()> {
    let args = |lease: u32| {
        format!(
            "<NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort><NewProtocol>{proto}</NewProtocol>\
             <NewInternalPort>{port}</NewInternalPort><NewInternalClient>{local}</NewInternalClient>\
             <NewEnabled>1</NewEnabled><NewPortMappingDescription>fasT</NewPortMappingDescription>\
             <NewLeaseDuration>{lease}</NewLeaseDuration>"
        )
    };
    match soap(control, service, "AddPortMapping", &args(LEASE_SECS)).await {
        Ok(_) => Ok(()),
        // Some routers only take permanent mappings (error 725); we delete it on exit.
        Err(e) if e.to_string().contains("725") => soap(control, service, "AddPortMapping", &args(0)).await.map(|_| ()),
        Err(e) => Err(e),
    }
}

async fn upnp_external(control: &str, service: &str) -> Result<Ipv4Addr> {
    let r = soap(control, service, "GetExternalIPAddress", "").await?;
    Ok(tag(&r, "NewExternalIPAddress").ok_or_else(|| anyhow!("no address"))?.parse()?)
}

/// Exercise both methods once and clean up; used by `fast portmap-test`.
pub async fn self_test(port: u16) -> Result<()> {
    let gw = gateway()?;
    let local = local_ip_towards(gw).await?;
    println!("gateway {gw}, this machine {local}");
    match natpmp_external(gw).await {
        Ok(ext) => {
            println!("NAT-PMP: router's outside address {ext}");
            let p = natpmp_map(gw, 2, port, 120).await?;
            println!("NAT-PMP: mapped TCP {port} -> external {p}");
            natpmp_map(gw, 2, port, 0).await?;
            println!("NAT-PMP: removed it again");
        }
        Err(e) => println!("NAT-PMP: {e}"),
    }
    match upnp_discover().await {
        Ok((control, service)) => {
            println!("UPnP: {service} at {control}");
            if let Ok(ext) = upnp_external(&control, &service).await {
                println!("UPnP: router's outside address {ext}");
            }
            upnp_add(&control, &service, "TCP", port, local).await?;
            println!("UPnP: mapped TCP {port} -> {local}:{port}");
            let args = format!("<NewRemoteHost></NewRemoteHost><NewExternalPort>{port}</NewExternalPort><NewProtocol>TCP</NewProtocol>");
            soap(&control, &service, "DeletePortMapping", &args).await?;
            println!("UPnP: removed it again");
        }
        Err(e) => println!("UPnP: {e}"),
    }
    Ok(())
}
