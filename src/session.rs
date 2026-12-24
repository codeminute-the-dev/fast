//! The session: listening socket, DHT, the list of torrents, and saving it
//! all so it comes back after a restart.

use crate::bencode::{self, Value, dict};
use crate::dht::Dht;
use crate::metainfo::{Hash, Magnet, Metainfo, hex};
use crate::peer::{Limits, make_peer_id};
use crate::torrent::{self, Opts, Shared, Snapshot, Source0, State, TorrentHandle, TorrentMsg, write_atomic};
use crate::tracker::parse_compact_v4;
use crate::wire::{HANDSHAKE_LEN, Handshake};
use anyhow::{Context, Result, anyhow, bail};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone, Debug)]
pub struct Config {
    pub download_dir: PathBuf,
    pub port: u16,
    pub max_peers: usize,
    pub upload_slots: usize,
    /// Connections across all torrents.
    pub max_connections: usize,
    /// Downloads running at once; the rest wait as Queued. 0 = no limit.
    pub max_active_downloads: usize,
    /// Bytes per second, 0 = unlimited.
    pub down_limit: u64,
    pub up_limit: u64,
    pub dht: bool,
    /// Ask the router (NAT-PMP / UPnP) to forward our port.
    pub port_forwarding: bool,
    /// Pause a finished torrent once it has uploaded this many times what it
    /// downloaded (0 = seed forever).
    pub seed_ratio: f64,
    /// Disk space to always leave free, in bytes.
    pub min_free: u64,
    /// Protocol encryption for peer connections.
    pub encryption: crate::mse::Encryption,
    /// Desktop notification when a download finishes (app only).
    pub notify: bool,
    /// Where torrents and resume data are kept; None = nothing is saved.
    pub state_dir: Option<PathBuf>,
    /// Slower limits to switch to by hand or on a schedule (bytes/s, 0 = none).
    pub alt_down_limit: u64,
    pub alt_up_limit: u64,
    /// The alternative limits are on right now.
    pub alt_limits: bool,
    pub alt_schedule: Option<Schedule>,
    /// Finished downloads move here.
    pub completed_dir: Option<PathBuf>,
    /// .torrent files that appear here are added automatically.
    pub watch_dir: Option<PathBuf>,
    /// Closing the window keeps fasT running (app only).
    pub background: bool,
    /// The speed preset the settings came from (Custom once changed by hand).
    pub preset: Preset,
    /// The internet connection's speed in bytes/s (0 = not known).
    pub line_down: u64,
    pub line_up: u64,
    /// Show peers' country and network, from DB-IP's databases (app only).
    pub peer_info: bool,
    /// Accept uTP (BitTorrent over UDP) connections and use it when TCP fails.
    pub utp: bool,
    /// Let other fasT users ask to chat (app only).
    pub chat: bool,
    /// The name other fasT users see in chats (empty: they see our address).
    pub chat_name: String,
    /// A line about ourselves for the chat profile.
    pub chat_about: String,
    /// New versions: install them, only say they are out, or don't ask (app only).
    pub updates: crate::update::Mode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Preset {
    /// Keeps adjusting itself to fill the line.
    Automatic,
    Maximum,
    Balanced,
    Light,
    Custom,
}

impl Preset {
    pub const ALL: [Preset; 4] = [Preset::Automatic, Preset::Maximum, Preset::Balanced, Preset::Light];

    pub fn parse(s: &str) -> Preset {
        match s {
            "automatic" | "auto" => Preset::Automatic,
            "maximum" => Preset::Maximum,
            "balanced" => Preset::Balanced,
            "light" => Preset::Light,
            _ => Preset::Custom,
        }
    }
    pub fn key(self) -> &'static str {
        match self {
            Preset::Automatic => "automatic",
            Preset::Maximum => "maximum",
            Preset::Balanced => "balanced",
            Preset::Light => "light",
            Preset::Custom => "custom",
        }
    }
    pub fn title(self) -> &'static str {
        match self {
            Preset::Automatic => "Automatic",
            Preset::Maximum => "Maximum",
            Preset::Balanced => "Balanced",
            Preset::Light => "Light",
            Preset::Custom => "Custom",
        }
    }
    pub fn description(self) -> &'static str {
        match self {
            Preset::Automatic => "Download first: keeps adjusting connections, peers and downloads at once to fill the line",
            Preset::Maximum => "Use the whole connection: no download limit, many connections and upload slots",
            Preset::Balanced => "Leave room for browsing, games and calls: about 85% down and 75% up",
            Preset::Light => "Stay in the background: about 40% down, 20% up and few connections",
            Preset::Custom => "Your own limits and connection settings",
        }
    }
}

/// The settings a preset stands for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Tuning {
    pub down: u64,
    pub up: u64,
    pub max_connections: usize,
    pub max_peers: usize,
    pub upload_slots: usize,
    pub max_active_downloads: usize,
}

/// What `preset` means on a line of `line_down`/`line_up` bytes/s (0 = unknown).
pub fn tuning(preset: Preset, line_down: u64, line_up: u64) -> Option<Tuning> {
    let pct = |line: u64, p: u64, unknown: u64| if line == 0 { unknown } else { line * p / 100 };
    // Roughly one upload slot per 400 KiB/s the line can send, so a fast line is filled.
    let slots = |up: u64, unknown: usize, lo: usize, hi: usize| {
        if up == 0 { unknown } else { ((up / (400 * 1024)) as usize).clamp(lo, hi) }
    };
    let budget = crate::fd_budget();
    Some(match preset {
        // Where Automatic starts; it moves from there (see AutoTune).
        Preset::Automatic => Tuning {
            down: 0,
            up: pct(line_up, 95, 0),
            max_connections: 800.min(budget),
            max_peers: 150,
            upload_slots: slots(line_up, 16, 8, 60),
            max_active_downloads: 5,
        },
        Preset::Maximum => Tuning {
            down: 0,
            // Just under the line, so the acknowledgements that keep downloads
            // flowing never queue behind uploads.
            up: pct(line_up, 95, 0),
            max_connections: 2000.min(budget),
            max_peers: 300,
            upload_slots: slots(line_up, 40, 10, 120),
            max_active_downloads: 10,
        },
        Preset::Balanced => Tuning {
            down: pct(line_down, 85, 0),
            up: pct(line_up, 75, 0),
            max_connections: 600.min(budget),
            max_peers: 100,
            upload_slots: slots(line_up * 3 / 4, 8, 4, 30),
            max_active_downloads: 5,
        },
        Preset::Light => Tuning {
            down: pct(line_down, 40, 2 << 20),
            up: pct(line_up, 20, 256 << 10),
            max_connections: 200.min(budget),
            max_peers: 40,
            upload_slots: 4,
            max_active_downloads: 3,
        },
        Preset::Custom => return None,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Days {
    Every,
    Weekdays,
    Weekends,
}

/// When the alternative speed limits switch on by themselves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Schedule {
    /// Minutes after midnight.
    pub from: u16,
    pub to: u16,
    pub days: Days,
}

impl Schedule {
    fn day_ok(&self, wday: u32) -> bool {
        match self.days {
            Days::Every => true,
            Days::Weekdays => (1..=5).contains(&wday),
            Days::Weekends => wday == 0 || wday == 6,
        }
    }

    /// Is this time (weekday 0 = Sunday, minute of the day) inside it?
    /// A window past midnight belongs to the day it starts on.
    pub fn contains(&self, wday: u32, minute: u16) -> bool {
        if self.from == self.to {
            self.day_ok(wday)
        } else if self.from < self.to {
            minute >= self.from && minute < self.to && self.day_ok(wday)
        } else {
            (minute >= self.from && self.day_ok(wday)) || (minute < self.to && self.day_ok((wday + 6) % 7))
        }
    }

    /// "23:00-07:00 weekdays"
    pub fn parse(s: &str) -> Option<Schedule> {
        let mut parts = s.split_whitespace();
        let (a, b) = parts.next()?.split_once('-')?;
        let hm = |t: &str| -> Option<u16> {
            let (h, m) = t.split_once(':')?;
            let (h, m): (u16, u16) = (h.parse().ok()?, m.parse().ok()?);
            (h < 24 && m < 60).then_some(h * 60 + m)
        };
        let days = match parts.next().unwrap_or("every") {
            "weekdays" => Days::Weekdays,
            "weekends" => Days::Weekends,
            _ => Days::Every,
        };
        Some(Schedule { from: hm(a)?, to: hm(b)?, days })
    }

    pub fn to_text(&self) -> String {
        let days = match self.days {
            Days::Every => "every",
            Days::Weekdays => "weekdays",
            Days::Weekends => "weekends",
        };
        format!("{:02}:{:02}-{:02}:{:02} {days}", self.from / 60, self.from % 60, self.to / 60, self.to % 60)
    }
}

/// The Automatic preset at work, download first. Every 5 seconds it
/// compares the last 15 seconds of traffic with what the line can do
/// (measured, or the best seen so far) and moves whatever holds downloads
/// back: connections, peers per torrent, how many download at once, and the
/// share of connections seeds get. Uploads stay just under the line while
/// something downloads, so they never slow it; with nothing to download,
/// seeding gets everything.
#[derive(Default)]
struct AutoTune {
    samples: std::collections::VecDeque<(u64, u64)>,
    best: (u64, u64),
}

const AUTO_WINDOW: usize = 15;
const AUTO_MAX_CONNS: usize = 4000;
const AUTO_MAX_PEERS: usize = 600;
const AUTO_MAX_SLOTS: usize = 150;
const AUTO_MAX_ACTIVE: usize = 30;

impl AutoTune {
    fn step(&mut self, s: &Session, snaps: &[Arc<Snapshot>], adjust: bool) {
        let now = snaps.iter().fold((0u64, 0u64), |a, x| (a.0 + x.down_rate, a.1 + x.up_rate));
        self.samples.push_back(now);
        while self.samples.len() > AUTO_WINDOW {
            self.samples.pop_front();
        }
        if !adjust || self.samples.len() < AUTO_WINDOW {
            return;
        }
        let n = self.samples.len() as u64;
        let sum = self.samples.iter().fold((0u64, 0u64), |a, x| (a.0 + x.0, a.1 + x.1));
        let (down, up) = (sum.0 / n, sum.1 / n);
        self.best = (self.best.0.max(down), self.best.1.max(up));
        let live = s.live();
        let line_down = if live.line.0 > 0 { live.line.0 } else { self.best.0 };
        let line_up = if live.line.1 > 0 { live.line.1 } else { self.best.1 };
        let fd = if line_down == 0 { 0.0 } else { down as f64 / line_down as f64 };
        let fu = if line_up == 0 { 0.0 } else { up as f64 / line_up as f64 };

        let count = |f: &dyn Fn(State) -> bool| snaps.iter().filter(|x| f(x.state)).count();
        let downloading = count(&|st| matches!(st, State::Downloading | State::Metadata));
        let queued = count(&|st| st == State::Queued);
        let seeding = count(&|st| st == State::Seeding);
        let (mut conns, mut peers, mut slots) = s.tuning_now();
        let mut active = live.max_active_downloads;
        let used = s.connections().0;
        let grow = |c: usize| (c * 3 / 2).min(AUTO_MAX_CONNS).min(crate::fd_budget());
        // Only raise a setting that is actually what holds things back.
        let conns_full = used * 10 >= conns * 7;
        let busiest_download = snaps
            .iter()
            .filter(|x| matches!(x.state, State::Downloading | State::Metadata))
            .map(|x| x.peers + x.connecting)
            .max()
            .unwrap_or(0);
        let most_peers = snaps.iter().map(|x| x.peers).max().unwrap_or(0);

        if downloading + queued > 0 {
            // Downloads come first.
            s.shared.seed_share.store(15, Ordering::Relaxed);
            let line_known = live.line.0 > 0;
            if fd < 0.8 || (!line_known && queued > 0) {
                // The line has room: more peers each, more connections, more
                // torrents downloading side by side.
                if busiest_download * 10 >= peers * 7 {
                    peers = (peers + 50).min(AUTO_MAX_PEERS);
                }
                if conns_full {
                    conns = grow(conns);
                }
                // With the line's speed unknown, "full" only means "the best
                // seen so far"; another swarm may add more, so keep trying.
                if queued > 0 && active < AUTO_MAX_ACTIVE {
                    active += 1;
                }
                // Uploading to the peers we download from earns their uploads.
                if most_peers > slots {
                    slots = (slots + 4).min(AUTO_MAX_SLOTS);
                }
            } else if line_known && fd > 0.95 && active > 3 && downloading > 3 {
                // The line is full: fewer at once, so each finishes sooner.
                active -= 1;
            }
        } else {
            s.shared.seed_share.store(30, Ordering::Relaxed);
            if seeding > 0 && up > 0 && fu < 0.8 {
                // Only seeding: use the upload side fully.
                if most_peers > slots {
                    slots = (slots + 4).max((up / (256 * 1024)) as usize + 8).min(AUTO_MAX_SLOTS);
                }
                if conns_full {
                    conns = grow(conns);
                }
            }
        }
        // Upload: just under the line while downloading, so the replies
        // that keep downloads flowing never wait; free when only seeding.
        let up_limit = if downloading > 0 && live.line.1 > 0 { live.line.1 * 9 / 10 } else { 0 };
        if live.limits != (0, up_limit) {
            s.live.lock().unwrap().limits = (0, up_limit);
            s.apply_limits();
        }
        if (conns, peers, slots) != s.tuning_now() {
            s.shared.set_tuning(conns, peers, slots);
        }
        if active != live.max_active_downloads {
            s.live.lock().unwrap().max_active_downloads = active;
        }
    }
}

/// (weekday with 0 = Sunday, minute of the day) in local time.
pub fn local_now() -> (u32, u16) {
    let (day, hour, minute) = crate::platform::local_time();
    (day, (hour * 60 + minute) as u16)
}

pub fn mbit_to_bytes(m: f64) -> u64 {
    if m.is_finite() && m > 0.0 { (m * 1_000_000.0 / 8.0) as u64 } else { 0 }
}

pub fn bytes_to_mbit(b: u64) -> String {
    let m = b as f64 * 8.0 / 1_000_000.0;
    if m >= 10.0 || m == 0.0 { format!("{m:.0}") } else { format!("{m:.1}") }
}

fn opt_dir(v: &str) -> Option<PathBuf> {
    (!v.is_empty() && v != "off" && v != "no").then(|| expand_tilde(v))
}

impl Default for Config {
    fn default() -> Self {
        Config {
            download_dir: home().join("Downloads"),
            port: 6881,
            max_peers: 80,
            upload_slots: 6,
            max_connections: 600,
            max_active_downloads: 5,
            down_limit: 0,
            up_limit: 0,
            dht: true,
            port_forwarding: true,
            seed_ratio: 0.0,
            min_free: 1 << 30,
            encryption: crate::mse::Encryption::Prefer,
            notify: true,
            state_dir: None,
            alt_down_limit: 512 * 1024,
            alt_up_limit: 128 * 1024,
            alt_limits: false,
            alt_schedule: None,
            completed_dir: None,
            watch_dir: None,
            background: false,
            preset: Preset::Custom,
            line_down: 0,
            line_up: 0,
            peer_info: true,
            utp: true,
            chat: true,
            chat_name: String::new(),
            chat_about: String::new(),
            updates: crate::update::Mode::Auto,
        }
    }
}

pub fn home() -> PathBuf {
    #[cfg(windows)]
    let home = std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"));
    #[cfg(not(windows))]
    let home = std::env::var_os("HOME");
    home.map(PathBuf::from).unwrap_or_else(|| PathBuf::from("."))
}

/// XDG_CONFIG_HOME and XDG_DATA_HOME win everywhere (tests use them); then
/// ~/.config and ~/.local/share, or on Windows AppData\Roaming and
/// AppData\Local.
fn base_dir(xdg: &str, windows: &str, unix: &str) -> PathBuf {
    let _ = (windows, unix);
    if let Some(d) = std::env::var_os(xdg) {
        return PathBuf::from(d);
    }
    #[cfg(windows)]
    if let Some(d) = std::env::var_os(windows) {
        return PathBuf::from(d);
    }
    #[cfg(windows)]
    return home().join("AppData").join(if windows == "APPDATA" { "Roaming" } else { "Local" });
    #[cfg(not(windows))]
    home().join(unix)
}

pub fn config_path() -> PathBuf {
    base_dir("XDG_CONFIG_HOME", "APPDATA", ".config").join("fast").join("config")
}

pub fn data_dir() -> PathBuf {
    base_dir("XDG_DATA_HOME", "LOCALAPPDATA", ".local/share").join("fast")
}

/// A file:// address as a plain path: "file:///home/a%20b" is "/home/a b",
/// and on Windows "file:///C:/a" is "C:/a".
pub fn from_file_uri(s: &str) -> Option<String> {
    let rest = s.strip_prefix("file://")?;
    let rest = rest.strip_prefix("localhost").unwrap_or(rest);
    let p = crate::metainfo::percent_decode(rest);
    #[cfg(windows)]
    {
        let b = p.as_bytes();
        if b.len() >= 3 && b[0] == b'/' && b[1].is_ascii_alphabetic() && b[2] == b':' {
            return Some(p[1..].to_string());
        }
    }
    Some(p)
}

impl Config {
    /// Read ~/.config/fast/config (plain `key = value` lines), creating a
    /// commented default file the first time.
    pub fn load() -> Config {
        let mut c = Config { state_dir: Some(data_dir()), ..Default::default() };
        let path = config_path();
        let text = match std::fs::read(&path) {
            Ok(b) => String::from_utf8_lossy(&b).into_owned(),
            // Can't read it right now: run on defaults, but don't overwrite it.
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return c,
            Err(_) => {
                // First run: pick a random port, like most clients do.
                use rand::Rng;
                c.port = rand::thread_rng().gen_range(20000..60000);
                let _ = std::fs::create_dir_all(path.parent().unwrap());
                let _ = std::fs::write(&path, c.to_file());
                return c;
            }
        };
        for line in text.lines() {
            let line = line.trim();
            if line.starts_with('#') || line.is_empty() {
                continue;
            }
            let Some((k, v)) = line.split_once('=') else { continue };
            let (k, v) = (k.trim(), v.trim());
            match k {
                "download_dir" => c.download_dir = expand_tilde(v),
                "port" => c.port = v.parse().unwrap_or(c.port),
                "max_peers" => c.max_peers = v.parse().unwrap_or(c.max_peers),
                "upload_slots" => c.upload_slots = v.parse().unwrap_or(c.upload_slots),
                "max_connections" => c.max_connections = v.parse().unwrap_or(c.max_connections),
                "max_active_downloads" => c.max_active_downloads = v.parse().unwrap_or(c.max_active_downloads),
                "down_limit_kib" => c.down_limit = v.parse::<u64>().map(|n| n * 1024).unwrap_or(0),
                "up_limit_kib" => c.up_limit = v.parse::<u64>().map(|n| n * 1024).unwrap_or(0),
                "dht" => c.dht = !matches!(v, "no" | "false" | "0" | "off"),
                "port_forwarding" => c.port_forwarding = !matches!(v, "no" | "false" | "0" | "off"),
                "seed_ratio" => c.seed_ratio = v.parse::<f64>().ok().filter(|r| r.is_finite() && *r >= 0.0).unwrap_or(c.seed_ratio),
                "encryption" => c.encryption = crate::mse::Encryption::parse(v).unwrap_or(c.encryption),
                "min_free_mib" => c.min_free = v.parse::<u64>().map(|n| n << 20).unwrap_or(c.min_free),
                "notify" => c.notify = !matches!(v, "no" | "false" | "0" | "off"),
                "alt_down_limit_kib" => c.alt_down_limit = v.parse::<u64>().map(|n| n * 1024).unwrap_or(c.alt_down_limit),
                "alt_up_limit_kib" => c.alt_up_limit = v.parse::<u64>().map(|n| n * 1024).unwrap_or(c.alt_up_limit),
                "alt_limits" => c.alt_limits = matches!(v, "yes" | "true" | "1" | "on"),
                "alt_schedule" => c.alt_schedule = Schedule::parse(v),
                "completed_dir" => c.completed_dir = opt_dir(v),
                "watch_dir" => c.watch_dir = opt_dir(v),
                "background" => c.background = matches!(v, "yes" | "true" | "1" | "on"),
                "preset" => c.preset = Preset::parse(v),
                "line_down_mbit" => c.line_down = v.parse::<f64>().map(mbit_to_bytes).unwrap_or(0),
                "line_up_mbit" => c.line_up = v.parse::<f64>().map(mbit_to_bytes).unwrap_or(0),
                "peer_info" => c.peer_info = !matches!(v, "no" | "false" | "0" | "off"),
                "utp" => c.utp = !matches!(v, "no" | "false" | "0" | "off"),
                "chat" => c.chat = !matches!(v, "no" | "false" | "0" | "off"),
                "chat_name" => c.chat_name = crate::chat::clean(v, crate::chat::MAX_NAME),
                "chat_about" => c.chat_about = crate::chat::clean(v, crate::chat::MAX_ABOUT),
                "updates" => c.updates = crate::update::Mode::parse(v).unwrap_or(c.updates),
                _ => {}
            }
        }
        c
    }

    pub fn to_file(&self) -> String {
        format!(
            "# fasT settings. Lines are `key = value`; restart fasT after editing.\n\
             download_dir = {}\n\
             # TCP and UDP (DHT and uTP) port. Opened on the router automatically when port_forwarding = yes.\n\
             port = {}\n\
             # Connections per torrent, and how many peers we upload to at once.\n\
             max_peers = {}\n\
             upload_slots = {}\n\
             # Connections across all torrents together.\n\
             max_connections = {}\n\
             # Downloads that run at once; others wait as Queued (0 = no limit).\n\
             # Downloads stuck below 2 KiB/s for 2 minutes don't count.\n\
             max_active_downloads = {}\n\
             # Speed limits in KiB/s, 0 = unlimited. Also adjustable with `l` in the app.\n\
             down_limit_kib = {}\n\
             up_limit_kib = {}\n\
             dht = {}\n\
             # Open the port on the router automatically (NAT-PMP / UPnP).\n\
             port_forwarding = {}\n\
             # Desktop notification when a download finishes.\n\
             notify = {}\n\
             # Downloads stop instead of filling the disk past this much free space.\n\
             min_free_mib = {}\n\
             # Pause a finished torrent once it has uploaded this many times its size (0 = seed forever).\n\
             seed_ratio = {}\n\
             # Peer connection encryption: prefer (encrypted first, plain if the peer can't), require, or off.\n\
             encryption = {}\n\
             # uTP: peers can also connect over UDP on the same port (most clients try that first),\n\
             # and fasT uses it when TCP can't reach a peer. no = TCP only.\n\
             utp = {}\n\
             # Alternative (slower) speed limits in KiB/s, whether they are on now, and when they\n\
             # switch on by themselves: e.g. `alt_schedule = 08:00-23:00 weekdays` (or every, weekends; off).\n\
             alt_down_limit_kib = {}\n\
             alt_up_limit_kib = {}\n\
             alt_limits = {}\n\
             alt_schedule = {}\n\
             # Move finished downloads to this folder (empty = leave them where they are).\n\
             completed_dir = {}\n\
             # Add .torrent files that appear in this folder (empty = off).\n\
             watch_dir = {}\n\
             # Keep running (downloading and seeding) after the window is closed.\n\
             background = {}\n\
             # Speed preset: automatic (keeps tuning itself to fill the line, download first),\n\
             # maximum, balanced, light, or custom (the settings above as they are).\n\
             # Presets size themselves to your connection's speed in Mbit/s (0 = not known).\n\
             preset = {}\n\
             line_down_mbit = {}\n\
             line_up_mbit = {}\n\
             # Chat with other fasT users on the same torrent; both sides have to accept first.\n\
             # Your profile, sent only to people you ask or accept: chat_name is what they\n\
             # see you as (empty: your address), chat_about a line about yourself.\n\
             chat = {}\n\
             chat_name = {}\n\
             chat_about = {}\n\
             # Show each peer's country and network (ISP). Uses DB-IP.com's free databases,\n\
             # downloaded about once a month to ~/.local/share/fast/geo; lookups stay on this\n\
             # computer. no = off, nothing downloaded.\n\
             peer_info = {}\n\
             # New versions of fasT. The app asks GitHub about a minute after it starts and then\n\
             # once a day. auto: download it, check it (its SHA-256 and GitHub's build record)\n\
             # and install it, to use after a restart. notify: only say it is out. off: never ask.\n\
             updates = {}\n",
            self.download_dir.display(),
            self.port,
            self.max_peers,
            self.upload_slots,
            self.max_connections,
            self.max_active_downloads,
            self.down_limit / 1024,
            self.up_limit / 1024,
            if self.dht { "yes" } else { "no" },
            if self.port_forwarding { "yes" } else { "no" },
            if self.notify { "yes" } else { "no" },
            self.min_free >> 20,
            self.seed_ratio,
            self.encryption.name(),
            if self.utp { "yes" } else { "no" },
            self.alt_down_limit / 1024,
            self.alt_up_limit / 1024,
            if self.alt_limits { "yes" } else { "no" },
            self.alt_schedule.map(|s| s.to_text()).unwrap_or_else(|| "off".into()),
            self.completed_dir.as_ref().map(|p| p.display().to_string()).unwrap_or_default(),
            self.watch_dir.as_ref().map(|p| p.display().to_string()).unwrap_or_default(),
            if self.background { "yes" } else { "no" },
            self.preset.key(),
            bytes_to_mbit(self.line_down),
            bytes_to_mbit(self.line_up),
            if self.chat { "yes" } else { "no" },
            self.chat_name,
            self.chat_about,
            if self.peer_info { "yes" } else { "no" },
            self.updates.key()
        )
    }
}

/// Change some settings in the config file, keeping the rest as it is.
pub fn save_keys(pairs: &[(&str, String)]) {
    let path = config_path();
    let text = match std::fs::read(&path) {
        Ok(b) => String::from_utf8_lossy(&b).into_owned(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        // Writing now would drop every other setting.
        Err(_) => return,
    };
    let mut out = vec![];
    let mut saw = vec![false; pairs.len()];
    for line in text.lines() {
        let key = line.split('=').next().unwrap_or("").trim();
        match pairs.iter().position(|(k, _)| *k == key && !line.trim_start().starts_with('#')) {
            Some(i) => {
                out.push(format!("{key} = {}", pairs[i].1));
                saw[i] = true;
            }
            None => out.push(line.to_string()),
        }
    }
    for (i, (k, v)) in pairs.iter().enumerate() {
        if !saw[i] {
            out.push(format!("{k} = {v}"));
        }
    }
    // A new file renamed over the old one: a full disk leaves the old
    // settings as they were instead of an empty file.
    let _ = write_atomic(&path, (out.join("\n") + "\n").as_bytes());
}

/// If the app is already open, hand it these torrents and return its replies.
pub async fn send_to_running(inputs: &[String]) -> Option<Vec<String>> {
    let cwd = std::env::current_dir().unwrap_or_default();
    let mut msg = String::new();
    for i in inputs {
        let i = i.trim();
        let is_path = !i.starts_with("magnet:") && !i.starts_with("--") && !(i.len() == 40 && i.chars().all(|c| c.is_ascii_hexdigit()));
        let line = if is_path { cwd.join(expand_tilde(&from_file_uri(i).unwrap_or_else(|| i.to_string()))).display().to_string() } else { i.to_string() };
        msg.push_str(&line.replace(['\n', '\r'], ""));
        msg.push('\n');
    }
    #[cfg(unix)]
    let stream = UnixStream::connect(data_dir().join("control.sock")).await.ok()?;
    #[cfg(windows)]
    let stream = {
        // A pipe can't be half closed: an empty line ends the request.
        msg.push('\n');
        connect_pipe(&data_dir()).await?
    };
    let (rd, mut wr) = tokio::io::split(stream);
    wr.write_all(msg.as_bytes()).await.ok()?;
    #[cfg(unix)]
    wr.shutdown().await.ok()?;
    let mut replies = vec![];
    let mut lines = BufReader::new(rd).lines();
    while let Ok(Some(l)) = lines.next_line().await {
        replies.push(l);
    }
    Some(replies)
}

/// Named pipes are machine-wide: one per user and data folder.
#[cfg(windows)]
fn pipe_name(dir: &Path) -> String {
    let h = crate::metainfo::sha1(dir.to_string_lossy().to_lowercase().as_bytes());
    format!(r"\\.\pipe\fasT-{}", hex(&h[..8]))
}

#[cfg(windows)]
async fn connect_pipe(dir: &Path) -> Option<tokio::net::windows::named_pipe::NamedPipeClient> {
    use tokio::net::windows::named_pipe::ClientOptions;
    const ERROR_PIPE_BUSY: i32 = 231;
    for _ in 0..100 {
        match ClientOptions::new().open(pipe_name(dir)) {
            Ok(c) => return Some(c),
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY) => tokio::time::sleep(Duration::from_millis(20)).await,
            Err(_) => return None,
        }
    }
    None
}

#[cfg(unix)]
async fn control_loop(listener: UnixListener, session: std::sync::Weak<Session>) {
    while let Ok((stream, _)) = listener.accept().await {
        // Only our own user's programs may hand us links.
        // SAFETY: getuid can't fail.
        let ours = unsafe { libc::getuid() };
        if stream.peer_cred().map(|c| c.uid()).ok() != Some(ours) {
            continue;
        }
        tokio::spawn(control_conn(stream, session.clone()));
    }
}

/// Windows: other users may open the pipe only for reading (the default
/// for pipes), so they can't hand us anything, and nobody from another
/// computer can connect.
#[cfg(windows)]
async fn control_pipe(dir: PathBuf, session: std::sync::Weak<Session>) {
    use tokio::net::windows::named_pipe::ServerOptions;
    let name = pipe_name(&dir);
    let make = |first: bool| ServerOptions::new().first_pipe_instance(first).reject_remote_clients(true).create(&name);
    // If a pipe of that name already exists, it isn't ours: don't share it.
    let Ok(mut server) = make(true) else { return };
    while session.strong_count() > 0 {
        let connected = server.connect().await.is_ok();
        // There is always a waiting instance, so the name can't be taken.
        let Ok(next) = make(false) else { return };
        let conn = std::mem::replace(&mut server, next);
        if connected {
            tokio::spawn(control_conn(conn, session.clone()));
        }
    }
}

async fn control_conn<S>(stream: S, session: std::sync::Weak<Session>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + 'static,
{
    let (rd, mut wr) = tokio::io::split(stream);
    // A few links at a time, not an endless stream.
    let mut lines = BufReader::new(rd.take(1 << 20)).lines();
    // Someone launched fasT again: the window comes forward, unless it
    // was the login autostart.
    let mut quiet = false;
    while let Ok(Some(line)) = lines.next_line().await {
        let Some(s) = session.upgrade() else { return };
        if line.is_empty() {
            break; // end of the request
        }
        if line == "--background" {
            quiet = true;
            continue;
        }
        let (added, errors) = s.add_many(&line, None);
        let mut reply = String::new();
        let snaps = s.snapshots();
        for ih in added {
            let name = snaps.iter().find(|x| x.info_hash == ih).map(|x| x.name.clone()).unwrap_or_default();
            reply.push_str(&format!("added {} {}\n", hex(&ih), name.replace('\n', " ")));
        }
        for e in errors {
            reply.push_str(&format!("error: {e}\n"));
            s.messages.lock().unwrap().push(format!("Could not add {e}"));
        }
        let _ = wr.write_all(reply.as_bytes()).await;
    }
    if let Some(s) = session.upgrade().filter(|_| !quiet) {
        s.raise.store(true, Ordering::Relaxed);
    }
}

pub fn expand_tilde(s: &str) -> PathBuf {
    if s == "~" {
        home()
    } else if let Some(rest) = s.strip_prefix("~/") {
        home().join(rest)
    } else {
        PathBuf::from(s)
    }
}

type Routes = Arc<Mutex<HashMap<Hash, mpsc::UnboundedSender<TorrentMsg>>>>;

/// Settings that can change while running.
#[derive(Clone, Debug)]
pub struct Live {
    pub max_active_downloads: usize,
    pub seed_ratio: f64,
    pub notify: bool,
    /// Where new torrents go.
    pub download_dir: PathBuf,
    /// Normal and alternative speed limits, bytes/s.
    pub limits: (u64, u64),
    pub alt_limits: (u64, u64),
    pub alt: bool,
    pub schedule: Option<Schedule>,
    pub completed_dir: Option<PathBuf>,
    pub watch_dir: Option<PathBuf>,
    pub preset: Preset,
    /// Internet connection speed, bytes/s (0 = not known).
    pub line: (u64, u64),
    pub peer_info: bool,
}

/// Bytes moved, this run and over all time.
#[derive(Clone, Debug)]
pub struct Stats {
    pub session_down: u64,
    pub session_up: u64,
    pub all_down: u64,
    pub all_up: u64,
    pub started: std::time::Instant,
}

impl Stats {
    fn load(dir: Option<&Path>) -> Stats {
        let text = dir.and_then(|d| std::fs::read_to_string(d.join("stats")).ok()).unwrap_or_default();
        let get = |k: &str| {
            text.lines().find_map(|l| l.strip_prefix(k).and_then(|v| v.trim().parse::<u64>().ok())).unwrap_or(0)
        };
        Stats {
            session_down: 0,
            session_up: 0,
            all_down: get("downloaded "),
            all_up: get("uploaded "),
            started: std::time::Instant::now(),
        }
    }
    fn save(&self, dir: &Path) {
        let text = format!("downloaded {}\nuploaded {}\n", self.all_down, self.all_up);
        let _ = write_atomic(&dir.join("stats"), text.as_bytes());
    }
}

pub struct Session {
    pub config: Config,
    /// Set when someone launches fasT again: the window should come forward.
    pub raise: AtomicBool,
    /// Problems the UI should show (e.g. a forwarded link that failed).
    pub messages: Mutex<Vec<String>>,
    live: Mutex<Live>,
    stats: Mutex<Stats>,
    pub port: u16,
    shared: Arc<Shared>,
    torrents: Mutex<Vec<TorrentHandle>>,
    routes: Routes,
    portmap: Option<crate::portmap::PortMap>,
    /// Peer country and network lookups (empty until the databases load).
    geo: std::sync::RwLock<Arc<crate::geo::Geo>>,
    geo_status: Mutex<GeoStatus>,
    geo_wake: Arc<tokio::sync::Notify>,
    /// The window is up, so chats have somewhere to show.
    chat_ui: AtomicBool,
    /// New versions (the app starts it; `fast get` never does).
    pub updater: Arc<crate::update::Updater>,
    _lock: Option<std::fs::File>,
}

/// Where the peer country and network data stands, for the UI.
#[derive(Clone, Debug, PartialEq)]
pub enum GeoStatus {
    Off,
    Loading,
    Ready,
    Failed(String),
}

impl Session {
    pub async fn start(config: Config) -> Result<Arc<Session>> {
        let lock = match &config.state_dir {
            Some(dir) => {
                std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
                // What you download is nobody else's business on this computer.
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700));
                }
                let f = std::fs::File::create(dir.join("lock"))?;
                if f.try_lock().is_err() {
                    bail!("fasT is already running (state in {})", dir.display());
                }
                Some(f)
            }
            None => None,
        };

        // Listen for peers on TCP and UDP (DHT and uTP) on one port; move up
        // if it is taken. A port with TCP alone is the fallback.
        let mut found = None;
        let mut tcp_only = None;
        for p in config.port..config.port.saturating_add(20) {
            let Ok(l) = bind_tcp(p) else { continue };
            match bind_udp(p) {
                Ok(u) => {
                    found = Some((l, Some(u)));
                    break;
                }
                Err(_) => {
                    tcp_only.get_or_insert(l);
                }
            }
        }
        let (listener, udp) = found.or(tcp_only.map(|l| (l, None))).ok_or_else(|| anyhow!("no free port near {}", config.port))?;
        let port = listener.local_addr()?.port();
        let routes: Routes = Arc::new(Mutex::new(HashMap::new()));

        let saved = config.state_dir.as_ref().and_then(|d| std::fs::read(d.join("session.dat")).ok());
        let saved = saved.and_then(|b| bencode::decode(&b).ok());
        let (utp, dht) = match udp {
            Some(sock) => {
                let sock = Arc::new(sock);
                let (to_dht, dht_rx) = mpsc::channel(4096);
                let (utp, accepted) = crate::utp::Utp::start(sock.clone(), config.dht.then_some(to_dht), config.utp);
                tokio::spawn(utp_accept_loop(accepted, routes.clone(), config.encryption));
                let dht = config.dht.then(|| {
                    let id = saved.as_ref().and_then(|s| s.bytes("dht_id")).and_then(|b| <Hash>::try_from(b).ok());
                    let nodes: Vec<SocketAddr> =
                        saved.as_ref().and_then(|s| s.bytes("dht_nodes")).map(|b| parse_compact_v4(b).collect()).unwrap_or_default();
                    Dht::start(sock, dht_rx, id, nodes)
                });
                (Some(utp), dht)
            }
            None => (None, None),
        };

        let limits = Limits::new(config.down_limit, config.up_limit, None);
        let opts = Opts {
            min_free: config.min_free,
            encryption: config.encryption,
            max_peers: config.max_peers,
            upload_slots: config.upload_slots,
            max_conns: config.max_connections.min(crate::fd_budget()),
            start_queued: config.max_active_downloads > 0,
        };
        let shared = Arc::new(Shared::new(make_peer_id(), port, limits, dht, utp, config.state_dir.clone(), opts));
        tokio::spawn(accept_loop(listener, routes.clone(), config.encryption));

        let portmap = config.port_forwarding.then(|| crate::portmap::PortMap::start(port));
        let live = Live {
            max_active_downloads: config.max_active_downloads,
            seed_ratio: config.seed_ratio,
            notify: config.notify,
            download_dir: config.download_dir.clone(),
            limits: (config.down_limit, config.up_limit),
            alt_limits: (config.alt_down_limit, config.alt_up_limit),
            alt: config.alt_limits,
            schedule: config.alt_schedule,
            completed_dir: config.completed_dir.clone(),
            watch_dir: config.watch_dir.clone(),
            preset: config.preset,
            line: (config.line_down, config.line_up),
            peer_info: config.peer_info,
        };
        *shared.completed_dir.lock().unwrap() = config.completed_dir.clone();
        *shared.chat_name.lock().unwrap() = config.chat_name.clone();
        *shared.chat_about.lock().unwrap() = config.chat_about.clone();
        let stats = Stats::load(config.state_dir.as_deref());
        let updater = crate::update::Updater::new(config.updates, config.state_dir.clone());
        let s = Arc::new(Session {
            config,
            raise: AtomicBool::new(false),
            messages: Mutex::new(vec![]),
            live: Mutex::new(live),
            stats: Mutex::new(stats),
            port,
            shared,
            torrents: Mutex::new(vec![]),
            routes,
            portmap,
            geo: Default::default(),
            geo_status: Mutex::new(GeoStatus::Off),
            geo_wake: Arc::default(),
            chat_ui: AtomicBool::new(false),
            updater,
            _lock: lock,
        });
        if let Some(dir) = &s.config.state_dir {
            #[cfg(unix)]
            {
                let path = dir.join("control.sock");
                let _ = std::fs::remove_file(&path);
                if let Ok(l) = UnixListener::bind(&path) {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
                    tokio::spawn(control_loop(l, Arc::downgrade(&s)));
                }
            }
            #[cfg(windows)]
            tokio::spawn(control_pipe(dir.clone(), Arc::downgrade(&s)));
        }
        s.apply_limits();
        if s.config.preset == Preset::Automatic {
            s.apply_preset(Preset::Automatic);
        }
        s.load_saved();
        tokio::spawn(scheduler(Arc::downgrade(&s)));
        Ok(s)
    }

    fn load_saved(&self) {
        let Some(dir) = self.config.state_dir.clone() else { return };
        let Ok(entries) = std::fs::read_dir(&dir) else { return };
        let mut hashes: Vec<(u64, String)> = vec![];
        let mut seen = std::collections::HashSet::new();
        for e in entries.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            let Some((h, ext)) = name.split_once('.') else { continue };
            if h.len() == 40 && (ext == "resume" || ext == "torrent") && seen.insert(h.to_string()) {
                hashes.push((0, h.to_string()));
            }
        }
        // Restore in the order they were added.
        for entry in hashes.iter_mut() {
            if let Some(v) = std::fs::read(dir.join(format!("{}.resume", entry.1))).ok().and_then(|b| bencode::decode(&b).ok()) {
                entry.0 = v.int("added").unwrap_or(0) as u64;
            }
        }
        // The saved queue order wins; anything not in it goes after, oldest first.
        let order: HashMap<String, usize> = std::fs::read_to_string(dir.join("queue"))
            .unwrap_or_default()
            .lines()
            .enumerate()
            .map(|(i, l)| (l.trim().to_string(), i))
            .collect();
        let mut hashes: Vec<(usize, u64, String)> =
            hashes.into_iter().map(|(added, h)| (order.get(&h).copied().unwrap_or(usize::MAX), added, h)).collect();
        hashes.sort();
        for (_, _, h) in hashes {
            if let Err(e) = self.load_one(&dir, &h) {
                eprintln!("fasT: could not restore {h}: {e}");
            }
        }
    }

    fn load_one(&self, dir: &Path, h: &str) -> Result<()> {
        let resume_v = std::fs::read(dir.join(format!("{h}.resume"))).ok().and_then(|b| bencode::decode(&b).ok());
        let resume = resume_v.as_ref().map(torrent::parse_resume);
        let save_dir = resume_v
            .as_ref()
            .and_then(|v| v.str("save_dir"))
            .map(PathBuf::from)
            .unwrap_or_else(|| self.config.download_dir.clone());
        let source = match std::fs::read(dir.join(format!("{h}.torrent"))) {
            Ok(data) => Source0::Metainfo(Metainfo::parse(&data)?),
            Err(_) => {
                let v = resume_v.as_ref().ok_or_else(|| anyhow!("no torrent or resume file"))?;
                let info_hash: Hash = v.bytes("info_hash").and_then(|b| b.try_into().ok()).ok_or_else(|| anyhow!("bad resume"))?;
                let trackers = v
                    .get("trackers")
                    .and_then(Value::as_list)
                    .unwrap_or(&[])
                    .iter()
                    .filter_map(|t| t.as_str().map(str::to_string))
                    .collect();
                Source0::Magnet(Magnet {
                    info_hash,
                    name: v.str("name").map(str::to_string),
                    trackers,
                    peers: vec![],
                    web_seeds: vec![],
                })
            }
        };
        self.spawn(source, save_dir, resume);
        Ok(())
    }

    fn spawn(&self, source: Source0, save_dir: PathBuf, resume: Option<torrent::Resume>) -> Hash {
        let h = torrent::spawn(source, save_dir, self.shared.clone(), resume);
        let ih = h.info_hash;
        self.routes.lock().unwrap().insert(ih, h.inbox.clone());
        self.torrents.lock().unwrap().push(h);
        ih
    }

    /// Remember the list order (it is the download queue order).
    fn save_queue(&self) {
        let Some(dir) = &self.config.state_dir else { return };
        let text: String = self.torrents.lock().unwrap().iter().map(|t| format!("{}\n", hex(&t.info_hash))).collect();
        let _ = torrent::write_atomic(&dir.join("queue"), text.as_bytes());
    }

    /// Move a torrent in the queue: -1 up, +1 down, i32::MIN top, i32::MAX bottom.
    pub fn move_in_queue(&self, ih: &Hash, by: i32) {
        {
            let mut t = self.torrents.lock().unwrap();
            let Some(i) = t.iter().position(|x| &x.info_hash == ih) else { return };
            let to = match by {
                i32::MIN => 0,
                i32::MAX => t.len() - 1,
                d => (i as i64 + d as i64).clamp(0, t.len() as i64 - 1) as usize,
            };
            let h = t.remove(i);
            t.insert(to, h);
        }
        self.save_queue();
    }

    pub fn live(&self) -> Live {
        self.live.lock().unwrap().clone()
    }

    pub fn geo(&self) -> Arc<crate::geo::Geo> {
        self.geo.read().unwrap().clone()
    }
    pub fn geo_status(&self) -> GeoStatus {
        self.geo_status.lock().unwrap().clone()
    }
    // ---- chat with other fasT users

    pub fn chats(&self) -> Arc<crate::chat::Chats> {
        self.shared.chats.clone()
    }
    /// The window is up: offer chat to fasT peers if it is switched on.
    pub fn start_chat(&self) {
        self.chat_ui.store(true, Ordering::Relaxed);
        self.shared.chat.store(self.config.chat, Ordering::Relaxed);
    }
    pub fn chat_enabled(&self) -> bool {
        self.shared.chat.load(Ordering::Relaxed)
    }
    pub fn set_chat(&self, on: bool) {
        if self.chat_ui.load(Ordering::Relaxed) {
            self.shared.chat.store(on, Ordering::Relaxed);
        }
        if !on {
            let routes: Vec<_> = self.routes.lock().unwrap().values().cloned().collect();
            for tx in routes {
                let _ = tx.send(TorrentMsg::ChatOff);
            }
        }
        self.save(&[("chat", if on { "yes" } else { "no" }.into())]);
    }
    pub fn chat_name(&self) -> String {
        self.shared.chat_name.lock().unwrap().clone()
    }
    pub fn set_chat_name(&self, name: &str) {
        let name = crate::chat::clean(name, crate::chat::MAX_NAME);
        *self.shared.chat_name.lock().unwrap() = name.clone();
        self.save(&[("chat_name", name)]);
    }
    pub fn chat_about(&self) -> String {
        self.shared.chat_about.lock().unwrap().clone()
    }
    pub fn set_chat_about(&self, about: &str) {
        let about = crate::chat::clean(about, crate::chat::MAX_ABOUT);
        *self.shared.chat_about.lock().unwrap() = about.clone();
        self.save(&[("chat_about", about)]);
    }
    pub fn chat_ask(&self, ih: &Hash, peer: crate::peer::PeerKey) {
        self.send(ih, TorrentMsg::ChatAsk(peer));
    }
    pub fn chat_answer(&self, ih: &Hash, peer: crate::peer::PeerKey, yes: bool) {
        self.send(ih, TorrentMsg::ChatAnswer(peer, yes));
    }
    pub fn chat_say(&self, ih: &Hash, text: &str) {
        self.send(ih, TorrentMsg::ChatSay(text.to_string()));
    }
    pub fn chat_leave(&self, ih: &Hash, peer: crate::peer::PeerKey) {
        self.send(ih, TorrentMsg::ChatLeave(peer));
    }

    /// Whether peers can reach us over uTP (and we them, when TCP fails).
    pub fn utp_enabled(&self) -> bool {
        self.shared.utp.as_ref().map(|u| u.enabled()).unwrap_or(self.config.utp)
    }
    /// Turn uTP on or off, now and in the config.
    pub fn set_utp(&self, on: bool) {
        if let Some(u) = &self.shared.utp {
            u.set_enabled(on);
        }
        save_keys(&[("utp", if on { "yes" } else { "no" }.into())]);
    }

    /// Turn peer country and network info on or off, now and in the config.
    pub fn set_peer_info(&self, on: bool) {
        self.live.lock().unwrap().peer_info = on;
        save_keys(&[("peer_info", if on { "yes" } else { "no" }.into())]);
        self.geo_wake.notify_one();
    }

    /// Change the `updates` setting, now and in the config.
    pub fn set_updates(&self, mode: crate::update::Mode) {
        self.updater.set_mode(mode);
        save_keys(&[("updates", mode.key().into())]);
    }

    /// Keeps the country and network databases loaded and up to date while
    /// peer info is on (the app calls this; `fast get` has no use for it).
    pub fn start_geo(self: &Arc<Self>, rt: &tokio::runtime::Handle) {
        let Some(dir) = self.config.state_dir.as_ref().map(|d| d.join("geo")) else { return };
        let weak = Arc::downgrade(self);
        let wake = self.geo_wake.clone();
        rt.spawn(async move {
            let mut loaded = false;
            loop {
                let Some(s) = weak.upgrade() else { return };
                let set_status = |st| *s.geo_status.lock().unwrap() = st;
                if s.live().peer_info {
                    if !loaded {
                        set_status(GeoStatus::Loading);
                        let d = dir.clone();
                        if let Ok(g) = tokio::task::spawn_blocking(move || crate::geo::Geo::open(&d)).await {
                            loaded = g.ready();
                            *s.geo.write().unwrap() = Arc::new(g);
                        }
                    }
                    if crate::geo::stale(&dir) {
                        if !loaded {
                            set_status(GeoStatus::Loading);
                        }
                        match crate::geo::update(&dir).await {
                            Ok(()) => {
                                let d = dir.clone();
                                if let Ok(g) = tokio::task::spawn_blocking(move || crate::geo::Geo::open(&d)).await {
                                    loaded = g.ready();
                                    *s.geo.write().unwrap() = Arc::new(g);
                                }
                            }
                            Err(e) if !loaded => set_status(GeoStatus::Failed(format!("{e:#}"))),
                            // Older data is still there and still mostly right.
                            Err(_) => {}
                        }
                    }
                    if loaded {
                        set_status(GeoStatus::Ready);
                    } else if s.geo_status() == GeoStatus::Loading {
                        set_status(GeoStatus::Failed("the downloaded data could not be read".into()));
                    }
                } else {
                    if loaded {
                        *s.geo.write().unwrap() = Arc::default();
                        loaded = false;
                    }
                    set_status(GeoStatus::Off);
                }
                drop(s);
                // Check again in a few hours (a failed download retries then), or
                // as soon as the setting changes.
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(4 * 3600)) => {}
                    _ = wake.notified() => {}
                }
            }
        });
    }
    pub fn set_live(&self, l: Live) {
        *self.live.lock().unwrap() = l;
    }
    pub fn set_min_free(&self, bytes: u64) {
        self.shared.min_free.store(bytes, Ordering::Relaxed);
    }
    pub fn set_forced(&self, ih: &Hash, on: bool) {
        self.send(ih, TorrentMsg::SetForced(on));
    }
    pub fn set_sequential(&self, ih: &Hash, on: bool) {
        self.send(ih, TorrentMsg::SetSequential(on));
    }

    fn has(&self, ih: &Hash) -> bool {
        self.routes.lock().unwrap().contains_key(ih)
    }

    /// Add everything in `input`: several magnet links or paths (one per line
    /// or separated by spaces), or a folder, which adds every .torrent in it.
    /// Returns how many were added and the errors for the rest.
    pub fn add_many(&self, input: &str, save_dir: Option<PathBuf>) -> (Vec<Hash>, Vec<String>) {
        let mut items: Vec<String> = vec![];
        let trimmed = input.trim();
        let path = expand_tilde(trimmed.trim_matches(|c| c == '"' || c == '\''));
        if path.is_dir() {
            if let Ok(entries) = std::fs::read_dir(&path) {
                let mut found: Vec<PathBuf> = entries
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| p.extension().is_some_and(|x| x.eq_ignore_ascii_case("torrent")))
                    .collect();
                found.sort();
                items.extend(found.into_iter().map(|p| p.display().to_string()));
            }
            if items.is_empty() {
                return (vec![], vec![format!("no .torrent files in {}", path.display())]);
            }
        } else if trimmed.lines().filter(|l| !l.trim().is_empty()).count() > 1 || trimmed.matches("magnet:?").count() > 1 {
            for line in trimmed.lines() {
                for part in line.split_whitespace() {
                    items.push(part.to_string());
                }
            }
        } else {
            items.push(trimmed.to_string());
        }
        let mut added = vec![];
        let mut errors = vec![];
        for item in items {
            match self.add(&item, save_dir.clone()) {
                Ok(h) => added.push(h),
                Err(e) => {
                    let short: String = item.chars().take(60).collect();
                    errors.push(format!("{short}: {e:#}"));
                }
            }
        }
        (added, errors)
    }

    /// Add a .torrent path, a magnet link, or a bare 40-character info hash.
    pub fn add(&self, input: &str, save_dir: Option<PathBuf>) -> Result<Hash> {
        let input = input.trim().trim_matches(|c| c == '"' || c == '\'');
        let save_dir = save_dir.unwrap_or_else(|| self.live().download_dir);
        let source = if input.starts_with("magnet:") {
            Source0::Magnet(Magnet::parse(input)?)
        } else if input.len() == 40 && input.chars().all(|c| c.is_ascii_hexdigit()) {
            Source0::Magnet(Magnet::parse(&format!("magnet:?xt=urn:btih:{input}"))?)
        } else {
            let path = expand_tilde(&from_file_uri(input).unwrap_or_else(|| input.to_string()));
            let data = std::fs::read(&path).with_context(|| format!("cannot read {}", path.display()))?;
            let m = Metainfo::parse(&data)?;
            if !self.has(&m.info_hash) {
                if let Some(dir) = &self.config.state_dir {
                    write_atomic(&dir.join(format!("{}.torrent", hex(&m.info_hash))), &data)?;
                }
            }
            Source0::Metainfo(m)
        };
        let ih = match &source {
            Source0::Metainfo(m) => m.info_hash,
            Source0::Magnet(m) => m.info_hash,
        };
        if self.has(&ih) {
            bail!("that torrent is already in the list");
        }
        std::fs::create_dir_all(&save_dir).with_context(|| format!("cannot create {}", save_dir.display()))?;
        let ih = self.spawn(source, save_dir, None);
        self.save_queue();
        Ok(ih)
    }

    pub fn snapshots(&self) -> Vec<Arc<Snapshot>> {
        self.torrents.lock().unwrap().iter().map(|t| t.snapshot.borrow().clone()).collect()
    }

    fn send(&self, ih: &Hash, m: TorrentMsg) {
        if let Some(tx) = self.routes.lock().unwrap().get(ih) {
            let _ = tx.send(m);
        }
    }

    pub fn pause(&self, ih: &Hash) {
        self.send(ih, TorrentMsg::Pause);
    }
    pub fn resume(&self, ih: &Hash) {
        self.send(ih, TorrentMsg::Resume);
    }
    pub fn recheck(&self, ih: &Hash) {
        self.send(ih, TorrentMsg::Recheck);
    }
    pub fn set_file_wanted(&self, ih: &Hash, file: usize, wanted: bool) {
        self.send(ih, TorrentMsg::SetFileWanted(file, wanted));
    }
    /// Tell the torrent the UI is showing to keep full details (peers, files...).
    pub fn set_detail(&self, ih: Option<Hash>) {
        *self.shared.detail_for.lock().unwrap() = ih;
    }

    pub fn connections(&self) -> (usize, usize) {
        (self.shared.conns.load(std::sync::atomic::Ordering::Relaxed), self.shared.max_conns())
    }

    pub fn add_peer(&self, ih: &Hash, addr: SocketAddr) {
        self.send(ih, TorrentMsg::AddPeers(vec![addr], torrent::Source::Manual));
    }

    pub async fn remove(&self, ih: &Hash, delete_files: bool) {
        let tx = self.routes.lock().unwrap().remove(ih);
        self.torrents.lock().unwrap().retain(|t| &t.info_hash != ih);
        self.save_queue();
        if let Some(tx) = tx {
            let (done, wait) = oneshot::channel();
            if tx.send(TorrentMsg::Stop { remove: true, delete_data: delete_files, done }).is_ok() {
                let _ = tokio::time::timeout(Duration::from_secs(10), wait).await;
            }
        }
    }

    /// The normal speed limits (bytes/s, 0 = none).
    pub fn limits(&self) -> (u64, u64) {
        self.live().limits
    }

    /// The limits in force right now: normal or alternative.
    pub fn effective_limits(&self) -> (u64, u64) {
        (self.shared.limits.down.rate(), self.shared.limits.up.rate())
    }

    fn apply_limits(&self) {
        let l = self.live();
        let (d, u) = if l.alt { l.alt_limits } else { l.limits };
        self.shared.limits.down.set_rate(d);
        self.shared.limits.up.set_rate(u);
    }

    fn save(&self, pairs: &[(&str, String)]) {
        if self.config.state_dir.is_some() {
            save_keys(pairs);
        }
    }

    /// Set the normal limits by hand (the preset becomes Custom).
    pub fn set_limits(&self, down: u64, up: u64) {
        {
            let mut l = self.live.lock().unwrap();
            if l.limits == (down, up) {
                return;
            }
            l.limits = (down, up);
        }
        self.apply_limits();
        self.save(&[("down_limit_kib", (down / 1024).to_string()), ("up_limit_kib", (up / 1024).to_string())]);
        self.mark_custom();
    }

    fn mark_custom(&self) {
        let changed = std::mem::replace(&mut self.live.lock().unwrap().preset, Preset::Custom) != Preset::Custom;
        if changed {
            self.save(&[("preset", "custom".into())]);
        }
    }

    pub fn preset(&self) -> Preset {
        self.live().preset
    }

    /// (most connections, peers per torrent, upload slots per torrent)
    pub fn tuning_now(&self) -> (usize, usize, usize) {
        (self.shared.max_conns(), self.shared.max_peers(), self.shared.upload_slots())
    }

    /// Connection settings by hand; they apply at once (the preset becomes Custom).
    pub fn set_tuning(&self, max_connections: usize, max_peers: usize, upload_slots: usize) {
        self.shared.set_tuning(max_connections.min(crate::fd_budget()), max_peers, upload_slots);
        self.save(&[
            ("max_connections", max_connections.to_string()),
            ("max_peers", max_peers.to_string()),
            ("upload_slots", upload_slots.to_string()),
        ]);
        self.mark_custom();
    }

    pub fn set_max_active(&self, n: usize) {
        self.live.lock().unwrap().max_active_downloads = n;
        self.save(&[("max_active_downloads", n.to_string())]);
    }

    /// Switch to a preset: limits, connections and the queue, all at once.
    pub fn apply_preset(&self, preset: Preset) {
        let (ld, lu) = self.live().line;
        let Some(t) = tuning(preset, ld, lu) else {
            self.mark_custom();
            return;
        };
        {
            let mut l = self.live.lock().unwrap();
            l.preset = preset;
            l.limits = (t.down, t.up);
            l.max_active_downloads = t.max_active_downloads;
        }
        self.apply_limits();
        self.shared.set_tuning(t.max_connections, t.max_peers, t.upload_slots);
        self.save(&[
            ("preset", preset.key().into()),
            ("down_limit_kib", (t.down / 1024).to_string()),
            ("up_limit_kib", (t.up / 1024).to_string()),
            ("max_connections", t.max_connections.to_string()),
            ("max_peers", t.max_peers.to_string()),
            ("upload_slots", t.upload_slots.to_string()),
            ("max_active_downloads", t.max_active_downloads.to_string()),
        ]);
    }

    /// The internet connection's speed (bytes/s); a preset in use is resized to it.
    pub fn set_line(&self, down: u64, up: u64) {
        self.live.lock().unwrap().line = (down, up);
        self.save(&[("line_down_mbit", bytes_to_mbit(down)), ("line_up_mbit", bytes_to_mbit(up))]);
        let p = self.preset();
        if p != Preset::Custom {
            self.apply_preset(p);
        }
    }



    pub fn alt_limits(&self) -> (u64, u64) {
        self.live().alt_limits
    }

    pub fn set_alt_limits(&self, down: u64, up: u64) {
        self.live.lock().unwrap().alt_limits = (down, up);
        self.apply_limits();
        self.save(&[("alt_down_limit_kib", (down / 1024).to_string()), ("alt_up_limit_kib", (up / 1024).to_string())]);
    }

    pub fn alt(&self) -> bool {
        self.live().alt
    }

    /// Switch to the alternative limits (or back).
    pub fn set_alt(&self, on: bool) {
        self.live.lock().unwrap().alt = on;
        self.apply_limits();
        self.save(&[("alt_limits", if on { "yes" } else { "no" }.into())]);
    }

    pub fn set_schedule(&self, s: Option<Schedule>) {
        self.live.lock().unwrap().schedule = s;
        self.save(&[("alt_schedule", s.map(|s| s.to_text()).unwrap_or_else(|| "off".into()))]);
    }

    pub fn set_completed_dir(&self, dir: Option<PathBuf>) {
        *self.shared.completed_dir.lock().unwrap() = dir.clone();
        self.live.lock().unwrap().completed_dir = dir.clone();
        self.save(&[("completed_dir", dir.map(|d| d.display().to_string()).unwrap_or_default())]);
    }

    pub fn set_watch_dir(&self, dir: Option<PathBuf>) {
        self.live.lock().unwrap().watch_dir = dir.clone();
        self.save(&[("watch_dir", dir.map(|d| d.display().to_string()).unwrap_or_default())]);
    }

    /// Move a torrent's files to another folder.
    pub fn move_storage(&self, ih: &Hash, to: PathBuf) {
        self.send(ih, TorrentMsg::Move(to));
    }

    /// Speed limits for one torrent (bytes/s, 0 = none).
    pub fn set_torrent_limits(&self, ih: &Hash, down: u64, up: u64) {
        self.send(ih, TorrentMsg::SetLimits(down, up));
    }

    pub fn add_trackers(&self, ih: &Hash, urls: Vec<String>) {
        self.send(ih, TorrentMsg::AddTrackers(urls));
    }

    pub fn stats(&self) -> Stats {
        self.stats.lock().unwrap().clone()
    }

    /// Port forwarding state for the UI: (text, port open?).
    pub fn port_status(&self) -> Option<(String, bool)> {
        self.portmap.as_ref().map(|p| p.status())
    }

    /// Add what each torrent moved since last time to the totals.
    /// `last` remembers each torrent's counters between calls.
    fn count_traffic(&self, last: &mut HashMap<Hash, (u64, u64)>) {
        let mut st = self.stats.lock().unwrap();
        for snap in self.snapshots() {
            let now = (snap.downloaded, snap.uploaded);
            if let Some(prev) = last.insert(snap.info_hash, now) {
                let (d, u) = (now.0.saturating_sub(prev.0), now.1.saturating_sub(prev.1));
                st.session_down += d;
                st.session_up += u;
                st.all_down += d;
                st.all_up += u;
            }
        }
    }

    /// Add new .torrent files from the watch folder, then rename them so
    /// they are not added twice.
    fn scan_watch_dir(&self, dir: &Path) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for e in entries.flatten() {
            let path = e.path();
            if !path.extension().is_some_and(|x| x.eq_ignore_ascii_case("torrent")) {
                continue;
            }
            // Leave files that are still being written.
            let fresh = e.metadata().ok().and_then(|m| m.modified().ok()).and_then(|t| t.elapsed().ok()).is_none_or(|age| age < Duration::from_secs(2));
            if fresh {
                continue;
            }
            let file = path.file_name().unwrap_or_default().to_string_lossy().into_owned();
            let suffix = match self.add(&path.display().to_string(), None) {
                Ok(_) => "added",
                Err(e) if e.to_string().contains("already") => "added",
                Err(e) => {
                    self.messages.lock().unwrap().push(format!("Could not add {file} from the watch folder: {e:#}"));
                    "invalid"
                }
            };
            let _ = std::fs::rename(&path, dir.join(format!("{file}.{suffix}")));
        }
    }

    pub fn dht_nodes(&self) -> Option<usize> {
        self.shared.dht.as_ref().map(Dht::node_count)
    }

    pub async fn shutdown(&self) {
        if let Some(dir) = &self.config.state_dir {
            self.count_traffic(&mut HashMap::new());
            self.stats.lock().unwrap().save(dir);
        }
        let handles: Vec<mpsc::UnboundedSender<TorrentMsg>> = self.routes.lock().unwrap().values().cloned().collect();
        let mut waits = vec![];
        for tx in handles {
            let (done, wait) = oneshot::channel();
            if tx.send(TorrentMsg::Stop { remove: false, delete_data: false, done }).is_ok() {
                waits.push(wait);
            }
        }
        for w in waits {
            let _ = tokio::time::timeout(Duration::from_secs(5), w).await;
        }
        if let (Some(dir), Some(dht)) = (&self.config.state_dir, &self.shared.dht) {
            let nodes = dht.export_nodes().await;
            let mut compact = vec![];
            for n in nodes.iter().take(300) {
                if let SocketAddr::V4(a) = n {
                    compact.extend_from_slice(&a.ip().octets());
                    compact.extend_from_slice(&a.port().to_be_bytes());
                }
            }
            let v = dict().put("dht_id", dht.id.to_vec()).put("dht_nodes", compact).build();
            let _ = write_atomic(&dir.join("session.dat"), &bencode::encode(&v));
        }
        if let Some(pm) = &self.portmap {
            pm.remove().await;
        }
        // Give "stopped" announces a moment to go out.
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Every second: decide which downloads may run (the queue) and how many
/// torrents share the connection budget.
async fn scheduler(session: std::sync::Weak<Session>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut last_state: HashMap<Hash, State> = HashMap::new();
    let mut last_ratio: HashMap<Hash, f64> = HashMap::new();
    let mut last_traffic: HashMap<Hash, (u64, u64)> = HashMap::new();
    let mut last_inside: Option<bool> = None;
    let mut auto = AutoTune::default();
    let mut ticks = 0u64;
    let mut trimmed_at = 0u64;
    loop {
        tick.tick().await;
        ticks += 1;
        let Some(s) = session.upgrade() else { return };
        let live = s.live();
        s.count_traffic(&mut last_traffic);
        if ticks % 60 == 0 {
            // Hand the memory of finished transfers back to the system.
            let moved = {
                let st = s.stats.lock().unwrap();
                st.session_down + st.session_up
            };
            if moved - trimmed_at > 64 << 20 {
                trimmed_at = moved;
                tokio::task::spawn_blocking(crate::platform::trim_memory);
            }
            if let Some(dir) = &s.config.state_dir {
                s.stats.lock().unwrap().save(dir);
            }
        }
        // Alternative limits on a schedule: switch when the window starts or
        // ends, so switching by hand in between sticks.
        match live.schedule {
            Some(sch) => {
                let (wday, minute) = local_now();
                let inside = sch.contains(wday, minute);
                if last_inside != Some(inside) {
                    last_inside = Some(inside);
                    if live.alt != inside {
                        s.set_alt(inside);
                    }
                }
            }
            None => last_inside = None,
        }
        if ticks % 5 == 0 {
            if let Some(dir) = &live.watch_dir {
                s.scan_watch_dir(dir);
            }
        }
        if live.notify && s.config.state_dir.is_some() {
            for snap in s.snapshots() {
                let prev = last_state.insert(snap.info_hash, snap.state);
                if snap.state == State::Seeding && matches!(prev, Some(State::Downloading)) {
                    crate::notify("Download complete", &snap.name);
                }
            }
        }
        let snaps = s.snapshots();
        if live.preset == Preset::Automatic {
            auto.step(&s, &snaps, ticks % 5 == 0);
        } else {
            auto.samples.clear();
            s.shared.seed_share.store(30, Ordering::Relaxed);
        }
        let limit = s.live().max_active_downloads;
        if live.seed_ratio > 0.0 {
            for snap in &snaps {
                let r = snap.ratio();
                let prev = last_ratio.insert(snap.info_hash, r).unwrap_or(0.0);
                // Only when it crosses the line, so resuming by hand keeps it seeding.
                if snap.state == State::Seeding && prev < live.seed_ratio && r >= live.seed_ratio {
                    s.pause(&snap.info_hash);
                    if live.notify && s.config.state_dir.is_some() {
                        crate::notify("Finished seeding", &format!("{} reached ratio {:.2}", snap.name, r));
                    }
                }
            }
        }
        let mut running = 0usize;
        let (mut downloads, mut seeds) = (0usize, 0usize);
        for snap in &snaps {
            let queue = if !snap.wants_download || snap.forced {
                false
            } else if limit == 0 || running < limit {
                // Stalled downloads keep their slot but don't count against the limit.
                if !(snap.stalled && !snap.queued) {
                    running += 1;
                }
                false
            } else {
                true
            };
            if snap.queued != queue {
                s.send(&snap.info_hash, TorrentMsg::SetQueued(queue));
            }
            if !queue {
                match snap.state {
                    State::Seeding => seeds += 1,
                    State::Downloading | State::Metadata | State::Checking => downloads += 1,
                    _ => {}
                }
            }
        }
        s.shared.active_downloads.store(downloads, std::sync::atomic::Ordering::Relaxed);
        s.shared.active_seeds.store(seeds, std::sync::atomic::Ordering::Relaxed);
    }
}

/// The UDP half of our port, with roomy buffers for uTP's bursts (the
/// kernel trims them to what it allows).
/// Our TCP port for IPv6 and IPv4 peers at once, or IPv4 alone where there
/// is no IPv6. (Windows makes IPv6 sockets IPv6-only unless told otherwise,
/// which would turn away every IPv4 peer.)
fn bind_tcp(port: u16) -> std::io::Result<TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};
    let dual = || -> std::io::Result<std::net::TcpListener> {
        let s = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
        s.set_only_v6(false)?;
        // A restarted fasT gets its port back at once (on Windows this
        // option means something else: sharing a port with others).
        #[cfg(unix)]
        s.set_reuse_address(true)?;
        s.bind(&SocketAddr::from(([0u16; 8], port)).into())?;
        s.listen(1024)?;
        Ok(s.into())
    };
    let l = match dual() {
        Ok(l) => l,
        Err(_) => std::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))?,
    };
    l.set_nonblocking(true)?;
    TcpListener::from_std(l)
}

fn bind_udp(port: u16) -> std::io::Result<tokio::net::UdpSocket> {
    let s = std::net::UdpSocket::bind(SocketAddr::from(([0, 0, 0, 0], port)))?;
    s.set_nonblocking(true)?;
    let r = socket2::SockRef::from(&s);
    let _ = r.set_recv_buffer_size(4 << 20);
    let _ = r.set_send_buffer_size(2 << 20);
    tokio::net::UdpSocket::from_std(s)
}

async fn accept_loop(listener: TcpListener, routes: Routes, enc: crate::mse::Encryption) {
    loop {
        let Ok((stream, addr)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        tokio::spawn(incoming(crate::mse::Transport::Tcp(stream), addr, routes.clone(), enc));
    }
}

async fn utp_accept_loop(
    mut accepted: mpsc::UnboundedReceiver<(crate::utp::UtpStream, SocketAddr)>,
    routes: Routes,
    enc: crate::mse::Encryption,
) {
    while let Some((stream, addr)) = accepted.recv().await {
        tokio::spawn(incoming(crate::mse::Transport::Utp(stream), addr, routes.clone(), enc));
    }
}

/// Connections that haven't finished their handshake yet, in all and per
/// address. Each costs a key exchange and an open file for up to 20 seconds,
/// so one address (or a flood) can't tie up thousands.
struct Unshaken {
    total: usize,
    per_ip: HashMap<std::net::IpAddr, usize>,
}
static UNSHAKEN: std::sync::LazyLock<Mutex<Unshaken>> =
    std::sync::LazyLock::new(|| Mutex::new(Unshaken { total: 0, per_ip: HashMap::new() }));
const MAX_UNSHAKEN: usize = 128;
const MAX_UNSHAKEN_PER_IP: usize = 8;

struct Ticket(std::net::IpAddr);

fn admit(ip: std::net::IpAddr) -> Option<Ticket> {
    let mut u = UNSHAKEN.lock().unwrap();
    let n = u.per_ip.get(&ip).copied().unwrap_or(0);
    // Our own computer (tests, several copies) only counts toward the total.
    if u.total >= MAX_UNSHAKEN || (n >= MAX_UNSHAKEN_PER_IP && !ip.is_loopback()) {
        return None;
    }
    u.total += 1;
    u.per_ip.insert(ip, n + 1);
    Some(Ticket(ip))
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut u = UNSHAKEN.lock().unwrap();
        u.total -= 1;
        if let Some(n) = u.per_ip.get_mut(&self.0) {
            *n -= 1;
            if *n == 0 {
                u.per_ip.remove(&self.0);
            }
        }
    }
}

/// A peer connected to us: read its handshake (inside the encrypted one, if
/// it starts one) and hand the connection to the torrent it asks for.
async fn incoming(mut stream: crate::mse::Transport, addr: SocketAddr, routes: Routes, enc: crate::mse::Encryption) {
    use crate::mse::{Encryption, PeerConn};
    let Some(_ticket) = admit(addr.ip()) else { return };
    let incoming = async {
        // A plain handshake starts with "\x13BitTorrent protocol";
        // anything else is the start of an encrypted one.
        let mut first = vec![0u8; 20];
        stream.read_exact(&mut first).await.ok()?;
        let (mut conn, expect) = if crate::mse::looks_plain(&first) {
            if enc == Encryption::Require {
                return None;
            }
            (PeerConn::plain(stream), None)
        } else {
            if enc == Encryption::Off {
                return None;
            }
            let hashes: Vec<Hash> = routes.lock().unwrap().keys().copied().collect();
            let allow_plain = enc != Encryption::Require;
            let (c, ih) = crate::mse::respond(stream, first.split_off(0), &hashes, allow_plain).await.ok()?;
            first.clear();
            (c, Some(ih))
        };
        let mut buf = [0u8; HANDSHAKE_LEN];
        buf[..first.len()].copy_from_slice(&first);
        conn.read_exact(&mut buf[first.len()..]).await.ok()?;
        let handshake = Handshake::decode(&buf).ok()?;
        if expect.is_some_and(|ih| ih != handshake.info_hash) {
            return None;
        }
        Some((conn, handshake))
    };
    let Ok(Some((stream, handshake))) = tokio::time::timeout(Duration::from_secs(20), incoming).await else { return };
    let tx = routes.lock().unwrap().get(&handshake.info_hash).cloned();
    if let Some(tx) = tx {
        let addr = match addr {
            SocketAddr::V6(a) => a.ip().to_ipv4_mapped().map(|ip| SocketAddr::new(ip.into(), a.port())).unwrap_or(addr),
            a => a,
        };
        let _ = tx.send(TorrentMsg::Incoming { stream, addr, handshake });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule_windows() {
        let day = Schedule::parse("08:00-23:00 weekdays").unwrap();
        assert_eq!(day.to_text(), "08:00-23:00 weekdays");
        assert!(day.contains(1, 8 * 60)); // Monday 08:00
        assert!(!day.contains(1, 23 * 60)); // ends at 23:00
        assert!(!day.contains(0, 12 * 60)); // Sunday
        let night = Schedule::parse("23:00-07:00 weekends").unwrap();
        assert!(night.contains(6, 23 * 60 + 30)); // Saturday night
        assert!(night.contains(0, 3 * 60)); // early Sunday, started Saturday
        assert!(night.contains(1, 3 * 60)); // early Monday, started Sunday
        assert!(!night.contains(2, 3 * 60)); // early Tuesday, started Monday
        assert!(!night.contains(6, 12 * 60));
        assert!(Schedule::parse("25:00-07:00").is_none());
        assert!(Schedule::parse("off").is_none());
    }

    #[test]
    fn presets_follow_the_line() {
        let (d, u) = (mbit_to_bytes(500.0), mbit_to_bytes(50.0));
        let max = tuning(Preset::Maximum, d, u).unwrap();
        assert_eq!(max.down, 0);
        assert_eq!(max.up, u * 95 / 100);
        let bal = tuning(Preset::Balanced, d, u).unwrap();
        assert_eq!((bal.down, bal.up), (d * 85 / 100, u * 75 / 100));
        let light = tuning(Preset::Light, 0, 0).unwrap();
        assert!(light.down > 0 && light.up > 0, "light limits even when the line is unknown");
        assert!(tuning(Preset::Custom, d, u).is_none());
        assert_eq!(bytes_to_mbit(mbit_to_bytes(500.0)), "500");
        assert_eq!(Preset::parse(Preset::Automatic.key()), Preset::Automatic);
    }

    /// Two fasT sessions on one torrent: ask, accept, talk both ways, keep
    /// talking after the download finishes, leave, decline, cool-down.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn chat_between_two_sessions() {
        use crate::chat::{Kind, State as Chat};
        use std::time::Instant;
        let tmp = std::env::temp_dir().join(format!("fast-chat-test-{}", std::process::id()));
        let (seed_dir, leech_dir) = (tmp.join("seed"), tmp.join("leech"));
        std::fs::create_dir_all(&seed_dir).unwrap();
        std::fs::create_dir_all(&leech_dir).unwrap();
        let mut x = 0x9e3779b97f4a7c15u64;
        let data: Vec<u8> = (0..4 << 20)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        std::fs::write(seed_dir.join("chat-test.bin"), &data).unwrap();
        let t = crate::metainfo::create_torrent(&seed_dir.join("chat-test.bin"), &[], None, false, None, |_, _| {}).unwrap();
        let tfile = tmp.join("chat-test.torrent");
        std::fs::write(&tfile, t).unwrap();

        let cfg = |port, name: &str, about: &str| Config {
            port,
            dht: false,
            port_forwarding: false,
            download_dir: tmp.join("dl"),
            chat_name: name.into(),
            chat_about: about.into(),
            ..Default::default()
        };
        let a = Session::start(cfg(46310, "Ana", "Seeding Linux ISOs, ask me anything")).await.unwrap();
        let b = Session::start(cfg(46340, "", "just b")).await.unwrap();
        a.start_chat();
        b.start_chat();
        let ih = a.add(tfile.to_str().unwrap(), Some(seed_dir.clone())).unwrap();
        b.add(tfile.to_str().unwrap(), Some(leech_dir.clone())).unwrap();
        b.set_torrent_limits(&ih, 24 * 1024, 0); // a slow download, still going while they chat
        a.set_detail(Some(ih));
        b.set_detail(Some(ih));

        async fn until<T>(what: &str, secs: u64, mut f: impl FnMut() -> Option<T>) -> T {
            let start = Instant::now();
            loop {
                if let Some(v) = f() {
                    return v;
                }
                assert!(start.elapsed().as_secs() < secs, "timed out waiting for: {what}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        until("a has checked its copy", 20, || (a.snapshots()[0].state == crate::torrent::State::Seeding).then_some(())).await;
        b.add_peer(&ih, SocketAddr::from(([127, 0, 0, 1], a.port)));
        let peer = |s: &Arc<Session>| s.snapshots().first().and_then(|t| t.peer_list.iter().find(|p| p.can_chat).cloned());

        let pb = until("b sees a as a fasT chat peer", 20, || peer(&b)).await;
        let pa = until("a sees b as a fasT chat peer", 20, || peer(&a)).await;
        assert!(pb.flags.contains('F') && pa.flags.contains('F'));
        assert_eq!(pb.who, format!("127.0.0.1:{}", a.port), "names travel only with a request or a yes");
        assert!(pb.about.is_empty() && pa.about.is_empty(), "so do profiles");

        // b asks; a sees the request and nothing else yet.
        b.chat_ask(&ih, pb.key);
        let inv = until("a gets the request", 10, || a.chats().invites().into_iter().next()).await;
        assert_eq!((inv.torrent, inv.peer), (ih, pa.key));
        assert!(inv.who.starts_with("127.0.0.1:"), "no name: shown by address ({})", inv.who);
        assert_eq!(peer(&b).unwrap().chat, Chat::Asked, "the snapshot shows it at once");
        let asker = peer(&a).unwrap();
        assert_eq!((asker.chat, asker.name.as_str(), asker.about.as_str()), (Chat::Invited, "", "just b"), "a sees b's profile before answering");

        // Words before accepting go nowhere.
        b.chat_say(&ih, "too early");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(a.chats().lines_after(ih, 0).iter().all(|l| l.text != "too early"));

        a.chat_answer(&ih, pa.key, true);
        until("both see the chat open", 10, || {
            (peer(&a)?.chat == Chat::Open && peer(&b)?.chat == Chat::Open).then_some(())
        })
        .await;
        assert!(a.chats().invites().is_empty());
        assert_eq!(peer(&b).unwrap().who, "Ana (127.0.0.1)", "a's name came with the yes");
        assert_eq!(peer(&b).unwrap().about, "Seeding Linux ISOs, ask me anything");

        b.chat_say(&ih, "hello from b\nline two\x07");
        a.chat_say(&ih, "hi b, ćao 👋");
        let got_a = until("a gets b's line", 10, || {
            a.chats().lines_after(ih, 0).into_iter().find(|l| l.kind == Kind::Theirs)
        })
        .await;
        assert_eq!(got_a.text, "hello from b line two");
        assert_eq!(a.chats().unread(ih), 1);
        a.chats().mark_read(ih);
        assert_eq!(a.chats().unread(ih), 0);
        let sent = Instant::now();
        let got_b = until("b gets a's line", 10, || {
            b.chats().lines_after(ih, 0).into_iter().find(|l| l.kind == Kind::Theirs)
        })
        .await;
        assert_eq!((got_b.who.as_str(), got_b.text.as_str()), ("Ana (127.0.0.1)", "hi b, ćao 👋"));
        let late = sent.elapsed();
        assert!(late < Duration::from_millis(1500), "chat doesn't wait behind blocks for a slow download limit ({late:?})");

        // The download finishes; the chat stays.
        b.set_torrent_limits(&ih, 0, 0);
        until("b finishes", 30, || (b.snapshots()[0].state == crate::torrent::State::Seeding).then_some(())).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(peer(&b).map(|p| p.chat), Some(Chat::Open), "two complete peers stay for the chat");
        assert_eq!(std::fs::read(leech_dir.join("chat-test.bin")).unwrap(), data);
        a.chat_say(&ih, "still here");
        until("b gets the line after finishing", 10, || {
            b.chats().lines_after(ih, 0).into_iter().find(|l| l.text == "still here")
        })
        .await;

        // b leaves; a is told.
        b.chat_leave(&ih, pb.key);
        until("a sees b leave", 10, || {
            a.chats().lines_after(ih, 0).into_iter().find(|l| l.kind == Kind::Note && l.text.contains("left the chat"))
        })
        .await;
        assert_eq!(peer(&a).unwrap().chat, Chat::None);

        // b asks again; a declines; b is told; asking again right away is
        // turned down without bothering a.
        b.chat_ask(&ih, pb.key);
        until("a gets the second request", 10, || a.chats().invites().into_iter().next()).await;
        a.chat_answer(&ih, pa.key, false);
        let declined = |s: &Arc<Session>| s.chats().lines_after(ih, 0).iter().filter(|l| l.text.ends_with("declined.")).count();
        until("b is told no", 10, || (declined(&b) == 1).then_some(())).await;
        b.chat_ask(&ih, pb.key);
        until("b is told no again", 10, || (declined(&b) == 2).then_some(())).await;
        assert!(a.chats().invites().is_empty(), "a was not asked again during the cool-down");

        // The other way round works (the cool-down is only on b), and
        // switching chat off ends it.
        a.chat_ask(&ih, pa.key);
        until("b gets a's request", 10, || b.chats().invites().into_iter().next()).await;
        b.chat_answer(&ih, pb.key, true);
        until("open again", 10, || (peer(&a)?.chat == Chat::Open && peer(&b)?.chat == Chat::Open).then_some(())).await;
        a.set_chat(false);
        until("b sees a leave when a turns chat off", 10, || (peer(&b)?.chat == Chat::None).then_some(())).await;
        let a_peers = a.snapshots()[0].peer_list.clone();
        assert!(a_peers.iter().all(|p| p.chat == Chat::None && !p.can_chat), "chat off: nobody to chat with");
        assert!(!a_peers.is_empty(), "still connected for the torrent itself");

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
