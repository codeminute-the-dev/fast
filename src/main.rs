mod bencode;
mod chat;
mod dht;
mod gui;
mod metainfo;
mod mse;
mod peer;
mod upload;
mod platform;
mod portmap;
mod punch;
mod session;
mod speedtest;
mod fastproto;
mod geo;
mod storage;
mod torrent;
mod tracker;
mod tui;
mod update;
mod utp;
mod wire;

use anyhow::{Context, Result, bail};
use session::{Config, Session};
use std::io::{IsTerminal, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const HELP: &str = "\
fasT: smart, fast and secure BitTorrent, made by codeminute

USAGE
  fast [TORRENT|MAGNET]...      open the app (adding any torrents given)
  fast --background             start the app with its window closed (for logging in)
  fast get <TORRENT|MAGNET|FOLDER>... [-o DIR] [--seed] [--max-active N] [--port N]
                                 [--no-dht] [--no-portmap] [--peer IP:PORT] [--down-kib N] [--up-kib N]
                                 [--min-free-mib N] [--encryption prefer|require|off]
                                 download without the app, printing progress
  fast create <PATH> [-t TRACKER]... [-o FILE] [--private] [--piece-kib N] [--comment TEXT]
                                 make a .torrent from a file or folder
  fast info <FILE.torrent>      show what is inside a .torrent
  fast speedtest [SECONDS]      measure your connection with speed.cloudflare.com
  fast update [--check]         install the newest fasT from GitHub now, checked first
                                 (--check: only say whether there is a newer version)
  fast tui [TORRENT|MAGNET]...   the terminal version of the app
  fast open [MAGNET|FILE]...    for the desktop: add to the open window, or open one
  fast portmap-test [PORT]      check that the router opens a port (NAT-PMP / UPnP), then close it";

fn main() -> Result<()> {
    update::at_start();
    fd_budget();
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("-h" | "--help" | "help") => {
            println!("{HELP}\n\nSettings live in {}, saved torrents in {}.", session::config_path().display(), session::data_dir().display());
            Ok(())
        }
        Some("-V" | "--version") => {
            println!("fasT {} by codeminute", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Some("open") => gui_main(
            args[1..]
                .iter()
                .map(|a| session::from_file_uri(a).unwrap_or_else(|| a.clone()))
                .collect(),
        ),
        Some("tui") => runtime()?.block_on(app(&args[1..])),
        Some("create") => {
            quiet_on_closed_pipe();
            create(&args[1..])
        }
        Some("info") => {
            quiet_on_closed_pipe();
            info(&args[1..])
        }
        Some("portmap-test") => {
            let port = args.get(1).and_then(|p| p.parse().ok()).unwrap_or_else(|| Config::load().port);
            runtime()?.block_on(portmap::self_test(port))
        }
        Some("get") => runtime()?.block_on(get(&args[1..])),
        Some("speedtest") => runtime()?.block_on(speed_test(args.get(1).and_then(|s| s.parse().ok()).unwrap_or(8.0))),
        Some("update") => runtime()?.block_on(update::cli(&args[1..])),
        Some("--background") => gui_start(vec![], true),
        _ => gui_main(args.clone()),
    }
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread().enable_all().build()?)
}

/// Hand the inputs to a copy that is already running (None), or start the
/// engine here.
async fn start_or_forward(inputs: &[String]) -> Result<Option<Arc<Session>>> {
    if let Some(replies) = session::send_to_running(inputs).await {
        replies.iter().for_each(|r| println!("{r}"));
        return Ok(None);
    }
    match Session::start(Config::load()).await {
        Ok(s) => Ok(Some(s)),
        // Another copy is still starting up: give it our torrents instead.
        Err(e) if e.to_string().contains("already running") => {
            for _ in 0..25 {
                tokio::time::sleep(Duration::from_millis(200)).await;
                if let Some(replies) = session::send_to_running(inputs).await {
                    replies.iter().for_each(|r| println!("{r}"));
                    return Ok(None);
                }
            }
            Err(e)
        }
        Err(e) => Err(e),
    }
}

async fn speed_test(seconds: f64) -> Result<()> {
    let progress = Arc::new(speedtest::Progress::default());
    eprintln!("Measuring for about {:.0} seconds (speed.cloudflare.com)...", seconds * 2.0 + 1.0);
    let (down, up) = speedtest::run(seconds, progress).await?;
    println!("download {} Mbit/s ({})", session::bytes_to_mbit(down), tui::rate(down));
    println!("upload   {} Mbit/s ({})", session::bytes_to_mbit(up), tui::rate(up));
    Ok(())
}

/// The desktop window, or the terminal app when there is no display.
fn gui_main(inputs: Vec<String>) -> Result<()> {
    gui_start(inputs, false)
}

/// `hidden`: start without showing the window (login autostart).
fn gui_start(inputs: Vec<String>, hidden: bool) -> Result<()> {
    let rt = runtime()?;
    // Already open: hand over the links without starting any graphics.
    let ask: Vec<String> = if hidden { vec!["--background".into()] } else { inputs.clone() };
    if let Some(replies) = rt.block_on(session::send_to_running(&ask)) {
        replies.iter().for_each(|r| println!("{r}"));
        return Ok(());
    }
    let display = cfg!(windows) || std::env::var_os("DISPLAY").is_some() || std::env::var_os("WAYLAND_DISPLAY").is_some();
    if !display || adw::init().is_err() {
        return rt.block_on(app(&inputs));
    }
    let session = match rt.block_on(start_or_forward(&inputs)) {
        Ok(Some(s)) => s,
        Ok(None) => return Ok(()),
        Err(e) => {
            #[cfg(windows)]
            platform::alert("fasT could not start", &format!("{e:#}"));
            #[cfg(unix)]
            notify("fasT could not start", &format!("{e:#}"));
            return Err(e);
        }
    };
    let mut errors = vec![];
    {
        let _in_runtime = rt.enter();
        for i in &inputs {
            if let Err(e) = session.add(i, None) {
                errors.push(format!("Could not add {i}: {e:#}"));
            }
        }
    }
    gui::run(session.clone(), rt.handle().clone(), errors, hidden);
    rt.block_on(session.shutdown());
    // Restart for an update: the new program starts once this one is gone.
    let restart = session.updater.take_restart();
    drop(session);
    drop(rt);
    if let Some(r) = restart {
        update::relaunch(r);
    }
    Ok(())
}

/// The terminal app.
async fn app(inputs: &[String]) -> Result<()> {
    let Some(session) = start_or_forward(inputs).await? else { return Ok(()) };
    let mut errors = vec![];
    for i in inputs {
        if let Err(e) = session.add(i, None) {
            errors.push(format!("{i}: {e:#}"));
        }
    }
    let s = session.clone();
    let handle = tokio::runtime::Handle::current();
    let result = tokio::task::spawn_blocking(move || tui::run(s, handle, errors)).await?;
    session.shutdown().await;
    result
}

/// For commands that only print (no sockets): exit quietly when the output
/// is piped into something like `head` that stops reading.
fn quiet_on_closed_pipe() {
    #[cfg(unix)]
    // SAFETY: restoring the default action of a signal.
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
}

/// Desktop notification (best effort). `body` may hold markup escapes.
#[cfg(unix)]
pub fn notify(title: &str, body: &str) {
    let _ = std::process::Command::new("notify-send")
        .args(["-a", "fasT", "-i", "network-transmit-receive", title, body])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

/// Windows notification, through the window's application (so only while
/// it's running). `body` may hold markup escapes, which Windows shows as is.
#[cfg(windows)]
pub fn notify(title: &str, body: &str) {
    let title = title.to_string();
    let body = body.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'").replace("&#39;", "'").replace("&amp;", "&");
    gtk::glib::MainContext::default().invoke(move || {
        use gtk::gio::prelude::*;
        if let Some(app) = gtk::gio::Application::default() {
            let n = gtk::gio::Notification::new(&title);
            n.set_body(Some(&body));
            app.send_notification(None, &n);
        }
    });
}

fn take_value(args: &[String], i: &mut usize, flag: &str) -> Result<String> {
    *i += 1;
    args.get(*i).cloned().with_context(|| format!("{flag} needs a value"))
}

async fn get(args: &[String]) -> Result<()> {
    let mut config = Config { download_dir: std::env::current_dir()?, max_active_downloads: 0, ..Default::default() };
    let mut inputs = vec![];
    let mut seed = false;
    let mut peers = vec![];
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-o" | "--out" => config.download_dir = PathBuf::from(take_value(args, &mut i, "-o")?),
            "--seed" => seed = true,
            "--port" => config.port = take_value(args, &mut i, "--port")?.parse()?,
            "--no-dht" => config.dht = false,
            "--peer" => peers.push(take_value(args, &mut i, "--peer")?.parse::<std::net::SocketAddr>()?),
            "--down-kib" => config.down_limit = take_value(args, &mut i, "--down-kib")?.parse::<u64>()? * 1024,
            "--up-kib" => config.up_limit = take_value(args, &mut i, "--up-kib")?.parse::<u64>()? * 1024,
            "--no-portmap" => config.port_forwarding = false,
            "--encryption" => {
                let v = take_value(args, &mut i, "--encryption")?;
                config.encryption = mse::Encryption::parse(&v).ok_or_else(|| anyhow::anyhow!("--encryption takes prefer, require or off"))?;
            }
            "--min-free-mib" => config.min_free = take_value(args, &mut i, "--min-free-mib")?.parse::<u64>()? << 20,
            "--max-active" => config.max_active_downloads = take_value(args, &mut i, "--max-active")?.parse()?,
            "--max-connections" => config.max_connections = take_value(args, &mut i, "--max-connections")?.parse()?,
            a if !a.starts_with('-') => inputs.push(a.to_string()),
            a => bail!("unknown option {a}"),
        }
        i += 1;
    }
    if inputs.is_empty() {
        bail!("give one or more .torrent files, magnet links, or a folder of .torrent files");
    }
    let session = Session::start(config).await?;
    let mut hashes = vec![];
    for input in &inputs {
        let (added, errors) = session.add_many(input, None);
        for e in errors {
            eprintln!("skipped {e}");
        }
        hashes.extend(added);
    }
    if hashes.is_empty() {
        bail!("nothing to download");
    }
    for ih in &hashes {
        for p in &peers {
            session.add_peer(ih, *p);
        }
    }
    let many = hashes.len() > 1;
    let debug = std::env::var_os("FAST_DEBUG").is_some();
    if debug {
        session.set_detail(hashes.first().copied());
    }
    let mut ticks = 0u64;
    let tty = std::io::stdout().is_terminal();
    let mut ctrl_c = Box::pin(tokio::signal::ctrl_c());
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut finished = std::collections::HashSet::new();
    let mut failed = std::collections::HashSet::new();
    loop {
        tokio::select! {
            _ = &mut ctrl_c => break,
            _ = tick.tick() => {}
        }
        let snaps = session.snapshots();
        if snaps.is_empty() {
            break;
        }
        let mut notes = vec![];
        for s in &snaps {
            if s.state == torrent::State::Seeding && finished.insert(s.info_hash) {
                notes.push(format!("complete: {} in {}", s.name, s.save_dir.display()));
            }
            if let Some(e) = &s.error {
                if failed.insert(s.info_hash) {
                    notes.push(format!("error: {}: {e}", s.name));
                }
            }
        }
        let dht = session.dht_nodes().map(|n| format!("  dht {n}")).unwrap_or_default();
        let line = if !many {
            let s = &snaps[0];
            let detail = match s.state {
                torrent::State::Checking => format!("checking {:.1}%", s.check_progress * 100.0),
                torrent::State::Metadata => format!("metadata {:.0}%", s.metadata_progress * 100.0),
                _ => format!("{} / {}", tui::size(s.done), tui::size(s.wanted)),
            };
            format!(
                "[{:>5.1}%] {:<11} {}  down {}/s  up {}/s  peers {} ({} seeds, {} incoming, {} connecting, {} known){}",
                s.progress() * 100.0, s.state.label(), detail, tui::size(s.down_rate), tui::size(s.up_rate),
                s.peers, s.seeds, s.incoming, s.connecting, s.known_peers, dht
            )
        } else {
            let count = |st: torrent::State| snaps.iter().filter(|s| s.state == st).count();
            let done: u64 = snaps.iter().map(|s| s.done).sum();
            let wanted: u64 = snaps.iter().map(|s| s.wanted).sum();
            let (conns, max) = session.connections();
            format!(
                "[{}/{} done] {} / {}  down {}/s  up {}/s  downloading {}  queued {}  checking {}  metadata {}  conns {}/{}{}",
                finished.len(), snaps.len(), tui::size(done), tui::size(wanted),
                tui::size(snaps.iter().map(|s| s.down_rate).sum()), tui::size(snaps.iter().map(|s| s.up_rate).sum()),
                count(torrent::State::Downloading), count(torrent::State::Queued), count(torrent::State::Checking),
                count(torrent::State::Metadata), conns, max, dht
            )
        };
        if tty {
            for n in &notes {
                println!("\r\x1b[2K{n}");
            }
            print!("\r\x1b[2K{line}");
            std::io::stdout().flush().ok();
        } else {
            for n in &notes {
                println!("{n}");
            }
            println!("{line}");
        }
        ticks += 1;
        if debug && ticks % 10 == 0 {
            for p in snaps[0].peer_list.iter().take(25) {
                println!("    {:<45} {:<40} {:<3} {:>12}/s {:>10}", p.addr, p.client, p.flags, tui::size(p.down_rate), tui::size(p.downloaded));
            }
        }
        if !seed && finished.len() + failed.len() >= snaps.len() {
            break;
        }
    }
    if tty {
        println!();
    }
    session.shutdown().await;
    if !failed.is_empty() {
        bail!("{} torrent(s) failed", failed.len());
    }
    Ok(())
}

/// Raise the open-file limit as far as allowed and return how many peer
/// connections that leaves room for.
#[cfg(windows)]
pub fn fd_budget() -> usize {
    // No small per-process limit on sockets there.
    2000
}

#[cfg(unix)]
pub fn fd_budget() -> usize {
    static BUDGET: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *BUDGET.get_or_init(|| unsafe {
        let mut r = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut r) != 0 {
            return 400;
        }
        let want = r.rlim_max.min(65536);
        if r.rlim_cur < want {
            let n = libc::rlimit { rlim_cur: want, rlim_max: r.rlim_max };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &n) == 0 {
                r.rlim_cur = want;
            }
        }
        // Leave room for open data files, sockets for trackers, the terminal...
        (r.rlim_cur as usize).saturating_sub(300) / 2
    })
}

fn create(args: &[String]) -> Result<()> {
    let mut path = None;
    let mut trackers = vec![];
    let mut out = None;
    let mut private = false;
    let mut piece = None;
    let mut comment = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-t" | "--tracker" => trackers.push(take_value(args, &mut i, "-t")?),
            "-o" | "--out" => out = Some(PathBuf::from(take_value(args, &mut i, "-o")?)),
            "--private" => private = true,
            "--piece-kib" => piece = Some(take_value(args, &mut i, "--piece-kib")?.parse::<u32>()? * 1024),
            "--comment" => comment = Some(take_value(args, &mut i, "--comment")?),
            a if path.is_none() && !a.starts_with('-') => path = Some(PathBuf::from(a)),
            a => bail!("unknown option {a}"),
        }
        i += 1;
    }
    let path = path.context("give a file or folder to share")?;
    if let Some(p) = piece {
        if !p.is_power_of_two() || p < 16 * 1024 {
            bail!("piece size must be a power of two, at least 16 KiB");
        }
    }
    let tty = std::io::stderr().is_terminal();
    let data = metainfo::create_torrent(&path, &trackers, piece, private, comment.as_deref(), |done, total| {
        if tty {
            eprint!("\rhashing {:.1}%", done as f64 * 100.0 / total.max(1) as f64);
        }
    })?;
    if tty {
        eprintln!();
    }
    let m = metainfo::Metainfo::parse(&data)?;
    let out = out.unwrap_or_else(|| PathBuf::from(format!("{}.torrent", m.info.name)));
    std::fs::write(&out, &data)?;
    println!("wrote {}", out.display());
    println!("info hash {}", metainfo::hex(&m.info_hash));
    println!("{}", metainfo::magnet_link(&m.info_hash, &m.info.name, &m.trackers));
    Ok(())
}

fn info(args: &[String]) -> Result<()> {
    let path = args.first().context("give a .torrent file")?;
    let m = metainfo::Metainfo::parse(&std::fs::read(path)?)?;
    let i = &m.info;
    println!("name       {}", i.name);
    println!("info hash  {}", metainfo::hex(&m.info_hash));
    println!("size       {} in {} file(s)", tui::size(i.total_length), i.files.len());
    println!("pieces     {} x {}", i.num_pieces(), tui::size(i.piece_length as u64));
    if i.private {
        println!("private    yes (no DHT or peer exchange)");
    }
    if let Some(c) = &m.comment {
        println!("comment    {c}");
    }
    for t in m.trackers.iter().flatten() {
        println!("tracker    {t}");
    }
    for f in i.files.iter().filter(|f| !f.pad).take(50) {
        println!("  {:>10}  {}", tui::size(f.length), f.path.display());
    }
    if i.files.len() > 50 {
        println!("  ... and {} more", i.files.len() - 50);
    }
    Ok(())
}
