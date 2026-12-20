//! Updates. About a minute after the window or the terminal app starts, and
//! then once a day, fasT asks GitHub (api.github.com) whether a newer release
//! of fasT is out. With `updates = auto` it downloads the file for this system
//! from the release (github.com, which hands it over from a
//! *.githubusercontent.com address), checks it two ways and puts it in place
//! of this program; the new version runs after a restart. `notify` only says
//! that a new version is out, and `off` asks nothing. `fast get` never asks.
//!
//! The two checks, which must both pass:
//! - its SHA-256 is the one in the release's SHA256SUMS.txt;
//! - GitHub's build provenance for that SHA-256 says fasT's release workflow
//!   built it from this repository at the tag of that version.
//!
//! A development build (one that runs from a cargo `target/release` or
//! `target/debug` folder) and a copy in a folder we can't write to never
//! replace themselves: they only say that a new version is out.

use anyhow::{Context, Result, anyhow, bail};
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const REPO: &str = "codeminute-the-dev/fast";
const GITHUB_API: &str = "https://api.github.com";
/// The workflow that builds releases, as its provenance names it.
const WORKFLOW: &str = ".github/workflows/release.yml";
const SLSA_V1: &str = "https://slsa.dev/provenance/v1";
const IN_TOTO: &str = "application/vnd.in-toto+json";
/// Largest download we take (the Windows zip is about 30 MB).
const MAX_ASSET: u64 = 200 << 20;
const MAX_JSON: u64 = 4 << 20;
const MAX_SUMS: u64 = 64 << 10;
/// Everything inside one download, unpacked.
const MAX_UNPACKED: u64 = 1 << 30;
const MAX_ENTRIES: usize = 20_000;
/// Set for a restarted copy: the process id of the copy it replaces, which
/// has to be gone (with its lock and control socket) before this one starts.
const RESTART_ENV: &str = "FAST_RESTART_AFTER";
/// Debug builds only: ask a stand-in for api.github.com on this machine
/// instead. Taken only when it is plain http on a loopback address.
const TEST_API_ENV: &str = "FAST_UPDATE_API";
/// Tests only, and only together with FAST_UPDATE_API: the version to
/// compare releases with, instead of this program's own.
const TEST_CURRENT_ENV: &str = "FAST_UPDATE_CURRENT";
/// Windows: unpacked files wait here, inside the program's folder, before
/// they replace the old ones.
const STAGING: &str = ".fast-update";
/// Windows: replaced files still in use (the running program, its DLLs),
/// to delete at the next start.
const OLD_LIST: &str = ".fast-update-old.txt";

// ------------------------------------------------------------ settings

/// The `updates` setting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Download, check and install new versions.
    Auto,
    /// Only say that a new version is out.
    Notify,
    /// Never ask GitHub.
    Off,
}

impl Mode {
    pub const ALL: [Mode; 3] = [Mode::Auto, Mode::Notify, Mode::Off];

    pub fn parse(s: &str) -> Option<Mode> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" | "yes" | "on" | "true" => Some(Mode::Auto),
            "notify" => Some(Mode::Notify),
            "off" | "no" | "false" => Some(Mode::Off),
            _ => None,
        }
    }

    pub fn key(self) -> &'static str {
        match self {
            Mode::Auto => "auto",
            Mode::Notify => "notify",
            Mode::Off => "off",
        }
    }
}

/// A release version: major.minor.patch, nothing else.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version(pub u64, pub u64, pub u64);

impl Version {
    /// "1.2.3" or "v1.2.3". Anything with more to it ("1.2.3-rc1", "1.2")
    /// is not a release fasT installs.
    pub fn parse(s: &str) -> Option<Version> {
        let s = s.strip_prefix('v').unwrap_or(s);
        let mut parts = s.split('.');
        let mut n = [0u64; 3];
        for x in &mut n {
            let p = parts.next()?;
            if p.is_empty() || p.len() > 9 || !p.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            *x = p.parse().ok()?;
        }
        if parts.next().is_some() {
            return None;
        }
        Some(Version(n[0], n[1], n[2]))
    }

    /// This program's version.
    pub fn running() -> Version {
        Version::parse(env!("CARGO_PKG_VERSION")).unwrap_or(Version(0, 0, 0))
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.0, self.1, self.2)
    }
}

/// The release page: notes and downloads.
pub fn notes_url(v: Version) -> String {
    format!("https://github.com/{REPO}/releases/tag/v{v}")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Platform {
    Linux,
    Windows,
}

impl Platform {
    /// The systems releases have a download for.
    fn here() -> Option<Platform> {
        if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
            Some(Platform::Linux)
        } else if cfg!(all(windows, target_arch = "x86_64")) {
            Some(Platform::Windows)
        } else {
            None
        }
    }

    /// The folder inside the download (packaging/dist.sh).
    fn folder(self, v: Version) -> String {
        match self {
            Platform::Linux => format!("fasT-{v}-linux-x86_64"),
            Platform::Windows => format!("fasT-{v}-windows-x64"),
        }
    }

    fn asset(self, v: Version) -> String {
        match self {
            Platform::Linux => format!("{}.tar.gz", self.folder(v)),
            Platform::Windows => format!("{}.zip", self.folder(v)),
        }
    }
}

// ------------------------------------------------------------ talking to GitHub

/// Where to ask, and what we have.
#[derive(Clone, Debug)]
struct Api {
    base: String,
    /// Tests: the loopback origin (http://127.0.0.1:PORT) that stands in for
    /// GitHub. Then that origin is the only place fasT may go.
    test_origin: Option<String>,
    current: Version,
}

impl Api {
    fn from_env() -> Api {
        // Release builds always ask GitHub: the stand-in is for testing a
        // debug build by hand.
        if let Some(origin) = std::env::var(TEST_API_ENV).ok().filter(|_| cfg!(debug_assertions)).and_then(|v| loopback_origin(&v)) {
            let current = std::env::var(TEST_CURRENT_ENV).ok().and_then(|c| Version::parse(&c)).unwrap_or_else(Version::running);
            return Api { base: origin.clone(), test_origin: Some(origin), current };
        }
        Api { base: GITHUB_API.into(), test_origin: None, current: Version::running() }
    }
}

/// "http://127.0.0.1:8000" from a plain http address on a loopback IP.
fn loopback_origin(s: &str) -> Option<String> {
    let u = reqwest::Url::parse(s).ok()?;
    if u.scheme() != "http" || !u.username().is_empty() || u.password().is_some() {
        return None;
    }
    let host = u.host_str()?.trim_start_matches('[').trim_end_matches(']');
    let ip: std::net::IpAddr = host.parse().ok()?;
    ip.is_loopback().then(|| u.origin().ascii_serialization())
}

/// The hosts updates come from: the API, release pages, and the storage
/// GitHub sends release downloads from.
pub fn github_host(host: &str) -> bool {
    host == "github.com"
        || host == "api.github.com"
        || host.strip_suffix(".githubusercontent.com").is_some_and(|sub| !sub.is_empty() && sub.split('.').all(|l| !l.is_empty()))
}

/// Only https on GitHub's hosts (the default port, no user name), or in tests
/// only the loopback stand-in.
fn url_allowed(u: &reqwest::Url, test_origin: Option<&str>) -> bool {
    if let Some(origin) = test_origin {
        return u.scheme() == "http" && u.origin().ascii_serialization() == origin;
    }
    u.scheme() == "https" && u.username().is_empty() && u.password().is_none() && u.port().is_none() && u.host_str().is_some_and(github_host)
}

fn client(api: &Api) -> Result<reqwest::Client> {
    let origin = api.test_origin.clone();
    let b = reqwest::Client::builder()
        .user_agent(concat!("fasT/", env!("CARGO_PKG_VERSION")))
        .redirect(reqwest::redirect::Policy::custom(move |a| {
            if a.previous().len() >= 5 {
                a.error("too many redirects")
            } else if url_allowed(a.url(), origin.as_deref()) {
                a.follow()
            } else {
                a.error("a redirect away from GitHub was refused")
            }
        }))
        .connect_timeout(Duration::from_secs(20))
        .read_timeout(Duration::from_secs(60));
    let b = if api.test_origin.is_some() { b.no_proxy() } else { b.https_only(true) };
    Ok(b.build()?)
}

/// An error with what caused it ("error following redirect: a redirect
/// away from GitHub was refused").
fn causes(e: &dyn std::error::Error) -> String {
    let mut s = e.to_string();
    let mut cause = e.source();
    while let Some(c) = cause {
        s = format!("{s}: {c}");
        cause = c.source();
    }
    s
}

/// GET `url`, at most `max` bytes. None when it isn't there (404).
async fn fetch(http: &reqwest::Client, api: &Api, url: &str, json: bool, max: u64) -> Result<Option<Vec<u8>>> {
    let u = reqwest::Url::parse(url).with_context(|| format!("not a web address: {url}"))?;
    if !url_allowed(&u, api.test_origin.as_deref()) {
        bail!("fasT only downloads updates from GitHub, not from {}", u.host_str().unwrap_or(url));
    }
    let mut req = http.get(u);
    req = if json {
        req.header("Accept", "application/vnd.github+json").header("X-GitHub-Api-Version", "2022-11-28")
    } else {
        req.header("Accept", "application/octet-stream")
    };
    let mut r = req.send().await.map_err(|e| anyhow!("cannot reach GitHub: {}", causes(&e)))?;
    if r.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !r.status().is_success() {
        bail!("GitHub answered {}", r.status());
    }
    if r.content_length().is_some_and(|n| n > max) {
        bail!("GitHub sent far more than expected");
    }
    let mut body = Vec::new();
    while let Some(chunk) = r.chunk().await.map_err(|e| anyhow!("the download broke off: {}", causes(&e)))? {
        body.extend_from_slice(&chunk);
        if body.len() as u64 > max {
            bail!("GitHub sent far more than expected");
        }
    }
    Ok(Some(body))
}

#[derive(Clone, Debug)]
struct Asset {
    name: String,
    url: String,
    size: u64,
    /// GitHub's own record of the file's digest ("sha256:..."), if it gave one.
    digest: Option<String>,
}

/// A published release (never a draft or a prerelease).
#[derive(Clone, Debug)]
pub struct Release {
    pub version: Version,
    assets: Vec<Asset>,
}

impl Release {
    fn asset(&self, name: &str) -> Option<&Asset> {
        self.assets.iter().find(|a| a.name == name)
    }
}

/// GitHub's description of a release (releases/latest).
fn parse_release(text: &str) -> Result<Release> {
    let v = json::parse(text).context("GitHub's answer is not readable")?;
    if v.get("draft").and_then(json::Json::as_bool) != Some(false) || v.get("prerelease").and_then(json::Json::as_bool) != Some(false) {
        bail!("the newest release is a draft or a test version");
    }
    let tag = v.get("tag_name").and_then(json::Json::as_str).unwrap_or("");
    let version = Version::parse(tag).ok_or_else(|| anyhow!("the newest release's tag ({tag}) is not a version number"))?;
    let mut assets = vec![];
    for a in v.get("assets").and_then(json::Json::as_array).unwrap_or(&[]) {
        let (Some(name), Some(url), Some(size)) = (
            a.get("name").and_then(json::Json::as_str),
            a.get("browser_download_url").and_then(json::Json::as_str),
            a.get("size").and_then(json::Json::as_u64),
        ) else {
            continue;
        };
        let digest = a.get("digest").and_then(json::Json::as_str).map(str::to_ascii_lowercase);
        assets.push(Asset { name: name.into(), url: url.into(), size, digest });
    }
    Ok(Release { version, assets })
}

/// The newest release, when it is newer than `than`.
async fn newer(http: &reqwest::Client, api: &Api, than: Version) -> Result<Option<Release>> {
    let url = format!("{}/repos/{REPO}/releases/latest", api.base);
    let Some(body) = fetch(http, api, &url, true, MAX_JSON).await? else {
        return Ok(None); // nothing published yet
    };
    let rel = parse_release(std::str::from_utf8(&body).context("GitHub's answer is not text")?)?;
    Ok((rel.version > than).then_some(rel))
}

/// The SHA-256 SHA256SUMS.txt (the output of `sha256sum`) gives for `name`.
pub fn sums_digest(text: &str, name: &str) -> Result<String> {
    let mut found: Option<String> = None;
    for line in text.lines() {
        let Some((hash, rest)) = line.trim_end_matches('\r').split_once(' ') else { continue };
        // "HASH  NAME", or "HASH *NAME" for binary mode.
        let Some(file) = rest.strip_prefix(' ').or_else(|| rest.strip_prefix('*')) else { continue };
        if file != name {
            continue;
        }
        if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            bail!("SHA256SUMS.txt has a damaged line for {name}");
        }
        let hash = hash.to_ascii_lowercase();
        if found.as_ref().is_some_and(|f| *f != hash) {
            bail!("SHA256SUMS.txt lists {name} twice, with different sums");
        }
        found = Some(hash);
    }
    found.ok_or_else(|| anyhow!("SHA256SUMS.txt does not list {name}"))
}

pub fn sha256_hex(data: &[u8]) -> String {
    use sha2::Digest;
    crate::metainfo::hex(&sha2::Sha256::digest(data))
}

/// GitHub's build provenance for the file with SHA-256 `digest`, as the
/// attestations API returns it, must say that fasT's release workflow built
/// it from this repository at the tag of version `v`.
///
/// We trust GitHub over HTTPS here: the Sigstore signature on the record is
/// not checked on this computer (fasT has no Sigstore code). So a pass means:
/// GitHub, asked over an encrypted connection, says this repository's release
/// workflow, run for tag v`v`, built a file with exactly this SHA-256.
pub fn check_attestations(text: &str, digest: &str, v: Version) -> Result<()> {
    let doc = json::parse(text).context("GitHub's build provenance is not readable")?;
    let list = doc.get("attestations").and_then(json::Json::as_array).ok_or_else(|| anyhow!("GitHub's build provenance is not readable"))?;
    let mut why = anyhow!("GitHub has no build provenance for this file");
    for a in list.iter().take(100) {
        let Some(envelope) = a.path(&["bundle", "dsseEnvelope"]) else { continue };
        if envelope.get("payloadType").and_then(json::Json::as_str) != Some(IN_TOTO) {
            continue;
        }
        let Some(payload) = envelope.get("payload").and_then(json::Json::as_str) else { continue };
        let checked = base64_decode(payload).ok_or_else(|| anyhow!("GitHub's build provenance is damaged")).and_then(|p| check_statement(&p, digest, v));
        match checked {
            Ok(()) => return Ok(()),
            Err(e) => why = e,
        }
    }
    Err(why)
}

/// One in-toto statement (the decoded payload of an attestation).
fn check_statement(payload: &[u8], digest: &str, v: Version) -> Result<()> {
    let st = json::parse(std::str::from_utf8(payload)?).context("the build provenance is not readable")?;
    let names_it = st.get("subject").and_then(json::Json::as_array).is_some_and(|subjects| {
        subjects.iter().any(|s| s.path(&["digest", "sha256"]).and_then(json::Json::as_str).is_some_and(|d| d.eq_ignore_ascii_case(digest)))
    });
    if !names_it {
        bail!("the build provenance is for a different file");
    }
    if st.get("predicateType").and_then(json::Json::as_str) != Some(SLSA_V1) {
        bail!("the build provenance is not of the expected kind (SLSA provenance v1)");
    }
    let workflow = st.path(&["predicate", "buildDefinition", "externalParameters", "workflow"]);
    let field = |k: &str| workflow.and_then(|w| w.get(k)).and_then(json::Json::as_str);
    if field("repository") != Some(&format!("https://github.com/{REPO}")) {
        bail!("the file was built from another repository ({})", field("repository").unwrap_or("unknown"));
    }
    if field("path") != Some(WORKFLOW) {
        bail!("the file was not built by fasT's release workflow");
    }
    let tag = format!("refs/tags/v{v}");
    if field("ref") != Some(&tag) {
        bail!("the file was built from {}, not from the tag v{v}", field("ref").unwrap_or("an unknown source"));
    }
    Ok(())
}

/// Standard or URL-safe base64, padding optional.
fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let s = s.trim_end_matches('=');
    let mut out = Vec::with_capacity(s.len() * 3 / 4);
    let (mut acc, mut bits) = (0u32, 0u32);
    for c in s.bytes() {
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        acc = (acc << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
            acc &= (1 << bits) - 1;
        }
    }
    Some(out)
}

/// Downloads this system's file from `rel` and returns it once both checks
/// passed.
async fn download_checked(http: &reqwest::Client, api: &Api, rel: &Release, platform: Platform, say: &(dyn Fn(String) + Sync)) -> Result<Vec<u8>> {
    let v = rel.version;
    let name = platform.asset(v);
    let asset = rel.asset(&name).ok_or_else(|| anyhow!("release {v} has no {name}"))?;
    let sums = rel.asset("SHA256SUMS.txt").ok_or_else(|| anyhow!("release {v} has no SHA256SUMS.txt"))?;
    if asset.size > MAX_ASSET {
        bail!("{name} is far bigger than expected");
    }
    let sums = fetch(http, api, &sums.url, false, MAX_SUMS).await?.ok_or_else(|| anyhow!("SHA256SUMS.txt is missing"))?;
    let want = sums_digest(&String::from_utf8_lossy(&sums), &name)?;
    say(format!("Downloading {name} ({})...", crate::tui::size(asset.size)));
    let data = fetch(http, api, &asset.url, false, MAX_ASSET).await?.ok_or_else(|| anyhow!("{name} is missing"))?;
    let (data, got) = tokio::task::spawn_blocking(move || {
        let d = sha256_hex(&data);
        (data, d)
    })
    .await?;
    if got != want {
        bail!("the download's SHA-256 does not match SHA256SUMS.txt");
    }
    if let Some(d) = asset.digest.as_deref().and_then(|d| d.strip_prefix("sha256:")) {
        if d != got {
            bail!("the download's SHA-256 does not match GitHub's record of it");
        }
    }
    say("Checked: its SHA-256 matches SHA256SUMS.txt.".into());
    let url = format!("{}/repos/{REPO}/attestations/sha256:{got}", api.base);
    let att = fetch(http, api, &url, true, MAX_JSON).await?.ok_or_else(|| anyhow!("GitHub has no build provenance for this file"))?;
    check_attestations(std::str::from_utf8(&att).context("GitHub's build provenance is not text")?, &got, v)?;
    say(format!("Checked: GitHub's build provenance says fasT's release workflow built it from tag v{v}."));
    Ok(data)
}

// ------------------------------------------------------------ this program

/// The program an update replaces, and how.
#[derive(Clone, Debug)]
pub struct Target {
    /// This program, symbolic links resolved.
    pub exe: PathBuf,
    platform: Option<Platform>,
    /// Linux: the icon install.sh put in place, refreshed when it is there.
    icon: Option<PathBuf>,
    /// Start the new program with --version before it replaces this one.
    run_check: bool,
    /// Where the lock that keeps two installs apart lives.
    lock_dir: Option<PathBuf>,
}

impl Target {
    pub fn this_program(lock_dir: Option<PathBuf>) -> Target {
        let exe = std::env::current_exe().unwrap_or_default();
        // Windows paths stay as they are (canonicalize gives \\?\ paths there).
        #[cfg(unix)]
        let exe = exe.canonicalize().unwrap_or(exe);
        let icon = crate::session::data_dir().parent().map(|d| d.join("icons/hicolor/scalable/apps/app.fast.Fast.svg"));
        Target { exe, platform: Platform::here(), icon, run_check: true, lock_dir }
    }

    /// Why this copy can't replace itself (then it only says that a new
    /// version is out), or None.
    pub fn blocked(&self) -> Option<String> {
        if self.platform.is_none() {
            return Some("there is no download for this kind of computer".into());
        }
        if is_dev_build(&self.exe) {
            return Some(format!("it is a development build ({})", self.exe.display()));
        }
        let dir = self.exe.parent().filter(|d| !d.as_os_str().is_empty());
        match dir {
            Some(d) if dir_writable(d) => None,
            Some(d) => Some(format!("its folder ({}) is read-only", d.display())),
            None => Some("its location is unknown".into()),
        }
    }
}

/// A program built by cargo: it runs from target/release or target/debug
/// (or target/TRIPLE/release when cross-built).
pub fn is_dev_build(exe: &Path) -> bool {
    let parts: Vec<String> = exe
        .components()
        .filter_map(|c| match c {
            std::path::Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect();
    let build = |s: &str| s == "release" || s == "debug";
    parts.windows(2).any(|w| w[0] == "target" && build(&w[1])) || parts.windows(3).any(|w| w[0] == "target" && build(&w[2]))
}

fn dir_writable(dir: &Path) -> bool {
    let probe = dir.join(format!(".fast-update-probe-{}", std::process::id()));
    match std::fs::OpenOptions::new().write(true).create_new(true).open(&probe) {
        Ok(f) => {
            drop(f);
            let _ = std::fs::remove_file(&probe);
            true
        }
        Err(_) => false,
    }
}

/// Keeps a second fasT from installing at the same moment.
fn install_lock(dir: Option<&Path>) -> Result<Option<File>> {
    let Some(dir) = dir else { return Ok(None) };
    std::fs::create_dir_all(dir)?;
    let f = File::create(dir.join("update.lock"))?;
    if f.try_lock().is_err() {
        bail!("another fasT is installing an update right now");
    }
    Ok(Some(f))
}

/// Downloads, checks and installs `rel` over `target`. `say` hears each step.
async fn install_release(http: &reqwest::Client, api: &Api, rel: &Release, target: &Target, say: &(dyn Fn(String) + Sync)) -> Result<()> {
    let platform = target.platform.ok_or_else(|| anyhow!("there is no download for this kind of computer"))?;
    let _lock = install_lock(target.lock_dir.as_deref())?;
    let data = download_checked(http, api, rel, platform, say).await?;
    let (t, v) = (target.clone(), rel.version);
    tokio::task::spawn_blocking(move || match platform {
        Platform::Linux => install_linux(&data, v, &t),
        Platform::Windows => install_windows(&data, v, &t),
    })
    .await?
}

/// Starts `exe --version` and expects "fasT `v`" back: the new program runs
/// on this computer and is the version the release says it is (otherwise a
/// mislabelled release would be installed again every day).
fn answers_as(exe: &Path, v: Version) -> Result<()> {
    let mut cmd = std::process::Command::new(exe);
    cmd.arg("--version")
        .env_remove(RESTART_ENV)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let mut child = cmd.spawn().map_err(|e| anyhow!("the new version does not start: {e}"))?;
    let deadline = Instant::now() + Duration::from_secs(20);
    while child.try_wait()?.is_none() {
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            bail!("the new version does not answer");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut out = String::new();
    if let Some(mut o) = child.stdout.take() {
        let _ = o.read_to_string(&mut out);
    }
    let words: Vec<&str> = out.split_whitespace().take(2).collect();
    if words != ["fasT", &v.to_string()] {
        bail!("the new program says it is \"{}\", not fasT {v}", out.lines().next().unwrap_or("").trim());
    }
    Ok(())
}

/// A 64-bit x86 Linux program.
fn check_elf(data: &[u8]) -> Result<()> {
    let ok = data.len() > 64 && data[..4] == *b"\x7fELF" && data[4] == 2 && data[5] == 1 && u16::from_le_bytes([data[18], data[19]]) == 0x3e;
    if !ok {
        bail!("the fast in the download is not a 64-bit x86 Linux program");
    }
    Ok(())
}

/// Linux: the new `fast` from the tarball goes next to this program and is
/// renamed over it, in one step. The running program keeps its old copy
/// until it exits.
fn install_linux(tgz: &[u8], v: Version, t: &Target) -> Result<()> {
    let folder = Platform::Linux.folder(v);
    let (prog, icon) = (format!("{folder}/fast"), format!("{folder}/app.fast.Fast.svg"));
    let unpacked = flate2::read::GzDecoder::new(tgz).take(MAX_UNPACKED);
    let files = tar_files(unpacked, |n| n == prog || n == icon, MAX_ASSET).context("the download is damaged")?;
    let bins: Vec<&TarFile> = files.iter().filter(|f| f.name == prog).collect();
    let bin = match bins[..] {
        [b] => b,
        [] => bail!("the download has no fast program in it"),
        _ => bail!("the download has the fast program in it twice"),
    };
    check_elf(&bin.data)?;
    let dir = t.exe.parent().ok_or_else(|| anyhow!("this program's folder is unknown"))?;
    let tmp = dir.join(format!(".fast-update-{}.tmp", std::process::id()));
    let _ = std::fs::remove_file(&tmp);
    let put = (|| -> Result<()> {
        let mut f = std::fs::OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        f.write_all(&bin.data)?;
        f.sync_all()?;
        drop(f);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755))?;
        }
        if t.run_check {
            answers_as(&tmp, v)?;
        }
        std::fs::rename(&tmp, &t.exe).with_context(|| format!("cannot replace {}", t.exe.display()))?;
        if let Ok(d) = File::open(dir) {
            let _ = d.sync_all();
        }
        Ok(())
    })();
    if put.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    put?;
    // The app menu icon, if install.sh put one in place and it changed.
    if let (Some(path), Some(new)) = (&t.icon, files.iter().find(|f| f.name == icon)) {
        if path.is_file() && std::fs::read(path).ok().as_deref() != Some(&new.data[..]) {
            let tmp = path.with_extension("svg.tmp");
            if std::fs::write(&tmp, &new.data).and_then(|_| std::fs::rename(&tmp, path)).is_err() {
                let _ = std::fs::remove_file(&tmp);
            }
        }
    }
    Ok(())
}

/// Windows: the zip is unpacked inside the program's folder first and
/// checked, then each changed file replaces the old one: the old one is
/// renamed to NAME.old first (Windows allows that even for the running
/// program and its loaded DLLs) and comes back if anything fails. New files
/// are added; files that aren't in the zip (the user's) are left alone.
fn install_windows(zip: &[u8], v: Version, t: &Target) -> Result<()> {
    let app = t.exe.parent().ok_or_else(|| anyhow!("this program's folder is unknown"))?;
    let staging = app.join(STAGING);
    let _ = std::fs::remove_dir_all(&staging);
    std::fs::create_dir(&staging).with_context(|| format!("cannot write in {}", app.display()))?;
    let swapped = (|| -> Result<Vec<PathBuf>> {
        let files = unpack_zip(zip, &Platform::Windows.folder(v), &staging, app)?;
        if t.run_check {
            answers_as(&staging.join("fast-cli.exe"), v)?;
        }
        swap_in(&staging, &files, app)
    })();
    let _ = std::fs::remove_dir_all(&staging);
    let olds = swapped?;
    // What isn't in use goes now; the rest at the next start.
    let left: Vec<PathBuf> = olds.into_iter().filter(|p| std::fs::remove_file(p).is_err()).collect();
    if !left.is_empty() {
        let mut list = std::fs::read_to_string(app.join(OLD_LIST)).unwrap_or_default();
        for p in left {
            if let Ok(rel) = p.strip_prefix(app) {
                let rel: Vec<String> = rel.components().map(|c| c.as_os_str().to_string_lossy().into_owned()).collect();
                list.push_str(&rel.join("/"));
                list.push('\n');
            }
        }
        let _ = std::fs::write(app.join(OLD_LIST), list);
    }
    Ok(())
}

/// Unpacks the zip's `top` folder into `into`. Returns the files (relative
/// paths); all of them must be there and intact.
fn unpack_zip(zip: &[u8], top: &str, into: &Path, app: &Path) -> Result<Vec<PathBuf>> {
    let entries = zip_entries(zip).context("the download is damaged")?;
    let total: u64 = entries.iter().map(|e| e.size).sum();
    if total > MAX_UNPACKED {
        bail!("the download unpacks to far more than expected");
    }
    if crate::platform::free_space(app).is_some_and(|free| free < total + (64 << 20)) {
        bail!("not enough free disk space next to {} for the update", app.display());
    }
    let mut files = vec![];
    for e in &entries {
        let rest = e.name.strip_prefix(top).and_then(|r| r.strip_prefix('/')).ok_or_else(|| anyhow!("unexpected file {} in the download", e.name))?;
        if rest.is_empty() {
            continue;
        }
        let rel = safe_rel_path(rest).ok_or_else(|| anyhow!("refusing {}: a path that could land outside the folder", e.name))?;
        let path = into.join(&rel);
        if e.dir {
            std::fs::create_dir_all(&path)?;
            continue;
        }
        let data = zip_read(zip, e).context("the download is damaged")?;
        if let Some(p) = path.parent() {
            std::fs::create_dir_all(p)?;
        }
        let mut f = std::fs::OpenOptions::new().write(true).create_new(true).open(&path).with_context(|| format!("cannot unpack {}", e.name))?;
        f.write_all(&data)?;
        f.sync_all()?;
        files.push(rel);
    }
    for need in ["fasT.exe", "fast-cli.exe"] {
        if !files.iter().any(|f| f == Path::new(need)) {
            bail!("the download has no {need}");
        }
    }
    Ok(files)
}

fn same_contents(a: &Path, b: &Path) -> bool {
    match (std::fs::metadata(a), std::fs::metadata(b)) {
        (Ok(x), Ok(y)) if x.is_file() && y.is_file() && x.len() == y.len() => {
            matches!((std::fs::read(a), std::fs::read(b)), (Ok(p), Ok(q)) if p == q)
        }
        _ => false,
    }
}

/// NAME.old, or NAME.old2... when an older one is still in use.
fn old_name(dest: &Path) -> Result<PathBuf> {
    let name = dest.file_name().ok_or_else(|| anyhow!("no file name"))?.to_string_lossy().into_owned();
    for n in 0..10 {
        let old = dest.with_file_name(if n == 0 { format!("{name}.old") } else { format!("{name}.old{n}") });
        if std::fs::symlink_metadata(&old).is_err() || std::fs::remove_file(&old).is_ok() {
            return Ok(old);
        }
    }
    bail!("too many old copies of {name} are still in use")
}

/// A name `old_name` makes.
#[cfg_attr(not(windows), allow(dead_code))]
fn is_old_name(p: &Path) -> bool {
    let name = p.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    match name.rfind(".old") {
        Some(i) => i > 0 && name[i + 4..].bytes().all(|b| b.is_ascii_digit()) && name[i + 4..].len() <= 1,
        None => false,
    }
}

/// Moves the unpacked files over the installed ones (the programs last).
/// Returns the renamed old files; on any failure everything is put back.
fn swap_in(staging: &Path, files: &[PathBuf], app: &Path) -> Result<Vec<PathBuf>> {
    let is_exe = |p: &&PathBuf| p.extension().is_some_and(|e| e.eq_ignore_ascii_case("exe"));
    let order = files.iter().filter(|p| !is_exe(p)).chain(files.iter().filter(is_exe));
    // (new file, the old one it replaced)
    let mut done: Vec<(PathBuf, Option<PathBuf>)> = vec![];
    let mut made: Vec<PathBuf> = vec![];
    let result = (|| -> Result<()> {
        for rel in order {
            let (src, dest) = (staging.join(rel), app.join(rel));
            if same_contents(&src, &dest) {
                continue;
            }
            // Folders the new version adds.
            let mut missing = vec![];
            let mut d = dest.parent();
            while let Some(p) = d.filter(|p| *p != app && std::fs::symlink_metadata(p).is_err()) {
                missing.push(p.to_path_buf());
                d = p.parent();
            }
            for p in missing.into_iter().rev() {
                std::fs::create_dir(&p).with_context(|| format!("cannot create {}", p.display()))?;
                made.push(p);
            }
            let old = match std::fs::symlink_metadata(&dest) {
                Ok(m) if m.is_dir() => bail!("{} is a folder", dest.display()),
                Ok(_) => {
                    let old = old_name(&dest)?;
                    std::fs::rename(&dest, &old).with_context(|| format!("cannot move {} aside", dest.display()))?;
                    Some(old)
                }
                Err(_) => None,
            };
            done.push((dest.clone(), old));
            std::fs::rename(&src, &dest).with_context(|| format!("cannot put the new {} in place", rel.display()))?;
        }
        Ok(())
    })();
    if let Err(e) = result {
        for (dest, old) in done.iter().rev() {
            let _ = std::fs::remove_file(dest);
            if let Some(old) = old {
                let _ = std::fs::rename(old, dest);
            }
        }
        for p in made.iter().rev() {
            let _ = std::fs::remove_dir(p);
        }
        return Err(e.context("nothing was changed"));
    }
    Ok(done.into_iter().filter_map(|(_, old)| old).collect())
}

/// Deletes the old files a Windows update left behind in `app` because they
/// were in use (they are listed in OLD_LIST).
#[cfg_attr(not(windows), allow(dead_code))]
fn remove_leftovers(app: &Path) {
    let list = app.join(OLD_LIST);
    let Ok(text) = std::fs::read_to_string(&list) else { return };
    let mut left = String::new();
    for line in text.lines() {
        let Some(rel) = safe_rel_path(line) else { continue };
        let p = app.join(rel);
        if is_old_name(&p) && std::fs::symlink_metadata(&p).is_ok() && std::fs::remove_file(&p).is_err() {
            left.push_str(line);
            left.push('\n');
        }
    }
    let _ = if left.is_empty() { std::fs::remove_file(&list) } else { std::fs::write(&list, left) };
}

// ------------------------------------------------------------ archives

/// A name from an archive as a path below the folder it unpacks into, or
/// None when it could land anywhere else (absolute, "..", drive letters,
/// backslashes, alternate data streams).
pub fn safe_rel_path(name: &str) -> Option<PathBuf> {
    if name.starts_with('/') || name.contains('\\') || name.contains(':') || name.chars().any(char::is_control) {
        return None;
    }
    let mut p = PathBuf::new();
    for part in name.split('/') {
        match part {
            "" | "." => continue,
            ".." => return None,
            // Windows drops these, so "a." would be "a".
            _ if part.ends_with('.') || part.ends_with(' ') => return None,
            _ => p.push(part),
        }
    }
    (!p.as_os_str().is_empty()).then_some(p)
}

#[derive(Debug)]
struct TarFile {
    name: String,
    data: Vec<u8>,
}

/// Reads a tar stream (ustar, GNU long names, pax paths) and keeps the
/// regular files `want` picks, each at most `max_file` bytes. Links and
/// everything else are passed over.
fn tar_files(mut r: impl Read, want: impl Fn(&str) -> bool, max_file: u64) -> Result<Vec<TarFile>> {
    fn octal(b: &[u8]) -> Result<u64> {
        // Base-256 sizes are for files far bigger than anything we take.
        if b[0] & 0x80 != 0 {
            bail!("a file in the archive is far bigger than expected");
        }
        let s = std::str::from_utf8(b)?.trim_matches(|c| c == '\0' || c == ' ');
        if s.is_empty() { Ok(0) } else { Ok(u64::from_str_radix(s, 8)?) }
    }
    fn cstr(b: &[u8]) -> String {
        String::from_utf8_lossy(&b[..b.iter().position(|&c| c == 0).unwrap_or(b.len())]).into_owned()
    }
    fn skip(r: &mut impl Read, n: u64) -> Result<()> {
        if std::io::copy(&mut r.take(n), &mut std::io::sink())? != n {
            bail!("the archive ends early");
        }
        Ok(())
    }
    let mut out = vec![];
    let (mut long_name, mut pax_path): (Option<String>, Option<String>) = (None, None);
    for _ in 0..MAX_ENTRIES * 3 {
        let mut h = [0u8; 512];
        let mut got = 0;
        while got < 512 {
            match r.read(&mut h[got..])? {
                0 => break,
                n => got += n,
            }
        }
        if got == 0 || h.iter().all(|&b| b == 0) {
            return Ok(out); // the end (the second zero block isn't needed)
        }
        if got < 512 {
            bail!("the archive ends early");
        }
        let sum: u64 = h.iter().enumerate().map(|(i, &b)| if (148..156).contains(&i) { 32 } else { b as u64 }).sum();
        if octal(&h[148..156])? != sum {
            bail!("the archive is damaged (header checksum)");
        }
        let size = octal(&h[124..136])?;
        let padded = size.div_ceil(512) * 512;
        let kind = h[156];
        let read_small = |r: &mut dyn Read, cap: u64| -> Result<Vec<u8>> {
            if size > cap {
                bail!("the archive is damaged (a header is far too long)");
            }
            let mut b = vec![0; size as usize];
            r.read_exact(&mut b)?;
            Ok(b)
        };
        match kind {
            // GNU long name for the next entry.
            b'L' => {
                let b = read_small(&mut r, 64 << 10)?;
                long_name = Some(cstr(&b));
                skip(&mut r, padded - size)?;
                continue;
            }
            // pax header: "LEN path=NAME\n" records for the next entry.
            b'x' => {
                let b = read_small(&mut r, 1 << 20)?;
                let mut rest = &b[..];
                while let Some(sp) = rest.iter().position(|&c| c == b' ') {
                    let len: usize = std::str::from_utf8(&rest[..sp])?.parse()?;
                    if len <= sp + 1 || len > rest.len() {
                        bail!("the archive is damaged (pax header)");
                    }
                    let rec = &rest[sp + 1..len];
                    if let Some(v) = rec.strip_prefix(b"path=") {
                        pax_path = Some(String::from_utf8_lossy(v.strip_suffix(b"\n").unwrap_or(v)).into_owned());
                    }
                    rest = &rest[len..];
                }
                skip(&mut r, padded - size)?;
                continue;
            }
            _ => {}
        }
        let name = pax_path.take().or_else(|| long_name.take()).unwrap_or_else(|| {
            let name = cstr(&h[0..100]);
            // POSIX ustar keeps the start of long names in a prefix field.
            let prefix = if h[257..263] == *b"ustar\0" { cstr(&h[345..500]) } else { String::new() };
            if prefix.is_empty() { name } else { format!("{prefix}/{name}") }
        });
        if (kind == b'0' || kind == 0) && want(&name) {
            if size > max_file {
                bail!("{name} in the archive is far bigger than expected");
            }
            let mut data = vec![0; size as usize];
            r.read_exact(&mut data).map_err(|_| anyhow!("the archive ends early"))?;
            skip(&mut r, padded - size)?;
            out.push(TarFile { name, data });
        } else {
            skip(&mut r, padded)?;
        }
    }
    bail!("the archive has too many files")
}

#[derive(Debug)]
struct ZipEntry {
    name: String,
    dir: bool,
    method: u16,
    crc: u32,
    /// Where the (compressed) data starts.
    at: usize,
    packed: u64,
    size: u64,
}

fn le(b: &[u8], at: usize, n: usize) -> Result<u64> {
    let s = b.get(at..at.checked_add(n).ok_or_else(|| anyhow!("damaged zip"))?).ok_or_else(|| anyhow!("the zip is cut short"))?;
    Ok(s.iter().rev().fold(0u64, |a, &x| a << 8 | x as u64))
}

/// The files of a zip, from its central directory. Plain zips only: no
/// zip64, no encryption, no split archives, no links.
fn zip_entries(z: &[u8]) -> Result<Vec<ZipEntry>> {
    let last = z.len().checked_sub(22).ok_or_else(|| anyhow!("not a zip file"))?;
    let end = (last.saturating_sub(0xffff)..=last).rev().find(|&i| z[i..i + 4] == [0x50, 0x4b, 0x05, 0x06]).ok_or_else(|| anyhow!("not a zip file"))?;
    let (disk, cd_disk, here, count) = (le(z, end + 4, 2)?, le(z, end + 6, 2)?, le(z, end + 8, 2)?, le(z, end + 10, 2)?);
    let (cd_size, cd_at) = (le(z, end + 12, 4)?, le(z, end + 16, 4)?);
    if disk != 0 || cd_disk != 0 || here != count {
        bail!("split zips are not supported");
    }
    if count == 0xffff || cd_at == 0xffff_ffff || cd_size == 0xffff_ffff {
        bail!("zip64 files are not supported");
    }
    if count as usize > MAX_ENTRIES {
        bail!("the zip has too many files");
    }
    if cd_at + cd_size > end as u64 {
        bail!("damaged zip (central directory)");
    }
    let mut at = cd_at as usize;
    let mut out = Vec::with_capacity(count as usize);
    for _ in 0..count {
        if le(z, at, 4)? != 0x0201_4b50 {
            bail!("damaged zip (central directory)");
        }
        let (flags, method, crc) = (le(z, at + 8, 2)?, le(z, at + 10, 2)? as u16, le(z, at + 16, 4)? as u32);
        let (packed, size) = (le(z, at + 20, 4)?, le(z, at + 24, 4)?);
        let (name_len, extra_len, comment_len) = (le(z, at + 28, 2)? as usize, le(z, at + 30, 2)? as usize, le(z, at + 32, 2)? as usize);
        let (attrs, local) = (le(z, at + 38, 4)?, le(z, at + 42, 4)? as usize);
        let raw = z.get(at + 46..at + 46 + name_len).ok_or_else(|| anyhow!("the zip is cut short"))?;
        let name = std::str::from_utf8(raw).map_err(|_| anyhow!("a file name in the zip is not readable"))?.to_string();
        if flags & 1 != 0 {
            bail!("{name} in the zip is encrypted");
        }
        if packed == 0xffff_ffff || size == 0xffff_ffff || local == 0xffff_ffff {
            bail!("zip64 files are not supported");
        }
        // Unix permissions in the high half: a symbolic link.
        if (attrs >> 16) & 0o170000 == 0o120000 {
            bail!("{name} in the zip is a link");
        }
        if le(z, local, 4)? != 0x0403_4b50 || z.get(local + 30..local + 30 + name_len) != Some(raw) {
            bail!("damaged zip (file header of {name})");
        }
        let data = local + 30 + le(z, local + 26, 2)? as usize + le(z, local + 28, 2)? as usize;
        if data as u64 + packed > cd_at {
            bail!("damaged zip ({name} runs past the end)");
        }
        out.push(ZipEntry { dir: name.ends_with('/'), name, method, crc, at: data, packed, size });
        at += 46 + name_len + extra_len + comment_len;
    }
    Ok(out)
}

/// One file's contents, size and CRC checked.
fn zip_read(z: &[u8], e: &ZipEntry) -> Result<Vec<u8>> {
    if e.size > MAX_ASSET {
        bail!("{} in the zip is far bigger than expected", e.name);
    }
    let raw = &z[e.at..e.at + e.packed as usize];
    let data = match e.method {
        0 => raw.to_vec(),
        8 => {
            let mut out = Vec::with_capacity(e.size as usize);
            flate2::read::DeflateDecoder::new(raw).take(e.size + 1).read_to_end(&mut out)?;
            out
        }
        m => bail!("{} in the zip uses an unknown compression ({m})", e.name),
    };
    let mut crc = flate2::Crc::new();
    crc.update(&data);
    if data.len() as u64 != e.size || crc.sum() != e.crc {
        bail!("damaged zip ({} does not unpack correctly)", e.name);
    }
    Ok(data)
}

// ------------------------------------------------------------ in the app

/// Where updating stands, for the window and the terminal app.
#[derive(Clone, Debug, PartialEq)]
pub enum Status {
    Idle,
    Checking,
    UpToDate,
    /// A newer version is out and wasn't installed: `why` says why not
    /// (None: the setting is `notify`).
    Available { version: Version, why: Option<String> },
    Installing(Version),
    /// Installed; it runs after a restart.
    Installed(Version),
    Failed(String),
}

/// A restart that was asked for: start the new program once this one is gone.
pub struct Relaunch {
    exe: PathBuf,
    hidden: bool,
}

pub struct Updater {
    mode: Mutex<Mode>,
    status: Mutex<Status>,
    wake: tokio::sync::Notify,
    restart: Mutex<Option<bool>>,
    /// The newest version installed while this one runs.
    installed: Mutex<Option<Version>>,
    /// The version installs failed for, and how often.
    failed: Mutex<Option<(Version, u32, String)>>,
    target: Target,
    api: Api,
}

impl Updater {
    /// `state_dir`: the data folder, where the install lock goes.
    pub fn new(mode: Mode, state_dir: Option<PathBuf>) -> Arc<Updater> {
        Arc::new(Updater::with(mode, Api::from_env(), Target::this_program(state_dir)))
    }

    fn with(mode: Mode, api: Api, target: Target) -> Updater {
        Updater {
            mode: Mutex::new(mode),
            status: Mutex::new(Status::Idle),
            wake: tokio::sync::Notify::new(),
            restart: Mutex::new(None),
            installed: Mutex::new(None),
            failed: Mutex::new(None),
            target,
            api,
        }
    }

    pub fn mode(&self) -> Mode {
        *self.mode.lock().unwrap()
    }

    /// Takes effect right away (auto with a new version waiting installs it).
    pub fn set_mode(&self, m: Mode) {
        *self.mode.lock().unwrap() = m;
        self.wake.notify_one();
    }

    pub fn status(&self) -> Status {
        self.status.lock().unwrap().clone()
    }

    fn set_status(&self, s: Status) {
        *self.status.lock().unwrap() = s;
    }

    /// Why this copy can't replace itself, if it can't.
    pub fn blocked(&self) -> Option<String> {
        self.target.blocked()
    }

    /// Checks about a minute from now, then once a day, while the app runs.
    pub fn start(self: &Arc<Self>, rt: &tokio::runtime::Handle) {
        use rand::Rng;
        let u = self.clone();
        rt.spawn(async move {
            let first = if u.api.test_origin.is_some() { Duration::from_secs(2) } else { Duration::from_secs(rand::thread_rng().gen_range(60..90)) };
            tokio::time::sleep(first).await;
            let mut last: Option<(Instant, Option<Release>)> = None;
            loop {
                let ok = u.check_once(&mut last).await;
                // A failed check (offline at startup, say) tries again sooner.
                let wait = if ok { rand::thread_rng().gen_range(23 * 3600..25 * 3600) } else { rand::thread_rng().gen_range(3 * 3600 - 900..3 * 3600 + 900) };
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(wait)) => last = None,
                    _ = u.wake.notified() => {}
                }
            }
        });
    }

    /// One round: ask GitHub (or reuse an answer from the last hour), then
    /// tell or install. False when it should be tried again soon.
    async fn check_once(&self, last: &mut Option<(Instant, Option<Release>)>) -> bool {
        let mode = self.mode();
        let installed = *self.installed.lock().unwrap();
        if mode == Mode::Off {
            if installed.is_none() {
                self.set_status(Status::Idle);
            }
            return true;
        }
        let http = match client(&self.api) {
            Ok(h) => h,
            Err(e) => {
                self.set_status(Status::Failed(format!("{e:#}")));
                return false;
            }
        };
        let have = installed.unwrap_or(self.api.current).max(self.api.current);
        let rel = match last.as_ref().filter(|(at, _)| at.elapsed() < Duration::from_secs(3600)) {
            Some((_, r)) => r.clone().filter(|r| r.version > have),
            None => {
                if installed.is_none() && !matches!(self.status(), Status::Available { .. }) {
                    self.set_status(Status::Checking);
                }
                match newer(&http, &self.api, self.api.current).await {
                    Ok(r) => {
                        *last = Some((Instant::now(), r.clone()));
                        r.filter(|r| r.version > have)
                    }
                    Err(e) => {
                        if installed.is_none() {
                            self.set_status(Status::Failed(format!("Could not check for updates: {e:#}")));
                        }
                        return false;
                    }
                }
            }
        };
        let Some(rel) = rel else {
            if installed.is_none() {
                self.set_status(Status::UpToDate);
            }
            return true;
        };
        let v = rel.version;
        if mode == Mode::Notify {
            self.set_status(Status::Available { version: v, why: None });
            return true;
        }
        if let Some(why) = self.target.blocked() {
            self.set_status(Status::Available { version: v, why: Some(format!("this copy can't update itself: {why}")) });
            return true;
        }
        // Two failed tries for one version: leave it to the user.
        if let Some((fv, n, e)) = self.failed.lock().unwrap().clone() {
            if fv == v && n >= 2 {
                self.set_status(Status::Available { version: v, why: Some(format!("installing it failed: {e}")) });
                return true;
            }
        }
        self.set_status(Status::Installing(v));
        match install_release(&http, &self.api, &rel, &self.target, &|_| {}).await {
            Ok(()) => {
                *self.installed.lock().unwrap() = Some(v);
                self.set_status(Status::Installed(v));
                true
            }
            Err(e) => {
                let e = format!("{e:#}");
                let mut f = self.failed.lock().unwrap();
                let n = match &*f {
                    Some((fv, n, _)) if *fv == v => n + 1,
                    _ => 1,
                };
                *f = Some((v, n, e.clone()));
                drop(f);
                self.set_status(match installed {
                    // An earlier install still waits for a restart.
                    Some(i) => Status::Installed(i),
                    None => Status::Failed(format!("Could not update to {v}: {e}")),
                });
                false
            }
        }
    }

    /// The Restart button: the app quits as usual, then main() starts the
    /// new program (with its window closed when `hidden`).
    pub fn request_restart(&self, hidden: bool) {
        *self.restart.lock().unwrap() = Some(hidden);
    }

    pub fn take_restart(&self) -> Option<Relaunch> {
        self.restart.lock().unwrap().take().map(|hidden| Relaunch { exe: self.target.exe.clone(), hidden })
    }
}

/// Starts the new program after this one quit (called last in main). It
/// waits until this process is gone, so it finds the lock and the control
/// socket free instead of handing itself over to us.
pub fn relaunch(r: Relaunch) {
    // Windows: the window program, even when we ran as fast-cli.exe.
    let gui = r.exe.with_file_name("fasT.exe");
    let exe = if cfg!(windows) && gui.is_file() { gui } else { r.exe };
    let started = std::process::Command::new(&exe)
        .arg(if r.hidden { "--background" } else { "open" })
        .env(RESTART_ENV, std::process::id().to_string())
        .stdin(std::process::Stdio::null())
        .spawn();
    if let Err(e) = started {
        let body = format!("Start it again by hand. ({}: {e})", exe.display());
        #[cfg(windows)]
        crate::platform::alert("fasT could not restart", &body);
        #[cfg(unix)]
        crate::notify("fasT could not restart", &body);
    }
}

/// First thing at every start: a restarted copy waits for the old one to be
/// gone; on Windows, old files a previous update couldn't delete go now.
pub fn at_start() {
    if let Some(pid) = std::env::var(RESTART_ENV).ok().and_then(|p| p.parse::<u32>().ok()) {
        // SAFETY: called first in main, before any other thread exists.
        unsafe { std::env::remove_var(RESTART_ENV) };
        crate::platform::wait_for_exit(pid, Duration::from_secs(30));
    }
    #[cfg(windows)]
    if let Some(app) = std::env::current_exe().ok().as_deref().and_then(Path::parent) {
        if app.join(OLD_LIST).exists() {
            if let Ok(Some(_lock)) = install_lock(Some(&crate::session::data_dir())) {
                remove_leftovers(app);
            }
        }
    }
}

/// `fast update [--check]`.
pub async fn cli(args: &[String]) -> Result<()> {
    let check_only = match args {
        [] => false,
        [a] if a == "--check" => true,
        _ => bail!("use `fast update`, or `fast update --check` to only see whether there is a new version"),
    };
    let api = Api::from_env();
    let http = client(&api)?;
    let Some(rel) = newer(&http, &api, api.current).await? else {
        println!("fasT {} is up to date.", api.current);
        return Ok(());
    };
    let v = rel.version;
    println!("fasT {v} is out (you have {}). What's new: {}", api.current, notes_url(v));
    if check_only {
        return Ok(());
    }
    let target = Target::this_program(Some(crate::session::data_dir()));
    if let Some(why) = target.blocked() {
        bail!("this copy does not replace itself: {why}. Get the new version from https://fast.codeminute.dev");
    }
    install_release(&http, &api, &rel, &target, &|m| println!("{m}")).await.with_context(|| format!("fasT {v} was not installed"))?;
    println!("Installed fasT {v} as {}. Start fasT again to use it (quit it first if it is running).", target.exe.display());
    Ok(())
}

// ------------------------------------------------------------ JSON

/// Just enough JSON for GitHub's answers.
mod json {
    use anyhow::{Result, bail};

    #[derive(Clone, Debug, PartialEq)]
    pub enum Json {
        Null,
        Bool(bool),
        Num(f64),
        Str(String),
        Arr(Vec<Json>),
        Obj(Vec<(String, Json)>),
    }

    impl Json {
        pub fn get(&self, key: &str) -> Option<&Json> {
            match self {
                Json::Obj(m) => m.iter().find(|(k, _)| k == key).map(|(_, v)| v),
                _ => None,
            }
        }
        pub fn path(&self, keys: &[&str]) -> Option<&Json> {
            keys.iter().try_fold(self, |v, k| v.get(k))
        }
        pub fn as_str(&self) -> Option<&str> {
            match self {
                Json::Str(s) => Some(s),
                _ => None,
            }
        }
        pub fn as_bool(&self) -> Option<bool> {
            match self {
                Json::Bool(b) => Some(*b),
                _ => None,
            }
        }
        pub fn as_u64(&self) -> Option<u64> {
            match self {
                Json::Num(n) if *n >= 0.0 && n.fract() == 0.0 && *n < 9.0e15 => Some(*n as u64),
                _ => None,
            }
        }
        pub fn as_array(&self) -> Option<&[Json]> {
            match self {
                Json::Arr(a) => Some(a),
                _ => None,
            }
        }
    }

    pub fn parse(text: &str) -> Result<Json> {
        let mut p = Parser { b: text.as_bytes(), i: 0 };
        let v = p.value(0)?;
        p.ws();
        if p.i != p.b.len() {
            bail!("unexpected text after the JSON value");
        }
        Ok(v)
    }

    struct Parser<'a> {
        b: &'a [u8],
        i: usize,
    }

    impl Parser<'_> {
        fn ws(&mut self) {
            while matches!(self.b.get(self.i), Some(b' ' | b'\t' | b'\n' | b'\r')) {
                self.i += 1;
            }
        }

        fn eat(&mut self, c: u8) -> bool {
            self.ws();
            let yes = self.b.get(self.i) == Some(&c);
            if yes {
                self.i += 1;
            }
            yes
        }

        fn value(&mut self, depth: u32) -> Result<Json> {
            if depth > 64 {
                bail!("JSON nested too deeply");
            }
            self.ws();
            match self.b.get(self.i) {
                Some(b'{') => {
                    self.i += 1;
                    let mut m = vec![];
                    if self.eat(b'}') {
                        return Ok(Json::Obj(m));
                    }
                    loop {
                        self.ws();
                        let k = self.string()?;
                        if !self.eat(b':') {
                            bail!("expected : in JSON at byte {}", self.i);
                        }
                        m.push((k, self.value(depth + 1)?));
                        if self.eat(b',') {
                            continue;
                        }
                        if self.eat(b'}') {
                            return Ok(Json::Obj(m));
                        }
                        bail!("expected , or }} in JSON at byte {}", self.i);
                    }
                }
                Some(b'[') => {
                    self.i += 1;
                    let mut a = vec![];
                    if self.eat(b']') {
                        return Ok(Json::Arr(a));
                    }
                    loop {
                        a.push(self.value(depth + 1)?);
                        if self.eat(b',') {
                            continue;
                        }
                        if self.eat(b']') {
                            return Ok(Json::Arr(a));
                        }
                        bail!("expected , or ] in JSON at byte {}", self.i);
                    }
                }
                Some(b'"') => Ok(Json::Str(self.string()?)),
                Some(b't') => self.word("true", Json::Bool(true)),
                Some(b'f') => self.word("false", Json::Bool(false)),
                Some(b'n') => self.word("null", Json::Null),
                Some(b'-' | b'0'..=b'9') => self.number(),
                _ => bail!("not JSON at byte {}", self.i),
            }
        }

        fn word(&mut self, w: &str, v: Json) -> Result<Json> {
            if !self.b[self.i..].starts_with(w.as_bytes()) {
                bail!("not JSON at byte {}", self.i);
            }
            self.i += w.len();
            Ok(v)
        }

        fn number(&mut self) -> Result<Json> {
            let start = self.i;
            while matches!(self.b.get(self.i), Some(b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')) {
                self.i += 1;
            }
            let s = std::str::from_utf8(&self.b[start..self.i])?;
            match s.parse::<f64>() {
                Ok(n) if n.is_finite() => Ok(Json::Num(n)),
                _ => bail!("bad number in JSON at byte {start}"),
            }
        }

        fn hex4(&mut self) -> Result<u32> {
            let h = self.b.get(self.i..self.i + 4).ok_or_else(|| anyhow::anyhow!("JSON ends early"))?;
            self.i += 4;
            Ok(u32::from_str_radix(std::str::from_utf8(h)?, 16)?)
        }

        fn string(&mut self) -> Result<String> {
            if self.b.get(self.i) != Some(&b'"') {
                bail!("expected a string in JSON at byte {}", self.i);
            }
            self.i += 1;
            let mut out = String::new();
            loop {
                let start = self.i;
                while let Some(&c) = self.b.get(self.i) {
                    if c == b'"' || c == b'\\' || c < 0x20 {
                        break;
                    }
                    self.i += 1;
                }
                // Splits fall on ASCII bytes, so each run is whole UTF-8.
                out.push_str(std::str::from_utf8(&self.b[start..self.i])?);
                match self.b.get(self.i) {
                    Some(b'"') => {
                        self.i += 1;
                        return Ok(out);
                    }
                    Some(b'\\') => {
                        let c = *self.b.get(self.i + 1).ok_or_else(|| anyhow::anyhow!("JSON ends early"))?;
                        self.i += 2;
                        out.push(match c {
                            b'"' => '"',
                            b'\\' => '\\',
                            b'/' => '/',
                            b'b' => '\u{8}',
                            b'f' => '\u{c}',
                            b'n' => '\n',
                            b'r' => '\r',
                            b't' => '\t',
                            b'u' => {
                                let hi = self.hex4()?;
                                let c = if (0xd800..0xdc00).contains(&hi) && self.b.get(self.i..self.i + 2) == Some(b"\\u") {
                                    self.i += 2;
                                    let lo = self.hex4()?;
                                    (0xdc00..0xe000).contains(&lo).then(|| 0x10000 + ((hi - 0xd800) << 10) + (lo - 0xdc00)).and_then(char::from_u32)
                                } else {
                                    char::from_u32(hi)
                                };
                                c.unwrap_or('\u{fffd}')
                            }
                            _ => bail!("bad escape in JSON at byte {}", self.i),
                        });
                    }
                    _ => bail!("unfinished string in JSON"),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::io::Write;

    const LINUX_011: &str = "a3075d8f4481e82a56e4566159897b6122d6a0e16b71535c94ca67d627f42cb3";
    const WINDOWS_011: &str = "3bae43736fcfe725abb52a2ee96aee8e564cafadcad1338d88e23b04efb92505";
    /// GitHub's real answer for the v0.1.1 downloads (only `bundle_url`, a
    /// short-lived storage link, taken out).
    const ATTESTATION_011: &str = include_str!("../testdata/attestation-0.1.1.json");

    fn temp(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("fast-update-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn b64(data: &[u8]) -> String {
        const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut s = String::new();
        for c in data.chunks(3) {
            let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
            for i in 0..4 {
                s.push(if i <= c.len() { A[(n >> (18 - 6 * i) & 63) as usize] as char } else { '=' });
            }
        }
        s
    }

    /// An attestations API answer with one statement.
    fn attestation(digest: &str, repo: &str, path: &str, git_ref: &str, predicate: &str) -> String {
        let st = format!(
            r#"{{"_type":"https://in-toto.io/Statement/v1","subject":[{{"name":"x","digest":{{"sha256":"{digest}"}}}}],"predicateType":"{predicate}","predicate":{{"buildDefinition":{{"externalParameters":{{"workflow":{{"ref":"{git_ref}","repository":"{repo}","path":"{path}"}}}}}}}}}}"#
        );
        format!(r#"{{"attestations":[{{"bundle":{{"dsseEnvelope":{{"payload":"{}","payloadType":"application/vnd.in-toto+json","signatures":[]}}}}}}]}}"#, b64(st.as_bytes()))
    }

    fn good_attestation(digest: &str, v: Version) -> String {
        attestation(digest, "https://github.com/codeminute-the-dev/fast", WORKFLOW, &format!("refs/tags/v{v}"), SLSA_V1)
    }

    // ---- archives made here

    fn tar_header(out: &mut Vec<u8>, name: &str, kind: u8, size: usize) {
        let mut h = [0u8; 512];
        h[..name.len()].copy_from_slice(name.as_bytes());
        h[100..108].copy_from_slice(b"0000755\0");
        h[108..116].copy_from_slice(b"0000000\0");
        h[116..124].copy_from_slice(b"0000000\0");
        h[124..136].copy_from_slice(format!("{size:011o}\0").as_bytes());
        h[136..148].copy_from_slice(b"00000000000\0");
        h[156] = kind;
        h[257..263].copy_from_slice(b"ustar\0");
        h[263..265].copy_from_slice(b"00");
        h[148..156].copy_from_slice(b"        ");
        let sum: u32 = h.iter().map(|&b| b as u32).sum();
        h[148..156].copy_from_slice(format!("{sum:06o}\0 ").as_bytes());
        out.extend_from_slice(&h);
    }

    fn tar_entry(out: &mut Vec<u8>, name: &str, kind: u8, data: &[u8]) {
        if name.len() > 100 {
            tar_header(out, "././@LongLink", b'L', name.len() + 1);
            out.extend_from_slice(name.as_bytes());
            out.push(0);
            out.resize(out.len().div_ceil(512) * 512, 0);
            tar_header(out, &name[..100], kind, data.len());
        } else {
            tar_header(out, name, kind, data.len());
        }
        out.extend_from_slice(data);
        out.resize(out.len().div_ceil(512) * 512, 0);
    }

    fn gzip(tar: &[u8]) -> Vec<u8> {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(tar).unwrap();
        gz.finish().unwrap()
    }

    /// A small 64-bit x86 Linux "program".
    fn fake_elf(tag: &str) -> Vec<u8> {
        let mut e = vec![0u8; 64];
        e[..4].copy_from_slice(b"\x7fELF");
        e[4] = 2;
        e[5] = 1;
        e[18] = 0x3e;
        e.extend_from_slice(tag.as_bytes());
        e
    }

    fn linux_tarball(v: Version, prog: &[u8]) -> Vec<u8> {
        let top = Platform::Linux.folder(v);
        let mut t = vec![];
        tar_entry(&mut t, &format!("{top}/"), b'5', b"");
        tar_entry(&mut t, &format!("{top}/LICENSE"), b'0', b"GPL");
        tar_entry(&mut t, &format!("{top}/fast"), b'0', prog);
        tar_entry(&mut t, &format!("{top}/install.sh"), b'0', b"#!/bin/sh\n");
        tar_entry(&mut t, &format!("{top}/app.fast.Fast.svg"), b'0', b"<svg>new</svg>");
        t.extend_from_slice(&[0; 1024]);
        gzip(&t)
    }

    /// (name, contents, deflate?, unix mode)
    fn zip(files: &[(&str, &[u8], bool, u32)]) -> Vec<u8> {
        let mut z = vec![];
        let mut central = vec![];
        for (name, data, deflate, mode) in files {
            let packed = if *deflate {
                let mut d = flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
                d.write_all(data).unwrap();
                d.finish().unwrap()
            } else {
                data.to_vec()
            };
            let mut crc = flate2::Crc::new();
            crc.update(data);
            let method: u16 = if *deflate { 8 } else { 0 };
            let offset = z.len() as u32;
            let common = |b: &mut Vec<u8>| {
                b.extend_from_slice(&0u16.to_le_bytes()); // flags
                b.extend_from_slice(&method.to_le_bytes());
                b.extend_from_slice(&[0; 4]); // time, date
                b.extend_from_slice(&crc.sum().to_le_bytes());
                b.extend_from_slice(&(packed.len() as u32).to_le_bytes());
                b.extend_from_slice(&(data.len() as u32).to_le_bytes());
                b.extend_from_slice(&(name.len() as u16).to_le_bytes());
                b.extend_from_slice(&0u16.to_le_bytes()); // extra
            };
            z.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
            z.extend_from_slice(&20u16.to_le_bytes());
            common(&mut z);
            z.extend_from_slice(name.as_bytes());
            z.extend_from_slice(&packed);
            central.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
            central.extend_from_slice(&(3u16 << 8 | 20).to_le_bytes());
            central.extend_from_slice(&20u16.to_le_bytes());
            common(&mut central);
            central.extend_from_slice(&[0; 6]); // comment length, disk, internal attributes
            central.extend_from_slice(&(mode << 16).to_le_bytes());
            central.extend_from_slice(&offset.to_le_bytes());
            central.extend_from_slice(name.as_bytes());
        }
        let cd_at = z.len() as u32;
        z.extend_from_slice(&central);
        z.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
        z.extend_from_slice(&[0; 4]);
        z.extend_from_slice(&(files.len() as u16).to_le_bytes());
        z.extend_from_slice(&(files.len() as u16).to_le_bytes());
        z.extend_from_slice(&(central.len() as u32).to_le_bytes());
        z.extend_from_slice(&cd_at.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z
    }

    // ---- a stand-in for GitHub on this machine

    #[derive(Clone)]
    enum Resp {
        Body(Vec<u8>),
        Redirect(String),
    }

    struct Server {
        base: String,
        asked: Arc<Mutex<Vec<String>>>,
    }

    fn serve(routes: impl FnOnce(&str) -> HashMap<String, Resp>) -> Server {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let routes = routes(&base);
        let asked = Arc::new(Mutex::new(Vec::new()));
        let log = asked.clone();
        std::thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(mut conn) = conn else { continue };
                let mut req = Vec::new();
                let mut buf = [0u8; 4096];
                while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                    match conn.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => req.extend_from_slice(&buf[..n]),
                    }
                }
                let text = String::from_utf8_lossy(&req);
                let path = text.lines().next().unwrap_or("").split(' ').nth(1).unwrap_or("").to_string();
                assert!(text.to_ascii_lowercase().contains("user-agent: fast/"), "{text}");
                log.lock().unwrap().push(path.clone());
                let _ = match routes.get(&path) {
                    Some(Resp::Body(b)) => {
                        let _ = write!(conn, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", b.len());
                        conn.write_all(b)
                    }
                    Some(Resp::Redirect(to)) => write!(conn, "HTTP/1.1 302 Found\r\nLocation: {to}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                    None => conn.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                };
            }
        });
        Server { base, asked }
    }

    /// A release of `v` for `platform` with `asset` as its download.
    fn release_routes(base: &str, v: Version, platform: Platform, asset: &[u8], sums_digest: &str, att: &str) -> HashMap<String, Resp> {
        let name = platform.asset(v);
        let mut r = HashMap::new();
        let release = format!(
            r#"{{"tag_name":"v{v}","name":"fasT {v}","draft":false,"prerelease":false,"body":"Notes \u00e9\ud83d\ude00 \"quoted\"","assets":[
              {{"name":"{name}","size":{},"digest":"sha256:{}","browser_download_url":"{base}/dl/{name}"}},
              {{"name":"SHA256SUMS.txt","size":190,"browser_download_url":"{base}/dl/SHA256SUMS.txt"}}]}}"#,
            asset.len(),
            sha256_hex(asset)
        );
        r.insert(format!("/repos/{REPO}/releases/latest"), Resp::Body(release.into_bytes()));
        // Downloads go through a redirect, as GitHub's do.
        r.insert(format!("/dl/{name}"), Resp::Redirect(format!("/storage/{name}?sig=1")));
        r.insert(format!("/storage/{name}?sig=1"), Resp::Body(asset.to_vec()));
        r.insert(
            "/dl/SHA256SUMS.txt".into(),
            Resp::Body(format!("{sums_digest}  {name}\n0000000000000000000000000000000000000000000000000000000000000000  other.zip\n").into_bytes()),
        );
        r.insert(format!("/repos/{REPO}/attestations/sha256:{}", sha256_hex(asset)), Resp::Body(att.as_bytes().to_vec()));
        r
    }

    /// `release_routes` with the release description changed by `f`.
    fn edit_release(mut r: HashMap<String, Resp>, f: impl Fn(String) -> String) -> HashMap<String, Resp> {
        let key = format!("/repos/{REPO}/releases/latest");
        let Some(Resp::Body(rel)) = r.get(&key).cloned() else { unreachable!() };
        r.insert(key, Resp::Body(f(String::from_utf8(rel).unwrap()).into_bytes()));
        r
    }

    fn test_api(base: &str, current: Version) -> Api {
        Api { base: base.into(), test_origin: loopback_origin(base), current }
    }

    fn target(exe: &Path, platform: Platform, lock: &Path) -> Target {
        Target { exe: exe.to_path_buf(), platform: Some(platform), icon: None, run_check: false, lock_dir: Some(lock.to_path_buf()) }
    }

    async fn update(api: &Api, t: &Target) -> Result<()> {
        let http = client(api)?;
        let rel = newer(&http, api, api.current).await?.ok_or_else(|| anyhow!("no newer release"))?;
        install_release(&http, api, &rel, t, &|m| println!("  {m}")).await
    }

    // ---- the pieces

    #[test]
    fn versions() {
        let v = |s| Version::parse(s);
        assert_eq!(v("0.1.1"), Some(Version(0, 1, 1)));
        assert_eq!(v("v0.1.2"), Some(Version(0, 1, 2)));
        assert!(v("v0.1.2") > v("0.1.1"));
        assert!(v("0.10.0") > v("0.9.9"));
        assert!(v("1.0.0") > v("0.99.99"));
        assert!(v("0.1.1") == v("v0.1.1"));
        for bad in ["", "v", "1.2", "1.2.3.4", "1.2.3-rc1", "v1.2.3+meta", " 1.2.3", "1..3", "a.b.c", "1.2.-3", "vv1.2.3", "1.2.3 ", "1234567890.0.0"] {
            assert_eq!(v(bad), None, "{bad}");
        }
        assert_eq!(Version(1, 2, 3).to_string(), "1.2.3");
        assert_eq!(Version::running().to_string(), env!("CARGO_PKG_VERSION"));
        assert_eq!(Mode::parse("Notify"), Some(Mode::Notify));
        assert_eq!(Mode::parse("off"), Some(Mode::Off));
        assert_eq!(Mode::parse("auto"), Some(Mode::Auto));
        assert_eq!(Mode::parse("sometimes"), None);
        for m in Mode::ALL {
            assert_eq!(Mode::parse(m.key()), Some(m));
        }
    }

    #[test]
    fn sha256sums() {
        let real = "a3075d8f4481e82a56e4566159897b6122d6a0e16b71535c94ca67d627f42cb3  fasT-0.1.1-linux-x86_64.tar.gz\n\
                    3bae43736fcfe725abb52a2ee96aee8e564cafadcad1338d88e23b04efb92505  fasT-0.1.1-windows-x64.zip\n";
        assert_eq!(sums_digest(real, "fasT-0.1.1-linux-x86_64.tar.gz").unwrap(), LINUX_011);
        assert_eq!(sums_digest(real, "fasT-0.1.1-windows-x64.zip").unwrap(), WINDOWS_011);
        assert!(sums_digest(real, "fasT-0.1.1-windows-x64").is_err());
        assert!(sums_digest(real, "x64.zip").is_err());
        // Binary mode, upper case, Windows line ends.
        let other = format!("{}  a.zip\r\n{} *b.zip\r\n", "AB".repeat(32), "cd".repeat(32));
        assert_eq!(sums_digest(&other, "a.zip").unwrap(), "ab".repeat(32));
        assert_eq!(sums_digest(&other, "b.zip").unwrap(), "cd".repeat(32));
        // Damaged, or listed twice with different sums.
        assert!(sums_digest("abc  a.zip\n", "a.zip").is_err());
        assert!(sums_digest(&format!("{}  a.zip\n", "zz".repeat(32)), "a.zip").is_err());
        assert!(sums_digest(&format!("{}  a.zip\n{}  a.zip\n", "ab".repeat(32), "cd".repeat(32)), "a.zip").is_err());
        assert!(sums_digest(&format!("{}  a.zip\n{}  a.zip\n", "ab".repeat(32), "ab".repeat(32)), "a.zip").is_ok());
        assert!(sums_digest("", "a.zip").is_err());
        assert_eq!(sha256_hex(b"abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    #[test]
    fn real_attestation() {
        let v = Version(0, 1, 1);
        check_attestations(ATTESTATION_011, LINUX_011, v).unwrap();
        check_attestations(ATTESTATION_011, &LINUX_011.to_uppercase(), v).unwrap();
        check_attestations(ATTESTATION_011, WINDOWS_011, v).unwrap();
        let e = check_attestations(ATTESTATION_011, LINUX_011, Version(0, 1, 2)).unwrap_err().to_string();
        assert!(e.contains("not from the tag v0.1.2"), "{e}");
        let e = check_attestations(ATTESTATION_011, &"00".repeat(32), v).unwrap_err().to_string();
        assert!(e.contains("different file"), "{e}");
    }

    #[test]
    fn attestation_checks() {
        let (d, v) = ("ab".repeat(32), Version(1, 2, 3));
        let repo = "https://github.com/codeminute-the-dev/fast";
        let tag = "refs/tags/v1.2.3";
        check_attestations(&attestation(&d, repo, WORKFLOW, tag, SLSA_V1), &d, v).unwrap();
        let fails = |att: String, want: &str| {
            let e = check_attestations(&att, &d, v).unwrap_err().to_string();
            assert!(e.contains(want), "{e} (wanted {want})");
        };
        fails(attestation(&d, "https://github.com/someone/fast", WORKFLOW, tag, SLSA_V1), "another repository");
        fails(attestation(&d, "https://github.com/codeminute-the-dev/fast-fork", WORKFLOW, tag, SLSA_V1), "another repository");
        fails(attestation(&d, repo, ".github/workflows/other.yml", tag, SLSA_V1), "release workflow");
        fails(attestation(&d, repo, WORKFLOW, "refs/heads/main", SLSA_V1), "refs/heads/main");
        fails(attestation(&d, repo, WORKFLOW, "refs/tags/v1.2.4", SLSA_V1), "not from the tag v1.2.3");
        fails(attestation(&d, repo, WORKFLOW, "refs/tags/v1.2.3-evil", SLSA_V1), "not from the tag");
        fails(attestation(&"cd".repeat(32), repo, WORKFLOW, tag, SLSA_V1), "different file");
        fails(attestation(&d, repo, WORKFLOW, tag, "https://slsa.dev/provenance/v0.2"), "SLSA provenance v1");
        fails(r#"{"attestations":[]}"#.into(), "no build provenance");
        fails(r#"{"message":"Not Found"}"#.into(), "not readable");
        fails("not json".into(), "not readable");
        fails(r#"{"attestations":[{"bundle":{"dsseEnvelope":{"payload":"!!!","payloadType":"application/vnd.in-toto+json"}}}]}"#.into(), "damaged");
        // Another payload type is passed over.
        fails(attestation(&d, repo, WORKFLOW, tag, SLSA_V1).replace("application/vnd.in-toto+json", "text/plain"), "no build provenance");
        // One good record among bad ones is enough.
        let inner = |a: String| a[17..a.len() - 2].to_string();
        let both = format!(
            r#"{{"attestations":[{},{}]}}"#,
            inner(attestation(&d, "https://github.com/x/y", WORKFLOW, tag, SLSA_V1)),
            inner(attestation(&d, repo, WORKFLOW, tag, SLSA_V1))
        );
        check_attestations(&both, &d, v).unwrap();
    }

    #[test]
    fn hosts() {
        for ok in ["github.com", "api.github.com", "objects.githubusercontent.com", "release-assets.githubusercontent.com", "a.b.githubusercontent.com"] {
            assert!(github_host(ok), "{ok}");
        }
        for bad in [
            "githubusercontent.com",
            ".githubusercontent.com",
            "a..githubusercontent.com",
            "github.com.evil.com",
            "evilgithub.com",
            "gist.github.com",
            "githubusercontent.com.evil",
            "example.com",
            "",
        ] {
            assert!(!github_host(bad), "{bad}");
        }
        let u = |s: &str| reqwest::Url::parse(s).unwrap();
        for ok in [
            "https://api.github.com/repos/codeminute-the-dev/fast/releases/latest",
            "https://github.com/codeminute-the-dev/fast/releases/download/v0.1.1/SHA256SUMS.txt",
            "https://release-assets.githubusercontent.com/github-production-release-asset/1?sig=x",
            "https://GitHub.com:443/x",
        ] {
            assert!(url_allowed(&u(ok), None), "{ok}");
        }
        for bad in [
            "http://github.com/x",
            "https://github.com:8443/x",
            "https://user:pw@github.com/x",
            "https://github.com.evil.com/x",
            "https://10.0.0.1/x",
            "https://192.168.1.1/x",
            "https://localhost/x",
            "http://127.0.0.1:8000/x",
            "ftp://github.com/x",
        ] {
            assert!(!url_allowed(&u(bad), None), "{bad}");
        }
        // Tests: only the loopback stand-in, and nothing else at all.
        let o = loopback_origin("http://127.0.0.1:8000").unwrap();
        assert_eq!(o, "http://127.0.0.1:8000");
        assert!(url_allowed(&u("http://127.0.0.1:8000/repos/x"), Some(&o)));
        assert!(!url_allowed(&u("http://127.0.0.1:8001/x"), Some(&o)));
        assert!(!url_allowed(&u("https://github.com/x"), Some(&o)));
        assert!(!url_allowed(&u("http://192.168.1.1/x"), Some(&o)));
        assert!(loopback_origin("http://[::1]:9/").is_some());
        assert!(loopback_origin("http://127.0.0.2:9").is_some());
        for bad in ["https://127.0.0.1:8000", "http://localhost:8000", "http://10.0.0.1:80", "http://127.0.0.1.evil.com", "http://a@127.0.0.1:1", "api.github.com", ""] {
            assert!(loopback_origin(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn dev_builds_and_paths() {
        for dev in [
            "/home/codeminute/fast/target/release/fast",
            "/home/u/src/fast/target/debug/fast",
            "/tmp/x/team/updater/target/release/deps/fast-0123",
            "/home/u/fast/target/x86_64-pc-windows-gnu/release/fast.exe",
        ] {
            assert!(is_dev_build(Path::new(dev)), "{dev}");
        }
        for not in ["/home/u/.local/bin/fast", "/opt/target/fast", "/home/u/Downloads/fasT-0.1.1-linux-x86_64/fast", "/srv/release/fast", "/home/target-release/fast"] {
            assert!(!is_dev_build(Path::new(not)), "{not}");
        }
        let t = Target::this_program(None);
        assert!(t.blocked().unwrap().contains("development build"), "the test program runs from target/");
        let ro = Target { exe: PathBuf::from("/proc/fast"), platform: Some(Platform::Linux), icon: None, run_check: false, lock_dir: None };
        assert!(ro.blocked().unwrap().contains("read-only"));
        let none = Target { platform: None, ..ro.clone() };
        assert!(none.blocked().unwrap().contains("no download"));

        let p = |s| safe_rel_path(s);
        assert_eq!(p("fasT.exe"), Some(PathBuf::from("fasT.exe")));
        assert_eq!(p("share/icons/x.svg"), Some(PathBuf::from("share/icons/x.svg")));
        assert_eq!(p("share//./x"), Some(PathBuf::from("share/x")));
        assert_eq!(p("share/"), Some(PathBuf::from("share")));
        for bad in ["", "/", ".", "../x", "a/../../x", "a/..", "/etc/passwd", "C:/x", "C:x", "a\\..\\x", "\\x", "x:stream", "a/b\n", "fasT.exe.", "a /b", "./"] {
            assert_eq!(p(bad), None, "{bad:?}");
        }
        assert!(is_old_name(Path::new("a/fasT.exe.old")));
        assert!(is_old_name(Path::new("libx.dll.old3")));
        assert!(!is_old_name(Path::new(".old")));
        assert!(!is_old_name(Path::new("notes.txt")));
        assert!(!is_old_name(Path::new("x.older")));
    }

    #[test]
    fn json_and_base64() {
        let v = json::parse(r#" {"a": [1, -2.5e3, true, false, null], "s": "x\"\\\/\n\u00e9\ud83d\ude00\ud800", "o": {}, "e": []} "#).unwrap();
        assert_eq!(v.path(&["a"]).and_then(json::Json::as_array).map(|a| a.len()), Some(5));
        assert_eq!(v.get("a").unwrap().as_array().unwrap()[1], json::Json::Num(-2500.0));
        assert_eq!(v.get("s").and_then(json::Json::as_str), Some("x\"\\/\né😀\u{fffd}"));
        assert_eq!(json::parse("12345678").unwrap().as_u64(), Some(12345678));
        assert_eq!(json::parse("1.5").unwrap().as_u64(), None);
        assert_eq!(json::parse("-1").unwrap().as_u64(), None);
        assert_eq!(json::parse("\"ünïcödé\"").unwrap().as_str(), Some("ünïcödé"));
        for bad in ["", "{", "[1,]", "{\"a\" 1}", "\"abc", "tru", "1 2", "{\"a\":1,}", "\"\\x\"", "\"a\nb\"", "[1e999]", "nul"] {
            assert!(json::parse(bad).is_err(), "{bad:?}");
        }
        assert!(json::parse(&"[".repeat(100)).is_err());
        assert!(json::parse(&format!("{}{}", "[".repeat(60), "]".repeat(60))).is_ok());
        for data in [&b""[..], b"f", b"fo", b"foo", b"foob", b"fooba", b"foobar", &[0, 255, 254, 1, 2]] {
            assert_eq!(base64_decode(&b64(data)).unwrap(), data);
        }
        assert_eq!(base64_decode("_-8").unwrap(), vec![0xff, 0xef]);
        assert!(base64_decode("a b").is_none());
    }

    #[test]
    fn tar_reading() {
        let v = Version(9, 9, 9);
        let prog = format!("{}/fast", Platform::Linux.folder(v));
        let want = |n: &str| n == prog;
        let read = |tar: &[u8]| tar_files(tar, want, 1 << 20);
        let mut t = vec![];
        tar_entry(&mut t, &prog, b'0', b"one");
        assert_eq!(read(&t).unwrap()[0].data, b"one");
        // With end blocks too.
        t.extend_from_slice(&[0; 1024]);
        assert_eq!(read(&t).unwrap().len(), 1);
        // A link called fast, or a fast somewhere else, is not the program.
        let mut t = vec![];
        tar_entry(&mut t, &prog, b'2', b"");
        tar_entry(&mut t, &format!("../{prog}"), b'0', b"evil");
        tar_entry(&mut t, &format!("/{prog}"), b'0', b"evil");
        tar_entry(&mut t, &format!("x/{prog}"), b'0', b"evil");
        assert!(read(&t).unwrap().is_empty());
        // GNU long names and pax paths.
        let long = format!("{}/{}/fast", Platform::Linux.folder(v), "d".repeat(120));
        let mut t = vec![];
        tar_entry(&mut t, &long, b'0', b"long");
        assert_eq!(tar_files(&t[..], |n| n == long, 100).unwrap()[0].data, b"long");
        let mut t = vec![];
        let rec = format!("path={prog}\n");
        let pax = format!("{} {rec}", rec.len() + 3);
        tar_entry(&mut t, "PaxHeaders/x", b'x', pax.as_bytes());
        tar_entry(&mut t, "something-else", b'0', b"pax");
        assert_eq!(read(&t).unwrap()[0].data, b"pax");
        // Damage: checksum, cut short, too big, bad pax.
        let mut t = vec![];
        tar_entry(&mut t, &prog, b'0', b"one");
        let mut bad = t.clone();
        bad[0] ^= 1;
        assert!(read(&bad).unwrap_err().to_string().contains("checksum"));
        assert!(read(&t[..600]).is_err());
        assert!(read(&t[..300]).is_err());
        assert!(tar_files(&t[..], want, 2).unwrap_err().to_string().contains("bigger"));
        let mut t = vec![];
        tar_entry(&mut t, "PaxHeaders/x", b'x', b"999 path=x\n");
        assert!(read(&t).is_err());
    }

    #[test]
    fn zip_reading() {
        let top = "fasT-9.9.9-windows-x64";
        let into = temp("zip");
        let ok = zip(&[
            (&format!("{top}/"), b"", false, 0o40755),
            (&format!("{top}/fasT.exe"), b"gui", true, 0o100755),
            (&format!("{top}/fast-cli.exe"), b"cli", false, 0o100755),
            (&format!("{top}/share/icons/a.svg"), &[7u8; 5000], true, 0o100644),
        ]);
        let mut files = unpack_zip(&ok, top, &into.join("a"), &into).map_err(|e| format!("{e:#}")).unwrap();
        files.sort();
        assert_eq!(files, [PathBuf::from("fasT.exe"), PathBuf::from("fast-cli.exe"), PathBuf::from("share/icons/a.svg")]);
        assert_eq!(std::fs::read(into.join("a/share/icons/a.svg")).unwrap(), [7u8; 5000]);
        let refuse = |z: Vec<u8>, want: &str| {
            let dir = into.join("b");
            let _ = std::fs::remove_dir_all(&dir);
            let e = format!("{:#}", unpack_zip(&z, top, &dir, &into).unwrap_err());
            assert!(e.contains(want), "{e} (wanted {want})");
            // Nothing outside the folder.
            assert!(!into.join("evil").exists());
        };
        let exe = |n: &str| (format!("{top}/{n}"), b"x".to_vec(), false, 0o100755u32);
        let with = |extra: (String, Vec<u8>, bool, u32)| {
            let v = [extra, exe("fasT.exe"), exe("fast-cli.exe")];
            let v: Vec<(&str, &[u8], bool, u32)> = v.iter().map(|(a, b, c, d)| (a.as_str(), b.as_slice(), *c, *d)).collect();
            zip(&v)
        };
        for name in [
            format!("{top}/../evil"),
            format!("{top}/a/../../evil"),
            format!("{top}//etc/x/.."),
            format!("{top}/C:/evil"),
            format!("{top}/a\\..\\..\\evil"),
            format!("{top}/x:ads"),
        ] {
            refuse(with((name, b"bad".to_vec(), false, 0o100644)), "outside the folder");
        }
        refuse(with(("other-folder/x".into(), b"bad".to_vec(), false, 0o100644)), "unexpected file");
        refuse(with(("../evil".into(), b"bad".to_vec(), false, 0o100644)), "unexpected file");
        refuse(with((format!("{top}/link"), b"/etc/passwd".to_vec(), false, 0o120777)), "is a link");
        refuse(with(exe("fasT.exe")), "cannot unpack");
        refuse(zip(&[(&format!("{top}/fasT.exe"), b"gui", true, 0o100755)]), "no fast-cli.exe");
        // A flipped bit in the data, a cut-short file, not a zip at all.
        let mut bad = ok.clone();
        let at = bad.windows(7).position(|w| w == b".execli").unwrap() + 4;
        bad[at] ^= 1;
        refuse(bad, "does not unpack correctly");
        // A file name that differs between the two places a zip keeps it.
        let mut bad = ok.clone();
        let at = bad.windows(3).position(|w| w == b"cli").unwrap();
        bad[at] ^= 1;
        refuse(bad, "file header");
        refuse(ok[..ok.len() - 30].to_vec(), "damaged");
        refuse(b"PK not really".to_vec(), "damaged");
        std::fs::remove_dir_all(&into).unwrap();
    }

    #[test]
    fn waits_for_a_process_to_exit() {
        let mut child = std::process::Command::new("sleep").arg("0.4").spawn().unwrap();
        let t = Instant::now();
        // Still our child, so it lingers as a zombie: that counts as gone.
        crate::platform::wait_for_exit(child.id(), Duration::from_secs(10));
        let took = t.elapsed();
        assert!(took >= Duration::from_millis(300) && took < Duration::from_secs(5), "{took:?}");
        child.wait().unwrap();
        let t = Instant::now();
        crate::platform::wait_for_exit(child.id(), Duration::from_secs(10));
        assert!(t.elapsed() < Duration::from_secs(1));
    }

    // ---- the whole flow, against the stand-in

    #[tokio::test]
    async fn linux_update_end_to_end() {
        let v = Version(9, 9, 9);
        let dir = temp("linux");
        let (bin, icons) = (dir.join("bin"), dir.join("icons"));
        std::fs::create_dir_all(&bin).unwrap();
        std::fs::create_dir_all(&icons).unwrap();
        let exe = bin.join("fast");
        std::fs::write(&exe, b"old program").unwrap();
        std::fs::write(icons.join("app.fast.Fast.svg"), b"<svg>old</svg>").unwrap();
        let new = fake_elf("new program");
        let tgz = linux_tarball(v, &new);
        let digest = sha256_hex(&tgz);
        let server = serve(|base| release_routes(base, v, Platform::Linux, &tgz, &digest, &good_attestation(&digest, v)));
        let api = test_api(&server.base, Version(0, 1, 1));
        let mut t = target(&exe, Platform::Linux, &dir);
        t.icon = Some(icons.join("app.fast.Fast.svg"));
        update(&api, &t).await.unwrap();
        assert_eq!(std::fs::read(&exe).unwrap(), new);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&exe).unwrap().permissions().mode() & 0o777, 0o755);
        }
        assert_eq!(std::fs::read(icons.join("app.fast.Fast.svg")).unwrap(), b"<svg>new</svg>");
        let left: Vec<_> = std::fs::read_dir(&bin).unwrap().flatten().map(|e| e.file_name()).collect();
        assert_eq!(left, ["fast"], "no temporary files left");
        let asked = server.asked.lock().unwrap().clone();
        println!("requests: {asked:?}");
        assert_eq!(asked[0], format!("/repos/{REPO}/releases/latest"));
        assert!(asked.contains(&"/storage/fasT-9.9.9-linux-x86_64.tar.gz?sig=1".to_string()), "followed the redirect");
        assert!(asked.contains(&format!("/repos/{REPO}/attestations/sha256:{digest}")));

        // Not newer: nothing to install.
        let same = test_api(&server.base, v);
        assert!(newer(&client(&same).unwrap(), &same, v).await.unwrap().is_none());
        assert!(update(&same, &t).await.unwrap_err().to_string().contains("no newer"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Each way a download can be wrong leaves the program as it was.
    #[tokio::test]
    async fn refuses_bad_downloads() {
        let v = Version(9, 9, 9);
        let dir = temp("refuse");
        let exe = dir.join("fast");
        let tgz = linux_tarball(v, &fake_elf("new"));
        let digest = sha256_hex(&tgz);
        let good = good_attestation(&digest, v);
        let repo = "https://github.com/codeminute-the-dev/fast";
        let routes = |b: &str, sums: &str, att: &str| release_routes(b, v, Platform::Linux, &tgz, sums, att);
        type Case<'a> = (&'a str, Box<dyn Fn(&str) -> HashMap<String, Resp> + 'a>);
        let cases: Vec<Case> = vec![
            ("SHA256SUMS.txt", Box::new(|b| routes(b, &"00".repeat(32), &good))),
            ("not from the tag v9.9.9", Box::new(|b| routes(b, &digest, &attestation(&digest, repo, WORKFLOW, "refs/tags/v9.9.8", SLSA_V1)))),
            ("another repository", Box::new(|b| routes(b, &digest, &attestation(&digest, "https://github.com/evil/fast", WORKFLOW, "refs/tags/v9.9.9", SLSA_V1)))),
            ("different file", Box::new(|b| routes(b, &digest, &good_attestation(&"11".repeat(32), v)))),
            (
                "no build provenance",
                Box::new(|b| {
                    let mut r = routes(b, &digest, &good);
                    r.remove(&format!("/repos/{REPO}/attestations/sha256:{digest}"));
                    r
                }),
            ),
            (
                "redirect away from GitHub",
                Box::new(|b| {
                    let mut r = routes(b, &digest, &good);
                    r.insert("/dl/fasT-9.9.9-linux-x86_64.tar.gz".into(), Resp::Redirect("http://192.168.1.1/x".into()));
                    r
                }),
            ),
            ("GitHub's record", Box::new(|b| edit_release(routes(b, &digest, &good), |r| r.replace(&format!("sha256:{digest}"), &format!("sha256:{}", "22".repeat(32)))))),
            ("draft or a test version", Box::new(|b| edit_release(routes(b, &digest, &good), |r| r.replace("\"prerelease\":false", "\"prerelease\":true")))),
            (
                "only downloads updates from GitHub",
                Box::new(|b| {
                    let base = b.to_string();
                    edit_release(routes(b, &digest, &good), move |r| r.replace(&format!("{base}/dl/fasT-9.9.9"), "https://github.com/x/fasT-9.9.9"))
                }),
            ),
            (
                "not a 64-bit x86 Linux program",
                Box::new(|b| {
                    let tgz = linux_tarball(v, b"#!/bin/sh\necho hi\n");
                    let d = sha256_hex(&tgz);
                    release_routes(b, v, Platform::Linux, &tgz, &d, &good_attestation(&d, v))
                }),
            ),
        ];
        for (want, routes) in cases {
            std::fs::write(&exe, b"old program").unwrap();
            let server = serve(|b| routes(b));
            let e = format!("{:#}", update(&test_api(&server.base, Version(0, 1, 1)), &target(&exe, Platform::Linux, &dir)).await.unwrap_err());
            assert!(e.contains(want), "{e} (wanted {want})");
            assert_eq!(std::fs::read(&exe).unwrap(), b"old program", "{want}");
            let left: Vec<_> = std::fs::read_dir(&dir).unwrap().flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect();
            assert!(left.iter().all(|n| n == "fast" || n == "update.lock"), "{left:?}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The Windows way (rename aside, move in, roll back), run here on files.
    #[tokio::test]
    async fn windows_update_end_to_end() {
        let v = Version(9, 9, 9);
        let top = Platform::Windows.folder(v);
        let dir = temp("windows");
        let app = dir.join("fasT-0.1.1-windows-x64");
        std::fs::create_dir_all(app.join("share/icons")).unwrap();
        for (n, c) in [("fasT.exe", "old gui"), ("fast-cli.exe", "old cli"), ("libgtk.dll", "old gtk"), ("same.dll", "same"), ("my notes.txt", "mine"), ("share/icons/a.svg", "old icon")] {
            std::fs::write(app.join(n), c).unwrap();
        }
        let z = zip(&[
            (&format!("{top}/"), b"", false, 0o40755),
            (&format!("{top}/fasT.exe"), b"new gui", true, 0o100755),
            (&format!("{top}/fast-cli.exe"), b"new cli", true, 0o100755),
            (&format!("{top}/libgtk.dll"), b"new gtk", true, 0o100755),
            (&format!("{top}/same.dll"), b"same", true, 0o100755),
            (&format!("{top}/libnew.dll"), b"added", false, 0o100755),
            (&format!("{top}/share/icons/a.svg"), b"new icon", true, 0o100644),
            (&format!("{top}/share/new/b.svg"), b"new folder", true, 0o100644),
        ]);
        let digest = sha256_hex(&z);
        let server = serve(|base| release_routes(base, v, Platform::Windows, &z, &digest, &good_attestation(&digest, v)));
        let api = test_api(&server.base, Version(0, 1, 1));
        let t = target(&app.join("fasT.exe"), Platform::Windows, &dir);
        update(&api, &t).await.map_err(|e| format!("{e:#}")).unwrap();
        for (n, c) in [
            ("fasT.exe", "new gui"),
            ("fast-cli.exe", "new cli"),
            ("libgtk.dll", "new gtk"),
            ("same.dll", "same"),
            ("libnew.dll", "added"),
            ("my notes.txt", "mine"),
            ("share/icons/a.svg", "new icon"),
            ("share/new/b.svg", "new folder"),
        ] {
            assert_eq!(std::fs::read_to_string(app.join(n)).unwrap(), c, "{n}");
        }
        // Old copies not in use are deleted right away (here: all of them).
        let names = |d: &Path| {
            let mut n: Vec<_> = std::fs::read_dir(d).unwrap().flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect();
            n.sort();
            n
        };
        assert_eq!(names(&app), ["fasT.exe", "fast-cli.exe", "libgtk.dll", "libnew.dll", "my notes.txt", "same.dll", "share"]);

        // Leftovers that were in use go at the next start, and only those.
        std::fs::write(app.join("fasT.exe.old"), "x").unwrap();
        std::fs::write(app.join("libgtk.dll.old1"), "x").unwrap();
        std::fs::write(app.join("keep.txt"), "x").unwrap();
        std::fs::write(dir.join("outside.old"), "x").unwrap();
        std::fs::write(app.join(OLD_LIST), "fasT.exe.old\nlibgtk.dll.old1\nkeep.txt\n../outside.old\ngone.dll.old\n").unwrap();
        remove_leftovers(&app);
        assert!(!app.join("fasT.exe.old").exists() && !app.join("libgtk.dll.old1").exists());
        assert!(app.join("keep.txt").exists() && dir.join("outside.old").exists() && !app.join(OLD_LIST).exists());

        // A failure halfway puts everything back: here "share" is a file, so
        // share/icons/a.svg can't go in (after the DLLs already did).
        let v2 = Version(9, 9, 10);
        let top2 = Platform::Windows.folder(v2);
        std::fs::rename(app.join("share"), dir.join("share-moved")).unwrap();
        std::fs::write(app.join("share"), "a file").unwrap();
        let z2 = zip(&[
            (&format!("{top2}/fasT.exe"), b"newer gui", true, 0o100755),
            (&format!("{top2}/fast-cli.exe"), b"newer cli", true, 0o100755),
            (&format!("{top2}/libgtk.dll"), b"newer gtk", true, 0o100755),
            (&format!("{top2}/libnewer.dll"), b"added", true, 0o100755),
            (&format!("{top2}/zfolder/x.dll"), b"in a new folder", true, 0o100755),
            (&format!("{top2}/share/icons/a.svg"), b"newer icon", true, 0o100644),
        ]);
        let d2 = sha256_hex(&z2);
        let server = serve(|base| release_routes(base, v2, Platform::Windows, &z2, &d2, &good_attestation(&d2, v2)));
        let e = format!("{:#}", update(&test_api(&server.base, Version(0, 1, 1)), &t).await.unwrap_err());
        assert!(e.contains("nothing was changed"), "{e}");
        assert_eq!(names(&app), ["fasT.exe", "fast-cli.exe", "keep.txt", "libgtk.dll", "libnew.dll", "my notes.txt", "same.dll", "share"]);
        for (n, c) in [("fasT.exe", "new gui"), ("fast-cli.exe", "new cli"), ("libgtk.dll", "new gtk"), ("share", "a file")] {
            assert_eq!(std::fs::read_to_string(app.join(n)).unwrap(), c, "{n}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What the app does with each setting.
    #[tokio::test]
    async fn app_follows_the_setting() {
        let v = Version(9, 9, 9);
        let dir = temp("modes");
        let exe = dir.join("fast");
        std::fs::write(&exe, b"old").unwrap();
        let tgz = linux_tarball(v, &fake_elf("new"));
        let digest = sha256_hex(&tgz);
        let server = serve(|base| release_routes(base, v, Platform::Linux, &tgz, &digest, &good_attestation(&digest, v)));
        let api = test_api(&server.base, Version(0, 1, 1));
        let u = Updater::with(Mode::Off, api.clone(), target(&exe, Platform::Linux, &dir));
        let mut last = None;
        assert!(u.check_once(&mut last).await);
        assert_eq!(u.status(), Status::Idle);
        assert!(server.asked.lock().unwrap().is_empty(), "off asks nothing");
        u.set_mode(Mode::Notify);
        assert!(u.check_once(&mut last).await);
        assert_eq!(u.status(), Status::Available { version: v, why: None });
        assert_eq!(std::fs::read(&exe).unwrap(), b"old");
        u.set_mode(Mode::Auto);
        assert!(u.check_once(&mut last).await);
        assert_eq!(u.status(), Status::Installed(v));
        assert_eq!(std::fs::read(&exe).unwrap(), fake_elf("new"));
        // The answer from the last hour was used again.
        assert_eq!(server.asked.lock().unwrap().iter().filter(|p| p.ends_with("/releases/latest")).count(), 1);
        // Installed stays, and the same version isn't installed twice.
        std::fs::write(&exe, b"marker").unwrap();
        assert!(u.check_once(&mut None).await);
        assert_eq!(u.status(), Status::Installed(v));
        assert_eq!(std::fs::read(&exe).unwrap(), b"marker");
        // Restart: once.
        assert!(u.take_restart().is_none());
        u.request_restart(false);
        let r = u.take_restart().unwrap();
        assert!(r.exe == exe && !r.hidden);
        assert!(u.take_restart().is_none());

        // A copy that can't replace itself only tells.
        let dev = Updater::with(Mode::Auto, api.clone(), Target { exe: dir.join("target/release/fast"), ..target(&exe, Platform::Linux, &dir) });
        assert!(dev.check_once(&mut None).await);
        assert!(matches!(dev.status(), Status::Available { why: Some(w), .. } if w.contains("development build")), "{:?}", dev.status());

        // Up to date; and offline is a failure to retry.
        let current = Updater::with(Mode::Auto, test_api(&server.base, v), target(&exe, Platform::Linux, &dir));
        assert!(current.check_once(&mut None).await);
        assert_eq!(current.status(), Status::UpToDate);
        let offline = Updater::with(Mode::Auto, test_api("http://127.0.0.1:9", Version(0, 1, 1)), target(&exe, Platform::Linux, &dir));
        assert!(!offline.check_once(&mut None).await);
        assert!(matches!(offline.status(), Status::Failed(_)));

        // Two failed installs of one version: then it is left to the user.
        let bad = serve(|base| release_routes(base, v, Platform::Linux, &tgz, &"00".repeat(32), &good_attestation(&digest, v)));
        let u = Updater::with(Mode::Auto, test_api(&bad.base, Version(0, 1, 1)), target(&exe, Platform::Linux, &dir));
        assert!(!u.check_once(&mut None).await);
        assert!(!u.check_once(&mut None).await);
        assert!(u.check_once(&mut None).await);
        assert!(matches!(u.status(), Status::Available { why: Some(w), .. } if w.contains("installing it failed")), "{:?}", u.status());
        assert_eq!(bad.asked.lock().unwrap().iter().filter(|p| p.starts_with("/storage/")).count(), 2);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The real v0.1.1 downloads and GitHub's real provenance for them, served
    /// from here, installed into a temporary folder as if this were 0.1.0:
    ///   FAST_UPDATE_REAL=<folder with the 0.1.1 files> cargo test real_release -- --nocapture
    #[tokio::test]
    async fn real_release() {
        let Some(src) = std::env::var_os("FAST_UPDATE_REAL").map(PathBuf::from) else { return };
        let v = Version(0, 1, 1);
        let dir = temp("real");
        for platform in [Platform::Linux, Platform::Windows] {
            let asset = std::fs::read(src.join(platform.asset(v))).unwrap();
            let sums = String::from_utf8(std::fs::read(src.join("SHA256SUMS.txt")).unwrap()).unwrap();
            let digest = sums_digest(&sums, &platform.asset(v)).unwrap();
            let server = serve(|base| release_routes(base, v, platform, &asset, &digest, ATTESTATION_011));
            let exe = match platform {
                Platform::Linux => dir.join("fast"),
                Platform::Windows => dir.join("win/fasT.exe"),
            };
            std::fs::create_dir_all(exe.parent().unwrap()).unwrap();
            std::fs::write(&exe, b"old").unwrap();
            let mut t = target(&exe, platform, &dir);
            // The Linux program really runs (--version) before it goes in.
            t.run_check = platform == Platform::Linux;
            update(&test_api(&server.base, Version(0, 1, 0)), &t).await.map_err(|e| format!("{e:#}")).unwrap();
            match platform {
                Platform::Linux => {
                    let out = std::process::Command::new(&exe).arg("--version").output().unwrap();
                    assert!(String::from_utf8_lossy(&out.stdout).starts_with("fasT 0.1.1 "));
                }
                Platform::Windows => {
                    let n = std::fs::read_dir(exe.parent().unwrap()).unwrap().count();
                    println!("{n} entries in the Windows folder");
                    assert!(std::fs::read(&exe).unwrap().starts_with(b"MZ"));
                    assert!(exe.with_file_name("libgtk-4-1.dll").is_file());
                    assert!(exe.with_file_name("share/glib-2.0/schemas/gschemas.compiled").is_file());
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
