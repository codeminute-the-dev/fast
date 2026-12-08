//! Measure the internet connection, so the speed presets know what "the
//! whole connection" is. Uses Cloudflare's public speed test endpoints, and
//! only when asked.

use anyhow::{Result, bail};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const DOWN_URL: &str = "https://speed.cloudflare.com/__down?bytes=";
const UP_URL: &str = "https://speed.cloudflare.com/__up";
/// Bytes per download request; the server refuses much larger ones.
const DOWN_CHUNK: u64 = 25_000_000;
/// Parallel connections, like a browser speed test.
const STREAMS: usize = 6;
/// The first moments are TCP warming up; they are not counted.
const WARMUP: Duration = Duration::from_millis(1500);

/// Live progress for a UI.
#[derive(Default)]
pub struct Progress {
    pub uploading: AtomicBool,
    /// Current estimate, bytes/s.
    pub rate: AtomicU64,
    pub down: AtomicU64,
}

fn client() -> Result<reqwest::Client> {
    // One TCP connection per request, so parallel streams really are parallel.
    Ok(reqwest::Client::builder()
        .user_agent(concat!("fasT/", env!("CARGO_PKG_VERSION")))
        .redirect(crate::tracker::redirect_policy())
        .http1_only()
        .connect_timeout(Duration::from_secs(10))
        .build()?)
}

/// Count bytes from `bytes` once warm-up is over, and report the rate.
async fn measure(bytes: Arc<AtomicU64>, seconds: f64, progress: &Progress, start: Instant) -> u64 {
    tokio::time::sleep(WARMUP).await;
    let base = bytes.load(Ordering::Relaxed);
    let t0 = Instant::now();
    let end = start + Duration::from_secs_f64(seconds);
    while Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let secs = t0.elapsed().as_secs_f64().max(0.001);
        progress.rate.store(((bytes.load(Ordering::Relaxed) - base) as f64 / secs) as u64, Ordering::Relaxed);
    }
    let secs = t0.elapsed().as_secs_f64().max(0.001);
    ((bytes.load(Ordering::Relaxed) - base) as f64 / secs) as u64
}

/// Download, then upload, for `seconds` each. Returns (down, up) in bytes/s.
pub async fn run(seconds: f64, progress: Arc<Progress>) -> Result<(u64, u64)> {
    let http = client()?;
    // A quick request first, so being offline fails fast and clearly.
    http.get(format!("{DOWN_URL}0")).send().await?.error_for_status()?;

    let start = Instant::now();
    let deadline = start + Duration::from_secs_f64(seconds);
    let got = Arc::new(AtomicU64::new(0));
    let mut tasks = vec![];
    for _ in 0..STREAMS {
        let (http, got) = (http.clone(), got.clone());
        tasks.push(tokio::spawn(async move {
            while Instant::now() < deadline {
                let Ok(mut r) = http.get(format!("{DOWN_URL}{DOWN_CHUNK}")).send().await else { return };
                if !r.status().is_success() {
                    return;
                }
                loop {
                    match tokio::time::timeout_at(deadline.into(), r.chunk()).await {
                        Ok(Ok(Some(c))) => {
                            got.fetch_add(c.len() as u64, Ordering::Relaxed);
                        }
                        Ok(Ok(None)) => break,
                        _ => return,
                    }
                }
            }
        }));
    }
    let down = measure(got, seconds, &progress, start).await;
    for t in tasks {
        t.abort();
    }
    progress.down.store(down, Ordering::Relaxed);
    progress.uploading.store(true, Ordering::Relaxed);
    progress.rate.store(0, Ordering::Relaxed);

    let start = Instant::now();
    let deadline = start + Duration::from_secs_f64(seconds);
    let sent = Arc::new(AtomicU64::new(0));
    let mut tasks = vec![];
    let data: Arc<Vec<u8>> = Arc::new((0..32 << 20).map(|_| rand::random::<u8>()).collect());
    for _ in 0..STREAMS {
        let (http, sent, data) = (http.clone(), sent.clone(), data.clone());
        tasks.push(tokio::spawn(async move {
            // Bodies grow until each takes about a quarter second, so little is
            // left uncounted in flight at the end.
            let mut size = 256usize << 10;
            while Instant::now() < deadline {
                let t = Instant::now();
                let body = data[..size].to_vec();
                match tokio::time::timeout_at(deadline.into(), http.post(UP_URL).body(body).send()).await {
                    Ok(Ok(r)) if r.status().is_success() => {
                        sent.fetch_add(size as u64, Ordering::Relaxed);
                    }
                    _ => return,
                }
                if t.elapsed() < Duration::from_millis(250) && size < data.len() {
                    size *= 2;
                }
            }
        }));
    }
    let up = measure(sent, seconds, &progress, start).await;
    for t in tasks {
        t.abort();
    }
    if down == 0 {
        bail!("the speed test server sent nothing");
    }
    Ok((down, up))
}
