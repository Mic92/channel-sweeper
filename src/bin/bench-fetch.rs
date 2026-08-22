//! Bounded live benchmark: fetch N narinfos via cache.nixos.org (Fastly,
//! free egress) and report throughput. Never recurses, hard-capped.

use anyhow::{bail, Context, Result};
use std::io::Read;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Semaphore;

const STORE_PATHS_URL: &str = "https://channels.nixos.org/nixos-unstable/store-paths.xz";
const HARD_CAP: usize = 50_000;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let count: usize = args.next().map(|s| s.parse()).transpose()?.unwrap_or(2_000);
    let concurrency: usize = args.next().map(|s| s.parse()).transpose()?.unwrap_or(256);
    if count > HARD_CAP {
        bail!("count {count} exceeds hard cap {HARD_CAP}");
    }

    let client = reqwest::Client::builder()
        .user_agent("channel-sweeper-bench")
        .build()?;

    eprintln!("fetching {STORE_PATHS_URL}");
    let compressed = client
        .get(STORE_PATHS_URL)
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;
    let mut text = String::new();
    xz2::read::XzDecoder::new(&compressed[..]).read_to_string(&mut text)?;
    let hashes: Vec<String> = text
        .lines()
        .filter_map(|l| l.strip_prefix("/nix/store/")?.get(..32).map(str::to_owned))
        .take(count)
        .collect();
    eprintln!(
        "benchmarking {} narinfo fetches, concurrency {concurrency}",
        hashes.len()
    );

    let sem = Arc::new(Semaphore::new(concurrency));
    let bytes = Arc::new(AtomicU64::new(0));
    let missing = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let mut tasks = Vec::with_capacity(hashes.len());
    for hash in &hashes {
        let url = format!("https://cache.nixos.org/{hash}.narinfo");
        let client = client.clone();
        let sem = sem.clone();
        let bytes = bytes.clone();
        let missing = missing.clone();
        tasks.push(tokio::spawn(async move {
            let _permit = sem.acquire().await.unwrap();
            let resp = client.get(&url).send().await?;
            if resp.status() == reqwest::StatusCode::NOT_FOUND {
                missing.fetch_add(1, Ordering::Relaxed);
                return Ok::<_, anyhow::Error>(());
            }
            let body = resp.error_for_status()?.text().await?;
            channel_sweeper::narinfo::parse(&body).context("parse failed")?;
            bytes.fetch_add(body.len() as u64, Ordering::Relaxed);
            Ok(())
        }));
    }
    let mut errors = 0u64;
    for t in tasks {
        if t.await?.is_err() {
            errors += 1;
        }
    }
    let elapsed = start.elapsed();
    let n = hashes.len() as f64;
    println!(
        "{} narinfos in {:.1}s = {:.0} req/s, {:.1} MB, {} missing, {} errors",
        hashes.len(),
        elapsed.as_secs_f64(),
        n / elapsed.as_secs_f64(),
        bytes.load(Ordering::Relaxed) as f64 / 1e6,
        missing.load(Ordering::Relaxed),
        errors,
    );
    println!(
        "extrapolated: 1B narinfos ~ {:.1} days at this rate",
        1e9 / (n / elapsed.as_secs_f64()) / 86_400.0
    );
    Ok(())
}
