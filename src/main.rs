use anyhow::{bail, Context, Result};
use channel_sweeper::db::{Db, RootRec};
use channel_sweeper::fetch::HttpFetch;
use channel_sweeper::nixbase32::{decode_hash, HASH_CHARS};
use channel_sweeper::walk::Walk;
use channel_sweeper::{channels, retention};
use chrono::Utc;
use clap::{Parser, Subcommand};
use reqwest::Client;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(version, about = "GC for the cache.nixos.org S3 bucket")]
struct Cli {
    /// RocksDB state directory
    #[arg(long, default_value = "sweeper-db", global = true)]
    db: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Phase 1: enumerate channel bumps, apply retention, ingest store-paths
    FetchChannels {
        #[arg(long, default_value = "https://releases.nixos.org")]
        releases_url: String,
        /// rolling retention window in days
        #[arg(long, default_value_t = 730)]
        window_days: i64,
    },
    /// Phase 2: import jobset eval outpaths (one /nix/store path per line)
    EvalJobsets {
        /// outpath list produced by nix-eval-jobs on another machine
        #[arg(long)]
        import: PathBuf,
        /// root name, e.g. the branch
        #[arg(long)]
        name: String,
    },
    /// Phase 3: narinfo BFS -> live set
    WalkClosure {
        #[arg(long, default_value = "https://cache.nixos.org")]
        cache_url: String,
        #[arg(long, default_value_t = 256)]
        concurrency: usize,
        /// stop after N narinfo fetches (dev; resumable)
        #[arg(long)]
        limit: Option<u64>,
    },
    /// Show progress counters
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let cli = Cli::parse();
    let db = Arc::new(Db::open(&cli.db)?);

    match cli.cmd {
        Cmd::FetchChannels {
            releases_url,
            window_days,
        } => {
            let client = Client::new();
            let bumps = channels::list_bumps(&client, &releases_url).await?;
            let now = Utc::now().timestamp();
            let kept = retention::kept(&bumps, now, window_days * 24 * 3600);
            info!(
                "{} bumps listed, {} kept by retention",
                bumps.len(),
                kept.len()
            );
            let mut walk = Walk::load(&db)?;
            for bump in bumps.iter().filter(|b| kept.contains(&b.key)) {
                let n = channels::ingest_bump(&db, &client, &releases_url, bump)
                    .await
                    .with_context(|| format!("ingesting {}", bump.key))?;
                let root = db
                    .root(&format!("channel/{}/{}", bump.channel, bump.release))?
                    .unwrap();
                walk.seed(root.ids.iter().copied());
                info!("{}/{}: {} outpaths", bump.channel, bump.release, n);
            }
            walk.checkpoint(&db)?;
        }
        Cmd::EvalJobsets { import, name } => {
            let text = fs::read_to_string(&import)
                .with_context(|| format!("reading {}", import.display()))?;
            let mut ids = Vec::new();
            for line in text.lines().filter(|l| !l.is_empty()) {
                let hash = line
                    .strip_prefix("/nix/store/")
                    .and_then(|p| p.as_bytes().get(..HASH_CHARS))
                    .and_then(decode_hash);
                match hash {
                    Some(h) => ids.push(db.intern(&h)?),
                    None => bail!("bad store path {line:?}"),
                }
            }
            ids.sort_unstable();
            ids.dedup();
            let mut walk = Walk::load(&db)?;
            walk.seed(ids.iter().copied());
            walk.checkpoint(&db)?;
            let rec = RootRec {
                done: true,
                mtime: Utc::now().timestamp(),
                ids,
            };
            db.put_root(&format!("jobset/{name}"), &rec)?;
            info!("jobset/{name}: {} outpaths", rec.ids.len());
        }
        Cmd::WalkClosure {
            cache_url,
            concurrency,
            limit,
        } => {
            let fetcher = Arc::new(HttpFetch::new(&cache_url)?);
            let mut walk = Walk::load(&db)?;
            let stats = walk.run(&db, fetcher, concurrency, limit).await?;
            info!(
                "walk done: {} fetched, {} cached, {} missing; {} live, {} frontier left",
                stats.fetched,
                stats.cached,
                stats.missing,
                walk.live.len(),
                walk.frontier.len()
            );
        }
        Cmd::Status => {
            let walk = Walk::load(&db)?;
            let mut roots = 0usize;
            let mut outpaths = 0usize;
            for r in db.roots() {
                let (_, rec) = r?;
                roots += 1;
                outpaths += rec.ids.len();
            }
            println!("roots:      {roots} ({outpaths} outpaths)");
            println!("interned:   {}", db.next_id());
            println!("visited:    {}", walk.visited.len());
            println!("live:       {}", walk.live.len());
            println!("frontier:   {}", walk.frontier.len());
        }
    }
    Ok(())
}
