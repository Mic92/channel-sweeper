use anyhow::{bail, Context, Result};
use channel_sweeper::db::{Db, RootRec};
use channel_sweeper::fetch::HttpFetch;
use channel_sweeper::narinfo::{path_hash, Compression};
use channel_sweeper::nixbase32::encode_hash;
use channel_sweeper::plan::{Filters, Row};
use channel_sweeper::walk::Walk;
use channel_sweeper::{audit, channels, execute, inventory, pack, plan, retention};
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
        /// must be an S3 list endpoint, releases.nixos.org serves HTML
        #[arg(long, default_value = "https://nix-releases.s3.amazonaws.com")]
        releases_url: String,
        /// rolling retention window in days
        #[arg(long, default_value_t = 730)]
        window_days: i64,
        /// ingest at most N bumps for testing, resumable
        #[arg(long)]
        max_bumps: Option<usize>,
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
        /// stop after N narinfo fetches, resumable
        #[arg(long)]
        limit: Option<u64>,
        /// reset live sets and bitmaps, keep the narinfo cache
        #[arg(long)]
        new_generation: bool,
    },
    /// Phase 5: diff inventory against the live set into a partitioned plan
    Plan {
        /// inventory parquet file(s) or a directory of them
        #[arg(long, conflicts_with = "inventory_csv")]
        inventory_parquet: Option<PathBuf>,
        /// inventory rows as `key,size,mtime-epoch` lines (dev)
        #[arg(long)]
        inventory_csv: Option<PathBuf>,
        /// only plan objects last modified more than this many days ago
        #[arg(long, default_value_t = 7)]
        older_than_days: i64,
        /// only plan keys with this prefix, e.g. nar/
        #[arg(long)]
        prefix: Option<String>,
        /// stop after planning this many objects (smoke tests)
        #[arg(long)]
        max_objects: Option<u64>,
        /// nars >= this many bytes are archived instead of deleted
        #[arg(long, default_value_t = 1 << 20)]
        archive_threshold: u64,
        /// plan every dead object for deletion, archive nothing
        #[arg(long, conflicts_with = "archive_threshold")]
        no_archive: bool,
        /// age-out window for log/ and debuginfo/ in days
        #[arg(long, default_value_t = 730)]
        window_days: i64,
        /// plan even though the live set is empty (whole inventory is dead)
        #[arg(long)]
        allow_empty_live: bool,
    },
    /// Phase 6: archive manifests + direct deletes from the plan
    Execute {
        #[arg(long, default_value = "nix-cache")]
        bucket: String,
        #[arg(long)]
        account: String,
        #[arg(long, default_value = "manifests")]
        out_dir: PathBuf,
        /// actually delete the delete set (DeleteObjects, delete markers)
        #[arg(long)]
        approve_deletes: bool,
        /// allow deleting keys that were not packed to Deep Archive
        #[arg(long)]
        allow_unpacked: bool,
    },
    /// Pack the delete set into tar shards for Deep Archive
    Pack {
        #[arg(long, default_value = "https://cache.nixos.org")]
        cache_url: String,
        #[arg(long, default_value = "shards")]
        out_dir: PathBuf,
        /// target shard size in MB
        #[arg(long, default_value_t = 4096)]
        shard_size_mb: u64,
        #[arg(long, default_value_t = 64)]
        concurrency: usize,
        /// stop after N objects, resumable
        #[arg(long)]
        limit: Option<u64>,
        /// upload each shard to this bucket and delete it locally
        #[arg(long)]
        upload_bucket: Option<String>,
        #[arg(long, default_value = "pack")]
        upload_prefix: String,
    },
    /// Explain why a store hash is live or dead
    Audit { hash: String },
    /// Print the undo commands for an archived/deleted store path
    Restore { hash: String },
    /// Show progress counters
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let cli = Cli::parse();
    let mut db = Db::open(&cli.db)?;
    match &cli.cmd {
        Cmd::WalkClosure {
            new_generation: true,
            ..
        } => {
            db.clear_live_sets()?;
            for key in ["walk:visited", "walk:live", "walk:frontier"] {
                db.put_meta(key, &[])?;
            }
            info!("new generation: cleared live sets and bitmaps");
        }
        Cmd::Plan { .. } => {
            db.clear_plan()?;
            db.delete_meta("plan:fingerprint")?;
        }
        _ => {}
    }
    let db = Arc::new(db);

    match cli.cmd {
        Cmd::FetchChannels {
            releases_url,
            window_days,
            max_bumps,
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
            let kept_bumps = bumps.iter().filter(|b| kept.contains(&b.key));
            for (ingested, bump) in kept_bumps.enumerate() {
                if max_bumps.is_some_and(|m| ingested >= m) {
                    info!("stopping after {ingested} bumps (--max-bumps)");
                    break;
                }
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
            let text = channel_sweeper::util::read_text(&import)?;
            let mut ids = Vec::new();
            for line in text.lines().filter(|l| !l.is_empty()) {
                match path_hash(line) {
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
            ..
        } => {
            let fetcher = Arc::new(HttpFetch::new(&cache_url)?);
            let mut walk = Walk::load(&db)?;
            if walk.frontier.is_empty() && walk.visited.is_empty() {
                bail!("nothing to walk: seed roots with fetch-channels or eval-jobsets first");
            }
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
        Cmd::Plan {
            inventory_parquet,
            inventory_csv,
            older_than_days,
            prefix,
            max_objects,
            archive_threshold,
            no_archive,
            window_days,
            allow_empty_live,
        } => {
            let walk = Walk::load(&db)?;
            if !walk.frontier.is_empty() {
                bail!(
                    "walk not finished: {} frontier entries left",
                    walk.frontier.len()
                );
            }
            if walk.live.is_empty() && !allow_empty_live {
                bail!(
                    "live set is empty: everything in the inventory would be planned dead.\n\
                     Run fetch-channels/eval-jobsets and walk-closure first,\n\
                     or pass --allow-empty-live if this is intentional."
                );
            }
            let now = Utc::now().timestamp();
            let f = Filters {
                older_than: now - older_than_days * 24 * 3600,
                prefix,
                max_objects,
                archive_threshold: if no_archive {
                    u64::MAX
                } else {
                    archive_threshold
                },
                aged_cutoff: now - window_days * 24 * 3600,
            };
            let s = match (&inventory_parquet, &inventory_csv) {
                (Some(path), _) => {
                    let files = if path.is_dir() {
                        let mut v: Vec<_> = fs::read_dir(path)?
                            .filter_map(|e| e.ok().map(|e| e.path()))
                            .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
                            .collect();
                        v.sort();
                        v
                    } else {
                        vec![path.clone()]
                    };
                    let mut rows: Box<dyn Iterator<Item = Result<Row>>> =
                        Box::new(std::iter::empty());
                    for file in &files {
                        rows = Box::new(rows.chain(inventory::read_parquet(file)?));
                    }
                    plan::run(&db, &walk, rows, &f)?
                }
                (None, Some(csv)) => plan::run(&db, &walk, inventory::read_csv(csv)?, &f)?,
                (None, None) => bail!("need --inventory-parquet or --inventory-csv"),
            };
            db.put_meta("plan:fingerprint", execute::fingerprint(&db)?.as_bytes())?;
            println!(
                "planned {} objects / {} bytes ({} archived / {} bytes)",
                s.planned, s.planned_bytes, s.archive, s.archive_bytes
            );
            for (class, (n, bytes)) in &s.by_class {
                println!("  {class}: {n} objects, {bytes} bytes");
            }
            println!(
                "live: {}, filtered: {}, unclassified: {}",
                s.live, s.filtered, s.unknown_keys
            );
        }
        Cmd::Execute {
            bucket,
            account,
            out_dir,
            approve_deletes,
            allow_unpacked,
        } => {
            let m = execute::emit_manifests(&db, &bucket, &out_dir)?;
            println!(
                "archive: {} objects / {} bytes\ndelete:  {} objects / {} bytes",
                m.archive, m.archive_bytes, m.delete, m.delete_bytes
            );
            println!("{}", execute::job_instructions(&bucket, &account, &out_dir));
            if approve_deletes {
                let backend = execute::S3Delete::new(&bucket).await;
                let s = execute::run_deletes(&db, &backend, allow_unpacked).await?;
                println!(
                    "deleted {} objects ({} already done)",
                    s.deleted, s.skipped_done
                );
            } else {
                println!("# deletes not run, pass --approve-deletes to create delete markers");
            }
        }
        Cmd::Pack {
            cache_url,
            out_dir,
            shard_size_mb,
            concurrency,
            limit,
            upload_bucket,
            upload_prefix,
        } => {
            let fetcher = Arc::new(pack::HttpObjects::new(&cache_url)?);
            let sink: Option<Arc<dyn pack::ShardSink>> = match &upload_bucket {
                Some(b) => Some(Arc::new(pack::S3Sink::new(b, &upload_prefix).await)),
                None => None,
            };
            let stats = pack::pack(
                &db,
                fetcher,
                sink,
                &out_dir,
                shard_size_mb << 20,
                limit,
                concurrency,
            )
            .await?;
            println!(
                "packed {} objects / {} bytes into {} shards ({} missing)",
                stats.objects, stats.bytes, stats.shards, stats.missing
            );
            println!("{}", pack::upload_instructions(&out_dir, stats.shards));
        }
        Cmd::Audit { hash } => {
            let h = path_hash(&hash)
                .context("invalid store hash (expected <32-char-hash>[-name] or /nix/store/...)")?;
            let hash = encode_hash(&h);
            let walk = Walk::load(&db)?;
            match audit::why(&db, &walk, &h)? {
                audit::Status::Live { root, chain } => {
                    println!("live via {root}");
                    for c in chain {
                        println!("  {c}");
                    }
                }
                audit::Status::Missing404 => println!("missing: narinfo 404, negative-cached"),
                audit::Status::Dead => println!("dead: not reachable from any root"),
                audit::Status::Unknown => println!("unknown: hash never seen"),
            }
            if let Some((action, reason, size, mtime)) =
                db.plan_entry(&format!("{hash}.narinfo"))?
            {
                println!("planned: {action:?} ({reason:?}), {size} bytes, mtime {mtime}");
            }
        }
        Cmd::Restore { hash } => {
            let h = path_hash(&hash)
                .context("invalid store hash (expected <32-char-hash>[-name] or /nix/store/...)")?;
            let hash = encode_hash(&h);
            let id = db.id_of(&h)?.context("hash never seen")?;
            let rec = db
                .narinfo(id)?
                .flatten()
                .context("no cached narinfo for hash")?;
            let nar = format!(
                "nar/{}{}",
                channel_sweeper::nixbase32::encode(&rec.file_hash),
                Compression::from_u8(rec.compression).nar_suffix()
            );
            println!("# restore nar from Deep Archive (bulk, <=48h), then:");
            println!("aws s3api restore-object --bucket nix-cache --key {nar} --restore-request 'Days=7,GlacierJobParameters={{Tier=Bulk}}'");
            println!("aws s3 cp s3://nix-cache/{nar} s3://nix-cache/{nar} --storage-class STANDARD --force-glacier-transfer");
            println!("aws s3api delete-object-tagging --bucket nix-cache --key {nar}");
            println!("# drop delete markers of the metadata (within 30d):");
            for key in [format!("{hash}.narinfo"), format!("{hash}.ls")] {
                println!("aws s3api list-object-versions --bucket nix-cache --prefix {key} # then delete-object --version-id <marker>");
                if let Some((shard, offset, size)) = db.pack_entry(&key)? {
                    println!(
                        "# or extract from pack shard {shard:05} at offset {offset} ({size} bytes)"
                    );
                }
            }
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
            println!("planned:    {}", db.plan_len());
        }
    }
    Ok(())
}
