//! Scenario E: pack the delete set into tar shards for Deep Archive.
//! Shards follow plan key order and are cut at a target size. The pack
//! CF records key -> (shard, header offset, size) for ranged restores.

use crate::db::{Action, Db};
use anyhow::{bail, Context, Result};
use bytes::Bytes;
use futures::stream::{FuturesOrdered, StreamExt};
use std::fs::File;
use std::io::{BufWriter, Seek};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tracing::{info, warn};

#[async_trait::async_trait]
pub trait ObjectFetch: Send + Sync {
    /// Ok(None) = object vanished since the inventory snapshot.
    async fn get(&self, key: &str) -> Result<Option<Bytes>>;
}

pub struct HttpObjects {
    client: reqwest::Client,
    base: String,
}

impl HttpObjects {
    pub fn new(base: &str) -> Result<Self> {
        Ok(HttpObjects {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(60))
                .build()?,
            base: base.trim_end_matches('/').to_string(),
        })
    }
}

#[async_trait::async_trait]
impl ObjectFetch for HttpObjects {
    async fn get(&self, key: &str) -> Result<Option<Bytes>> {
        let url = format!("{}/{key}", self.base);
        for attempt in 0.. {
            match self.client.get(&url).send().await {
                Ok(r) if r.status() == reqwest::StatusCode::NOT_FOUND => return Ok(None),
                Ok(r) if r.status().is_success() => return Ok(Some(r.bytes().await?)),
                Ok(r) if attempt < 5 => warn!("{url}: {}", r.status()),
                Ok(r) => bail!("{url}: {}", r.status()),
                Err(e) if attempt < 5 => warn!("{url}: {e}"),
                Err(e) => return Err(e.into()),
            }
            tokio::time::sleep(std::time::Duration::from_millis(250 << attempt)).await;
        }
        unreachable!()
    }
}

#[async_trait::async_trait]
pub trait ShardSink: Send + Sync {
    /// Durably stores a finalized shard. Must verify before returning.
    async fn store(&self, path: &Path, name: &str) -> Result<()>;
}

pub struct S3Sink {
    client: aws_sdk_s3::Client,
    bucket: String,
    prefix: String,
}

impl S3Sink {
    pub async fn new(bucket: &str, prefix: &str) -> Self {
        let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        S3Sink {
            client: aws_sdk_s3::Client::new(&config),
            bucket: bucket.to_string(),
            prefix: prefix.trim_matches('/').to_string(),
        }
    }
}

#[async_trait::async_trait]
impl ShardSink for S3Sink {
    async fn store(&self, path: &Path, name: &str) -> Result<()> {
        let key = format!("{}/{name}", self.prefix);
        let size = std::fs::metadata(path)?.len();
        let body = aws_sdk_s3::primitives::ByteStream::from_path(path).await?;
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(&key)
            .storage_class(aws_sdk_s3::types::StorageClass::DeepArchive)
            .body(body)
            .send()
            .await
            .with_context(|| format!("uploading {key}"))?;
        let head = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(&key)
            .send()
            .await
            .with_context(|| format!("verifying {key}"))?;
        let remote = head.content_length().unwrap_or(-1);
        if remote != size as i64 {
            bail!("{key}: uploaded size {remote} != local {size}");
        }
        Ok(())
    }
}

#[derive(Debug, Default, PartialEq)]
pub struct PackStats {
    pub objects: u64,
    pub bytes: u64,
    pub shards: u32,
    pub missing: u64,
}

fn shard_path(dir: &Path, seq: u32) -> PathBuf {
    dir.join(format!("pack-{seq:05}.tar"))
}

struct Shard {
    seq: u32,
    tar: tar::Builder<BufWriter<File>>,
    written: u64,
}

impl Shard {
    fn create(dir: &Path, seq: u32) -> Result<Self> {
        let file = File::create(shard_path(dir, seq))?;
        Ok(Shard {
            seq,
            tar: tar::Builder::new(BufWriter::new(file)),
            written: 0,
        })
    }

    fn append(&mut self, key: &str, data: &[u8]) -> Result<u64> {
        // BufWriter flushes on seek, so this is the true file offset
        let offset = self.tar.get_mut().stream_position()?;
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o444);
        header.set_cksum();
        self.tar.append_data(&mut header, key, data)?;
        self.written = offset + data.len() as u64;
        Ok(offset)
    }

    fn finish(mut self) -> Result<()> {
        self.tar.finish()?;
        self.tar.into_inner()?.into_inner()?.sync_all()?;
        Ok(())
    }
}

/// Resumable: completed shards are recorded in meta, an interrupted
/// shard is rebuilt from its first key.
pub fn shard_uploaded(db: &Db, shard: u32) -> Result<bool> {
    Ok(db.meta(&format!("pack:uploaded:{shard}"))?.is_some())
}

pub async fn pack(
    db: &Arc<Db>,
    fetcher: Arc<dyn ObjectFetch>,
    sink: Option<Arc<dyn ShardSink>>,
    out_dir: &Path,
    shard_size: u64,
    limit: Option<u64>,
    concurrency: usize,
) -> Result<PackStats> {
    std::fs::create_dir_all(out_dir)?;
    let resume_after = db
        .meta("pack:after")?
        .map(String::from_utf8)
        .transpose()?
        .unwrap_or_default();
    let next_seq = match db.meta("pack:next_seq")? {
        Some(v) => u32::from_le_bytes(v.as_slice().try_into()?),
        None => 0,
    };

    let keys = db
        .plan_iter_from(&resume_after)
        .filter(|e| !matches!(e, Ok((_, Action::Archive, ..))));

    let mut stats = PackStats::default();
    let mut shard: Option<Shard> = None;
    let mut seq = next_seq;
    let mut fetches = FuturesOrdered::new();
    let mut keys = keys;
    let mut done = false;
    let mut last_key = String::new();

    loop {
        while fetches.len() < concurrency && !done {
            if limit.is_some_and(|l| stats.objects + fetches.len() as u64 >= l) {
                break;
            }
            match keys.next() {
                Some(entry) => {
                    let (key, ..) = entry?;
                    let f = fetcher.clone();
                    fetches.push_back(async move { (key.clone(), f.get(&key).await) });
                }
                None => done = true,
            }
        }
        let Some((key, res)) = fetches.next().await else {
            break;
        };
        last_key = key.clone();
        let Some(data) = res? else {
            warn!("missing while packing: {key}");
            stats.missing += 1;
            continue;
        };
        let s = match &mut shard {
            Some(s) => s,
            None => {
                shard = Some(Shard::create(out_dir, seq)?);
                seq += 1;
                shard.as_mut().unwrap()
            }
        };
        let offset = s.append(&key, &data)?;
        db.put_pack(&key, s.seq, offset, data.len() as u64)?;
        stats.objects += 1;
        stats.bytes += data.len() as u64;
        if s.written >= shard_size {
            finish_shard(db, shard.take().unwrap(), out_dir, &sink).await?;
            stats.shards += 1;
            db.put_meta("pack:after", key.as_bytes())?;
        }
    }
    if let Some(s) = shard.take() {
        finish_shard(db, s, out_dir, &sink).await?;
        stats.shards += 1;
    }
    if !last_key.is_empty() {
        db.put_meta("pack:after", last_key.as_bytes())?;
    }
    info!(
        "packed {} objects / {} bytes into {} shards, {} missing",
        stats.objects, stats.bytes, stats.shards, stats.missing
    );
    Ok(stats)
}

async fn finish_shard(
    db: &Db,
    s: Shard,
    out_dir: &Path,
    sink: &Option<Arc<dyn ShardSink>>,
) -> Result<()> {
    let seq = s.seq;
    let path = shard_path(out_dir, seq);
    s.finish()
        .with_context(|| format!("finishing {}", path.display()))?;
    if let Some(sink) = sink {
        let name = path.file_name().unwrap().to_str().unwrap().to_string();
        sink.store(&path, &name).await?;
        db.put_meta(&format!("pack:uploaded:{seq}"), b"1")?;
        std::fs::remove_file(&path)?;
        info!("shard {seq:05} uploaded and removed locally");
    }
    db.put_meta("pack:next_seq", &(seq + 1).to_le_bytes())?;
    Ok(())
}

pub fn upload_instructions(dir: &Path, shards: u32) -> String {
    format!(
        "# upload shards straight to Deep Archive:\n\
         aws s3 cp {}/ s3://<archive-bucket>/pack/ --recursive \\\n\
           --storage-class DEEP_ARCHIVE\n\
         # {} shards, keep the sweeper database checkpoint, it holds the index",
        dir.display(),
        shards
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Reason;
    use std::collections::HashMap;
    use std::io::Read;

    struct FakeObjects {
        objects: HashMap<String, Vec<u8>>,
    }

    #[async_trait::async_trait]
    impl ObjectFetch for FakeObjects {
        async fn get(&self, key: &str) -> Result<Option<Bytes>> {
            Ok(self.objects.get(key).map(|v| Bytes::from(v.clone())))
        }
    }

    #[tokio::test]
    async fn packs_shards_with_index() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Arc::new(Db::open(dir.path())?);
        let out = tempfile::tempdir()?;
        let mut objects = HashMap::new();
        for i in 0..5 {
            let key = format!("k{i:02}.narinfo");
            db.put_plan(&key, Action::Delete, Reason::Unreachable, 100, 1)?;
            objects.insert(key, vec![i as u8; 700]);
        }
        db.put_plan("nar/big.nar.xz", Action::Archive, Reason::OrphanNar, 1, 1)?;
        db.put_plan("gone.narinfo", Action::Delete, Reason::Unreachable, 1, 1)?;
        let fetcher = Arc::new(FakeObjects { objects });

        let sink_dir = tempfile::tempdir()?;
        let sink: Arc<dyn ShardSink> = Arc::new(DirSink {
            dir: sink_dir.path().to_path_buf(),
        });
        let stats = pack(&db, fetcher.clone(), Some(sink), out.path(), 2000, None, 4).await?;
        assert_eq!(stats.objects, 5);
        assert_eq!(stats.missing, 1); // gone.narinfo
        assert!(stats.shards >= 2); // 5 * ~1.2KB entries, 2KB shard target

        // uploaded shards are removed locally and marked
        assert!(std::fs::read_dir(out.path())?.next().is_none());
        for s in 0..stats.shards {
            assert!(shard_uploaded(&db, s)?);
        }

        // index points at real tar entries in the uploaded copy
        let (shard, offset, size) = db.pack_entry("k03.narinfo")?.unwrap();
        assert_eq!(size, 700);
        let mut f = File::open(sink_dir.path().join(format!("pack-{shard:05}.tar")))?;
        f.seek(std::io::SeekFrom::Start(offset))?;
        let mut ar = tar::Archive::new(f);
        let mut entry = ar.entries()?.next().unwrap()?;
        assert_eq!(entry.path()?.to_str().unwrap(), "k03.narinfo");
        let mut data = Vec::new();
        entry.read_to_end(&mut data)?;
        assert_eq!(data, vec![3u8; 700]);

        // second run is a no-op
        let again = pack(&db, fetcher, None, out.path(), 2000, None, 4).await?;
        assert_eq!(again.objects, 0);
        Ok(())
    }

    struct DirSink {
        dir: PathBuf,
    }

    #[async_trait::async_trait]
    impl ShardSink for DirSink {
        async fn store(&self, path: &Path, name: &str) -> Result<()> {
            std::fs::copy(path, self.dir.join(name))?;
            Ok(())
        }
    }
}
