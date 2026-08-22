//! Phase 6: emit S3 Batch Operations tagging manifests from the plan CF.
//! Two static tag-filtered lifecycle rules do the actual archive/delete.

use crate::db::{Action, Db};
use crate::pack::shard_uploaded;
use crate::util::urlencode;
use anyhow::{bail, Result};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use tracing::info;

#[derive(Debug, Default, PartialEq)]
pub struct Manifests {
    pub archive: u64,
    pub archive_bytes: u64,
    pub delete: u64,
    pub delete_bytes: u64,
}

pub fn fingerprint(db: &Db) -> Result<String> {
    let mut h = 0xcbf29ce484222325u64;
    let mut fnv = |bytes: &[u8]| {
        for &b in bytes {
            h = (h ^ b as u64).wrapping_mul(0x100000001b3);
        }
    };
    for r in db.roots() {
        let (key, _) = r?;
        fnv(key.as_bytes());
    }
    fnv(&db.meta("walk:live")?.unwrap_or_default());
    Ok(format!("fnv1a={h:016x}"))
}

pub fn emit_manifests(db: &Db, bucket: &str, dir: &Path) -> Result<Manifests> {
    let stored = db.meta("plan:fingerprint")?;
    let current = fingerprint(db)?;
    match stored {
        Some(s) if s == current.as_bytes() => {}
        Some(_) => bail!("roots or live set changed since plan was written; re-run plan"),
        None => bail!("no plan fingerprint; run plan first"),
    }

    std::fs::create_dir_all(dir)?;
    let mut archive = BufWriter::new(File::create(dir.join("archive.csv"))?);
    let mut delete = BufWriter::new(File::create(dir.join("delete.csv"))?);
    let mut m = Manifests::default();
    for entry in db.plan_iter() {
        let (key, action, _, size, _) = entry?;
        match action {
            Action::Archive => {
                writeln!(archive, "{bucket},{}", urlencode(&key, b"/"))?;
                m.archive += 1;
                m.archive_bytes += size;
            }
            Action::Delete => {
                writeln!(delete, "{bucket},{}", urlencode(&key, b"/"))?;
                m.delete += 1;
                m.delete_bytes += size;
            }
        }
    }
    archive.flush()?;
    delete.flush()?;
    if m.archive + m.delete == 0 {
        bail!("plan is empty, nothing to execute");
    }
    Ok(m)
}

#[async_trait::async_trait]
pub trait DeleteBackend: Send + Sync {
    /// Deletes up to 1000 keys (delete markers on a versioned bucket).
    async fn delete_batch(&self, keys: &[String]) -> Result<()>;
}

pub struct S3Delete {
    client: aws_sdk_s3::Client,
    bucket: String,
}

impl S3Delete {
    pub async fn new(bucket: &str) -> Self {
        let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
        S3Delete {
            client: aws_sdk_s3::Client::new(&config),
            bucket: bucket.to_string(),
        }
    }
}

#[async_trait::async_trait]
impl DeleteBackend for S3Delete {
    async fn delete_batch(&self, keys: &[String]) -> Result<()> {
        let objects = keys
            .iter()
            .map(|k| {
                aws_sdk_s3::types::ObjectIdentifier::builder()
                    .key(k)
                    .build()
                    .map_err(anyhow::Error::from)
            })
            .collect::<Result<Vec<_>>>()?;
        let out = self
            .client
            .delete_objects()
            .bucket(&self.bucket)
            .delete(
                aws_sdk_s3::types::Delete::builder()
                    .set_objects(Some(objects))
                    .quiet(true)
                    .build()?,
            )
            .send()
            .await?;
        if let Some(e) = out.errors().first() {
            bail!(
                "delete failed for {}: {}",
                e.key().unwrap_or("?"),
                e.message().unwrap_or("?")
            );
        }
        Ok(())
    }
}

#[derive(Debug, Default, PartialEq)]
pub struct DeleteStats {
    pub deleted: u64,
    pub skipped_done: u64,
}

/// Deletes the plan delete set in batches, checkpointed in the exec CF.
/// Every key must be in a verified-uploaded pack shard unless
/// `allow_unpacked` is set.
pub async fn run_deletes(
    db: &Db,
    backend: &dyn DeleteBackend,
    allow_unpacked: bool,
) -> Result<DeleteStats> {
    let mut stats = DeleteStats::default();
    let mut batch = Vec::with_capacity(1000);
    let mut entries = db.plan_iter();
    loop {
        let entry = entries.next().transpose()?;
        if let Some((key, Action::Delete, ..)) = &entry {
            if db.exec_done(key)? {
                stats.skipped_done += 1;
            } else {
                match db.pack_entry(key)? {
                    Some((shard, ..)) if shard_uploaded(db, shard)? => {}
                    Some((shard, ..)) => {
                        bail!("{key} is packed in shard {shard} which is not uploaded")
                    }
                    None if allow_unpacked => {}
                    None => {
                        bail!("{key} is not packed, run pack first or pass --allow-unpacked")
                    }
                }
                batch.push(key.clone());
            }
        }
        let flush = batch.len() == 1000 || (entry.is_none() && !batch.is_empty());
        if flush {
            backend.delete_batch(&batch).await?;
            db.exec_mark(&batch)?;
            stats.deleted += batch.len() as u64;
            if stats.deleted % 100_000 < 1000 {
                info!("deleted {} objects", stats.deleted);
            }
            batch.clear();
        }
        if entry.is_none() {
            break;
        }
    }
    Ok(stats)
}

pub fn job_instructions(bucket: &str, account: &str, dir: &Path) -> String {
    let dir = dir.display();
    format!(
        "# upload manifests, then create one tagging job per set:\n\
         aws s3 cp {dir}/archive.csv s3://<manifest-bucket>/sweeper/archive.csv\n\
         aws s3 cp {dir}/delete.csv s3://<manifest-bucket>/sweeper/delete.csv\n\
         aws s3control create-job --account-id {account} --no-confirmation-required \\\n\
           --operation '{{\"S3PutObjectTagging\":{{\"TagSet\":[{{\"Key\":\"sweeper:action\",\"Value\":\"archive\"}}]}}}}' \\\n\
           --manifest '...s3://<manifest-bucket>/sweeper/archive.csv...' \\\n\
           --report '...' --priority 10 --role-arn <batch-role>\n\
         # same for delete.csv with Value=delete; bucket={bucket}\n\
         # lifecycle rules on the bucket act on the tags (terraform/cache.tf)"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Reason;

    #[test]
    fn manifests_and_fingerprint() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Db::open(dir.path())?;
        db.put_plan(
            "nar/aaa.nar.xz",
            Action::Archive,
            Reason::OrphanNar,
            5000,
            1,
        )?;
        db.put_plan("bbb.narinfo", Action::Delete, Reason::Unreachable, 100, 1)?;

        let out = tempfile::tempdir()?;
        assert!(emit_manifests(&db, "nix-cache", out.path()).is_err()); // no fingerprint

        db.put_meta("plan:fingerprint", fingerprint(&db)?.as_bytes())?;
        let m = emit_manifests(&db, "nix-cache", out.path())?;
        assert_eq!(
            m,
            Manifests {
                archive: 1,
                archive_bytes: 5000,
                delete: 1,
                delete_bytes: 100,
            }
        );
        let archive = std::fs::read_to_string(out.path().join("archive.csv"))?;
        assert_eq!(archive, "nix-cache,nar/aaa.nar.xz\n");
        assert_eq!(urlencode("nar/a+b.nar.xz", b"/"), "nar/a%2Bb.nar.xz");

        db.put_root(
            "jobset/new",
            &crate::db::RootRec {
                done: true,
                mtime: 1,
                ids: vec![],
            },
        )?;
        assert!(emit_manifests(&db, "nix-cache", out.path()).is_err());
        Ok(())
    }

    struct FakeDelete {
        deleted: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl DeleteBackend for FakeDelete {
        async fn delete_batch(&self, keys: &[String]) -> Result<()> {
            self.deleted.lock().unwrap().extend_from_slice(keys);
            Ok(())
        }
    }

    #[tokio::test]
    async fn deletes_with_pack_guard() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Db::open(dir.path())?;
        db.put_plan("a.narinfo", Action::Delete, Reason::Unreachable, 1, 1)?;
        db.put_plan("nar/x.nar.xz", Action::Archive, Reason::OrphanNar, 1, 1)?;
        let backend = FakeDelete {
            deleted: Default::default(),
        };

        // unpacked key refuses without the flag
        assert!(run_deletes(&db, &backend, false).await.is_err());

        // packed but not uploaded refuses too
        db.put_pack("a.narinfo", 0, 0, 1)?;
        assert!(run_deletes(&db, &backend, false).await.is_err());

        db.put_meta("pack:uploaded:0", b"1")?;
        let s = run_deletes(&db, &backend, false).await?;
        assert_eq!(s.deleted, 1);
        assert_eq!(backend.deleted.lock().unwrap().as_slice(), ["a.narinfo"]);

        // second run skips via exec checkpoint
        let s = run_deletes(&db, &backend, false).await?;
        assert_eq!(s.deleted, 0);
        assert_eq!(s.skipped_done, 1);
        Ok(())
    }
}
