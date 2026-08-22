//! Phase 6: emit S3 Batch Operations tagging manifests from the plan CF.
//! Two static tag-filtered lifecycle rules do the actual archive/delete.

use crate::db::{Action, Db};
use crate::util::urlencode;
use anyhow::{bail, Result};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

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
}
