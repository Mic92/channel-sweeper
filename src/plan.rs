//! Phase 5: stream inventory rows against the live sets into a plan.
//! Filters partition the dead set. Any subset is safe (specs/liveset.qnt).

use crate::db::{Action, Db, Reason};
use crate::nixbase32::{decode_hash, decode_sha256, HASH_CHARS, SHA256_CHARS};
use crate::walk::Walk;
use anyhow::Result;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub key: String,
    pub size: u64,
    pub mtime: i64,
}

#[derive(Debug, Clone)]
pub struct Filters {
    /// only plan objects with mtime strictly before this epoch
    pub older_than: i64,
    /// only plan keys with this prefix (e.g. `nar/`)
    pub prefix: Option<String>,
    /// stop planning after this many objects
    pub max_objects: Option<u64>,
    /// nars >= this go to Deep Archive, smaller ones are deleted
    pub archive_threshold: u64,
    /// debuginfo/ and log/ age out before this epoch
    pub aged_cutoff: i64,
}

#[derive(Debug, Default, PartialEq)]
pub struct Summary {
    pub planned: u64,
    pub planned_bytes: u64,
    pub archive: u64,
    pub archive_bytes: u64,
    pub live: u64,
    pub filtered: u64,
    pub unknown_keys: u64,
    pub by_class: BTreeMap<&'static str, (u64, u64)>,
}

enum Verdict {
    Live,
    Dead(Reason, &'static str),
    Skip,
}

fn classify(db: &Db, walk: &Walk, f: &Filters, row: &Row) -> Result<Verdict> {
    let key = row.key.as_str();
    let store_hash = |s: &str| decode_hash(s.as_bytes().get(..HASH_CHARS).unwrap_or_default());
    if let Some(h) = key.strip_suffix(".narinfo").and_then(store_hash) {
        return Ok(match db.id_of(&h)? {
            Some(id) if walk.live.contains(id) => Verdict::Live,
            _ => Verdict::Dead(Reason::Unreachable, "narinfo"),
        });
    }
    let ls = key
        .strip_suffix(".ls")
        .or_else(|| key.strip_suffix(".ls.xz"));
    if let Some(h) = ls.and_then(store_hash) {
        return Ok(match db.id_of(&h)? {
            Some(id) if walk.live.contains(id) => Verdict::Live,
            _ => Verdict::Dead(Reason::Unreachable, "ls"),
        });
    }
    if let Some(rest) = key.strip_prefix("nar/") {
        let file_hash = rest
            .as_bytes()
            .get(..SHA256_CHARS)
            .and_then(decode_sha256)
            .filter(|_| {
                matches!(
                    &rest[SHA256_CHARS..],
                    ".nar" | ".nar.xz" | ".nar.zst" | ".nar.bz2"
                )
            });
        return Ok(match file_hash {
            None => Verdict::Skip,
            Some(fh) if db.is_live_nar(&fh)? => Verdict::Live,
            Some(_) => Verdict::Dead(Reason::OrphanNar, "nar"),
        });
    }
    if let Some(h) = key.strip_prefix("log/").and_then(store_hash) {
        return Ok(if db.is_live_drv(&h)? || row.mtime >= f.aged_cutoff {
            Verdict::Live
        } else {
            Verdict::Dead(Reason::AgedOut, "log")
        });
    }
    if key.starts_with("debuginfo/") {
        return Ok(if row.mtime < f.aged_cutoff {
            Verdict::Dead(Reason::AgedOut, "debuginfo")
        } else {
            Verdict::Live
        });
    }
    Ok(Verdict::Skip)
}

pub fn run(
    db: &Db,
    walk: &Walk,
    rows: impl Iterator<Item = Result<Row>>,
    f: &Filters,
) -> Result<Summary> {
    let mut s = Summary::default();
    for row in rows {
        let row = row?;
        if let Some(m) = f.max_objects {
            if s.planned >= m {
                break;
            }
        }
        if row.mtime >= f.older_than || f.prefix.as_ref().is_some_and(|p| !row.key.starts_with(p)) {
            s.filtered += 1;
            continue;
        }
        match classify(db, walk, f, &row)? {
            Verdict::Live => s.live += 1,
            Verdict::Skip => s.unknown_keys += 1,
            Verdict::Dead(reason, class) => {
                let action = if class == "nar" && row.size >= f.archive_threshold {
                    Action::Archive
                } else {
                    Action::Delete
                };
                db.put_plan(&row.key, action, reason, row.size, row.mtime)?;
                s.planned += 1;
                s.planned_bytes += row.size;
                if action == Action::Archive {
                    s.archive += 1;
                    s.archive_bytes += row.size;
                }
                let e = s.by_class.entry(class).or_default();
                e.0 += 1;
                e.1 += row.size;
            }
        }
    }
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::NarinfoRec;
    use crate::nixbase32::{encode_hash, HASH_BYTES};
    use roaring::RoaringTreemap;

    fn walk_with(live: &[u64]) -> Walk {
        let mut w = Walk {
            visited: RoaringTreemap::new(),
            live: RoaringTreemap::new(),
            frontier: RoaringTreemap::new(),
        };
        for &id in live {
            w.live.insert(id);
            w.visited.insert(id);
        }
        w
    }

    fn filters() -> Filters {
        Filters {
            older_than: 1000,
            prefix: None,
            max_objects: None,
            archive_threshold: 1 << 20,
            aged_cutoff: 500,
        }
    }

    fn row(key: &str, size: u64, mtime: i64) -> Result<Row> {
        Ok(Row {
            key: key.into(),
            size,
            mtime,
        })
    }

    const FH_LIVE: &str = "1f2mkli9jvyy8kvh75zc1v14bwlwxp6l38rvj7cyjy9ll2ll95dr";
    const FH_DEAD: &str = "0f2mkli9jvyy8kvh75zc1v14bwlwxp6l38rvj7cyjy9ll2ll95dr";

    #[test]
    fn plans_dead_partitioned() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Db::open(dir.path())?;
        let live_hash = [1u8; HASH_BYTES];
        let dead_hash = [2u8; HASH_BYTES];
        let live_id = db.intern(&live_hash)?;
        db.put_narinfo(
            live_id,
            Some(&NarinfoRec {
                file_hash: decode_sha256(FH_LIVE.as_bytes()).unwrap(),
                compression: 1,
                nar_size: 1,
                file_size: 1,
                refs: vec![],
            }),
        )?;
        db.add_live_nar(&decode_sha256(FH_LIVE.as_bytes()).unwrap())?;
        let walk = walk_with(&[live_id]);

        let rows = vec![
            row(&format!("{}.narinfo", encode_hash(&live_hash)), 500, 100),
            row(&format!("{}.narinfo", encode_hash(&dead_hash)), 500, 100),
            row(&format!("{}.ls", encode_hash(&dead_hash)), 100, 100),
            row(&format!("{}.ls.xz", encode_hash(&dead_hash)), 100, 100),
            row(&format!("nar/{FH_LIVE}.nar.zst"), 5 << 20, 100),
            row(&format!("nar/{FH_DEAD}.nar.xz"), 5 << 20, 100),
            row(&format!("nar/{FH_DEAD}.nar.xz"), 100, 999_999), // too young
            row("debuginfo/abc", 100, 100),
            row("debuginfo/abc2", 100, 700), // younger than aged_cutoff
            row("nix-cache-info", 100, 100), // never touched
        ];
        let s = run(&db, &walk, rows.into_iter(), &filters())?;
        assert_eq!(s.planned, 5); // dead narinfo, ls, ls.xz, dead nar, old debuginfo
        assert_eq!(s.archive, 1);
        assert_eq!(s.archive_bytes, 5 << 20);
        assert_eq!(s.live, 3); // live narinfo, live nar, young debuginfo
        assert_eq!(s.filtered, 1);
        assert_eq!(s.unknown_keys, 1);
        Ok(())
    }

    #[test]
    fn prefix_and_limit_partition() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Db::open(dir.path())?;
        let walk = walk_with(&[]);
        let mut f = filters();
        f.prefix = Some("nar/".into());
        f.max_objects = Some(1);
        let rows = vec![
            row("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.narinfo", 1, 100),
            row(&format!("nar/{FH_DEAD}.nar.xz"), 1, 100),
            row(&format!("nar/{FH_LIVE}.nar.xz"), 1, 100),
        ];
        let s = run(&db, &walk, rows.into_iter(), &f)?;
        assert_eq!(s.planned, 1);
        assert_eq!(s.filtered, 1);
        Ok(())
    }
}
