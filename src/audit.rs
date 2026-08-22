//! `audit <hash>`: explain why a store path is live or dead.

use crate::db::Db;
use crate::nixbase32::{encode_hash, HASH_BYTES};
use crate::walk::Walk;
use anyhow::Result;
use std::collections::HashMap;

pub enum Status {
    Live { root: String, chain: Vec<String> },
    Missing404,
    Dead,
    Unknown,
}

/// Forward BFS from the roots with parent tracking.
/// Spot-check tool. The parent map is O(closure) memory.
pub fn why(db: &Db, walk: &Walk, hash: &[u8; HASH_BYTES]) -> Result<Status> {
    let Some(id) = db.id_of(hash)? else {
        return Ok(Status::Unknown);
    };
    if !walk.live.contains(id) {
        return Ok(if db.narinfo(id)? == Some(None) {
            Status::Missing404
        } else {
            Status::Dead
        });
    }

    let mut parent: HashMap<u64, (u64, String)> = HashMap::new();
    let mut queue = Vec::new();
    for r in db.roots() {
        let (name, rec) = r?;
        for rid in rec.ids {
            if walk.live.contains(rid) && !parent.contains_key(&rid) {
                parent.insert(rid, (rid, name.clone()));
                queue.push(rid);
            }
        }
    }
    while !queue.is_empty() {
        let mut next = Vec::new();
        for &q in &queue {
            if q == id {
                return chain_of(db, &parent, id);
            }
            if let Some(Some(rec)) = db.narinfo(q)? {
                let from = parent[&q].clone();
                for &r in &rec.refs {
                    parent.entry(r).or_insert_with(|| {
                        next.push(r);
                        (q, from.1.clone())
                    });
                }
            }
        }
        queue = next;
    }
    chain_of(db, &parent, id)
}

fn chain_of(db: &Db, parent: &HashMap<u64, (u64, String)>, mut id: u64) -> Result<Status> {
    let mut chain = vec![encode_hash(&db.hash_of(id)?)];
    let root = loop {
        match parent.get(&id) {
            Some((p, root)) if *p == id => break root.clone(),
            Some((p, _)) => {
                id = *p;
                chain.push(encode_hash(&db.hash_of(id)?));
            }
            None => break "?".into(),
        }
    };
    chain.reverse();
    Ok(Status::Live { root, chain })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{NarinfoRec, RootRec};
    use roaring::RoaringTreemap;

    fn rec(refs: Vec<u64>) -> NarinfoRec {
        NarinfoRec {
            file_hash: [0; 32],
            compression: 0,
            nar_size: 1,
            file_size: 1,
            refs,
        }
    }

    #[test]
    fn explains_chain() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Db::open(dir.path())?;
        let a = db.intern(&[1; HASH_BYTES])?;
        let b = db.intern(&[2; HASH_BYTES])?;
        let c = db.intern(&[3; HASH_BYTES])?;
        db.put_narinfo(a, Some(&rec(vec![b])))?;
        db.put_narinfo(b, Some(&rec(vec![c])))?;
        db.put_narinfo(c, Some(&rec(vec![])))?;
        db.put_root(
            "channel/nixos-24.05/r1",
            &RootRec {
                done: true,
                mtime: 1,
                ids: vec![a],
            },
        )?;
        let mut walk = Walk {
            visited: RoaringTreemap::new(),
            live: RoaringTreemap::new(),
            frontier: RoaringTreemap::new(),
        };
        for id in [a, b, c] {
            walk.live.insert(id);
        }
        match why(&db, &walk, &[3; HASH_BYTES])? {
            Status::Live { root, chain } => {
                assert_eq!(root, "channel/nixos-24.05/r1");
                assert_eq!(chain.len(), 3);
            }
            _ => panic!("expected live"),
        }
        assert!(matches!(
            why(&db, &walk, &[9; HASH_BYTES])?,
            Status::Unknown
        ));
        Ok(())
    }
}
