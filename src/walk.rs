//! Phase 3: resumable parallel BFS over narinfo references.
//! `visited` means processed incl. 404s. `live` means exists and reachable.

use crate::db::{Db, NarinfoRec};
use crate::fetch::NarinfoFetch;
use crate::narinfo;
use crate::nixbase32::encode_hash;
use anyhow::{Context, Result};
use futures::stream::{FuturesUnordered, StreamExt};
use roaring::RoaringTreemap;
use std::str;
use std::sync::Arc;
use tracing::{info, warn};

#[derive(Debug, Default, PartialEq)]
pub struct WalkStats {
    pub fetched: u64,
    pub cached: u64,
    pub missing: u64,
}

pub struct Walk {
    pub visited: RoaringTreemap,
    pub live: RoaringTreemap,
    pub frontier: RoaringTreemap,
}

fn load_bitmap(db: &Db, key: &str) -> Result<RoaringTreemap> {
    Ok(match db.meta(key)? {
        Some(v) if !v.is_empty() => RoaringTreemap::deserialize_from(&v[..])?,
        _ => RoaringTreemap::new(),
    })
}

fn to_bytes(bm: &RoaringTreemap) -> Result<Vec<u8>> {
    let mut v = Vec::with_capacity(bm.serialized_size());
    bm.serialize_into(&mut v)?;
    Ok(v)
}

impl Walk {
    pub fn load(db: &Db) -> Result<Self> {
        Ok(Walk {
            visited: load_bitmap(db, "walk:visited")?,
            live: load_bitmap(db, "walk:live")?,
            frontier: load_bitmap(db, "walk:frontier")?,
        })
    }

    pub fn checkpoint(&self, db: &Db) -> Result<()> {
        let (v, l, f) = (
            to_bytes(&self.visited)?,
            to_bytes(&self.live)?,
            to_bytes(&self.frontier)?,
        );
        db.put_metas(&[
            ("walk:visited", &v),
            ("walk:live", &l),
            ("walk:frontier", &f),
        ])
    }

    /// Seed the frontier from all currently-kept roots.
    pub fn seed(&mut self, root_ids: impl IntoIterator<Item = u64>) {
        for id in root_ids {
            if !self.visited.contains(id) {
                self.frontier.insert(id);
            }
        }
    }

    fn process(&mut self, id: u64, rec: &NarinfoRec) {
        self.visited.insert(id);
        self.live.insert(id);
        self.frontier.remove(id);
        for &r in &rec.refs {
            if !self.visited.contains(r) {
                self.frontier.insert(r);
            }
        }
    }

    /// Runs BFS until the frontier is empty or `limit` fetches were done.
    pub async fn run(
        &mut self,
        db: &Arc<Db>,
        fetcher: Arc<dyn NarinfoFetch>,
        concurrency: usize,
        limit: Option<u64>,
    ) -> Result<WalkStats> {
        let mut stats = WalkStats::default();
        let checkpoint_every = 50_000u64;
        let mut since_checkpoint = 0u64;

        while !self.frontier.is_empty() {
            if let Some(l) = limit {
                if stats.fetched >= l {
                    break;
                }
            }
            let batch: Vec<u64> = self.frontier.iter().take(concurrency * 4).collect();

            let mut need_fetch = Vec::new();
            for &id in &batch {
                match db.narinfo(id)? {
                    Some(Some(rec)) => {
                        db.add_live_nar(&rec.file_hash)?;
                        self.process(id, &rec);
                        stats.cached += 1;
                    }
                    // negatives are retried once per generation, the narinfo
                    // may have been uploaded since
                    Some(None) | None => need_fetch.push(id),
                }
            }

            if let Some(l) = limit {
                let room = (l - stats.fetched) as usize;
                need_fetch.truncate(room);
            }

            let mut futs = FuturesUnordered::new();
            for id in need_fetch {
                let hash = encode_hash(&db.hash_of(id)?);
                let f = fetcher.clone();
                futs.push(async move { (id, hash.clone(), f.fetch(&hash).await) });
            }
            while let Some((id, hash, res)) = futs.next().await {
                stats.fetched += 1;
                match res? {
                    None => {
                        warn!("missing narinfo {hash}");
                        db.put_narinfo(id, None)?;
                        self.visited.insert(id);
                        self.frontier.remove(id);
                        stats.missing += 1;
                    }
                    Some(body) => {
                        let text = str::from_utf8(&body)
                            .with_context(|| format!("{hash}.narinfo not utf-8"))?;
                        let info = narinfo::parse(text)
                            .with_context(|| format!("unparsable narinfo {hash}"))?;
                        let mut refs = Vec::with_capacity(info.references.len());
                        for r in &info.references {
                            refs.push(db.intern(r)?);
                        }
                        refs.sort_unstable();
                        refs.dedup();
                        if let Some(drv) = info.deriver {
                            db.add_live_drv(&drv)?;
                        }
                        let rec = NarinfoRec {
                            file_hash: info.file_hash,
                            compression: info.compression.as_u8(),
                            nar_size: info.nar_size,
                            file_size: info.file_size,
                            refs,
                        };
                        db.put_narinfo(id, Some(&rec))?;
                        db.add_live_nar(&rec.file_hash)?;
                        self.process(id, &rec);
                    }
                }
            }

            since_checkpoint += batch.len() as u64;
            if since_checkpoint >= checkpoint_every {
                self.checkpoint(db)?;
                since_checkpoint = 0;
                info!(
                    "walk: {} visited, {} live, {} frontier",
                    self.visited.len(),
                    self.live.len(),
                    self.frontier.len()
                );
            }
        }
        self.checkpoint(db)?;
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::HASH_BYTES;
    use bytes::Bytes;
    use std::collections::HashMap;

    struct FakeFetch {
        narinfos: HashMap<String, String>,
    }

    #[async_trait::async_trait]
    impl NarinfoFetch for FakeFetch {
        async fn fetch(&self, hash: &str) -> Result<Option<Bytes>> {
            Ok(self.narinfos.get(hash).map(|s| Bytes::from(s.clone())))
        }
    }

    fn hash(n: u8) -> [u8; HASH_BYTES] {
        [n; HASH_BYTES]
    }

    fn narinfo_text(store: &[u8; HASH_BYTES], refs: &[[u8; HASH_BYTES]]) -> String {
        let refs = refs
            .iter()
            .map(|r| format!("{}-x", encode_hash(r)))
            .collect::<Vec<_>>()
            .join(" ");
        format!(
            "StorePath: /nix/store/{}-x\n\
             URL: nar/1f2mkli9jvyy8kvh75zc1v14bwlwxp6l38rvj7cyjy9ll2ll95dr.nar.zst\n\
             Compression: zstd\n\
             FileHash: sha256:1f2mkli9jvyy8kvh75zc1v14bwlwxp6l38rvj7cyjy9ll2ll95dr\n\
             FileSize: 5\nNarSize: 7\nReferences: {refs}\n",
            encode_hash(store)
        )
    }

    #[tokio::test]
    async fn walks_closure_with_missing_and_resume() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Arc::new(Db::open(dir.path())?);
        // graph: a -> b -> c and b -> missing m
        let (a, b, c, m) = (hash(1), hash(2), hash(3), hash(4));
        let mut narinfos = HashMap::new();
        narinfos.insert(encode_hash(&a), narinfo_text(&a, &[b]));
        narinfos.insert(encode_hash(&b), narinfo_text(&b, &[c, m]));
        narinfos.insert(encode_hash(&c), narinfo_text(&c, &[]));
        let fetcher = Arc::new(FakeFetch { narinfos });

        let root = db.intern(&a)?;
        let mut walk = Walk::load(&db)?;
        walk.seed([root]);

        // limited run stops early, checkpoint resumes
        let s1 = walk.run(&db, fetcher.clone(), 8, Some(1)).await?;
        assert_eq!(s1.fetched, 1);
        let mut walk = Walk::load(&db)?;
        walk.run(&db, fetcher.clone(), 8, None).await?;

        assert_eq!(walk.live.len(), 3);
        assert_eq!(walk.visited.len(), 4); // incl. negative-cached m
        assert!(walk.frontier.is_empty());
        let m_id = db.id_of(&m)?.unwrap();
        assert!(!walk.live.contains(m_id));
        assert_eq!(db.narinfo(m_id)?, Some(None));

        // second generation: local re-walk, no fetches
        let failing = Arc::new(FakeFetch {
            narinfos: HashMap::new(),
        });
        let mut walk2 = Walk {
            visited: RoaringTreemap::new(),
            live: RoaringTreemap::new(),
            frontier: RoaringTreemap::new(),
        };
        walk2.seed([root]);
        // only the negative-cached hash is refetched
        let s2 = walk2.run(&db, failing, 8, None).await?;
        assert_eq!(s2.fetched, 1);
        assert_eq!(s2.missing, 1);
        assert_eq!(walk2.live.len(), 3);
        Ok(())
    }
}
