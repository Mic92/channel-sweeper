//! One RocksDB holds all resumable state (PLAN.md §3).

use crate::varint;
use anyhow::{anyhow, Context, Result};
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamily, ColumnFamilyDescriptor, DBCompressionType,
    DataBlockIndexType, IteratorMode, Options, WriteBatch, DB,
};
use std::path::Path;
use std::sync::Mutex;

pub use crate::nixbase32::HASH_BYTES;

const CFS: &[&str] = &[
    "roots",
    "ids",
    "id2hash",
    "narinfo",
    "live_drvs",
    "live_nars",
    "pack",
    "plan",
    "exec",
    "meta",
];

pub struct Db {
    db: DB,
    next_id: Mutex<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Action {
    Archive,
    Delete,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Reason {
    Unreachable,
    OrphanNar,
    AgedOut,
}

fn decode_plan(v: &[u8]) -> Option<(Action, Reason, u64, i64)> {
    let action = match v.first()? {
        0 => Action::Archive,
        1 => Action::Delete,
        _ => return None,
    };
    let reason = match v.get(1)? {
        0 => Reason::Unreachable,
        1 => Reason::OrphanNar,
        2 => Reason::AgedOut,
        _ => return None,
    };
    let size = u64::from_le_bytes(v.get(2..10)?.try_into().ok()?);
    let mtime = i64::from_le_bytes(v.get(10..18)?.try_into().ok()?);
    Some((action, reason, size, mtime))
}

/// Cached narinfo. `None` entries in the CF are negative (404) records.
#[derive(Debug, PartialEq, Clone)]
pub struct NarinfoRec {
    pub file_hash: [u8; 32],
    pub compression: u8,
    pub nar_size: u64,
    pub file_size: u64,
    pub refs: Vec<u64>,
}

impl NarinfoRec {
    pub fn encode(&self) -> Vec<u8> {
        let mut v = Vec::with_capacity(64);
        v.push(1);
        v.extend_from_slice(&self.file_hash);
        v.push(self.compression);
        varint::write_u64(&mut v, self.nar_size);
        varint::write_u64(&mut v, self.file_size);
        v.extend_from_slice(&varint::encode_sorted(&self.refs));
        v
    }

    pub fn decode(data: &[u8]) -> Option<Option<Self>> {
        match data.first()? {
            0 => Some(None),
            1 => {
                let mut pos = 34;
                let file_hash = data.get(1..33)?.try_into().ok()?;
                let compression = *data.get(33)?;
                let nar_size = varint::read_u64(data, &mut pos)?;
                let file_size = varint::read_u64(data, &mut pos)?;
                let refs = varint::decode_sorted(data.get(pos..)?)?;
                Some(Some(NarinfoRec {
                    file_hash,
                    compression,
                    nar_size,
                    file_size,
                    refs,
                }))
            }
            _ => None,
        }
    }
}

/// Per-bump root record: ingested outpath ids.
#[derive(Debug, PartialEq, Clone)]
pub struct RootRec {
    pub done: bool,
    pub mtime: i64,
    pub ids: Vec<u64>,
}

impl RootRec {
    pub fn encode(&self) -> Vec<u8> {
        let mut v = vec![self.done as u8];
        v.extend_from_slice(&self.mtime.to_le_bytes());
        v.extend_from_slice(&varint::encode_sorted(&self.ids));
        v
    }

    pub fn decode(data: &[u8]) -> Option<Self> {
        Some(RootRec {
            done: *data.first()? != 0,
            mtime: i64::from_le_bytes(data.get(1..9)?.try_into().ok()?),
            ids: varint::decode_sorted(data.get(9..)?)?,
        })
    }
}

fn options() -> Options {
    let mut block = BlockBasedOptions::default();
    block.set_bloom_filter(10.0, false);
    block.set_block_cache(&Cache::new_lru_cache(512 << 20));
    block.set_data_block_index_type(DataBlockIndexType::BinaryAndHash);
    block.set_data_block_hash_ratio(0.75);
    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.create_missing_column_families(true);
    opts.set_compression_type(DBCompressionType::Zstd);
    opts.set_compression_options(0, 3, 0, 16 * 1024);
    opts.set_zstd_max_train_bytes(1600 * 1024);
    opts.set_block_based_table_factory(&block);
    opts.set_optimize_filters_for_hits(true);
    opts
}

impl Db {
    pub fn open(path: &Path) -> Result<Self> {
        let cfs = CFS
            .iter()
            .map(|n| ColumnFamilyDescriptor::new(*n, options()));
        let db = DB::open_cf_descriptors(&options(), path, cfs).with_context(|| {
            format!(
                "opening rocksdb at {} (is another channel-sweeper running?)",
                path.display()
            )
        })?;
        let next_id = match db.get_cf(db.cf_handle("meta").unwrap(), b"next_id")? {
            Some(v) => u64::from_le_bytes(v.as_slice().try_into()?),
            None => 0,
        };
        Ok(Db {
            db,
            next_id: Mutex::new(next_id),
        })
    }

    fn cf(&self, name: &str) -> &ColumnFamily {
        self.db.cf_handle(name).expect("static cf")
    }

    /// Map a 20-byte hash to a dense u64 id, allocating if unseen.
    pub fn intern(&self, hash: &[u8; HASH_BYTES]) -> Result<u64> {
        if let Some(v) = self.db.get_cf(self.cf("ids"), hash)? {
            return Ok(u64::from_le_bytes(v.as_slice().try_into()?));
        }
        let mut next = self.next_id.lock().unwrap();
        // re-check under the lock: another thread may have interned it
        if let Some(v) = self.db.get_cf(self.cf("ids"), hash)? {
            return Ok(u64::from_le_bytes(v.as_slice().try_into()?));
        }
        let id = *next;
        *next += 1;
        let mut wb = WriteBatch::default();
        wb.put_cf(self.cf("ids"), hash, id.to_le_bytes());
        wb.put_cf(self.cf("id2hash"), id.to_be_bytes(), hash);
        wb.put_cf(self.cf("meta"), b"next_id", (*next).to_le_bytes());
        self.db.write(wb)?;
        Ok(id)
    }

    pub fn id_of(&self, hash: &[u8; HASH_BYTES]) -> Result<Option<u64>> {
        Ok(self
            .db
            .get_cf(self.cf("ids"), hash)?
            .map(|v| u64::from_le_bytes(v.as_slice().try_into().unwrap())))
    }

    pub fn hash_of(&self, id: u64) -> Result<[u8; HASH_BYTES]> {
        let v = self
            .db
            .get_cf(self.cf("id2hash"), id.to_be_bytes())?
            .ok_or_else(|| anyhow!("id {id} has no hash"))?;
        Ok(v.as_slice().try_into()?)
    }

    /// Outer None: never fetched. Inner None: negative-cached 404.
    pub fn narinfo(&self, id: u64) -> Result<Option<Option<NarinfoRec>>> {
        match self.db.get_cf(self.cf("narinfo"), id.to_be_bytes())? {
            None => Ok(None),
            Some(v) => NarinfoRec::decode(&v)
                .map(Some)
                .ok_or_else(|| anyhow!("corrupt narinfo record for id {id}")),
        }
    }

    pub fn put_narinfo(&self, id: u64, rec: Option<&NarinfoRec>) -> Result<()> {
        let v = match rec {
            Some(r) => r.encode(),
            None => vec![0],
        };
        Ok(self.db.put_cf(self.cf("narinfo"), id.to_be_bytes(), v)?)
    }

    pub fn add_live_drv(&self, hash: &[u8; HASH_BYTES]) -> Result<()> {
        Ok(self.db.put_cf(self.cf("live_drvs"), hash, [])?)
    }

    pub fn is_live_drv(&self, hash: &[u8; HASH_BYTES]) -> Result<bool> {
        Ok(self.db.get_cf(self.cf("live_drvs"), hash)?.is_some())
    }

    pub fn add_live_nar(&self, file_hash: &[u8; 32]) -> Result<()> {
        Ok(self.db.put_cf(self.cf("live_nars"), file_hash, [])?)
    }

    pub fn is_live_nar(&self, file_hash: &[u8; 32]) -> Result<bool> {
        Ok(self.db.get_cf(self.cf("live_nars"), file_hash)?.is_some())
    }

    /// Start a fresh generation: live drv/nar sets are rebuilt by the walk.
    pub fn clear_live_sets(&mut self) -> Result<()> {
        for name in ["live_drvs", "live_nars"] {
            self.db.drop_cf(name)?;
            self.db.create_cf(name, &options())?;
        }
        Ok(())
    }

    pub fn put_plan(
        &self,
        key: &str,
        action: Action,
        reason: Reason,
        size: u64,
        mtime: i64,
    ) -> Result<()> {
        let mut v = vec![
            match action {
                Action::Archive => 0u8,
                Action::Delete => 1,
            },
            match reason {
                Reason::Unreachable => 0u8,
                Reason::OrphanNar => 1,
                Reason::AgedOut => 2,
            },
        ];
        v.extend_from_slice(&size.to_le_bytes());
        v.extend_from_slice(&mtime.to_le_bytes());
        Ok(self.db.put_cf(self.cf("plan"), key, v)?)
    }

    pub fn plan_len(&self) -> u64 {
        self.db
            .iterator_cf(self.cf("plan"), IteratorMode::Start)
            .count() as u64
    }

    pub fn plan_entry(&self, key: &str) -> Result<Option<(Action, Reason, u64, i64)>> {
        match self.db.get_cf(self.cf("plan"), key)? {
            None => Ok(None),
            Some(v) => decode_plan(&v)
                .map(Some)
                .ok_or_else(|| anyhow!("corrupt plan entry {key}")),
        }
    }

    pub fn plan_iter(
        &self,
    ) -> impl Iterator<Item = Result<(String, Action, Reason, u64, i64)>> + '_ {
        self.db
            .iterator_cf(self.cf("plan"), IteratorMode::Start)
            .map(|kv| {
                let (k, v) = kv?;
                let key = String::from_utf8(k.to_vec())?;
                let (a, r, size, mtime) =
                    decode_plan(&v).ok_or_else(|| anyhow!("corrupt plan entry {key}"))?;
                Ok((key, a, r, size, mtime))
            })
    }

    pub fn clear_plan(&mut self) -> Result<()> {
        self.db.drop_cf("plan")?;
        Ok(self.db.create_cf("plan", &options())?)
    }

    pub fn plan_iter_from(
        &self,
        after: &str,
    ) -> impl Iterator<Item = Result<(String, Action, Reason, u64, i64)>> + '_ {
        let mode = IteratorMode::From(after.as_bytes(), rocksdb::Direction::Forward);
        let skip = after.to_string();
        self.db
            .iterator_cf(self.cf("plan"), mode)
            .filter_map(move |kv| {
                let (k, v) = match kv {
                    Ok(kv) => kv,
                    Err(e) => return Some(Err(e.into())),
                };
                let key = match String::from_utf8(k.to_vec()) {
                    Ok(k) => k,
                    Err(e) => return Some(Err(e.into())),
                };
                if key == skip {
                    return None;
                }
                match decode_plan(&v) {
                    Some((a, r, size, mtime)) => Some(Ok((key, a, r, size, mtime))),
                    None => Some(Err(anyhow!("corrupt plan entry {key}"))),
                }
            })
    }

    /// Pack index entry: object location inside a tar shard.
    pub fn put_pack(&self, key: &str, shard: u32, offset: u64, size: u64) -> Result<()> {
        let mut v = shard.to_le_bytes().to_vec();
        v.extend_from_slice(&offset.to_le_bytes());
        v.extend_from_slice(&size.to_le_bytes());
        Ok(self.db.put_cf(self.cf("pack"), key, v)?)
    }

    pub fn pack_entry(&self, key: &str) -> Result<Option<(u32, u64, u64)>> {
        match self.db.get_cf(self.cf("pack"), key)? {
            None => Ok(None),
            Some(v) => {
                let shard = u32::from_le_bytes(v.get(0..4).context("corrupt pack")?.try_into()?);
                let offset = u64::from_le_bytes(v.get(4..12).context("corrupt pack")?.try_into()?);
                let size = u64::from_le_bytes(v.get(12..20).context("corrupt pack")?.try_into()?);
                Ok(Some((shard, offset, size)))
            }
        }
    }

    pub fn root(&self, key: &str) -> Result<Option<RootRec>> {
        match self.db.get_cf(self.cf("roots"), key)? {
            None => Ok(None),
            Some(v) => RootRec::decode(&v)
                .map(Some)
                .ok_or_else(|| anyhow!("corrupt root record {key}")),
        }
    }

    pub fn put_root(&self, key: &str, rec: &RootRec) -> Result<()> {
        Ok(self.db.put_cf(self.cf("roots"), key, rec.encode())?)
    }

    pub fn roots(&self) -> impl Iterator<Item = Result<(String, RootRec)>> + '_ {
        self.db
            .iterator_cf(self.cf("roots"), IteratorMode::Start)
            .map(|kv| {
                let (k, v) = kv?;
                let key = String::from_utf8(k.to_vec())?;
                let rec =
                    RootRec::decode(&v).ok_or_else(|| anyhow!("corrupt root record {key}"))?;
                Ok((key, rec))
            })
    }

    pub fn exec_done(&self, key: &str) -> Result<bool> {
        Ok(self.db.get_cf(self.cf("exec"), key)?.is_some())
    }

    pub fn exec_mark(&self, keys: &[String]) -> Result<()> {
        let mut wb = WriteBatch::default();
        for k in keys {
            wb.put_cf(self.cf("exec"), k, []);
        }
        Ok(self.db.write(wb)?)
    }

    pub fn meta(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.db.get_cf(self.cf("meta"), key)?)
    }

    pub fn put_meta(&self, key: &str, value: &[u8]) -> Result<()> {
        Ok(self.db.put_cf(self.cf("meta"), key, value)?)
    }

    /// Atomic multi-key meta update (consistent walk checkpoints).
    pub fn put_metas(&self, entries: &[(&str, &[u8])]) -> Result<()> {
        let mut wb = WriteBatch::default();
        for (k, v) in entries {
            wb.put_cf(self.cf("meta"), k, v);
        }
        Ok(self.db.write(wb)?)
    }

    pub fn delete_meta(&self, key: &str) -> Result<()> {
        Ok(self.db.delete_cf(self.cf("meta"), key)?)
    }

    pub fn next_id(&self) -> u64 {
        *self.next_id.lock().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intern_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let h1 = [1u8; HASH_BYTES];
        let h2 = [2u8; HASH_BYTES];
        assert_eq!(db.intern(&h1).unwrap(), 0);
        assert_eq!(db.intern(&h2).unwrap(), 1);
        assert_eq!(db.intern(&h1).unwrap(), 0);
        assert_eq!(db.hash_of(1).unwrap(), h2);
        assert_eq!(db.id_of(&h2).unwrap(), Some(1));
        drop(db);
        // next_id survives reopen
        let db = Db::open(dir.path()).unwrap();
        assert_eq!(db.intern(&[3u8; HASH_BYTES]).unwrap(), 2);
    }

    #[test]
    fn narinfo_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let rec = NarinfoRec {
            file_hash: [7u8; 32],
            compression: 1,
            nar_size: 226504,
            file_size: 57433,
            refs: vec![1, 5, 900],
        };
        db.put_narinfo(0, Some(&rec)).unwrap();
        db.put_narinfo(1, None).unwrap();
        assert_eq!(db.narinfo(0).unwrap(), Some(Some(rec)));
        assert_eq!(db.narinfo(1).unwrap(), Some(None));
        assert_eq!(db.narinfo(2).unwrap(), None);
    }

    #[test]
    fn root_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        let rec = RootRec {
            done: true,
            mtime: 1700000000,
            ids: vec![0, 3, 42],
        };
        db.put_root("channel/nixos-24.05/24.05.1234", &rec).unwrap();
        assert_eq!(
            db.root("channel/nixos-24.05/24.05.1234").unwrap(),
            Some(rec.clone())
        );
        let all: Vec<_> = db.roots().collect::<Result<_>>().unwrap();
        assert_eq!(all, vec![("channel/nixos-24.05/24.05.1234".into(), rec)]);
    }
}
