//! One RocksDB holds all resumable state (PLAN.md §3).

use crate::varint;
use anyhow::{anyhow, Context, Result};
use rocksdb::{
    BlockBasedOptions, Cache, ColumnFamily, ColumnFamilyDescriptor, DBCompressionType,
    DataBlockIndexType, IteratorMode, Options, WriteBatch, DB,
};
use std::path::Path;
use std::sync::Mutex;

pub const HASH_BYTES: usize = 20;

const CFS: &[&str] = &[
    "roots",
    "ids",
    "id2hash",
    "narinfo",
    "live_drvs",
    "plan",
    "exec",
    "meta",
];

pub struct Db {
    db: DB,
    next_id: Mutex<u64>,
}

/// Cached narinfo; `None` entries in the CF are negative (404) records.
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
        let db = DB::open_cf_descriptors(&options(), path, cfs)
            .with_context(|| format!("opening rocksdb at {}", path.display()))?;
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

    pub fn meta(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.db.get_cf(self.cf("meta"), key)?)
    }

    pub fn put_meta(&self, key: &str, value: &[u8]) -> Result<()> {
        Ok(self.db.put_cf(self.cf("meta"), key, value)?)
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
