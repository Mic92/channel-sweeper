use anyhow::Result;
use channel_sweeper::{nixbase32, varint};
use rocksdb::{IngestExternalFileOptions, Options, SstFileWriter, WriteBatch, DB};
use std::time::Instant;

const RECORDS: u64 = 5_000_000;
const AVG_REFS: u64 = 10;

fn rng(state: &mut u64) -> u64 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    *state >> 11
}

fn record(id: u64) -> (Vec<u64>, [u8; 32], u64, u64) {
    let mut s = id.wrapping_mul(0x9e3779b97f4a7c15) | 1;
    let nrefs = rng(&mut s) % (AVG_REFS * 2 + 1);
    let mut refs: Vec<u64> = (0..nrefs)
        .map(|_| {
            if id == 0 {
                0
            } else {
                id.saturating_sub(1 + rng(&mut s) % 1_000_000.min(id))
            }
        })
        .collect();
    refs.sort_unstable();
    refs.dedup();
    let mut filehash = [0u8; 32];
    for c in filehash.chunks_mut(8) {
        c.copy_from_slice(&rng(&mut s).to_le_bytes());
    }
    let nar_size = 1024 + rng(&mut s) % 10_000_000;
    (refs, filehash, nar_size, nar_size / 3)
}

fn store_hash(id: u64) -> [u8; 20] {
    let mut s = id.wrapping_mul(0x2545f4914f6cdd1d) | 1;
    let mut h = [0u8; 20];
    for c in h.chunks_mut(8) {
        let b = rng(&mut s).to_le_bytes();
        let n = c.len();
        c.copy_from_slice(&b[..n]);
    }
    h
}

fn opts(dict: bool) -> Options {
    let mut o = Options::default();
    o.create_if_missing(true);
    o.set_compression_type(rocksdb::DBCompressionType::Zstd);
    if dict {
        o.set_compression_options(0, 3, 0, 16 * 1024);
        o.set_zstd_max_train_bytes(1600 * 1024);
    }
    o
}

fn disk_size(dir: &std::path::Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|e| e.path().extension().is_some_and(|x| x == "sst"))
        .map(|e| e.metadata().unwrap().len())
        .sum()
}

fn naive_value(id: u64) -> Vec<u8> {
    let (refs, filehash, nar_size, file_size) = record(id);
    let mut v = String::new();
    v.push_str("URL: nar/");
    for b in filehash {
        v.push_str(&format!("{b:02x}"));
    }
    v.push_str(".nar.zst\nReferences:");
    for r in refs {
        v.push(' ');
        v.push_str(&nixbase32::encode_hash(&store_hash(r)));
    }
    v.push_str(&format!("\nNarSize: {nar_size}\nFileSize: {file_size}\n"));
    v.into_bytes()
}

fn compact_value(id: u64) -> Vec<u8> {
    let (refs, filehash, nar_size, file_size) = record(id);
    let mut v = Vec::with_capacity(64);
    v.extend_from_slice(&filehash);
    v.push(1);
    varint::write_u64(&mut v, nar_size);
    varint::write_u64(&mut v, file_size);
    v.extend_from_slice(&varint::encode_sorted(&refs));
    v
}

fn report(name: &str, bytes: u64, extra: u64, secs: f64) {
    let per = (bytes + extra) as f64 / RECORDS as f64;
    println!(
        "{name}: {:.1} MB disk (+{:.1} MB id maps) = {per:.1} B/record, {:.0}k rec/s, 1B records ~ {:.0} GB",
        bytes as f64 / 1e6,
        extra as f64 / 1e6,
        RECORDS as f64 / secs / 1e3,
        per * 1e9 / 1e9,
    );
}

fn main() -> Result<()> {
    println!("{RECORDS} records, ~{AVG_REFS} refs avg");

    // naive: string key, string-ish value, no dict
    let dir = tempfile::tempdir()?;
    let db = DB::open(&opts(false), dir.path())?;
    let start = Instant::now();
    for chunk in (0..RECORDS).collect::<Vec<_>>().chunks(100_000) {
        let mut wb = WriteBatch::default();
        for &id in chunk {
            wb.put(nixbase32::encode_hash(&store_hash(id)), naive_value(id));
        }
        db.write(wb)?;
    }
    db.compact_range(None::<&[u8]>, None::<&[u8]>);
    report(
        "naive   ",
        disk_size(dir.path()),
        0,
        start.elapsed().as_secs_f64(),
    );
    drop(db);

    // compact: interned ids, binary values, trained dict, external SSTs
    let dir = tempfile::tempdir()?;
    let db = DB::open(&opts(true), dir.path())?;
    let start = Instant::now();
    let sst_dir = tempfile::tempdir()?;
    let sst_opts = opts(true);
    let mut paths = Vec::new();
    for (n, chunk) in (0..RECORDS)
        .collect::<Vec<_>>()
        .chunks(1_000_000)
        .enumerate()
    {
        let path = sst_dir.path().join(format!("{n}.sst"));
        let mut w = SstFileWriter::create(&sst_opts);
        w.open(&path)?;
        for &id in chunk {
            w.put(id.to_be_bytes(), compact_value(id))?;
        }
        w.finish()?;
        paths.push(path);
    }
    db.ingest_external_file_opts(&IngestExternalFileOptions::default(), paths)?;
    db.compact_range(None::<&[u8]>, None::<&[u8]>);
    // id maps: hash->id and id->hash, stored once per record
    let id_maps = RECORDS * (20 + 8) * 2;
    report(
        "compact ",
        disk_size(dir.path()),
        id_maps,
        start.elapsed().as_secs_f64(),
    );
    Ok(())
}
