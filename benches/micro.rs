use channel_sweeper::{narinfo, nixbase32, varint};
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use rocksdb::{BlockBasedOptions, Cache, DataBlockIndexType, Options, WriteBatch, DB};

const SAMPLE_NARINFO: &str = "\
StorePath: /nix/store/y197hbjm609zzahjqf9kml96l0vfqz9k-hello-2.12.2
URL: nar/1f2mkli9jvyy8kvh75zc1v14bwlwxp6l38rvj7cyjy9ll2ll95dr.nar.zst
Compression: zstd
FileHash: sha256:1f2mkli9jvyy8kvh75zc1v14bwlwxp6l38rvj7cyjy9ll2ll95dr
FileSize: 57433
NarHash: sha256:1p9lhb2vzmnmjy59mfy9x1cnnsp0zqvvzlrgnfsdlyni6cbxxjt5
NarSize: 226504
References: 0c1p5z4kda11x5rri6mlwr7dgnyk5vfa-glibc-2.40-66 5bicm2c9bcqdwnjzgl8bkg9wp3f6ymbj-libidn2-2.3.7 y197hbjm609zzahjqf9kml96l0vfqz9k-hello-2.12.2 mlvsyhbrbvi6f6q1jm05qmvdbzdi1nvl-libunistring-1.2 91c5cwyv7bkkqbrpsmm2v3ckmr2gaq0v-xgcc-13.3.0-libgcc
Deriver: 91c5cwyv7bkkqbrpsmm2v3ckmr2gaq0k-hello-2.12.2.drv
Sig: cache.nixos.org-1:WzhkqDdkgPz6qU/kR/uXqZQCLM6yERuGrpq0DPJ0aRcOTcqhgQBGXJVUcVmxTzgP5hnbJovVLkgeXTDNbcpjDw==
";

fn bench_parse(c: &mut Criterion) {
    let mut g = c.benchmark_group("narinfo");
    g.throughput(Throughput::Bytes(SAMPLE_NARINFO.len() as u64));
    g.bench_function("parse", |b| {
        b.iter(|| narinfo::parse(std::hint::black_box(SAMPLE_NARINFO)).unwrap())
    });
    g.finish();
}

fn bench_nixbase32(c: &mut Criterion) {
    let h = b"y197hbjm609zzahjqf9kml96l0vfqz9k";
    let decoded = nixbase32::decode_hash(h).unwrap();
    c.bench_function("nixbase32/decode", |b| {
        b.iter(|| nixbase32::decode_hash(std::hint::black_box(h)).unwrap())
    });
    c.bench_function("nixbase32/encode", |b| {
        b.iter(|| nixbase32::encode_hash(std::hint::black_box(&decoded)))
    });
}

fn bench_varint(c: &mut Criterion) {
    let ids: Vec<u64> = (0..64).map(|i| 1_000_000_000 + i * 37).collect();
    let enc = varint::encode_sorted(&ids);
    let mut g = c.benchmark_group("varint");
    g.throughput(Throughput::Elements(ids.len() as u64));
    g.bench_function("encode64", |b| {
        b.iter(|| varint::encode_sorted(std::hint::black_box(&ids)))
    });
    g.bench_function("decode64", |b| {
        b.iter(|| varint::decode_sorted(std::hint::black_box(&enc)).unwrap())
    });
    g.finish();
}

fn synthetic_record(i: u64) -> ([u8; 20], Vec<u8>) {
    let mut key = [0u8; 20];
    key[..8].copy_from_slice(&i.wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes());
    key[8..16].copy_from_slice(&i.to_le_bytes());
    let refs: Vec<u64> = (0..32).map(|j| i + j * 13).collect();
    (key, varint::encode_sorted(&refs))
}

fn db_options() -> Options {
    let mut block = BlockBasedOptions::default();
    block.set_bloom_filter(10.0, false);
    block.set_block_cache(&Cache::new_lru_cache(256 << 20));
    block.set_data_block_index_type(DataBlockIndexType::BinaryAndHash);
    block.set_data_block_hash_ratio(0.75);
    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.set_compression_type(rocksdb::DBCompressionType::Zstd);
    opts.set_block_based_table_factory(&block);
    opts.set_optimize_filters_for_hits(true);
    opts
}

fn bench_rocksdb(c: &mut Criterion) {
    const BATCH: u64 = 10_000;
    const PRELOAD: u64 = 1_000_000;

    let mut g = c.benchmark_group("rocksdb");
    g.sample_size(20);

    let write_dir = tempfile::tempdir().unwrap();
    let write_db = DB::open(&db_options(), write_dir.path()).unwrap();
    let mut next = 0u64;
    g.throughput(Throughput::Elements(BATCH));
    g.bench_function("batch_write_10k", |b| {
        b.iter(|| {
            let mut wb = WriteBatch::default();
            for i in next..next + BATCH {
                let (key, val) = synthetic_record(i);
                wb.put(key, val);
            }
            next += BATCH;
            write_db.write(wb).unwrap();
        })
    });

    let read_dir = tempfile::tempdir().unwrap();
    let read_db = DB::open(&db_options(), read_dir.path()).unwrap();
    for chunk in (0..PRELOAD).collect::<Vec<_>>().chunks(100_000) {
        let mut wb = WriteBatch::default();
        for &i in chunk {
            let (key, val) = synthetic_record(i);
            wb.put(key, val);
        }
        read_db.write(wb).unwrap();
    }
    read_db.compact_range(None::<&[u8]>, None::<&[u8]>);

    let keys: Vec<[u8; 20]> = (0..PRELOAD).map(|i| synthetic_record(i).0).collect();
    g.throughput(Throughput::Elements(1));
    g.bench_function("point_get_1m", |b| {
        let mut i = 0usize;
        b.iter(|| {
            let v = read_db.get(keys[i * 7919 % keys.len()]).unwrap();
            i += 1;
            assert!(v.is_some());
        })
    });

    g.throughput(Throughput::Elements(256));
    g.bench_function("multi_get_256", |b| {
        let mut i = 0usize;
        b.iter(|| {
            let batch: Vec<_> = (0..256)
                .map(|j| keys[(i + j * 7919) % keys.len()])
                .collect();
            i += 1;
            for r in read_db.multi_get(&batch) {
                assert!(r.unwrap().is_some());
            }
        })
    });
    g.finish();
}

criterion_group!(
    benches,
    bench_parse,
    bench_nixbase32,
    bench_varint,
    bench_rocksdb
);
criterion_main!(benches);
