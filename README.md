# channel-sweeper

Garbage collection for the cache.nixos.org S3 bucket.

Computes the store paths reachable from historical channel releases and
current release jobsets, diffs them against the daily S3 inventory, and
writes a reviewable plan before anything is touched. Dead objects are
tagged for lifecycle rules that move large nars to Deep Archive and
delete small metadata. All state lives in one local RocksDB and every
phase is resumable.

## Workflow

```
fetch-channels -> eval-jobsets -> walk-closure -> plan -> execute
```

`audit`, `restore`, and `status` work at any point. Nothing below
writes to AWS. `execute` and `restore` print `aws` commands for the
operator to review and run.

### fetch-channels

Lists channel bumps on releases.nixos.org, applies retention (all bumps
of the last two years, plus the final bump of every versioned release
forever), downloads each kept `store-paths.xz` once, and seeds the walk
frontier.

```console
$ channel-sweeper fetch-channels --max-bumps 3
INFO 30359 bumps listed, 4482 kept by retention
INFO nixos/15.09-small/nixos-15.09.1262.3727911: 30 outpaths
INFO nixos/15.09/nixos-15.09.1262.3727911: 25523 outpaths
INFO nixos/16.03-small/nixos-16.03.1349.dda40aa8d1: 29 outpaths
INFO stopping after 3 bumps (--max-bumps)
```

### eval-jobsets

Imports outpaths from a `nix-eval-jobs` run on another machine. Covers
builds not yet referenced by any channel bump.
[`scripts/eval-jobsets.sh`](scripts/eval-jobsets.sh) discovers the
active branches, evaluates their release jobsets, and writes one
zstd-compressed list per branch. Plain and zstd files are both accepted.

```console
$ scripts/eval-jobsets.sh --out-dir outpaths   # on a 64+ GB machine
$ channel-sweeper eval-jobsets --import outpaths/nixos-unstable.txt.zst --name nixos-unstable
INFO jobset/nixos-unstable: 3 outpaths
```

### walk-closure

Parallel BFS over narinfo references. Narinfos are cached forever, 404s
are negative-cached, bitmaps are checkpointed atomically. Safe to kill
at any time.

```console
$ channel-sweeper walk-closure --limit 500 --concurrency 128
INFO walk done: 500 fetched, 0 cached, 0 missing; 500 live, 25179 frontier left
```

`--new-generation` resets the live sets but keeps the narinfo cache. A
monthly re-walk touches the network only for never-seen paths.

### plan

Streams the inventory parquet against the live sets. Filters partition
the dead set, so the first execute can target a small slice of ancient
objects. Any subset of the dead set is safe to plan.

```console
$ channel-sweeper plan --inventory-parquet inv/sample.parquet \
    --older-than-days 2000 --max-objects 200000
planned 200000 objects / 2730150467 bytes (0 archived / 0 bytes)
  log: 200000 objects, 2730150467 bytes
live: 0, filtered: 358938, unclassified: 0
```

Planning refuses an unfinished walk or an empty live set:

```console
$ channel-sweeper plan --inventory-csv /dev/null
Error: walk not finished: 24928 frontier entries left
```

### execute

Writes S3 Batch Operations tagging manifests from the plan. A
fingerprint over roots and live set rejects plans whose inputs changed.

```console
$ channel-sweeper execute --account 080433136561 --out-dir manifests
archive: 0 objects / 0 bytes
delete:  200000 objects / 2730150467 bytes
...
$ head -1 manifests/delete.csv
nix-cache,log/hi4rw1g6m7hak1xzqy38i9xl7jdji849-xonsh-0.9.13.drv
```

Two tag-filtered lifecycle rules on the bucket do the rest:
`sweeper:action=archive` transitions to Deep Archive,
`sweeper:action=delete` expires into a delete marker.

### pack

Instead of deleting the small dead objects outright, pack them into tar
shards for Deep Archive. The index (key to shard and offset) lives in
the sweeper database, so single objects can be recovered with a ranged
restore.

```console
$ channel-sweeper pack --limit 20 --shard-size-mb 1 --out-dir shards
packed 20 objects / 50071 bytes into 1 shards (0 missing)
$ tar tf shards/pack-00000.tar | head -1
log/hi4rw1g6m7hak1xzqy38i9xl7jdji849-xonsh-0.9.13.drv
```

### audit

```console
$ channel-sweeper audit /nix/store/0002lmd46nnxwq56ivxlyqdpv42l8vza-patchelf-0.8
live via channel/nixos/15.09/nixos-15.09.1262.3727911
  0002lmd46nnxwq56ivxlyqdpv42l8vza
```

### restore

```console
$ channel-sweeper restore 0002lmd46nnxwq56ivxlyqdpv42l8vza
# restore nar from Deep Archive (bulk, <=48h), then:
aws s3api restore-object --bucket nix-cache --key nar/1j0sha19...a7x9.nar.xz \
    --restore-request 'Days=7,GlacierJobParameters={Tier=Bulk}'
...
```

### status

```console
$ channel-sweeper status
roots:      20 (296722 outpaths)
interned:   295621
visited:    500
live:       500
frontier:   25179
planned:    200000
```

## Building

```console
$ nix develop -c cargo build --release
$ nix develop -c cargo test
```

Benchmarks: `benches/micro.rs` (parse, base32, varint, RocksDB),
`src/bin/bench-storage.rs` (record layout), `src/bin/bench-fetch.rs`
(bounded live fetch).

## License

MIT
