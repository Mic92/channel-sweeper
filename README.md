# channel-sweeper

Garbage collection for the cache.nixos.org S3 bucket.

The cache has collected 12 years of build artifacts and nobody has ever
deleted anything. channel-sweeper figures out which store paths are
still reachable from NixOS channels and release jobsets, compares that
against the bucket's S3 inventory, and writes a plan you can review
before it touches anything. Dead objects can be archived or deleted.
All state lives in a single local RocksDB, and every step can be
interrupted and resumed.

## How a sweep works

A full run (a "generation") goes through these steps:

```
1. fetch-channels                       new channel bumps -> roots
2. eval-jobsets --import ...            jobset outpaths -> roots
3. walk-closure                         narinfo BFS -> live set
4. plan --inventory-parquet ...         inventory diff -> reviewable plan
5. review the plan summary and audit samples
6. pack --upload-bucket ...             small dead objects -> tar shards
                                        in Deep Archive
7. execute --approve-deletes            archive manifests + delete markers
```

The first five steps only read from public endpoints, so you can run
them from anywhere without credentials for writing. Deletions happen
last, are opt-in via `--approve-deletes`, and only create delete
markers on the versioned bucket, so they can be undone. Before it
deletes anything, `execute` checks that the object was packed into a
shard and that the shard upload was verified. If you really want to
delete without packing, you have to say `--allow-unpacked` explicitly.

`audit`, `restore`, and `status` work at any point in between.

### fetch-channels

Finds all channel releases ever published on releases.nixos.org and
decides which ones to keep as GC roots: every bump from the last two
years, plus the final bump of each versioned release, forever. The
`store-paths.xz` of each kept bump is downloaded once and never again,
since published releases don't change.

```console
$ channel-sweeper fetch-channels --max-bumps 3
INFO 30359 bumps listed, 4482 kept by retention
INFO nixos/15.09-small/nixos-15.09.1262.3727911: 30 outpaths
INFO nixos/15.09/nixos-15.09.1262.3727911: 25523 outpaths
INFO nixos/16.03-small/nixos-16.03.1349.dda40aa8d1: 29 outpaths
INFO stopping after 3 bumps (--max-bumps)
```

### eval-jobsets

Channels only cover what has been released. To also protect builds that
Hydra finished five minutes ago, we evaluate the release jobsets of all
active branches and add their outputs as roots. The evaluation needs a
lot of memory, so it runs on a separate machine:
[`scripts/eval-jobsets.sh`](scripts/eval-jobsets.sh) produces one
outpath list per branch, and `--import` reads it (plain or zstd).

```console
$ scripts/eval-jobsets.sh --out-dir outpaths   # on a 64+ GB machine
$ channel-sweeper eval-jobsets --import outpaths/nixos-unstable.txt.zst --name nixos-unstable
INFO jobset/nixos-unstable: 3 outpaths
```

### walk-closure

The roots are only the top-level store paths. To find everything they
depend on, the walk downloads each narinfo and follows its references,
a few hundred at a time. Every narinfo is fetched exactly once, ever:
they are immutable, so the cache in RocksDB stays valid across
generations, and a later re-run only touches the network for paths it
has never seen. You can kill the walk at any time and it continues
where it left off.

```console
$ channel-sweeper walk-closure --limit 500 --concurrency 128
INFO walk done: 500 fetched, 0 cached, 0 missing; 500 live, 25179 frontier left
```

`--new-generation` starts a fresh liveness computation while keeping
the narinfo cache.

### plan

Streams the daily S3 inventory (about 2 billion rows of parquet)
against the live set and writes the result into the plan: which key,
which action, which reason. Nothing younger than the grace period is
ever planned. The filters let you start small, for example only build
logs older than five years:

```console
$ channel-sweeper plan --inventory-parquet inv/sample.parquet \
    --older-than-days 2000 --max-objects 200000
planned 200000 objects / 2730150467 bytes (0 archived / 0 bytes)
  log: 200000 objects, 2730150467 bytes
live: 0, filtered: 358938, unclassified: 0
```

If you run it in the wrong order, it tells you:

```console
$ channel-sweeper plan --inventory-csv /dev/null
Error: walk not finished: 24928 frontier entries left
```

By default nars of 1 MB and more are planned for Deep Archive and
everything else for deletion. `--archive-threshold` moves that
boundary, and `--no-archive` plans everything for deletion. In that
case there is nothing to pack, so the sweep is just:

```console
$ channel-sweeper plan --inventory-parquet inv/ --no-archive
$ channel-sweeper execute --approve-deletes --allow-unpacked --account ...
```

Since deletes only create delete markers, even this is reversible
until a lifecycle rule expires the noncurrent versions.

### pack

Instead of deleting the small dead objects outright, this downloads
them and writes them into ~4 GB tar shards, which go to Deep Archive.
With `--upload-bucket` each finished shard is uploaded, verified, and
removed locally, so you never need more than one shard of disk. The
database remembers which shard and offset each key ended up at, so a
single object can be recovered later without downloading a whole shard.

```console
$ channel-sweeper pack --limit 20 --shard-size-mb 1 --out-dir shards
packed 20 objects / 50071 bytes into 1 shards (0 missing)
$ tar tf shards/pack-00000.tar | head -1
log/hi4rw1g6m7hak1xzqy38i9xl7jdji849-xonsh-0.9.13.drv
```

### execute

The archive set is too big for individual API calls, so `execute`
writes manifests for S3 Batch Operations and prints the commands to
create the tagging jobs. Two lifecycle rules on the bucket react to the
tags: archive-tagged objects move to Deep Archive, delete-tagged ones
expire. With `--approve-deletes` it also deletes the small objects
directly (DeleteObjects is free), a thousand at a time, and remembers
how far it got. It refuses to run if the roots or live set changed
since the plan was written.

```console
$ channel-sweeper execute --account 080433136561 --out-dir manifests
archive: 0 objects / 0 bytes
delete:  200000 objects / 2730150467 bytes
...
$ head -1 manifests/delete.csv
nix-cache,log/hi4rw1g6m7hak1xzqy38i9xl7jdji849-xonsh-0.9.13.drv
```

### audit

Answers "why is this path alive?" with the chain from a root, or tells
you that it is dead, missing, or unknown.

```console
$ channel-sweeper audit /nix/store/0002lmd46nnxwq56ivxlyqdpv42l8vza-patchelf-0.8
live via channel/nixos/15.09/nixos-15.09.1262.3727911
  0002lmd46nnxwq56ivxlyqdpv42l8vza
```

### restore

Prints the commands to bring a path back: restore the nar from Deep
Archive, copy it back to standard storage, and remove the delete
markers from its metadata.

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

See [GC_PLAN.md](GC_PLAN.md) for what the different cleanup variants
cost.

## License

MIT
