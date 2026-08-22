# GC scenarios and costs for cache.nixos.org

Numbers as of August 2026. Volumes come from the current bill and a
1% inventory sample, rates from the AWS pricing page. Everything is
napkin math with roughly +/-30% error bars.

## Current state

| | |
|---|---|
| Objects | ~1.9 billion |
| Volume | ~650 TB (Intelligent-Tiering, mostly Archive-Instant) |
| Storage bill | ~$5,000/month, growing |
| Older than 2 years | ~69% of nar bytes, ~75% of objects |

Estimated dead sets (unreachable from any channel of the last 2 years
plus final release bumps, older than 2 years):

| Set | Objects | Bytes |
|---|---|---|
| nars >= 1 MB ("archive set") | ~42 M | ~450-550 TB |
| nars < 1 MB + narinfo/ls/log ("delete set") | ~1.4 B | ~40 TB |

## Verified rates (us-east-1)

| Rate | Value |
|---|---|
| Intelligent-Tiering Frequent / Archive-Instant | $23 / $4 per TB/month |
| IT monitoring fee (objects >= 128 KB) | $2.50 per M objects/month |
| Deep Archive storage | $0.99 per TB/month |
| Lifecycle transition to Deep Archive | $0.05 per 1,000 objects |
| DELETE requests | free |
| Batch Operations + PUT tagging | ~$6 per M objects |
| Bulk restore from Deep Archive | $2.50 per TB, up to 48 h |

## Two decisions

Every sweep makes the same two independent choices. All variants use
the same reachability walk and plan, clients always see clean cache
misses, and "keep" always means Deep Archive.

**Decision 1: dead nars >= 1 MB (~42 M objects, ~500 TB)**

| Choice | One-time | Costs after | Recovery |
|---|---|---|---|
| keep in Deep Archive | ~$2,600 (tag + transition + untag) | ~$500/month | bulk restore, 48 h |
| delete | $0 | $0 | none |

Keeping needs tagging: a lifecycle rule cannot target a key list, so a
Batch job tags the set, the rule transitions it, and a second job
removes the tags.

**Decision 2: dead small objects (~1.4 B objects, ~40 TB)**

| Choice | One-time | Costs after | Recovery |
|---|---|---|---|
| hide only (delete markers, no expiry) | $0 | ~$800/month unchanged | trivial, remove marker |
| pack to Deep Archive, then delete | ~$750 (GETs + EC2 days) | ~$40/month | ranged restore from tar shard |
| delete | $0 | $0 | none |

Deletes are free DeleteObjects calls. Packing downloads the set once
and writes ~4 GB tar shards to Deep Archive with a key-to-shard index
in the sweeper database.

## Combinations

Baseline: ~$5,000/month, growing. Walk one-time cost (~$40) included.

| Nars >= 1 MB | Small objects | One-time | Bill after |
|---|---|---|---|
| - | - (do nothing) | $0 | $5,000 |
| keep | hide only | ~$2,650 | ~$3,400 |
| keep | pack | ~$3,400 | ~$2,650 |
| delete | delete | ~$40 | ~$2,100 |
