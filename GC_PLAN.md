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

## Scenarios

### A. Do nothing

$5,000/month, growing with every channel bump. Intelligent-Tiering has
already moved cold data to its cheapest tier ($4/TB). It can never
delete anything and charges monitoring rent per object forever.

### B. Archive only

Move the archive set to Deep Archive. Nar bytes remain restorable
indefinitely (bulk restore, up to 48 h, $2.50/TB). Deep Archive objects
reject reads, so the narinfo/ls of each archived nar gets a delete
marker in the same generation: clients see a clean cache miss instead
of a failing nar download. Tagging selects the objects: a
lifecycle rule cannot target a key list, so a Batch job tags the
archive set, the rule transitions it, and a second Batch job removes
the tags afterwards (tag storage would otherwise rent ~$27/month).

| | |
|---|---|
| One-time | ~$2,650 (tag $250 + transition $2,100 + untag $250 + walk GETs $40) |
| Saves | ~$1,600/month (storage $1,500 + monitoring $100) |
| Payback | ~6 weeks |
| Risk | none: wrongly archived object = slow restore, not loss |

### C. Archive + delete markers

Scenario B plus deleting the delete set via free DeleteObjects calls.
On the versioned bucket a delete creates a delete marker: clients see
clean cache misses, but the bytes stay as noncurrent versions. This
assumes no noncurrent-version expiry, so everything remains recoverable
and the small-object storage keeps billing until scenario F.

| | |
|---|---|
| One-time | ~$2,650 (same as B, DeleteObjects is free and needs no tagging) |
| Saves | ~$1,600/month (same as B, bytes are hidden but still stored) |
| Risk | none, everything recoverable |

### D. Full delete

Expire the noncurrent versions behind the delete markers (and possibly
delete the archive set instead of transitioning it). Only this step
destroys bytes.

| | |
|---|---|
| Saves on top of C | ~$800/month (small-object storage $400 + monitoring $400) |
| Also deleting the archive set | further ~$500/month, skips the $2,100 transition |
| Risk | permanent, no recovery after the expiry runs |

### E. Pack small objects into archives

Download the delete set, pack it into ~4 GB tar shards by hash prefix,
upload the shards straight to Deep Archive, delete the originals. An
index (key to shard and offset) lives in the sweeper database. Ranged
restores can recover single objects without thawing a whole shard.

| | |
|---|---|
| One-time | ~$750 (GETs $560 + EC2 days + uploads) |
| Saves | ~$2,400/month (as D) minus $40/month DA storage |
| Risk | none for bytes, but the packing pipeline is new code |

### F. Delete without archiving

Same reachability walk and plan as D, but the big nars are deleted like
everything else instead of transitioning to Deep Archive.

| | |
|---|---|
| One-time | ~$40 (walk GETs only, no tagging, no transition) |
| Saves on top of D | ~$500/month Deep Archive storage |
| Risk | dead nar bytes unrecoverable once the expiry runs |

## Summary

| Scenario | One-time | Monthly after | Bill after |
|---|---|---|---|
| A. nothing | $0 | $0 saved | $5,000 |
| B. archive only | ~$2,650 | ~$1,600 saved | ~$3,400 |
| C. B + delete markers | ~$2,650 | ~$1,600 saved | ~$3,400 |
| D. C + expiry | ~$2,650 | ~$2,400 saved | ~$2,600 |
| E. D + packed archives | ~$3,400 | ~$2,360 saved | ~$2,650 |
| F. delete, no archive | ~$40 | ~$2,900 saved | ~$2,100 |
