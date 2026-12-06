# Channel state server: design

Status: draft, rev 1 (2026-12-06). Branch `feature/channel-state-server`.

## Why

On 2026-12-06 the channel scraper failed with `OOM` from the scraper
Dragonfly (`HSETNX youtube:channel:meta:… → Out of memory`). Dragonfly
gives each of its 16 shards `maxmemory / 16`, and every key lives on one
shard. `youtube:channel:low_subs` alone was a 9.4 GiB hash on shard 10,
next to `youtube:creator_map` (2.1 GiB) and `youtube:name_map`
(1.8 GiB), so shard 10 held 15.8 GB against a 4 GiB budget. Dragonfly
then refused every new key that hashed to it (6,543 rejections).

Stop-gap (done): `maxmemory` raised from 64gb to 288gb live and in
`~/docker-compose-dragonfly-hws.yml` on hws. This removes the safety
margin on the host (372 GB RAM, ~105 GB available, swap nearly full)
while `low_subs` grows ~1.5 GB/day.

Channel scrape state is ~27 GiB of Dragonfly's 46 GiB:

| Data | Keys | Memory |
|---|---|---|
| `youtube:channel:meta:<member>` hashes | 54M | 13.4 GiB |
| end-state hashes (`low_subs` 9.4, others ~0.6) | 14 | ~10 GiB |
| `youtube:channel:tiers` + `queue:scheduled:<tier>` | 7 | ~3.5 GiB |

For YouTube and TikTok videos the owner found generic stores
inefficient at this volume and built the purpose-built, disk-backed
backlog-server. Channel state is the same shape of problem: tens to
hundreds of millions of small, fixed records with a few hot access
patterns. A fixed ~96-byte record per channel on disk replaces ~500
bytes of RAM per channel spread over hashes, zsets and JSON.

## Goals

- Move all YouTube channel scrape state out of Dragonfly: per-channel
  meta, tier, scheduled queues and end states.
- Disk-backed from the start: RAM use must not grow with the number of
  channels, apart from a sparse index and the unmerged changes. Target
  scale: up to ~100M channels in phase A, several hundred million in
  phase B, with no redesign between them.
- Keep the scrapers' behaviour: tiers, jittered intervals, weighted
  tier order, back-off, end states, force rescrape, low-subs recheck.
- Each state change that today is one Lua script stays one atomic
  operation.
- Switching back to the Redis implementation is a setting, until the
  Redis keys are deleted.

## Non-goals

- RSS queue state (`rss:youtube:*`, ~5.4 GiB). Phase 2, reusing what
  this builds.
- `youtube:creator_map`, `name_map`, `handle_map`, `channel_country`,
  category counts. They stay in Dragonfly.
- TikTok creator state (`creator_queue.py`).
- Online migration. The channel scraper may stop for the import.

## Anti-goals

- Any change in behaviour or risk for the video backlog-server (3.3B
  entries). Sharing code must not change its file formats or commands.
- Losing acknowledged state on a crash.
- Lower channel scrape throughput than today.

## Constraints

- Production host hws. The free space in VG `data` (~107G) is reserved
  for MongoDB backups, so no new LV. Channel data lives on the existing
  backlog LV `data/backlog` (118G, `/mnt/backlog`), which has 43G used
  and peaked near 81G during video compactions. At 100M channels the
  channel store needs ~11G for the base plus ~11G while a merge writes
  the next generation: ~103G at the combined peak. The server must
  refuse to start a merge without enough free space (and alert), and
  phase B (several hundred million channels) needs more disk, to be
  decided by the owner then.
- Clients are the Python scrapers and tools, speaking RESP, like
  `scrape_exchange/backlog_server_queue.py`.
- The repo is public: no hostnames other than those allowed in
  AGENTS.md, no IPs, no secrets.

## Approaches considered

1. **New "channel" queue kind inside backlog-server.** Least new
   infrastructure, but backlog-server assumes 64-bit IDs and 1-byte
   meta throughout (codec, base, WAL, compaction, terminal filter).
   Generalising it means refactoring the production video store, and
   channel bugs or long merges would stall video scraping.
2. **Separate channel-state server in the same Rust repo, sharing a
   library crate with backlog-server. (Chosen.)** The video store is
   untouched apart from moving generic code into the library; each
   store merges, fails and is tuned on its own. Cost: one more service
   and a one-time crate split.
3. **Generic embedded store (RocksDB/LMDB) behind a thin server.**
   Quickest to write; dropped because generic storage is what proved
   inefficient for videos.

The owner chose approach 2.

## Design

### Repo layout

`backlog-server/` becomes a Cargo workspace:

- `backlog-core` (library): RESP server and parser, segment-file header
  and fsync helpers, WAL segment framing, paced writes
  (`pacing.rs`), metrics plumbing, snapshot/checkpoint helpers.
- `backlog-server` (binary): the video store, unchanged behaviour and
  on-disk formats; it only re-imports what moved.
- `channel-server` (binary): this design.

The crate split is its own first step, merged and deployed for the
video store before any channel code depends on it.

### Identity

Channels are keyed by the 24-character channel ID `UC` + 22 chars,
decoded to a `u128` (22 base64url chars; the last char carries 2 bits,
so 21 × 6 + 2 = 128 bits). Decode must reject IDs that do not
round-trip.

Members that are not channel IDs (handle members in
`queue:unresolved`, `invalid_handle`) are rare: today the unresolved
queue is empty and `invalid_handle` has 3 entries. They stay in
Dragonfly under the current keys; the Python implementation routes
by member prefix (`i:` → server, anything else → Redis).
`promote_to_scheduled` (handle resolved to an ID) removes the handle
member from Redis after the server accepts the channel; a crash in
between leaves a harmless duplicate that the next resolution skips.

### Record

One fixed-width record per channel, ~96 bytes, little-endian. The final
layout is the builder's, from a full inventory of fields written today
(`set_meta`, Lua scripts, `mark` records, `update_parked_record`).
Known fields:

- state (enum, the 14 `ChannelState` values), tier, source (enum: `cli`,
  `discovered_popular`, `migration`, `rss_rebuild`, `discovered_link`,
  `consolidate_external_links`, …), flags (`topic`,
  `subscriber_count_not_public`, force mode `full`/`metadata`),
  force source (enum), listing bucket (tier + status enum), error
  reason code (enum mapped from today's fixed messages: "This channel
  does not exist.", "This channel is not available.", "About page
  scrape failed", "Failed channel tabs: …", "below the minimum
  subscriber count", …).
- u32 epoch-second timestamps: created, state changed, last attempt,
  next due, next full scrape, video IDs enumerated, last not found,
  next retry, last subscriber count missing, force requested, low-subs
  checked, reconciled.
- counts: subscriber (u32), video (u32), view (u64), successful
  scrapes (u16), attempt counters (u8 each: unavailable, not found,
  partial, missing subscriber).

Rare free-form values go in a sparse **extras** table (string key →
small string map, in the change log and merged into its own base file):
`handle`, `moved` target channel ID, `last_partial_error` text that has
no enum code, `note`. `channel_title` in today's `low_subs` records is
dropped: nothing reads it.

Python keeps its API in strings and dicts: the client maps fields to
and from the record, so `get_meta`/`set_meta` callers do not change.
Unknown fields passed to `set_meta` are an error in tests, so a new
field cannot silently vanish.

### Storage

Same pattern as backlog-server:

- **Base generation:** `ids.<gen>` (sorted u128) and `recs.<gen>`
  (parallel fixed records), mmap'd, plus `extras.<gen>`. A sparse
  in-RAM index (every 4,096th ID) bounds a lookup to one page.
- **Delta:** changed records since the base, in RAM, keyed by ID.
- **Change log (WAL):** every mutation is written and fsync'd (group
  commit) before it is applied or acknowledged.
- **Merge:** when the delta passes a size or age threshold, a frozen
  delta is merged with the base into the next generation off the owner
  task, with paced writes, as in backlog-server's compaction.

At 100M channels the base is ~11 GB on disk. RAM is the sparse index
(~0.4 MB per 100M), the delta (bounded by the merge threshold) and
the page cache, which the kernel manages.

### Schedule

Channels recur by tier every N days (jittered), so the schedule is
ordered by due time, not FIFO:

- Per tier, append-only segment files of `(u128 id, u32 due)` entries,
  one file per due **hour** (`sched/<tier>/<hour>.seg`). Intervals are
  days, so hour files with in-file due times are fine.
- Scheduling appends to the due hour's file and sets `next_due` in the
  record. Rescheduling does not delete the old entry: the record is
  the authority, and a popped entry whose due time does not match the
  record's `next_due` (or whose state is no longer `scheduled`) is
  skipped. Merges drop hour files that are fully consumed.
- **Pop:** walks tiers in today's weighted order
  (`_weighted_tier_order`), reads due entries from the oldest hour file
  onwards with a per-tier cursor, and leases what it returns, like
  backlog-server leases. Unacknowledged leases come back after a
  timeout, which replaces `requeue_interrupted` for crashed workers.
- The cursor and leases are persisted the same way backlog-server
  persists its lane cursors.

### Commands

One RESP command per `ChannelScrapeQueue` method that mutates state,
each atomic inside the server (one owner task, as in backlog-server):
enqueue (new / scheduled), pop-due, update-tier (the current
`_UPDATE_TIER_LUA` logic, including the expected-count check), mark,
mark-soft-unavailable, mark-partial, mark-not-found-confirmed,
requeue-with-backoff, retry-missing-subscriber-count, unmark,
force-rescrape, clear-force-rescrape, reap-soft-unavailable,
get/set/delete meta, get-state, count-by-state, count-by-tier, listing
counts, and paged iteration by state (for `iter_parked`, the low-subs
recheck and reconcile). Exact names and argument encoding are the
builder's.

Counts by state, tier and listing bucket are kept incrementally in RAM
and exported as Prometheus metrics, which replaces the
`recount_listing` keys.

### Python side

- `scrape_exchange/backlog_channel_queue.py`: `BacklogChannelScrapeQueue
  (ChannelScrapeQueue)`, the RESP client, next to
  `RedisChannelScrapeQueue`.
- Setting `channel_queue_backend: redis | server` (env
  `CHANNEL_QUEUE_BACKEND`) and `channel_server_dsn` in
  `ChannelScrapeQueueSettings`.
- Code that reaches past the interface into Redis keys must go through
  the interface: `channel_queue_reconcile.py` (61 references),
  `tools/yt_channel_queue.py`, `tools/yt_rss_prune_low_subs.py`,
  `youtube/low_subs_recheck.py`, `queue_admin.py`, `privacy.py`,
  `proxy_health.py`. Callers also use Redis-only helpers that are not
  in the abstract interface: `_k_scheduled` (22 call sites), `_k_state`
  (19), `_k_meta` (14), `_k_unresolved` (12), `_build_queue_keys` (11),
  `_k_tiers` (6), `topic_tier`, `recount_listing`,
  `_tier_for_sub_count`, `get_scrape_progress` (the call in the
  2026-12-06 traceback). Each becomes an interface method or moves
  into the Redis implementation. The builder inventories each use.
- Reconcile: checks that only exist because channel state was spread
  over many Redis keys (meta orphans, multiple states, zset members
  without meta, tier placement) are dropped for the server backend. The
  checks between channel state and RSS state remain and use paged
  iteration.

### Migration

The channel scraper and the channel tools stop; RSS and video scrapers
keep running.

1. An export tool reads every `youtube:channel:meta:i:*` hash, the
   end-state hash records, `tiers` and the scheduled zsets, and writes
   a sorted import file. Conflicts (meta state disagreeing with zset or
   state-hash membership) follow the rules reconcile applies today, and
   are counted and reported.
2. The server's `IMPORT` builds generation 1 and the schedule files
   from it.
3. Verify: counts by state and tier match the Redis counts; a random
   sample of 10,000 channels compares field by field.
4. Set `CHANNEL_QUEUE_BACKEND=server` and start the channel scraper.
5. The Redis keys stay for 14 days for rollback (switching back loses
   changes made since the cutover). After that a cleanup tool deletes
   them, and `maxmemory` goes back down (to a value set from the
   remaining usage).

A dry run against a copy of production data comes before the cutover.

### Operations

- Container `channel-server` on hws, same image as backlog-server,
  compose profile `backlog`, RESP port 6391, metrics port 9397,
  data under `/mnt/backlog/channel` on the existing backlog LV.
- Nightly backup in `files/backlog-backup.sh`, same retention.
- Grafana: state/tier counts, pop rate, lease timeouts, WAL fsync
  latency, merge duration, free space on `/mnt/backlog`.
- Alert when free space on `/mnt/backlog` drops below what the next
  merge of either store needs.
- Alert on Dragonfly `used_memory` above 80 GiB until the Redis keys
  are deleted.

### Testing

- Rust: unit tests for the ID codec, record encode/decode, schedule
  pop with stale entries, every command's state transitions, crash
  recovery (WAL replay), merge.
- Python: the existing `RedisChannelScrapeQueue` behaviour tests run
  against both backends (unittest, a fixture that starts the server
  binary) under `tests/integration`; client field mapping under
  `tests/unit`.
- Load: sustain 5,000 ops/s mixed (pop, update-tier, get-meta) with
  p99 under 5 ms on hws-class hardware with 100M synthetic channels.

## Calls made in this design (not yet confirmed by the owner)

- Handle-keyed members stay in Dragonfly.
- `channel_title` is dropped from `low_subs` records.
- Hour-granularity schedule files with lazy deletion.
- Lease timeout replaces `requeue_interrupted`.
- Port 6391 / 9397.

Decided by the owner: channel data shares the backlog LV; VG free
space is reserved for MongoDB backups.
- 14-day rollback window before deleting the Redis keys.
- Throughput target 5,000 ops/s, p99 < 5 ms.

## Left to the builder

Record byte layout, enum tables, command names and encoding, merge
thresholds, sparse index stride, lease timeout, crate boundaries.
