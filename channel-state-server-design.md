# Channel state server: design

Status: draft, rev 2 (2026-12-06), after Hermes design review round 1
(22 findings, task 01M95B4NZJZ3RVVW4A23KTKJ0S). Branch
`feature/channel-state-server`. "Rn" below refers to review finding n.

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
hundreds of millions of small records with a few hot access patterns.
A fixed record plus a small variable part per channel on disk replaces
~500 bytes of RAM per channel spread over hashes, zsets and JSON.

## Goals

- Move all YouTube channel scrape state out of Dragonfly: per-channel
  meta, tier, scheduled queues and end states.
- Disk-backed from the start: RAM use must not grow with the number of
  channels, apart from a sparse index and the bounded unmerged changes.
  Target scale: up to ~100M channels in phase A, several hundred
  million in phase B, with no redesign between them.
- Keep the scrapers' behaviour exactly: tiers, jittered intervals,
  weighted tier order, back-off, end states, force rescrape, listing
  resume, low-subs recheck, topic detection, privacy classification.
- Each state change that today is one Lua script stays one atomic
  operation with the same return contract.
- Switching back to the Redis implementation is a setting, until the
  Redis keys are deleted.

## Non-goals

- RSS queue state (`rss:youtube:*`, ~5.4 GiB). Phase 2, reusing what
  this builds.
- Keys that stay in Dragonfly: `youtube:creator_map`, `name_map`,
  `handle_map`, `channel_country`, category counts,
  `youtube:channel:low_subs_released` (R19), and handle-keyed members
  (see Identity).
- TikTok creator state (`creator_queue.py`).
- Online migration. The channel scraper may stop for the import.

## Anti-goals

- Any change in behaviour or risk for the video backlog-server (3.3B
  entries). Sharing code must not change its file formats, commands,
  replies or release profile.
- Losing acknowledged state on a crash; a channel that is scheduled but
  can never be popped; one channel handed to two workers.
- Lower channel scrape throughput than today.
- Video or RSS scrapers silently classifying channels differently
  (privacy, tiering) because channel meta moved (R5).

## Constraints

- Production host hws. The free space in VG `data` (~107G) is reserved
  for MongoDB backups: no new LV. Channel data lives under
  `/mnt/backlog/channel` on the existing backlog LV `data/backlog`
  (118G; 43G used; ~81G peak during video compactions). See Disk.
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
   library crate with backlog-server. (Chosen by the owner.)** The
   video store is untouched apart from moving generic code into the
   library; each store merges, fails and is tuned on its own. Cost: one
   more service and a one-time crate split.
3. **Generic embedded store (RocksDB/LMDB) behind a thin server.**
   Dropped: generic storage is what proved inefficient for videos.

## Design

### Repo layout and the crate split

`backlog-server/` becomes a Cargo workspace:

- `backlog-core` (library): RESP server and parser, segment-file header
  and fsync helpers, WAL segment framing, paced writes (`pacing.rs`),
  metrics plumbing, snapshot/checkpoint helpers.
- `backlog-server` (binary): the video store, same behaviour, formats
  and replies; it only re-imports what moved.
- `channel-server` (binary): this design.

The split is its own first step, merged and deployed for the video
store before any channel code depends on it. Requirements (R8, R18):

- `[profile.release]` (`panic = "abort"`, `debug = 1`) moves to the
  workspace root `Cargo.toml`; member profiles are ignored. A test
  builds the release binary and checks that a panic aborts the process.
- A golden compatibility test: a data directory produced by the
  pre-split binary is checked in (small), opened by the post-split
  binary and driven through a command transcript (add, pop, complete,
  mark, bump, snapshot, import, INFO, error replies), asserting
  identical replies and byte-identical files after compaction.

### Identity

Channels are keyed by the 24-character channel ID `UC` + 22 chars,
decoded to a `u128` (21 × 6 + 2 bits; the last char has 4 valid
values). Encode(decode(id)) must equal id. IDs that fail (today's
`_CHANNEL_ID_RE` accepts all 64 chars in the last position) are
counted at export and stay in Redis in a quarantine report; they are
not imported (R22).

Handle-keyed members (`queue:unresolved` is empty today;
`invalid_handle` has 3) stay in Dragonfly under the current keys. The
Python client routes by member prefix: `i:` → server, anything else →
Redis. `promote_to_scheduled` removes the handle member from Redis
after the server accepts the channel; a crash between leaves a
duplicate that the next resolution skips.

### Data per channel

Two parts, both keyed by the u128 ID.

**Fixed record**, ~96 bytes, little-endian, with a layout version in
the base header and a rebuild path for layout changes (R22):

- enums: state (14 `ChannelState` values), tier (u8), source (`cli`,
  `discovered_popular`, `migration`, `rss_rebuild`, `discovered_link`,
  `consolidate_external_links`, …), force mode (`full`/`metadata`),
  force source, listing bucket status, error reason code (from today's
  fixed messages), reconcile reason (R6).
- flags: `topic`, `subscriber_count_not_public`, `progress_tracked`
  (R3: when clear, `successful_scrapes` is reported as absent, which
  keeps the three-way meaning of `awaiting_first_full_scrape` /
  `get_scrape_progress`: absent + `last_attempt_at` = pre-tracking,
  absent = never scraped, `0` = never scraped, `>0` = scraped).
- u32 epoch-second timestamps (0 = absent): created, state changed,
  last attempt, next due, next full scrape, video IDs enumerated, last
  not found, next retry, last subscriber count missing, force
  requested, low-subs checked, reconciled.
- counts: subscriber (u32), video (u32), view (u64), successful scrapes
  (u16), attempt counters (u8 each: unavailable, not found, partial,
  missing subscriber), retries done (u8, R4). Each has an "absent"
  encoding where today's code distinguishes missing from 0.

**Variable part** ("blobs"): a per-channel map of short string fields,
stored in its own files with the same delta/merge cycle as the
records (R2, R4, R13). Fields: `listing_resume` (JSON of per-tab
continuation tokens, rewritten on every listing checkpoint),
`handle`, `name`, `channel_title`, `channel_handle`, `redirected_to`,
`moved_to`, `note`, `last_error` / `last_partial_error` text without
an enum code. `channel_title` is kept for parked channels:
`cmd_requeue_topic` reads it to detect topic channels (R4). Size cap
per channel (e.g. 4 KiB) with a distinct error above it.

The builder inventories every field written today (`set_meta`, all Lua
scripts, `mark` records, `update_parked_record`, `LISTING_RESUME_FIELD`)
and assigns each to the record or the blobs. A test fails when a field
written by the Python code has no mapping.

`set_meta` / `delete_meta` reject `state`, `tier` and `next_due`: those
change only through the state commands, which keep the schedule
consistent (R6). The reconcile code that writes them today
(`_ensure_meta_state`, `_schedule_channel`, `_tier_for_channel`) uses
the state commands instead.

### Storage

- **Partitioned base.** The ID space is split into 256 partitions by
  the top 8 bits. Each partition has its own generation files:
  `ids.<gen>` (sorted u128), `recs.<gen>` (parallel fixed records),
  `blobs.<gen>`, mmap'd, with a sparse in-RAM index (every 4,096th ID).
  A merge rewrites only partitions with changes, one at a time, so the
  transient extra disk is one partition (~1/256 of the store), not a
  whole second copy.
- **Delta.** Changed records and blobs since the base, in RAM.
- **Change log (WAL).** Every mutation is one WAL entry, fsync'd by
  group commit before it is applied or acknowledged. One entry carries
  the record change, the blob change and the schedule append, so they
  are durable together (R10). On startup the WAL is replayed into the
  delta and re-applies the schedule appends idempotently.
- **Back-pressure (R7).** Hard caps on delta RAM (e.g. 2 GiB) and WAL
  size (e.g. 4 GiB). Past a soft threshold a merge starts. At the hard
  cap the server rejects mutating commands with `-BUSY store full`
  and reads keep working. The Python client raises a distinct
  `ChannelStoreFull`; workers treat it like today's rate-limit back-off
  (sleep, counted in `worker_sleep_seconds` and a new failure reason),
  and nothing is dropped. Metrics and an alert cover both caps.
- **Counts (R16).** Counts by state, tier and listing bucket are stored
  in each partition's base header and updated in RAM by the same
  command that changes the record. On startup they are the sum of the
  headers plus WAL replay: no full scan. `count_by_state`,
  `count_by_tier` and `count_listing` stay readable over RESP (the
  channel scraper sets its per-tier gauges from them).

### Schedule

Channels recur by tier every N days (jittered), but retries, force
rescrapes, unmarks, interrupted scrapes and lease expiry schedule for
now or the past (R1). So:

- Every scheduled due time is clamped: `due = max(due, now)`.
- Per tier, append-only segment files of `(u128 id, u32 due, u8 tier)`
  entries, one file per due **hour** (`sched/<tier>/<hour>.seg`), plus
  a per-tier **due-now** segment that takes every entry whose hour is
  at or before the tier cursor's hour. Pop reads the due-now segment
  first, then the hour files from the cursor. The due-now segment is
  never pruned while it has unread entries.
- The record is the authority. A popped entry is valid only when the
  record's state is `scheduled`, its tier matches and its `next_due`
  equals the entry's due; anything else is skipped (lazy deletion).
- **Duplicates (R11).** Two entries can match (same due set twice).
  Pop skips IDs that already have a live lease and dedupes within the
  batch, so a channel is never handed out twice.
- **Enqueue NX (R21).** `enqueue_scheduled` sets `next_due` and appends
  only when the channel is absent or not scheduled; re-discovering a
  scheduled channel is a no-op, as `ZADD NX` is today.
- **Leases.** Pop leases what it returns (in RAM, as in backlog-server).
  The persisted per-tier cursor never moves past the oldest unresolved
  lease, so a restart re-reads the un-acked tail (R10). Lease expiry
  re-checks the record before requeueing: if the worker already
  committed a new `next_due`, nothing is requeued (R11).
  `requeue_interrupted` stays as an explicit, idempotent release-lease
  command used on graceful shutdown; the timeout only covers crashes
  (R11).
- **Tier order (R14).** Weights and the RNG stay in the client
  (`channel_priority_weights`, `_weighted_tier_order`). The pop command
  takes the tier order for this call as an argument and walks tiers in
  that order. Changing the weights stays a client setting.
- Merges delete hour files that are fully consumed and behind every
  cursor.

### Commands

One RESP command per mutating `ChannelScrapeQueue` method, executed by
the single owner task, so each is atomic. Each Lua script is ported
1:1, including every branch and the return value the client relies on
(R12):

- update-tier: expected-count check; the missing-subscriber branch
  (back-off `min(base * 2^attempts, catch-all interval)`, move a
  never-counted channel to the catch-all tier, after
  `channel_unpublished_subscriber_retries` set
  `subscriber_count_not_public` and clear `force_*`, otherwise set
  force mode/source, increment `missing_subscriber_attempts`, set
  `last_subscriber_count_missing_at`, clear unavailable/partial
  counters); returns `{1, schedule_interval, missing_after,
  not_public}`.
- mark-partial: returns -1 (superseded), 0 (retries used up, caller
  treats it as success), 1 (rescheduled).
- mark-soft-unavailable: counter, hard threshold, `retries_done`.
- reap-soft-unavailable: the `next_retry_at <= now` predicate runs in
  the server (today it is read client-side and raced).
- mark, unmark, force-rescrape, clear-force-rescrape,
  requeue-with-backoff, retry-missing-subscriber-count,
  mark-not-found-confirmed, requeue-interrupted, enqueue
  (new/scheduled), pop-due, get/set/delete meta, get-state, counts.
- Reads for other scrapers: `MGETMETA <fields> <id>...` (batch).
- **Paged iteration by state** with filters, replacing `iter_parked`'s
  whole-state list (R17): `ITERSTATE <state> <cursor> <count>
  [CHECKED_BEFORE <ts>] [FIELDS …]`. The ABC's `iter_parked` becomes an
  async iterator. The low-subs recheck keeps a top-N heap (its
  `limit`) for "never checked first, largest count first", so memory
  is bounded by the limit, not by 26M entries. The client builds the
  record dict `parse_low_subs_entries` expects.
- **Search (R13).** `SEARCHMETA <field> <pattern> <cursor> <count>`: a
  full scan of the requested fields (handle, channel ID, name), with
  the cost documented; `yt_channel_queue search` keeps working.

`_FIX_UNPUBLISHED_LUA` is dead code and is not ported (R20).

### Python side

- `scrape_exchange/backlog_channel_queue.py`:
  `BacklogChannelScrapeQueue(ChannelScrapeQueue)`, the RESP client.
  It also holds a Redis client for what stays in Dragonfly (handle
  members, `low_subs_released`), behind interface methods such as
  `mark_low_subs_released` (R19).
- Settings in `ChannelScrapeQueueSettings`: `channel_queue_backend:
  redis | server` (env `CHANNEL_QUEUE_BACKEND`) and
  `channel_server_dsn`.
- `ChannelStateReader`: a small read-only client (`MGETMETA`) for
  callers that have no channel queue (R5, R20): `privacy.py`
  (`lookup_channel_privacy`, used by the video scraper for privacy
  classification and the RSS scraper for tiering) and
  `tools/yt_rss_prune_low_subs.py`. These scrapers get
  `CHANNEL_SERVER_DSN` and the same backend switch. No Redis cache of
  channel meta is kept: that would bring the memory back.
- Code that reaches past the interface (`queue._k_scheduled` 22 call
  sites, `_k_state` 19, `_k_meta` 14, `_k_unresolved` 12,
  `_build_queue_keys` 11, `_k_tiers` 6, `queue._redis`, `topic_tier`,
  `recount_listing`, `_tier_for_sub_count`, `get_scrape_progress`) goes
  through interface methods or moves into the Redis implementation.
  Files: `channel_queue_reconcile.py`, `tools/yt_channel_queue.py`,
  `tools/yt_channel_scrape.py`, `youtube/low_subs_recheck.py`,
  `youtube/privacy.py`, `tools/yt_rss_prune_low_subs.py`,
  `tools/yt_video_scrape.py`, `tools/yt_rss_scrape.py`. The builder
  greps for every `queue._` use and every literal channel key.
- Reconcile: checks that exist only because channel state was spread
  over Redis keys (meta orphans, multiple states, zset members without
  meta, tier placement) are dropped for the server backend. Checks
  between channel state and RSS state remain and use `ITERSTATE`.

### Migration

The channel scraper and channel tools stop; RSS and video scrapers keep
running and keep reading Redis until step 5.

1. **Export** reads every `youtube:channel:meta:i:*` hash, the
   end-state records, `tiers` and the scheduled zsets, and writes a
   sorted import file. Conflict rules (R9):

   | Case | Rule |
   |---|---|
   | meta state vs. end-state hash membership disagree | meta state wins; count |
   | meta `scheduled`, in a zset | due = zset score |
   | meta `scheduled`, in no zset | due = now + random(0, tier interval); count |
   | in a zset, no meta hash | import as scheduled with zset due, minimal record; count |
   | in several states/zsets | meta wins; earliest due; count |
   | ID fails decode round trip | not imported; quarantine report |
   | `successful_scrapes` absent | `progress_tracked` clear (R3) |

2. `IMPORT` builds generation 1 and the schedule files.
3. **Verify**: counts by meta state and tier from a Redis scan of the
   meta hashes (not zset/hash cardinalities) equal the server's counts
   minus quarantined IDs; zset deltas are reported as their own class
   (R9). A random sample of 10,000 channels compares field by field,
   including `listing_resume` and `channel_title`.
4. Set `CHANNEL_QUEUE_BACKEND=server` on the channel scraper, the video
   and RSS scrapers and the tools; start the channel scraper.
5. The Redis keys stay 14 days for rollback (switching back loses
   changes since cutover). Then a cleanup tool deletes them and
   `maxmemory` comes back down, set from the remaining usage.

A dry run against a copy of production data comes before the cutover.

### Disk (R15)

Per channel, estimated:

| File | Bytes per channel |
|---|---|
| `ids` | 16 |
| `recs` | ~96 |
| `blobs` (titles/handles for ~half; `listing_resume` for few) | ~40 |
| schedule entries (scheduled half, with some duplicates) | ~20 |
| **total** | **~170** |

| Channels | Store | Merge transient | WAL cap | Peak |
|---|---|---|---|---|
| 54M (today) | ~9 GB | <0.1 GB | 4 GB | ~13 GB |
| 100M | ~17 GB | <0.1 GB | 4 GB | ~21 GB |

With the video store's ~81G peak, the LV peaks near 102G of 118G at
100M channels. The nightly snapshot hard-links only partition files,
so it pins at most the partitions merged since the backup started.
Each server keeps a static free-space reserve (configured, sized for
the other store's merge): a merge or snapshot that would cut into the
reserve waits, and alerts. Phase B (hundreds of millions of channels)
needs more disk than this LV has; that is the owner's decision then.

### Operations

- Container `channel-server` on hws, same image as backlog-server,
  compose profile `backlog`, RESP port 6391, metrics port 9397, data
  under `/mnt/backlog/channel`.
- Nightly backup in `files/backlog-backup.sh`, same retention.
- Grafana: state/tier counts, pop rate, lease timeouts and releases,
  WAL fsync latency, merge duration, delta/WAL fill vs caps, free space
  on `/mnt/backlog`.
- Alert on Dragonfly `used_memory` above 80 GiB until the Redis keys
  are deleted.

### Testing

- Rust: ID codec (including invalid last chars), record and blob
  encode/decode, schedule pop with stale and duplicate entries, each
  command's branches and return values against the Lua scripts,
  crash recovery (pop, kill -9, restart, exactly-one delivery; WAL
  replay of record + schedule), merge, back-pressure.
- Due-now paths (R1): force-rescrape, unmark (score 0), unmark
  `--due-now`, reap, requeue-interrupted and lease expiry, each
  followed by a pop that returns the channel.
- Crate split: release-profile panic test and the golden video-store
  compatibility test (R8, R18).
- Python: a backend-parameterised behaviour test mixin, run against
  `RedisChannelScrapeQueue` (fakeredis, `tests/unit`) and against
  `BacklogChannelScrapeQueue` with the server binary
  (`tests/integration`). The existing fakeredis tests that inspect
  Redis keys stay Redis-only (R18). Field-mapping and
  `ChannelStateReader` tests under `tests/unit`.
- Load: 5,000 ops/s mixed (pop, update-tier, get-meta) with p99 under
  5 ms on hws-class hardware with 100M synthetic channels.

## Decided by the owner

- Approach 2 (separate server, shared crate).
- Disk-backed from the start.
- The channel scraper may stop for the migration.
- Channel data shares the backlog LV; VG free space is reserved for
  MongoDB backups.

## Calls made in this design (not yet confirmed by the owner)

- Handle-keyed members and `low_subs_released` stay in Dragonfly.
- Partitioned base (256 partitions) to avoid a full second copy during
  merges.
- Hour schedule files plus a due-now segment, lazy deletion.
- Back-pressure: reject writes at the caps; workers back off.
- Video and RSS scrapers read channel meta from the server through
  `ChannelStateReader`, not a Redis cache.
- Port 6391 / 9397; 14-day rollback window.
- Throughput target 5,000 ops/s, p99 < 5 ms.

## Left to the builder

Record byte layout, enum tables, command names and encoding, merge
thresholds, cap sizes, sparse index stride, lease timeout, blob size
cap, crate boundaries.
