# Channel state server: design

Status: draft, rev 3 (2026-12-06). Branch `feature/channel-state-server`.
Revised after two Hermes design reviews: round 1 (task
01M95B4NZJZ3RVVW4A23KTKJ0S, findings R1–R22) and round 2 (task
01M95BRVBXDWRT2N0931T45ZKW, findings S1–S23). Markers point to the
finding a passage answers.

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

- Move all YouTube channel scrape state for channel-ID members out of
  Dragonfly: per-channel meta, tier, scheduled queues and end states.
- Disk-backed from the start: RAM use must not grow with the number of
  channels, apart from a sparse index, the bounded unmerged changes and
  the near-term schedule heap. Target scale: up to ~100M channels in
  phase A, several hundred million in phase B, with no redesign.
- Keep the scrapers' behaviour exactly: tiers, jittered intervals,
  weighted tier order, back-off, no-respawn tiers, end states, force
  rescrape, listing resume, low-subs recheck, topic detection, privacy
  classification, RSS tiering.
- Each state change that today is one Lua script or MULTI stays one
  atomic operation with the same return contract.
- Switching back to the Redis implementation is a setting, until the
  Redis data is deleted.

## Non-goals

- RSS queue state (`rss:youtube:*`, ~5.4 GiB). Phase 2, reusing what
  this builds.
- What stays in Dragonfly: `youtube:creator_map`, `name_map`,
  `handle_map`, `channel_country`, category counts,
  `youtube:channel:low_subs_released` (R19), and every handle-keyed
  (`h:`) member with its meta, queue and end-state entries (S16).
- TikTok creator state (`creator_queue.py`).
- Online migration. The channel scraper may stop for the import.

## Anti-goals

- Any change in behaviour or risk for the video backlog-server (3.3B
  entries). Sharing code must not change its file formats, commands,
  replies or release profile.
- Losing acknowledged state on a crash or a restore; a channel that is
  scheduled but can never be popped; a no-respawn channel scraped
  again; one channel handed to two workers.
- Lower channel scrape throughput than today.
- Video or RSS scrapers classifying channels differently (privacy,
  tiering) because channel state moved (R5, S9), apart from the one
  deliberate change below (S7, decided by the owner).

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
   meta throughout. Generalising it means refactoring the production
   video store, and channel bugs or long merges would stall video
   scraping.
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
  and fsync helpers, WAL segment framing, paced writes, metrics
  plumbing, snapshot helpers.
- `backlog-server` (binary): the video store, same behaviour, formats
  and replies.
- `channel-server` (binary): this design.

The split is its own first step, merged and deployed for the video
store before any channel code depends on it (R8, R18):

- `[profile.release]` (`panic = "abort"`, `debug = 1`) moves to the
  workspace root `Cargo.toml`. A test builds the release binary and
  checks that a panic aborts the process.
- Golden compatibility test: a small data directory produced by the
  pre-split binary is checked in, opened by the post-split binary and
  driven through a command transcript (add, pop, complete, mark, bump,
  snapshot, import, INFO, error replies), asserting identical replies
  and byte-identical files after compaction.

### Identity and routing

Channels are keyed by the 24-character channel ID `UC` + 22 chars,
decoded to a `u128` (21 × 6 + 2 bits; the last char has 4 valid
values). Encode(decode(id)) must equal id; IDs that fail are counted
at export, not imported, and listed in a quarantine report (R22).

Routing (S16): `BacklogChannelScrapeQueue` holds an embedded
`RedisChannelScrapeQueue`. Every method called with an `h:` member
(enqueue_unresolved, pop_unresolved, mark, unmark, force_rescrape,
get/set/delete meta, get_state, in_state, search) goes to the embedded
Redis queue, unchanged. `i:` members go to the server.
`promote_to_scheduled` (handle resolved to an ID) is the one crossing:
it reads the `h:` meta from Redis, sends the carried-over fields
(today's lines 1311–1345 of `channel_scrape_queue.py`) in one
`ENQUEUE` to the server, then removes the `h:` member from Redis; a
crash between leaves a duplicate that the next resolution skips.
`count_by_state` adds the Redis-side counts (PENDING_RESOLUTION, `h:`
members in terminal states) to the server's.

### Data per channel

Two parts, both keyed by the u128 ID.

**Fixed record**, ~112 bytes, little-endian, with a layout version in
each partition's base header and a rebuild path for layout changes
(R22):

- enums: state (14 `ChannelState` values), tier (u8), source, force
  mode (`full`/`metadata`), force source, listing bucket status, error
  reason code (mapped from today's fixed messages), reconcile reason
  (R6).
- flags: `topic`, `subscriber_count_not_public`, `progress_tracked`
  (R3: when clear, `successful_scrapes` reads as absent, keeping the
  four cases of `awaiting_first_full_scrape`), `has_blobs`,
  `has_next_due`.
- `sched_seq` (u32): bumped by every command that changes or consumes
  the schedule position (S2). See Schedule.
- u32 epoch-second timestamps (0 = absent): created, state changed
  (today's parked-record `ts`, S21), last attempt, next due, next full
  scrape, video IDs enumerated, last not found, next retry, last
  subscriber count missing, force requested, low-subs `checked_at`
  (S21), reconciled.
- **meta counts**: subscriber (u32), video (u32), view (u64), each with
  an absent encoding.
- **parked counts** (S7): subscriber, video, view as written into the
  end-state record by `mark(extra=…)`, kept apart from the meta counts
  so the parked record can be rebuilt as it is today.
- **Reader view (owner decision, S7):** today `lookup_channel_privacy`
  reads only the meta hash, so a terminal channel whose counts are
  only in its parked record reads as "count absent" (→ TINY) and its
  videos are saved as `.low_subs`. That stops: in the reader view
  (`MGETMETA`) each count is the meta count when present, else the
  parked count. Terminal channels with a known count are classified by
  that count. The Redis reader keeps today's behaviour until the
  read-side cutover.
- counters: successful scrapes (u16), attempts (u8 each: unavailable,
  not found, partial, missing subscriber), retries done (u8, R4).

**Blobs** (R2, S6): short string fields per channel, only for channels
with `has_blobs`. Stored per partition as a file of `(id, encoded
fields)` sorted by ID with its own sparse index, so no per-channel
offset table and no offset in the record. Fields and caps:

| Field | Cap | Over the cap |
|---|---|---|
| `listing_resume` (JSON of per-tab continuation tokens) | 4 KiB | rejected with `-ERR blob too large`; the client drops the resume point and logs (the enumeration restarts, as it would without the field) |
| `channel_title`, `name` | 256 B | truncated |
| `handle`, `channel_handle` | 128 B | truncated |
| `redirected_to`, `moved_to` | 24 B | must be a channel ID |
| `note`, `last_error`, `last_partial_error` (text with no enum code) | 512 B | truncated |

WAL entries carry only the changed fields, not the whole blob (S6), so
a listing checkpoint writes `listing_resume` only. `channel_title` is
kept for parked channels because `cmd_requeue_topic` reads it (R4).

The builder inventories every field written today (`set_meta`, all Lua
scripts and MULTIs, `mark` records, `update_parked_record`,
`get_scrape_progress`, `LISTING_RESUME_FIELD`) and assigns each to the
record or the blobs; a test fails when a field written by the Python
code has no mapping (S21).

`set_meta` / `delete_meta` reject `state`, `tier` and `next_due`: those
change only through the state commands (R6).

### Storage

- **Partitions** (S17). 256 partitions by `hash(id) % 256` (a fixed,
  documented hash), so each holds ~1/256 of the channels whatever the
  ID distribution. Records inside a partition are sorted by ID. Export
  reports the largest partition's share.
- **Generations.** Each partition has generation files `ids.<gen>`,
  `recs.<gen>`, `blobs.<gen>` (mmap'd, sparse in-RAM index of every
  4,096th ID) and a header with the layout version, the partition's
  counts and its `wal_cut` (the last LSN merged into it) (S4).
- **Manifest** (S3, S4). One file `MANIFEST` names, per partition, the
  current generation and `wal_cut`; plus, per tier, the schedule cursor
  and the near-segment file (see Schedule); plus the WAL tail start.
  It is replaced atomically (write temp, fsync, rename, fsync dir).
- **Delta.** Changed records and blob fields since each partition's
  base, in RAM.
- **WAL.** Every mutation is one WAL entry (record change, changed blob
  fields, schedule append, `sched_seq`), fsync'd by group commit before
  it is applied or acknowledged (R10). On startup, entries with
  `LSN <= wal_cut` of their partition are skipped; the rest are
  replayed into the delta and schedule. WAL segments are deleted below
  the minimum `wal_cut` over all partitions and below the schedule's
  persisted state, so merges visit dirty partitions round-robin.
- **Merge of one partition** (S4): freeze that partition's delta at
  LSN L; on a background thread write the new generation from the
  mmap'd base plus the frozen delta, computing its counts from the
  records it writes; fsync; publish it by rewriting `MANIFEST` with the
  new generation and `wal_cut = L`; then drop the frozen delta and
  unlink the old generation (unless a snapshot links it). Unpublished
  generation files found at startup are deleted. Merges never run on
  the owner task (S15).
- **Counts** (R16, S10). Each command updates in-RAM counters with the
  record change. On startup: the sum of the published headers plus the
  replayed delta. Predicates keep today's meanings: `count_by_tier` and
  the SCHEDULED count are *queued* channels (scheduled, `has_next_due`,
  not leased), as `zcard` of the scheduled zsets is today; other states
  count records. `count_by_state`, `count_by_tier` and `count_listing`
  stay readable over RESP.
- **Back-pressure** (R7, S14). Soft and hard caps on delta RAM (e.g.
  2 GiB) and WAL size (e.g. 4 GiB). Past the soft cap merges run
  continuously. At the hard cap:
  - new work is refused: `ENQUEUE` and `FORCE` return `-BUSY`; `POP`
    returns an empty batch with a retry-after;
  - work in progress is still accepted from a reserved quota (10% of
    the cap): lease release, lease touch, completion, `mark`, `unmark`,
    `mark_partial`, back-off and other commands that finish a popped
    channel, so the store drains and operator intent is kept;
  - reads keep working.
  The Python client raises `ChannelStoreFull` on `-BUSY`. Workers back
  off as for rate limits (counted in `worker_sleep_seconds`, failure
  reason `store_full`); a finished scrape's completion is retried with
  back-off for up to 1 hour, then logged and abandoned, and the lease
  timeout returns the channel. A failed merge (I/O error, no disk)
  alerts and retries; writes stay refused at the hard cap, reads work.

### Schedule

Channels recur by tier every N days (jittered), but retries, force
rescrapes, unmarks, interrupted scrapes and lease expiry schedule for
now or the past (R1). Some paths deliberately schedule nothing: a tier
with interval -1 ("no respawn", `_COMPLETE_SCRAPE_LUA`) and
`mark_partial` with retries used up (S2).

**Validity.** Every schedule entry is `(u128 id, u32 due, u32 seq)`.
An entry is live only when the record's state is `scheduled`,
`has_next_due` is set, `next_due == due` and `sched_seq == seq`. Every
command that reschedules, consumes or cancels bumps `sched_seq`; the
no-respawn paths and terminal marks also clear `has_next_due`. So
stale and duplicate entries (R11) and entries of no-respawn channels
(S2) are dead without being deleted. Pop does not bump `sched_seq`, so
an un-acknowledged pop is re-delivered after a crash, as it should be.

**Far entries.** Per tier, append-only hour files
`sched/<tier>/<hour>.seg` for entries due after the current hour.

**Near heap** (S1). Per tier, an in-RAM min-heap of `(due, id, seq)`
holding every entry due up to the end of the cursor hour, including
everything past due. Pop takes the smallest due first, like
`ZRANGEBYSCORE 0 now` today. Entries scheduled into the near window
(`due = max(due, now)` when the hour is already loaded) are appended
to the tier's **near segment** file and pushed onto the heap. When the
cursor hour ends, the next hour file is loaded into the heap and the
cursor advances. The heap is bounded: if it holds more than a cap
(e.g. 10M entries, ~280 MB, a long scraper outage), the cursor stops
loading further hour files until it drains. Pruning: at each
checkpoint the near segment is rewritten with the heap's live entries
and the hour files behind the cursor are deleted. On startup the heap
is rebuilt from the near segment named in `MANIFEST`, plus WAL replay.

**Leases** (R10, R11, S5). Pop leases what it returns, in RAM with a
deadline, and skips IDs that already hold a lease or appear twice in
the batch. `TOUCH` extends a lease; the channel scraper touches every
5 minutes during long listings, and the lease timeout (e.g. 30
minutes) must exceed the touch interval several times over. Lease
expiry re-checks the record: if `sched_seq` changed, nothing is
requeued; otherwise the entry goes back on the heap. `RELEASE`
(today's `requeue_interrupted`) returns a lease at once and is used on
graceful shutdown; it is idempotent. A popped entry stays recoverable
across a crash because the near segment is only rewritten without it
once its `sched_seq` has moved on.

**Tier order** (R14). Weights and the RNG stay in the client. `POP`
takes the tier order for this call and walks tiers in that order.

**Enqueue semantics** (S20). `enqueue_scheduled` keeps today's
behaviour, where `ZADD NX` is a no-op only while the member is queued:

- channel queued (scheduled, live entry, not leased): no-op, even with
  `priority`, as today;
- channel scheduled but popped (leased) or without a live entry: a new
  entry at now (or 0 → now with `priority`), as today's re-add;
- terminal state: refused, returns False;
- unknown channel: created, scheduled.

### Commands

One RESP command per mutating method, executed by the single owner
task, so each is atomic. Each Lua script or MULTI is ported 1:1,
including every branch and return value (R12, S16):

- `UPDATETIER` with progress (`_COMPLETE_SCRAPE_LUA`): expected-count
  check; no-respawn when the interval is < 0; the missing-subscriber
  branch (back-off `min(base * 2^attempts, catch-all interval)`, move a
  never-counted channel to the catch-all tier, after
  `channel_unpublished_subscriber_retries` set
  `subscriber_count_not_public` and clear `force_*`, otherwise set
  force mode/source, increment `missing_subscriber_attempts`, set
  `last_subscriber_count_missing_at`, clear unavailable/partial
  counters); returns `{1, schedule_interval, missing_after,
  not_public}`.
- `UPDATETIER` without progress (today's MULTI, lines 1478–1548): sets
  state, tier and schedule; returns nothing.
- `PROGRESS` (`get_scrape_progress`): initialises the progress fields
  if absent (today's `HSETNX`) and returns them.
- `MARKPARTIAL`: -1 superseded, 0 retries used up (no-respawn), 1
  rescheduled.
- `MARKSOFT`: counter, hard threshold, `retries_done`.
- `REAPSOFT`: the `next_retry_at <= now` predicate runs in the server.
- `UPDATEPARKED`: the conditional merge of `update_parked_record`;
  returns False when the channel is not in that state.
- `MARK`, `UNMARK`, `FORCE`, `CLEARFORCE`, `BACKOFF`
  (`requeue_with_backoff`), `RETRYMISSING`, `NOTFOUNDCONFIRMED`,
  `RELEASE`, `TOUCH`, `ENQUEUE` (new/scheduled), `POP`, `GETMETA`,
  `SETMETA`, `DELMETA`, `GETSTATE`, counts.
- `MGETMETA <fields> <id>...` for other scrapers: per ID an exists
  flag and one nullable value per field, reading the reader view (meta
  count, else parked count) (S7, S8).
- `ITERSTATE <state> <cursor> <count> [CHECKED_BEFORE <ts>] [FIELDS …]`
  and `TOPSTATE <state> <n> CHECKED_BEFORE <ts>` (S15, R17): cursor is
  `(partition, last id)`; both scan on a background thread over the
  mmap'd generations plus a copy of the delta, never on the owner task.
  `TOPSTATE` returns the n channels the low-subs recheck wants (never
  checked first, then largest subscriber count), so 26M entries do not
  cross the network. `iter_parked` becomes an async iterator.
- `SEARCHMETA <field> <pattern> <cursor> <count>`: background full scan
  of handle, channel ID or name, cost documented (R13).

`_FIX_UNPUBLISHED_LUA` is dead code and is not ported (R20).

### Python side

- `scrape_exchange/backlog_channel_queue.py`:
  `BacklogChannelScrapeQueue(ChannelScrapeQueue)` with the routing
  above and interface methods for what stays in Redis, such as
  `mark_low_subs_released` (R19).
- Settings in `ChannelScrapeQueueSettings`: `channel_queue_backend:
  redis | server` (env `CHANNEL_QUEUE_BACKEND`) and
  `channel_server_dsn`.
- **`ChannelStateReader`** (R5, S8, S9): a read-only client with one
  method, `lookup(channel_ids, fields) -> {id: None | {field: value |
  None}}` (None = no record, as `EXISTS` = 0 today). Two
  implementations: Redis (today's HMGET+EXISTS) and server
  (`MGETMETA`), picked by `CHANNEL_QUEUE_BACKEND`. Used by
  `privacy.py` (video scraper privacy classification), the RSS
  scraper's tier fallback (`_tier_count_for_channel`, which is gated
  today on the creator-queue type; after this it is passed the reader
  and gated on the channel backend), and `yt_rss_prune_low_subs.py`.
  Failure policy: 2 s timeout, 3 retries with back-off, then the call
  raises. The video scraper fails closed: the video is not saved and
  is retried later (counted as failure reason `channel_state`); it is
  never classified LARGE or UNKNOWN because of an outage. The RSS
  scraper keeps the channel's current tier on failure.
- Code that reaches past the interface (`queue._k_*`, `queue._redis`,
  `_build_queue_keys`, `topic_tier`, `recount_listing`,
  `_tier_for_sub_count`) goes through interface methods or moves into
  the Redis implementation. Files: `channel_queue_reconcile.py`,
  `tools/yt_channel_queue.py`, `tools/yt_channel_scrape.py`,
  `youtube/low_subs_recheck.py`, `youtube/privacy.py`,
  `tools/yt_rss_prune_low_subs.py`, `tools/yt_video_scrape.py`,
  `tools/yt_rss_scrape.py`. The builder greps for every `queue._` use
  and every literal channel key.
- Reconcile: checks that only exist because channel state was spread
  over Redis keys are dropped for the server backend; checks between
  channel state and RSS state use `ITERSTATE`.
- The channel scraper calls `TOUCH` every 5 minutes while a listing
  runs (S5).

### Migration

1. **Stop** the channel scraper and channel tools.
2. **Export** reads every `i:` member of: the meta hashes, the
   end-state hashes, `youtube:channel:tiers` and the scheduled zsets
   (`h:` members are skipped and stay in Redis). It writes a sorted
   import file and a report. Rules (R9, S11):

   | Case | Rule |
   |---|---|
   | tier sources disagree | `tiers` hash, else zset the member is in, else computed from `subscriber_count` |
   | meta state vs. end-state membership disagree | meta state wins; count |
   | channel in an end-state hash | its record's fields (counts → parked counts, title, handle, error, `checked_at`, `ts`) are imported whatever state wins |
   | meta `scheduled`, in a zset | due = zset score |
   | meta `scheduled`, in no zset, tier interval > 0 | due = now + (hash(id) mod tier interval): deterministic spread; count |
   | meta `scheduled`, in no zset, tier interval ≤ 0 | no next due (no-respawn); count |
   | in a zset, no meta hash | scheduled with the zset due, minimal record; count |
   | in several zsets | earliest due; count |
   | ID fails decode round trip | not imported; quarantine report |
   | `successful_scrapes` absent | `progress_tracked` clear (R3) |
   | top-byte / partition histogram | reported (S17) |

3. **Import** (`IMPORT`) builds generation 1 of every partition and
   the schedule. Re-importing the same file must give byte-identical
   output (S13).
4. **Verify** (S12, S13), each class reported on its own:
   - per tier: server queued count = meta-scheduled-in-zset +
     meta-scheduled-without-zset (interval > 0) + zset-only −
     quarantined, joining the `tiers` hash;
   - per terminal state: server count = `i:` members whose meta state
     is that state − quarantined;
   - schedule: live entries per tier = queued count per tier, with
     duplicates reported;
   - per tier, pop and release 100 channels and validate each;
   - a random sample of 10,000 channels compares every field,
     including `listing_resume`, `channel_title` and parked counts;
   - video privacy classification for a sample of terminal channels,
     before and after: channels with a parked count change from TINY to
     the class of that count; all others are unchanged (S7).
5. **Write-side cutover** (S22): set `CHANNEL_QUEUE_BACKEND=server` on
   the channel scraper and channel tools; start the channel scraper.
   The video and RSS scrapers still read Redis channel meta, which is
   now frozen but present.
6. **Read-side cutover**: after a check of `ChannelStateReader` against
   the server, set `CHANNEL_QUEUE_BACKEND=server` on the video and RSS
   scrapers and `yt_rss_prune_low_subs`.
7. **Cleanup** after 14 days (rollback window; switching back loses
   changes since step 5) (S19): a tool removes the `i:` data only:
   `DEL` of `youtube:channel:meta:i:*` keys, `HDEL` of `i:` fields from
   the end-state hashes and `tiers`, `DEL` of the scheduled zsets. It
   works from an explicit key allowlist; `h:` members,
   `queue:unresolved`, `low_subs_released` and the maps survive. Then
   `maxmemory` comes back down, set from the remaining usage.

A dry run against a copy of production data comes before the cutover.

### Disk (R15, S18)

Today a parked channel costs ~380 B in Redis, mostly JSON keys, the
repeated error text and the channel ID twice; with codes and fixed
fields that becomes record fields plus a short title/handle blob.

| File | Bytes per channel |
|---|---|
| `ids` | 16 |
| `recs` | ~112 |
| `blobs`: parked half title ~30 + handle ~20 + framing ~10; scheduled half handle/name ~10 | ~35 average |
| schedule entries (24 B, queued half, plus duplicates) | ~20 |
| **total** | **~185** |

| Channels | Store | Merge transient | Pinned by backup (worst) | WAL cap | Peak |
|---|---|---|---|---|---|
| 54M (today) | ~10 GB | <0.1 GB | ~1 GB | 4 GB | ~15 GB |
| 100M | ~19 GB | <0.1 GB | ~2 GB | 4 GB | ~25 GB |

Pinned by backup: the nightly snapshot hard-links the manifest's
generations; merges during the backup window are limited to 10% of the
partitions, so at most ~10% of the store is pinned twice. With the
video store's ~81G peak the LV peaks near 106G of 118G at 100M
channels. Each server keeps a static free-space reserve sized for the
other store's merge; a merge or snapshot that would cut into it waits
and alerts. Phase B needs more disk than this LV has; that is the
owner's decision then.

### Operations

- Container `channel-server` on hws, same image as backlog-server,
  compose profile `backlog`, RESP port 6391, metrics port 9397, data
  under `/mnt/backlog/channel`.
- **Snapshot and backup** (S3): a snapshot hard-links `MANIFEST`, every
  partition's current generation files, `sched/` (hour files and near
  segments) and the WAL from the oldest `wal_cut` onwards, at one
  consistent point. Nightly backup in `files/backlog-backup.sh`, same
  retention. Restore = the snapshot directory as the data directory.
- Grafana: state/tier counts, pop rate, leases (active, touched,
  expired, released), near-heap size, WAL fsync latency, merge
  duration, delta/WAL fill vs caps, `-BUSY` replies, free space on
  `/mnt/backlog`.
- Alert on Dragonfly `used_memory` above 80 GiB until step 7.

### Testing

- Rust: ID codec (including invalid last chars); record and blob
  encode/decode and caps; each command's branches and return values
  against the Lua scripts and MULTIs; back-pressure (refused new work,
  reserved quota for completions, pop empty at the cap).
- Schedule: pop order is earliest due first; stale and duplicate
  entries are skipped; due-now paths (force, unmark score 0, unmark
  `--due-now`, reap, release, lease expiry), each followed by a pop
  that returns the channel (R1); no-respawn and `mark_partial`
  retries-used-up are never popped again, including after kill -9
  (S2); 1M mixed due/not-due near entries plus a restart (S1); a lease
  touched past the timeout is not handed out twice (S5).
- Crash and restore: pop, kill -9, restart, exactly-one delivery; kill
  -9 during a partition merge (S4); WAL replay with per-partition cut
  leaves counts exact; restore from a snapshot then pop (S3).
- Crate split: release-profile panic test and the golden video-store
  compatibility test (R8, R18).
- Python: a backend-parameterised behaviour test mixin, run against
  `RedisChannelScrapeQueue` (fakeredis, `tests/unit`) and
  `BacklogChannelScrapeQueue` with the server binary
  (`tests/integration`); the existing fakeredis tests that inspect
  Redis keys stay Redis-only (R18). `ChannelStateReader` tests for
  both implementations, including server down (fail closed) and the
  exists/absent-field distinction (S8); RSS tier fallback with a known
  count from the reader (S9); `h:` routing (S16).
- Load and soak (S23): 5,000 ops/s mixed (pop, update-tier, get-meta,
  listing checkpoints) with p99 under 5 ms on hws-class hardware with
  100M synthetic channels, for 6 hours, keeping the WAL under its cap
  while merges run, with partition skew reported.

## Decided by the owner

- Approach 2 (separate server, shared crate).
- Disk-backed from the start.
- The channel scraper may stop for the migration.
- Channel data shares the backlog LV; VG free space is reserved for
  MongoDB backups.
- Terminal channels' videos are no longer saved as `.low_subs` just
  because their count sits in the parked record: the reader view falls
  back to the parked count.
- The video scraper fails closed when the channel server is
  unreachable: the video is not saved and is retried.

## Calls made in this design (not yet confirmed by the owner)

- Handle-keyed members and `low_subs_released` stay in Dragonfly.
- 256 hash partitions; near heap plus hour files; lease touch every 5
  minutes with a 30-minute timeout.
- Back-pressure: refuse new work at the caps, keep accepting
  completions from a reserve.
- Port 6391 / 9397; 14-day rollback window.
- Throughput target 5,000 ops/s, p99 < 5 ms.

## Left to the builder

Record byte layout, enum tables, the partition hash, command argument
encoding, merge thresholds, cap sizes, sparse index stride, crate
boundaries.
