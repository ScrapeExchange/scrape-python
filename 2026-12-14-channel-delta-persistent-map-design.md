# Channel-server: structurally shared delta maps and jemalloc

Date: 2026-12-14
Status: draft rev 4.1 (review findings and Hermes design reviews rounds
1-2 folded in; imbl node size corrected to the pinned 7.0.2); approach A with jemalloc chosen

## Intent

Several owner operations take a point-in-time `ScanView` of the store
so the owner can keep committing while background work reads:

- the paged scans `CHANNEL.ITERSTATE`, `TOPSTATE`, `SEARCHMETA` and
  `SCHEDSTATS` (one view per request; a client walking a state with
  `iter_parked`/`iter_scheduled` sends one request per 1,000 records);
- every background checkpoint (`CheckpointJob.view`), held for the
  whole checkpoint run, which takes seconds to minutes. A snapshot
  rides a checkpoint, so it holds a view only through that checkpoint;
  the snapshot link pass itself only hard-links files.

(`CHANNEL.REAPSOFT` runs on the owner against the due index and takes
no view.)

Today a view pins every partition's live delta, an
`Arc<BTreeMap<ChannelId, Channel>>`, and the owner's next write to a
pinned partition deep-copies the whole partition map through
`Arc::make_mut`, including every channel's blobs (a listing-resume
blob alone can be up to 1 MiB). A paged walk of the store therefore
copies nearly the entire unmerged delta once per page, and each
checkpoint copies it once more.

In production the server's anonymous memory grew from 7 GB to 39 GB in
35 minutes while the daily `reconcile --repair rss-seed` ran, at
~300 MB per 1-2 s, with `channel_delta_bytes` flat at ~340 MB; between
reconciles it grew ~2.3 GB per 10 minutes, consistent with checkpoint
views. glibc malloc keeps the freed copies, so RSS only drops on a
restart. A previous run reached 80 GB.

The cost of holding a view must not depend on how big the delta is.

## Goals

- Taking a view is O(partitions) pointer copies; a write while views
  are held copies O(log n) tree nodes and no blob payloads.
- The memory a held view keeps alive is bounded and measured (see
  "Residual memory of a held view"), not assumed to be zero.
- Freed memory goes back to the OS within minutes, so RSS tracks
  what the process actually holds.
- The server exports enough memory telemetry to tell live
  allocations, allocator retention and file-backed pages apart.

## Non-goals

- Changing the scan protocol, cursors, page sizes or the Python
  client.
- Changing the base generation format, merges or the WAL.
- Changing `backlog-server` (the video queue).
- Making the delta cap (`CHANNEL_SERVER_DELTA_CAP`) exact.
- Making paged scans resume at the cursor instead of re-walking each
  partition from its start (O(n²) CPU over a full walk). Worth doing,
  but it changes scan cost between the builds this change compares, so
  it is a separate follow-up.

## Anti-goals

- Owner command latency or commit throughput regressing noticeably:
  the owner is the serialisation point for the whole fleet.
- Views seeing a torn or post-view state: point-in-time semantics stay
  exactly as they are.
- Shipping on micro-benchmarks alone: the fix must be shown on a
  workload that reproduces the production growth.

## Constraints

- Scale: 100 M+ channels; live+frozen delta capped at 2 GiB by
  default. Per-view cost must not grow with the delta.
- New crates: `imbl` (persistent collections), `tikv-jemallocator`
  and `tikv-jemalloc-ctl`. All must be seeded into the offline cargo
  cache at `~/.cache/agentbus-cargo` (network, user's OK) before an
  offline build works.
- `tikv-jemalloc-sys` builds jemalloc from C: the Docker builder stage
  (`rust:1.97-slim-trixie`) and the Hermes implementer image need `make`
  and a C compiler; an offline `cargo build -p channel_server` in each
  is the check.
- No hostnames or IPs other than localhost in code, tests or docs.
- Rust edition 2024, clippy clean.

## Approaches considered

- **A. Persistent ordered map for the deltas (chosen).** Replace
  `Arc<BTreeMap<ChannelId, Channel>>` with `imbl::OrdMap`. Clone is
  O(1); an insert into a shared map copies only the path to the
  changed leaf. Fixes every view holder at the root. Costs
  dependencies, more memory per entry, slightly slower lookups.
- B. Shard each partition map into ID-range `Arc<BTreeMap>`s. No
  dependency, but copies stay proportional to the store and iteration
  must stitch shards.
- C. One partition per page. Only helps paged scans; checkpoints and
  `SCHEDSTATS` still pin everything.
- jemalloc is an add-on: on its own it returns memory but does not
  stop the copying.

## Design

### Delta maps

- `pub(crate) type DeltaMap = imbl::OrdMap<ChannelId, Channel>;` in
  `store.rs`. Every live or frozen delta (`Store.live`,
  `FrozenDelta.delta`, `ScanView.live`, `ScanView.frozen`,
  `MergeJob.delta`, the merge iterator's delta reference) becomes a
  `DeltaMap`, with no outer `Arc`.
- Writes (`commit`'s apply, `unfreeze`) insert directly; `imbl`
  copies a node only when it is shared. `apply_put`'s in-place record
  update relies on `OrdMap::get_mut` copying shared nodes (and the
  value) before handing out `&mut`; if the pinned `imbl` does not do
  that, the path uses `insert(id, Channel { rec, .. })` instead. A
  point-in-time test pins this either way. `freeze` moves the live map
  out with `std::mem::take`.
- `for_each_in_partition` keeps its ordered three-way merge;
  `OrdMap::iter()` and `range(..)` are key-ordered.
- Use `imbl`'s default `Arc`-based pointers so views are
  `Send + Sync`.

### Shared blob payloads

- A copied tree node clones every value in it, so a value clone must
  not copy blob payloads, and a one-field blob update must not copy the
  other fields:
  - `Blobs(Option<Arc<BTreeMap<BlobField, Arc<str>>>>)`: `None` for no
    blobs, so the common empty case (and `unwrap_or_default()` in
    `ScanView::get` and `scan::record_item`, once per record) does not
    allocate; cloning a `Channel` is a record copy plus at most one
    refcount increment;
  - `set`/`remove` copy the small field map (`Arc::make_mut`) and its
    `Arc<str>` pointers, never an untouched payload such as a 1 MiB
    `listing_resume`; removing the last field goes back to `None`.
  `Channel.blobs: Blobs` and most call sites stay unchanged.
- Type ripples to handle without adding payload clones:
  `ScanView::for_each_in_partition`'s visitor (`Option<&Blobs>`),
  `merge.rs` `channel_blobs` (`Option<Blobs>`), `PartitionBase::get`
  (`Option<Blobs>`, decoded from the generation file, so a fresh
  allocation by nature), `Blobs::get` (`Option<&str>`).
- `Blobs::encoded_len()` returns the encoded size by summing header and
  field lengths without allocating. `channel_bytes` uses it instead of
  `encode().len()`, which today allocates and copies the whole encoded
  blob (up to ~1 MiB) twice per `apply_blob`.
- `channel_bytes`/`delta_map_bytes` keep counting the blob payload
  once per entry. `ENTRY_OVERHEAD` (32, sized for `BTreeMap`) and a
  per-field overhead are re-measured for `OrdMap` (see "Cost of the new
  map"). The cap stays an estimate.

### Residual memory of a held view

Structural sharing removes the whole-partition copy but not all
retention. While a view is held, the first write to a tree node that
the view shares copies that node and its path to the root; the view
keeps the old nodes alive until it is dropped. Later writes to the same
already-copied nodes copy nothing.

- Per entry written: at most depth x node bytes of old nodes. The
  pinned `imbl` 7.0.2 `OrdMap` node holds 16 entries (`ORD_CHUNK_SIZE`,
  minimum fill 8); at ~140 bytes per entry (key, record, `Blobs`
  pointer) a full node is ~2.2 KB. Depth is 5-7 for 10^4-10^6 entries
  per partition and 8 for a skewed partition of 10^7, so ≤ ~18 KB per
  entry.
- Per group commit: up to `GROUP_COMMIT_MAX` = 256 entries, so up to
  ~4.6 MB if every entry hits a different path of one held partition.
- Per view: at most the node structure of the maps it holds (every
  node copied once), without blob payloads, which stay shared.
- Maps a view holds after the store dropped them: a view taken before
  a `publish` keeps that partition's frozen map (payloads included)
  alive although `channel_delta_bytes` no longer counts it; likewise
  the old live map after `freeze`. This is inherent to point-in-time
  views and the same as today; it lasts only as long as the view.
- At once: at most `MAX_SCANS` = 4 scan views plus 1 checkpoint view.

Because these quantities are not visible to the store's own
accounting, acceptance does not subtract `channel_delta_bytes`; it
compares builds under the same workload and measures retention per
entry directly in a unit-level test (see Testing).

### Cost of the new map

Measured before implementation is accepted, near the cap (≥ 10 M delta
entries spread over 256 partitions):

- net allocated bytes per entry (`OrdMap` vs `BTreeMap`) with the
  production blob mix, which sets `ENTRY_OVERHEAD` and the per-field
  overhead;
- owner `get` and `insert` latency (`OrdMap` vs `BTreeMap`), with and
  without a view held.

Acceptance: per-entry bytes within the calibrated estimate (+0/+25%),
and get/insert p99 no more than 30% slower than `BTreeMap`.

### jemalloc

- `tikv-jemallocator` as `#[global_allocator]` in
  `channel-server/src/main.rs` only, with its `background_threads`
  cargo feature (jemalloc compiled with background-thread support;
  the runtime option alone is rejected without it).
  `tikv-jemalloc-ctl` with its `stats` feature for the gauges.
- Background purging on (`background_thread:true`), default decay
  times, set through the crate's supported `malloc_conf` mechanism,
  overridable at run time with `_RJEM_MALLOC_CONF`.
- Verified at startup: the binary reads back `opt.background_thread`
  and `config.stats`; if either is off it logs an error and the
  allocator gauges stay off. A test in the binary asserts both are on,
  so a build that misses the cargo feature fails CI, not production.
- The library links jemalloc through `tikv-jemalloc-ctl`, but only the
  binary uses it as allocator and only the binary enables the gauges
  (a runtime flag). Cargo feature unification compiles `stats` into
  the library tests too, so tests key off the runtime flag, not off
  the compiled feature.

### Memory metrics

A sampler task off the owner loop keeps cached readings:

- every 1 s: `RssAnon`, `RssFile` from `/proc/self/status` (one small
  read), and the snapshot count and oldest age that `build_snapshot`
  reads today with two `read_dir` passes on the owner;
- every 5 s: the jemalloc stats (`epoch` advance plus
  `stats.allocated/active/resident`), only when the binary enabled
  them.

`refresh_views` (every second and on every dirty batch) renders only
cached values, so no `/proc` read, `read_dir` or `mallctl` runs on the
owner. Exported:

- `channel_process_resident_anon_bytes`, `..._file_bytes`; a line that
  does not parse is omitted, not exported as 0.
- `channel_allocator_allocated_bytes`, `..._active_bytes`,
  `..._resident_bytes`. allocated = what the process holds (deltas,
  view-held old versions, checkpoint scratch); resident minus active =
  allocator overhead plus unused pages jemalloc keeps.
- Grafana: one panel with all five next to `channel_delta_bytes`.
- Alert (warning), a process-memory budget, not proof of allocator
  retention: anonymous RSS above 4x the delta cap for 15 minutes. Its
  description points at allocated vs resident.

These gauges are for operations. Acceptance uses an external 1 s
sampler (below), because current main exports none of them.

## Testing and acceptance

### Unit tests (debug, deterministic)

- Existing channel_server tests pass, except
  `scan_does_not_block_commit`, which compares `Arc::as_ptr` of the old
  `Arc` maps and is rewritten against the clone counter (same intent:
  a write under a view does not change the view and does not copy
  untouched partitions). The `store.rs` module docs and `ScanView` docs
  that describe `Arc::make_mut` are updated.
- Retention test, failing on the old code, with a test-only `Channel`
  clone counter (a manual `impl Clone` under `cfg(test)`) and a
  blob-payload copy counter:
  - with no view held, a `Put` makes no `Channel` clones beyond the
    one it inserts;
  - with a view held across each entry written, repeated `Put`s (not
    blob writes, which legitimately copy the small field map) to a
    partition of N ≥ 50,000 entries, some with large blobs: clones per
    entry ≤ depth x the pinned node size, the same bound at N and 4N,
    and 0 payload bytes copied. The old code clones N per entry.
- Point-in-time: a view taken before writes still returns the
  pre-write records for every partition after writes to all
  partitions, with several views held, across freeze, unfreeze and
  publish; and a view does not observe a record-only update made
  through the `get_mut` path.
- `Blobs`: an empty `Blobs` and `Blobs::default()` allocate nothing; a
  one-field update with a 1 MiB `listing_resume` present copies 0
  payload bytes; removing the last field returns to the empty form;
  `encoded_len() == encode().len()` for every field mix.

### Workload reproduction (release, before rollout)

Three builds: current main (A), `OrdMap` without jemalloc (B),
`OrdMap` with jemalloc (C). Measurement is external and identical for
all three: the extended `channel-load` samples the server's
`/proc/<pid>/status` `RssAnon` every 1 s by PID (it is started with
`--server-pid`), and records committed writes, POP retries, BUSY
replies and walker pages. Allocator gauges are read for C as
supplementary data only.

Comparable work: the walker is paced at a fixed page rate (the same
for every build, set to a rate A sustains), and the writer at a fixed
op rate; a run is valid only if every build achieves its target page
count and its committed writes are within 10% of A's, with retry and
BUSY replies under 1% of write attempts.

1. **Paged reconcile walk.** A store with ≥ 20 M channels and a
   realistic blob mix (a few percent with 100 KiB-1 MiB
   `listing_resume`); writes in deferred group-commit mode; one client
   issuing the same `ITERSTATE` sequence as `reconcile --repair
   rss-seed` (scheduled by tier with `FIELDS next_due`, then the
   terminal states), 1,000 per page; normal checkpoints.
2. **Long checkpoint under load.** Delta kept at 35-45% of
   `delta_hard` (below the soft cap at 50%, so admission keeps
   accepting writes while merges drain), sustained writes, and every
   checkpoint held for 5 minutes after its job ran, through a
   test-only hook: cargo feature `test-hooks`, env
   `CHANNEL_SERVER_TEST_CHECKPOINT_HOLD_SECS`, which keeps the
   `CheckpointJob` (and its view) alive that long before finishing.
   The production build is compiled without the feature. No scan
   client runs, so exactly one view (the checkpoint's) is held.
   Measured over at least three checkpoints.

For each run: `growth` = peak `RssAnon` during load minus `RssAnon` at
the end of warm-up; `residual` = `RssAnon` 15 min after load stops
minus `RssAnon` at the end of warm-up.

Pass thresholds, fixed now:

- A reproduces the problem in scenario 1: `growth` ≥ 4 GiB; otherwise
  the harness is invalid.
- B, scenario 1: `growth` ≤ 25% of A's (the map change alone works).
- C, both scenarios: `growth` ≤ 15% of A's in the same scenario, and
  `residual` ≤ 0.5 GiB.
- C, scenario 2: `growth` ≤ the unit-level per-entry retention bound
  x entries written during one hold, + 1 GiB (one view's worth, from
  the measured bound, not from `channel_delta_bytes`).
- C vs A: p99 command latency at most 20% higher, committed writes per
  second at most 10% lower.

### Other

- Metrics test: the five gauge names appear in `/metrics` when
  present; the `/proc` RSS ones are non-zero on Linux; the allocator
  gauges are absent unless the runtime enable flag is set.
- `cargo clippy -p channel_server --all-targets` clean (with and
  without `test-hooks`).

## Rollout

1. Seed the offline cargo cache with the three crates (user's OK).
2. Implement on a feature branch; pass the unit tests and the
   workload thresholds.
3. Build the image; recreate the channel-server container (production
   interruption: explicit approval). Shutdown waits up to the 15 min
   grace period for a merge and checkpoint.
4. Watch the new memory panel through the next daily reconcile
   (06:50 UTC): anonymous RSS within 2 GiB of its pre-run level.
5. Until this ships, the daily reconcile grows the old server's
   memory: pause that cron entry or restart the server after it runs.

## Left to the builder

- Exact crate versions (latest that build with rustc 1.97), pinned in
  `Cargo.lock`.
- Whether `apply_put` keeps `get_mut` or uses `insert`, depending on
  the pinned `imbl`'s `get_mut` semantics (pinned by test either way).
- The load driver's internals and how it seeds the store (import vs
  commands), within the workload above.
- The re-measured `ENTRY_OVERHEAD` value.
