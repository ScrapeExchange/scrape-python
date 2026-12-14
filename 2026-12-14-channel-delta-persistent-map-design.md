# Channel-server: structurally shared delta maps and jemalloc

Date: 2026-12-14
Status: draft rev 3 (review findings and Hermes design review round 1
folded in); approach A with jemalloc chosen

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
  (`rust:1.97-slim-trixie`) may need `make`.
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
  copies a node only when it is shared. `freeze` moves the live map
  out with `std::mem::take`.
- `for_each_in_partition` keeps its ordered three-way merge;
  `OrdMap::iter()` and `range(..)` are key-ordered.
- Use `imbl`'s default `Arc`-based pointers so views are
  `Send + Sync`.

### Shared blob payloads

- A copied tree node clones every value in it, so a value clone must
  not copy blob payloads, and a one-field blob update must not copy the
  other fields. Both are required:
  - the outer map is shared: `Blobs(Arc<BTreeMap<BlobField,
    Arc<str>>>)`, so cloning a `Channel` (and therefore copying a tree
    node) is a record copy plus a refcount increment;
  - the values are shared: a `set`/`remove` copies the small field map
    (`Arc::make_mut`) and its `Arc<str>` pointers, never an untouched
    payload such as a 1 MiB `listing_resume`.
  Keeping the `Arc` inside `Blobs` keeps `Channel.blobs: Blobs` and most
  call sites unchanged.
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

- Per write: at most depth x node size of old nodes retained (node
  size ~64 entries x ~140 bytes of key, record and `Arc` ≈ 9 KB; depth
  2-4 at 10^4-10^6 entries per partition), so ≤ ~40 KB.
- Per view: at most the node bytes of the delta itself (every node
  copied once), i.e. about one delta's worth of structure, **not**
  including blob payloads (shared). The old code had the same per-view
  ceiling but paid it as whole-partition copies, payloads included, on
  every page.
- At once: at most (`MAX_SCANS` = 4 scans + 1 checkpoint) views, so the
  worst case is ~5x the delta's node bytes, reached only if every
  delta node is written during every view's life. A checkpoint held for
  minutes under sustained writes is the realistic large case and is
  measured explicitly in acceptance.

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

### Paged scans resume at the cursor

`for_each_in_partition` today restarts each partition's base, frozen
and live iterators from the first key and skips IDs `<= after`, so a
full paged walk is O(n²) in CPU. Resume instead at the cursor:
`OrdMap::range((Excluded(after), Unbounded))` for the deltas and a new
`PartitionBase::iter_from(after)` that uses the base's existing sparse
index. This keeps the acceptance workload's timing about the memory
change, not about the quadratic walk.

### jemalloc

- `tikv-jemallocator` as `#[global_allocator]` in
  `channel-server/src/main.rs` only. `tikv-jemalloc-ctl` with its
  `stats` feature (jemalloc built with stats) for the gauges.
- Background purging on (`background_thread:true`), default decay
  times, set the way the crate supports (exported `malloc_conf` or the
  build-time `JEMALLOC_SYS_WITH_MALLOC_CONF`), overridable at run time
  with `_RJEM_MALLOC_CONF`.
- Verified, not assumed: at startup the binary reads back
  `opt.background_thread` and `config.stats` through
  `tikv-jemalloc-ctl`; if either is off it logs an error (and the
  allocator gauges are not exported when stats are off). A unit test
  in the binary checks the read-back.
- The library links jemalloc through `tikv-jemalloc-ctl`, but only the
  binary uses it as allocator; allocator gauges are meaningful only in
  `channel-server`, and are off unless the binary enables them.
- The Docker builder stage and the Hermes implementer image need
  `make` and a C compiler for `tikv-jemalloc-sys`; the offline cargo
  cache needs all three crates.

### Memory metrics

Sampled every 5 s on a separate blocking task and cached; the owner
loop's `refresh_views` (which runs every second and on every dirty
batch) only renders the cached values, so `/proc` reads and the
`mallctl` epoch advance never run on the owner:

- `channel_process_resident_anon_bytes`, `..._file_bytes` from
  `/proc/self/status` (`RssAnon`, `RssFile`); a line that does not
  parse is omitted, not exported as 0.
- `channel_allocator_allocated_bytes`, `..._active_bytes`,
  `..._resident_bytes` from `tikv-jemalloc-ctl` (`stats.allocated`,
  `stats.active`, `stats.resident`, after advancing `epoch`), exported
  only when the binary enabled allocator stats.
  allocated = what the process holds (deltas, view-held old versions,
  checkpoint scratch); resident minus active = what jemalloc keeps
  but does not use.
- Grafana: one panel with all five next to `channel_delta_bytes`.
- Alert (warning), framed as a process-memory budget, not as proof
  of allocator retention: anonymous RSS above 4x the delta cap for
  15 minutes. Its description points at allocated vs resident to tell
  "something holds data" from "the allocator keeps pages".

## Testing and acceptance

### Unit tests (debug, deterministic)

- Existing channel_server tests pass, including the point-in-time
  scan tests (`scan_view_sees_frozen_delta`,
  `scan_view_iterates_in_id_order`, `scan_does_not_block_commit`).
- Copy-count regression test, failing on the old code, using a
  test-only `Channel` clone counter (a manual `impl Clone` under
  `cfg(test)`) and a blob-payload copy counter:
  - with no view held, a `Put` makes no `Channel` clones beyond the
    one it inserts;
  - with a view held across each write, repeated `Put`s (not blob
    writes, which legitimately copy the small field map) to a
    partition of N ≥ 50,000 entries, some with large blobs, clone at
    most depth x node-size values per write (O(depth), independent of
    N: the same bound holds at N and 4N) and copy 0 payload bytes. The
    old code clones N per write.
- A view taken before writes still returns the pre-write records for
  every partition after writes to all partitions, with several views
  held at once; and across freeze, unfreeze and publish.
- `Blobs`: a one-field update with a 1 MiB `listing_resume` present
  copies 0 payload bytes; `encoded_len() == encode().len()` for every
  field mix.
- Paged scans: a walk with `after` set visits each record once and
  never iterates IDs `<= after` (count visited IDs per page).

### Workload reproduction (release, before rollout)

A load driver (the existing `channel-load` tool, extended; no new
dependencies) drives a release `channel-server serve` on localhost.
Pass/fail is judged on **allocator overhead** = jemalloc
`stats.allocated` − `channel_delta_bytes` (for the builds without
jemalloc stats: anonymous RSS − `channel_delta_bytes`), so live delta
growth and page return by jemalloc can neither hide nor fake a result.

Two scenarios, each run against current main (A), `OrdMap` without
jemalloc (B) and `OrdMap` with jemalloc (C), with comparable work
checked (successful pages and committed writes within 10% of A, retry
and BUSY replies under 1% of write attempts):

1. **Paged reconcile walk.** A store with ≥ 20 M channels and a
   realistic blob mix (a few percent with 100 KiB-1 MiB
   `listing_resume`), sustained writes in deferred group-commit mode,
   and one client issuing the same `ITERSTATE` sequence as
   `reconcile --repair rss-seed` (scheduled by tier with `FIELDS
   next_due`, then the terminal states), 1,000 per page.
2. **Long checkpoint under load.** Delta held near the 2 GiB cap
   (≥ 10 M delta entries), sustained writes, and checkpoints that take
   at least several minutes (from the store size, or by lowering the
   checkpoint pacing for the test); measured across at least three
   checkpoints.

Pass thresholds, fixed now:

- A reproduces the problem in scenario 1: overhead peak ≥ 4 GiB and
  ≥ 3x the delta's growth; otherwise the harness is invalid.
- C, both scenarios: overhead peak ≤ 1 GiB + 1x the delta's node bytes
  (the per-view bound above, for one checkpoint view); overhead 15 min
  after load stops ≤ 0.5 GiB; jemalloc resident − active < 1 GiB after
  drain.
- B, scenario 1: overhead peak ≤ 25% of A's (shows the map change
  itself works, independently of jemalloc).
- C vs A: p99 command latency at most 20% higher, successful ops/s at
  most 20% lower.

### Other

- Metrics test: the five gauge names appear in `/metrics` when
  present; the `/proc` RSS ones are non-zero on Linux; allocator gauges
  are absent in the library tests (stats not enabled there).
- `cargo clippy -p channel_server --all-targets` clean.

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
- `Arc<Blobs>` vs `Arc<str>` values inside `Blobs`.
- The load driver's internals and how it seeds the store (import vs
  commands), within the workload above.
- The re-measured `ENTRY_OVERHEAD` value.
