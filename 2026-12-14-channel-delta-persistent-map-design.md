# Channel-server: structurally shared delta maps and jemalloc

Date: 2026-12-14
Status: draft rev 2 (review findings P1-P2 folded in); approach A with
jemalloc chosen

## Intent

Several owner operations take a point-in-time `ScanView` of the store
so the owner can keep committing while background work reads:

- the paged scans `CHANNEL.ITERSTATE`, `TOPSTATE`, `SEARCHMETA` and
  `SCHEDSTATS` (one view per request; a client walking a state with
  `iter_parked`/`iter_scheduled` sends one request per 1,000 records);
- every background checkpoint (`CheckpointJob.view`), held for the
  whole checkpoint run, which takes seconds to minutes;
- the snapshot link pass.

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
  not copy blob payloads. `Channel.blobs` becomes `Arc<Blobs>` (or
  `Blobs` holds `Arc<str>` values; the builder picks one). Cloning a
  `Channel` is then a record copy plus a refcount increment; a blob
  update builds a new `Blobs` (copy-on-mutation via `Arc::make_mut`).
- `channel_bytes`/`delta_map_bytes` keep counting the blob payload
  once per entry. `ENTRY_OVERHEAD` (32, sized for `BTreeMap`) is
  re-measured for `OrdMap` plus the `Arc` and updated with a comment
  saying how. The cap stays an estimate.

### jemalloc

- `tikv-jemallocator` as `#[global_allocator]` in
  `channel-server/src/main.rs` only.
- Background purging on (`background_thread:true` via the crate's
  compile-time `malloc_conf`), default decay times. Document it and
  the `_RJEM_MALLOC_CONF` override in the channel-server README.

### Memory metrics

Exported on each metrics refresh:

- `channel_process_resident_anon_bytes`, `..._file_bytes` from
  `/proc/self/status` (`RssAnon`, `RssFile`); a line that does not
  parse is omitted, not exported as 0.
- `channel_allocator_allocated_bytes`, `..._active_bytes`,
  `..._resident_bytes` from `tikv-jemalloc-ctl` (`stats.allocated`,
  `stats.active`, `stats.resident`, after advancing `epoch`).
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
- Copy-count regression test, failing on the old code: a test-only
  counter of `Channel` value clones (a `cfg(test)` hook; no
  wall-clock). Fill one partition with N >= 50,000 entries, some with
  large blobs; repeat M >= 200 times "take a view, keep it alive,
  write one entry to that partition". Assert value clones per write
  stay below a small constant (log-depth x node size, e.g. <= 512)
  and blob payload bytes copied are 0. The old code clones N values
  per iteration.
- A view taken before writes still returns the pre-write records for
  every partition after writes to all partitions, with several views
  held at once.

### Workload reproduction (release, before rollout)

A load driver (Rust example in the channel-server crate, no new
dependencies, speaking RESP to a release `channel-server serve` on
localhost) reproduces the production pattern:

- a store seeded to at least 5 M channels, with a realistic blob mix
  including listing-resume values of 100 KiB to 1 MiB on a few
  percent of channels, and a live delta of at least 1 GiB;
- writers at a sustained rate in the server's normal deferred
  group-commit mode (pops, completes, enqueues);
- one client paging `CHANNEL.ITERSTATE` through a whole state at
  1,000 records per page, as the reconcile does;
- checkpoints and merges on their normal timers.

Run the same workload against three builds: current main, `OrdMap`
without jemalloc, `OrdMap` with jemalloc. Record peak and post-run
anonymous RSS, jemalloc allocated/active/resident (where available),
and p99 owner command latency, in the PR.

Pass thresholds, fixed now:

- The current build must show the growth (peak anonymous RSS at least
  3x its pre-walk level); otherwise the harness does not reproduce the
  problem and the run is invalid.
- `OrdMap` + jemalloc: peak anonymous RSS during the walk at most
  pre-walk + 2 GiB; 15 minutes after the walk and writes drain,
  anonymous RSS within 20% of pre-walk, and allocator resident minus
  active below 1 GiB.
- p99 owner command latency no more than 20% above the current
  build's, and commit throughput no more than 20% below it.

### Other

- Metrics test: the five new gauges appear in `/metrics`; the RSS
  ones are non-zero on Linux.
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
