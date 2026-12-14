# Channel-server persistent delta maps and jemalloc Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Holding a store view no longer makes the owner copy whole
partition deltas, freed memory goes back to the OS, and the server
exports memory telemetry that tells data from allocator retention.

**Architecture:** Blob payloads become shared (`Option<Arc<..>>` with
`Arc<str>` values) so a value clone is a refcount bump; live and frozen
deltas become `imbl::OrdMap` so a view is O(partitions) and a write
under a view copies one tree path; jemalloc becomes the channel-server
binary's allocator with background purging; RSS, jemalloc stats and the
snapshot readings are sampled off the owner and rendered from a cache.
`channel-load` gains a paced reconcile-shaped walker and a 1 s external
RSS sampler, and a `test-hooks` feature holds checkpoints open, so the
fix is proven on two production-shaped scenarios against current main.

**Tech Stack:** Rust 2024 (rustc 1.97), tokio, `imbl`,
`tikv-jemallocator`, `tikv-jemalloc-ctl`; Prometheus rules; Grafana JSON.

**Spec:** `docs/superpowers/specs/2026-12-14-channel-delta-persistent-map-design.md` (rev 4)

## Global Constraints

- Work in `backlog-server/` (cargo workspace), crate `channel_server`,
  on branch `feature/channel-delta-persistent-map`. Test command form:
  `cargo test -p channel_server <one filter>`.
- New crates only: `imbl`, `tikv-jemallocator` (feature
  `background_threads`), `tikv-jemalloc-ctl` (feature `stats`); latest
  releases that build with rustc 1.97, pinned in `Cargo.lock`. Seeding
  the offline cache (`~/.cache/agentbus-cargo`) needs network and the
  user's OK.
- jemalloc is the `#[global_allocator]` of the `channel-server` binary
  only (`src/main.rs`), not of the library, `channel-load` or
  `backlog-server`.
- No `/proc` read, `read_dir`, `getrlimit` or `mallctl` on the owner
  task or in `refresh_views` (today `process_stats` reads
  `/proc/self/fd` there; Task 3 moves it into the sampler).
- Order: Task 0 (done) → 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8. Task 2 needs
  Task 1; Task 5 needs Task 3 (`memstats`); Tasks 1, 2 and 5 are
  implemented offline, each on top of the previous tasks' commits.
- The pinned `imbl` 7.0.2 `OrdMap` node size is 16 (`ORD_CHUNK_SIZE`,
  `imbl-7.0.2/src/config.rs:22`, without the `small-chunks` feature,
  which must stay off).
- Point-in-time semantics of every view stay exactly as today.
- The delta cap stays an estimate (`channel_bytes`, `ENTRY_OVERHEAD`).
- No hostnames or IPs except localhost/127.0.0.1 in code, tests, docs,
  commits. No mention of the AI agent in commits.
- `cargo clippy -p channel_server --all-targets` clean, with and
  without `--features test-hooks`; keep the crate's line style.
- The temporary root-level copies of the design and this plan
  (`2026-12-14-channel-delta-persistent-map-{design,plan}.md`) are
  removed from the branch before any PR or local merge to main.

## Review Focus

- `unfreeze` while views are held: live wins on equal IDs, and an older
  view still sees its pre-unfreeze state → test in Task 2.
- A merge in flight (`MergeJob.delta`) while the owner keeps writing
  live and a scan holds both: the merge writes exactly the frozen
  contents → test in Task 2.
- `delta_bytes` equals `delta_bytes_recount` after puts, blob sets,
  blob removals (including the last field), freeze/publish and unfreeze
  → extend `delta_bytes_matches_recount` in Task 2.
- A `/proc/self/status` line missing or unparsable, or allocator stats
  not enabled: that gauge is omitted, never exported as 0, the rest
  still render → tests in Task 3.
- The checkpoint hold must not exist in a production build: without
  the feature the env var is never read → check in Task 4.
- A checkpoint or merge still running when the drain measurement is
  taken would count held data as allocator retention → quiesce step in
  Task 5, used by Task 7.

---

### Task 0: Crates and offline cache (done, 2b40c3b)

Already on the branch: `imbl` 7.0.2, `tikv-jemallocator` 0.8.0
(`background_threads`), `tikv-jemalloc-ctl` 0.8.0 (`stats`), the
`test-hooks = []` feature, `make` in the Docker builder stage, the
offline cache seeded, offline `cargo build -p channel_server` and
`docker build` verified. Nothing to implement.

- [ ] **Verify only:** offline `cargo build -p channel_server` in the
  implementer image passes before Task 1 starts.

### Task 1: Shared, allocation-free blob payloads

**Files:**
- Modify: `channel-server/src/blobs.rs`; `channel-server/src/store.rs`
  (`commit`'s pre-check at :506, `channel_bytes` at :868); call sites
  the `get` signature touches (`merge.rs`, `scan.rs`, `base.rs`)
- Test: `blobs.rs` `mod tests`

**Interfaces:**
- Produces: `pub struct Blobs(Option<Arc<BTreeMap<BlobField,
  Arc<str>>>>)`; `Default` is `Blobs(None)`; same public API (`new`,
  `set`, `remove`, `get(&self, f) -> Option<&str>`, `is_empty`,
  `encode`, `decode`, iteration, `Debug`). Invariant: the inner map is
  never `Some(empty)`; `set`, `remove` and `decode` normalise an empty
  map to `None`, so the derived `PartialEq`/`Eq` compare by contents.
  `set`/`remove` use `Arc::make_mut` on the field map (copying only
  `Arc<str>` pointers).
- Produces: `pub fn encoded_len(&self) -> usize`, equal to
  `encode().len()` without allocating; `channel_bytes` uses it.
- Produces: `pub fn validate(field: BlobField, value: &str) ->
  Result<(), BlobError>`, the same checks as `set` without allocating;
  `Store::commit` uses it instead of `Blobs::new().set(..)`; `set` calls
  it too, so the checks have one source.
- No copy counter: sharing is proven by pointer and `Arc::strong_count`
  assertions.

- [ ] **Step 1: Write the failing tests:**
  - `empty_blobs_hold_no_map`: `Blobs::default()`, `Blobs::new()`, set
    then remove the only field, and `decode` of an empty encoding are
    all `Blobs(None)` and equal.
  - `clone_shares_the_payload`: 1 MiB `listing_resume`; `b = a.clone()`
    → equal, `a.get(..).unwrap().as_ptr() == b.get(..).unwrap().as_ptr()`.
  - `one_field_update_copies_no_payload`: `a` holds 1 MiB
    `listing_resume` plus one short field; `b = a.clone()`; `b.set(<short
    field>, "z")` → `a` unchanged; `b`'s `listing_resume` pointer equals
    `a`'s; the two field maps are different `Arc`s.
  - `encoded_len_matches_encode`: empty, one short field, every field,
    1 MiB `listing_resume` → `encoded_len() == encode().len()`.
  - `validate_matches_set`: for a valid value, an over-cap value and
    each field with a format rule, `validate` and `Blobs::new().set`
    return the same `Ok`/`Err`.
  - Existing `encode_decode_roundtrip` (:478) still passes.
- [ ] **Step 2:** `cargo test -p channel_server blobs::tests` → fails.
- [ ] **Step 3:** Implement; switch `commit` to `validate` and
  `channel_bytes` to `encoded_len()`; fix call sites without adding
  payload clones.
- [ ] **Step 4:** `cargo test -p channel_server` all pass; clippy clean.
- [ ] **Step 5: Commit** "Share channel blob payloads between clones".

### Task 2: `OrdMap` deltas

**Files:**
- Modify: `channel-server/src/store.rs` (types, `apply_put` :540,
  `apply_blob` :569, `scan_view` :615, `freeze` :670, `unfreeze` :696,
  `publish` :715, `delta_map_bytes` :874, module and `ScanView` docs,
  `ENTRY_OVERHEAD` :71); `merge.rs` (`MergeIter` :63 and its unit tests
  at :169 and :219, which build the delta as a `DeltaMap`); `scan.rs`,
  `owner.rs` where the types surface
- Test: `store.rs` and `merge.rs` `mod tests`

**Interfaces:**
- Consumes: Task 1's `Blobs`.
- Produces: `pub type DeltaMap = imbl::OrdMap<ChannelId, Channel>;`
  (default `Arc` pointers, `#[doc(hidden)]` re-exported from the crate
  root for the cost tests) for `Store.live: Vec<DeltaMap>`,
  `FrozenDelta.delta`, `ScanView.live: Vec<DeltaMap>`,
  `ScanView.frozen: Vec<Option<DeltaMap>>`, `MergeJob.delta`;
  `MergeIter::new(base: &PartitionBase, delta: &DeltaMap)` with field
  `delta_iter: Peekable<imbl::ordmap::Iter<'a, ChannelId, Channel>>`.
  No outer `Arc`.
- Produces: `#[doc(hidden)] pub fn channel_bytes(channel: &Channel) ->
  u64` (was private), for the cost tests.
- Produces (test-only): `pub(crate) fn channel_clones() -> u64`,
  `reset_channel_clones()`: `Channel` gets
  `#[cfg_attr(not(test), derive(Clone))]` and a `#[cfg(test)]` manual
  `impl Clone` that bumps a thread-local counter. Integration tests
  must not rely on it.
- Produces: `pub(crate) const NODE_ENTRIES: usize = 16;` with a doc
  comment citing `imbl-7.0.2/src/config.rs:22` (`ORD_CHUNK_SIZE`), and
  `pub(crate) fn depth_bound(n: usize) -> usize` = ceil(log_{8}(max(n,
  2))) + 1 (minimum fill NODE_ENTRIES/2). The implementer re-reads the
  constant from the pinned source and stops if it differs.

- [ ] **Step 1: Write the failing tests** in `store.rs` `mod tests`
  (reuse `put` :981, `same_partition_pair` :1087, temp-store setup; add
  `ids_in_partition(p, n) -> Vec<ChannelId>`):
  - `taking_a_view_clones_nothing`: store with 10_000 channels;
    `reset_channel_clones(); let v = store.scan_view();` →
    `channel_clones() == 0`.
  - `put_without_a_view_clones_once`: no view; a `Put` to an existing
    ID → `channel_clones() <= 1` (the `current` clone, store.rs:477).
  - `retention_per_entry_is_bounded_and_independent_of_size`: for
    N = 50_000 and 4N in one partition, every 50th with a 100 KiB
    `listing_resume`: 200 rounds of (`scan_view()` pushed to a `Vec`,
    commit one `Put` to a random existing ID there) → `channel_clones()
    / 200 <= 1 + depth_bound(n) * NODE_ENTRIES`; average at 4N ≤ 2× the
    average at N. (The old code clones N per write.)
  - `scan_does_not_block_commit` (rewrite of :1595, no `Arc::as_ptr`):
    with a view held, a commit to partition p is visible in the store
    and not in the view, and costs ≤ `1 + depth_bound * NODE_ENTRIES`
    clones however large the other partitions are.
  - `views_keep_their_point_in_time_across_writes_to_every_partition`:
    one channel per partition at tier 1; `v1`; tier 2 everywhere; `v2`;
    tier 3 → `v1` reads 1, `v2` 2, store 3.
  - `view_does_not_see_an_in_place_record_update`: `v`; a record-only
    `Put` on an existing ID (the `get_mut` path) → `v` returns the old
    record. If it fails, switch `apply_put` to `insert`.
  - `unfreeze_under_a_held_view_keeps_live_wins_and_the_view`: put
    a(t1), b(t1); freeze; put a(t2); `v`; unfreeze; put b(t3) → store
    a=t2, b=t3; `v` a=t2, b=t1.
  - `views_survive_freeze_and_publish`: `v` before freeze; freeze,
    merge, publish → `v` reads pre-freeze values.
  - `merge_writes_exactly_the_frozen_delta_while_live_changes`: put a,
    b; freeze; put a(t9), c; merge; publish; reopen → a=t9, b and c
    present; the generation holds a's frozen value.
  - Extend `delta_bytes_matches_recount` (:1495) with blob set, blob
    remove (incl. the last field), freeze, unfreeze, publish.
- [ ] **Step 2:** `cargo test -p channel_server store::tests` → fails.
- [ ] **Step 3:** Swap the map type (incl. the `merge.rs` tests);
  `freeze` via `std::mem::take`; `unfreeze` inserts frozen entries only
  where live has none. Update the module and `ScanView` docs
  (structural sharing, retention bound).
- [ ] **Step 4:** `cargo test -p channel_server` all pass.
- [ ] **Step 5: Cost and calibration** in a new integration test
  `channel-server/tests/delta_cost.rs` using only the `#[doc(hidden)]`
  `DeltaMap`, `Channel`, `Blobs` and `channel_bytes` (no store, no WAL),
  with its own counting `#[global_allocator]` (net outstanding bytes),
  two `#[ignore]` tests:
  - `entry_overhead`: for 4_000 / 40_000 / 400_000 entries × blob mixes
    (none; 2-4 fields of 20-200 bytes; that plus 2% 100 KiB
    `listing_resume`): net bytes after building the map minus net bytes
    before, against Σ `channel_bytes`. Estimate within +0/+25% in every
    case; set `ENTRY_OVERHEAD` and, if needed, `BLOB_FIELD_OVERHEAD`
    per field. Also print `node_entry_bytes` = net bytes per entry with
    no blobs (the size a copied node costs per entry, payloads
    excluded); Task 7 uses it.
  - `get_insert_latency`: 10 M entries over 256 maps; p99 of `get` and
    `insert`, `OrdMap` vs `BTreeMap`, with and without a clone held.
    Pass: `OrdMap` p99 ≤ 1.3 × `BTreeMap` p99; else stop and report.
  Run `cargo test --release -p channel_server --test delta_cost --
  --ignored --nocapture`; record the tables and constants in doc
  comments.
- [ ] **Step 6:** `cargo test -p channel_server`; clippy clean.
- [ ] **Step 7: Commit** "Keep channel deltas in a structurally shared
  map".

### Task 3: jemalloc and memory gauges sampled off the owner

**Files:**
- Create: `channel-server/src/memstats.rs`; `lib.rs`: `pub mod memstats;`
- Modify: `src/main.rs` (allocator, `malloc_conf`, read-back, enable,
  test); `src/app.rs` (`OwnerRuntime` :288 and `standalone()` :331,
  `refresh_views` :1316, `build_snapshot` :1332); `src/server.rs`
  (start the sampler where the serving `OwnerRuntime` is built, :134);
  `src/metrics.rs` (`ChannelMetrics::render` :180, tests :465 and :482);
  the README that documents `CHANNEL_SERVER_SNAPSHOT_MAX_AGE`
  (jemalloc, `background_thread`, `_RJEM_MALLOC_CONF`, the five gauges)
- Test: `memstats.rs`, `metrics.rs`, `main.rs` `mod tests`

**Interfaces:**
- `memstats.rs`:
  - `#[derive(Clone, Copy, Default)] pub struct ProcMemory { pub anon:
    Option<u64>, pub file: Option<u64> }` (bytes);
    `pub fn parse_proc_status(text: &str) -> ProcMemory` (`RssAnon:` /
    `RssFile:` kB × 1024; unparsable → `None`);
    `pub fn proc_memory(pid: Option<u32>) -> ProcMemory` (`self` or
    `<pid>`; error → both `None`). Task 5 reuses these.
  - `#[derive(Clone, Copy)] pub struct AllocatorStats { pub allocated:
    u64, pub active: u64, pub resident: u64 }`;
    `pub fn enable_allocator_stats()` (private `AtomicBool`);
    `pub fn allocator_stats() -> Option<AllocatorStats>`: `None` unless
    enabled, else advance `epoch` and read `stats.*`; `None` on error.
  - `pub fn jemalloc_config_ok() -> bool`: reads back
    `opt.background_thread` and `config.stats`; true only if both on.
  - `#[derive(Clone, Default)] pub struct MemReadings { pub proc:
    ProcMemory, pub alloc: Option<AllocatorStats>, pub snapshots: u64,
    pub oldest_snapshot_age: u64, pub open_fds: u64, pub fd_limit: u64
    }`.
  - `pub fn spawn_sampler(dir: PathBuf, readings:
    Arc<Mutex<MemReadings>>)`: tokio task; every 1 s, inside
    `spawn_blocking`: `proc_memory(None)`, `snapshot::count(&dir)`,
    `snapshot::oldest_age(&dir, now)`, and the fd count and soft limit
    (`backlog_core::metrics::process_stats(0, 0)`'s `open_fds` /
    `fd_limit`); every 5th tick also `allocator_stats()`; stores into
    the mutex.
- `OwnerRuntime` gains `pub mem: Arc<Mutex<MemReadings>>`.
  `standalone()` gives a default (all-zero) one and starts no sampler,
  so unit tests spawn no sampler. Only `server.rs` (the serving path)
  calls `spawn_sampler(store_dir, rt.mem.clone())`.
- `refresh_views` (all call sites keep their arguments) clones
  `rt.mem`, calls `build_snapshot(owner, expired_total, &mem)`, builds
  `ProcessStats { connections: conn::connections(), connection_limit:
  rt.connection_limit, open_fds: mem.open_fds, fd_limit: mem.fd_limit }`
  and calls `rt.metrics.render(&snapshot, &proc, &mem)`. It no longer
  calls `process_stats`. `Snapshot.snapshots` and
  `oldest_snapshot_age` stay, filled from `mem`.
- `ChannelMetrics::render(&self, snap, proc, mem: &MemReadings)` emits
  `channel_process_resident_anon_bytes`,
  `channel_process_resident_file_bytes`,
  `channel_allocator_allocated_bytes`,
  `channel_allocator_active_bytes`,
  `channel_allocator_resident_bytes`, each only when present. HELP:
  allocated = bytes the process holds; resident − active = allocator
  overhead plus unused pages jemalloc keeps.
- `main.rs`: `#[global_allocator] static GLOBAL:
  tikv_jemallocator::Jemalloc`; the crate's exported `malloc_conf` with
  `"background_thread:true"`; at startup `if jemalloc_config_ok() {
  enable_allocator_stats() } else { error!(..) }`.

- [ ] **Step 1: Write the failing tests:**
  - `parse_proc_status_reads_anon_and_file`: `"VmRSS:\t 300
    kB\nRssAnon:\t 200 kB\nRssFile:\t 100 kB\n"` → anon `200*1024`,
    file `100*1024`.
  - `parse_proc_status_omits_what_it_cannot_read`: `"RssAnon:\t garbage
    kB\n"` → both `None`.
  - `proc_memory_of_self_is_nonzero`: `proc_memory(None).anon >
    Some(0)`.
  - `allocator_stats_are_off_unless_enabled`: library tests never
    enable → `None` (runtime flag, not compiled feature).
  - `sampler_fills_the_readings` (tokio test): `spawn_sampler` on a temp
    dir with one snapshot dir; within 3 s the readings show
    `snapshots == 1`, `open_fds > 0`, `proc.anon.is_some()`.
  - `render_emits_present_memory_gauges_only`: anon 5, file `None`,
    alloc (1, 2, 3) → has `channel_process_resident_anon_bytes 5` and
    `channel_allocator_resident_bytes 3`, no `..._file_bytes` line;
    `MemReadings::default()` → no `channel_process_resident_` and no
    `channel_allocator_` line.
  - Adapt `render_lists_snapshot_age_and_reclaims` (:465) and
    `renders_every_family` (:482) to the new signature.
  - `main.rs` `#[cfg(test)] jemalloc_is_configured`: asserts
    `jemalloc_config_ok()` (the bin test target uses jemalloc, so a
    build missing `background_threads` or `stats` fails here).
- [ ] **Step 2:** `cargo test -p channel_server memstats`, `metrics`,
  `--bin channel-server` → fail to compile.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `cargo test -p channel_server` all pass; clippy
  clean; `grep` confirms `refresh_views` and `build_snapshot` call no
  `process_stats`, `snapshot::count`, `oldest_age`, `/proc` or
  `mallctl`.
- [ ] **Step 5: Smoke:** release `channel-server serve`, temp
  `CHANNEL_SERVER_DATA_DIR`, 127.0.0.1; after 10 s `curl -s
  127.0.0.1:<metrics port>/metrics` shows all five gauges non-zero and
  the fd and snapshot gauges; stop it.
- [ ] **Step 6: Commit** "Run channel-server on jemalloc and export
  memory gauges".

### Task 4: Test-only checkpoint hold

**Files:**
- Modify: `channel-server/src/owner.rs` (`Owner`, `begin_checkpoint`
  :293, `CheckpointJob` :387, `CheckpointJob::run` :402),
  `channel-server/src/server.rs` (set the hold from the env at serve
  start)
- Test: `app.rs` `mod tests` (it already builds owners and runs
  checkpoints, e.g. near :1876)

**Interfaces:**
- All under `#[cfg(feature = "test-hooks")]`: `Owner` gains `pub
  checkpoint_hold: Duration` (default zero); `begin_checkpoint` copies
  it into a `hold: Duration` field of `CheckpointJob`; `run`, after
  writing its files, sleeps `hold` while still holding `view`.
  `server.rs` sets `owner.checkpoint_hold` from
  `CHANNEL_SERVER_TEST_CHECKPOINT_HOLD_SECS` (u64 seconds) and logs a
  warning when it is non-zero. No process-global state, so parallel
  tests are unaffected. Without the feature none of it is compiled.

- [ ] **Step 1: Write the failing test**
  `checkpoint_hold_keeps_the_job_running` (`#[cfg(feature =
  "test-hooks")]`, in `app.rs` tests): an owner from the existing test
  setup with `checkpoint_hold = 1 s`; `owner.checkpoint()` takes ≥ 1 s
  and returns `Ok`; with the default hold it takes < 1 s.
- [ ] **Step 2:** `cargo test -p channel_server --features test-hooks
  checkpoint_hold` → fails.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Tests pass with and without the feature; clippy clean
  both ways; `strings` on `cargo build --release --bin channel-server`
  (no feature) finds no `CHANNEL_SERVER_TEST_CHECKPOINT_HOLD_SECS`.
- [ ] **Step 5: Commit** "Add a test-only hook that holds channel
  checkpoints open".

### Task 5: Paced walker, honest counters and 1 s sampling in `channel-load`

**Files:**
- Modify: `channel-server/src/bin/channel-load.rs`

**Interfaces:**
- Consumes: Task 3's `memstats::proc_memory` (Task 5 starts after
  Task 3 is committed).
- Import: `--parked-percent <f>` (default 10) of rows get
  `"state":"low_subs"` instead of `scheduled`; imported rows carry only
  short blob fields (2-4 of 20-200 bytes), so a 20 M template stays a
  few GB on disk. Large blobs enter through writes:
  `--big-resume-percent <f>` (default 3) of the writer's `SETMETA
  listing_resume` ops send a value of uniform size in
  `--big-resume-min`..`--big-resume-max` (102400, 1048576), so they
  sit in the delta, which is what a held view copies.
- `--rss-seed-walk`: one connection repeats what `reconcile --repair
  rss-seed` sends (`scrape_exchange/channel_queue_reconcile.py`
  `_iter_channel_id_members`): per tier `CHANNEL.ITERSTATE scheduled
  <cursor> <page> TIER <t> FIELDS next_due` until the cursor ends, then
  each terminal state: `State::STATES` mapped with `State::name()`,
  skipping `PendingResolution` and `Scheduled` (the same 12 names as
  `ChannelState.terminal_states()` in
  `scrape_exchange/channel_scrape_queue.py`):
  `CHANNEL.ITERSTATE <state> <cursor> <page>`; restarts when done.
  `--scan-page <n>` (1000), paced at `--scan-pages-per-sec <f>`.
  Counts `scan_pages_ok`, `scan_errors`, `p99_scan_ms`,
  `scan_pages_target` (= rate × drive seconds).
- Writer paced at the existing `--rate`; counters `writes_attempted`,
  `writes_ok`, `pops_with_items`, `pop_retries` (`[retry_after>0,
  []]`), `busy_replies` (`-BUSY`), `errors`, `p99_all_ms`,
  `writes_ok_per_s`.
- Phases: `--warmup-seconds` (300), drive `--duration`, then quiesce,
  then `--drain-seconds` (900) with no load. Quiesce (needs
  `--metrics-url`): after load stops, wait until
  `channel_checkpoint_run_seconds_count` has increased twice (so any
  held or in-flight checkpoint has finished and a later one ran) and
  `channel_delta_bytes` is unchanged across two samples 30 s apart;
  report `quiesce_seconds`. The drain timer starts after that.
- `--server-pid <pid>`: every 1 s `memstats::proc_memory(Some(pid))`;
  reports `anon_pre` (end of warm-up), `anon_peak` (drive), `anon_end`,
  `anon_drained`, `growth = anon_peak − anon_pre`, `residual =
  anon_drained − anon_pre`.
- `--metrics-url <url>`: used for quiescing, and at the same instants
  scrape `channel_delta_bytes` and `channel_allocator_*` when present;
  also `delta_peak`.
- Output: final block of `key=value` lines with all values above.

- [ ] **Step 1:** Unit tests in the binary's `#[cfg(test)] mod tests`:
  ITERSTATE argument vectors for a scheduled-tier page and a
  terminal-state page equal literal vectors from the Python client;
  `[5, []]` POP reply counts as a retry, `[0, [[..]]]` as items;
  `-BUSY x` counts as busy, not a write; the pacer issues `rate ×
  seconds` ± 1 pages on a simulated clock.
- [ ] **Step 2:** Implement.
- [ ] **Step 3: Smoke** against a local release server: `--channels
  100000 --warmup-seconds 20 --duration 30 --rss-seed-walk
  --scan-pages-per-sec 5 --server-pid <pid> --drain-seconds 30` prints
  the block with `scan_pages_ok` within 5% of `scan_pages_target`,
  `scan_errors = 0`, non-zero anon values.
- [ ] **Step 4:** clippy clean. **Commit** "Add a paced rss-seed
  walker, success counters and RSS sampling to channel-load".

### Task 6: Alert and Grafana panel

**Files:**
- Modify: `files/prometheus-alerts-scrapers.yml` (channel_server group,
  after `ChannelServerWalNearCap`); `files/grafana-youtube.json` (next to
  the panel with expr `channel_delta_bytes{job="channel_server"}`)

- [ ] **Step 1:** Alert `ChannelServerHeapOverBudget`, warning:
  `channel_process_resident_anon_bytes > 4 * channel_delta_cap_bytes`
  for 15m; description: a process-memory budget, not proof of
  allocator retention; compare `channel_allocator_allocated_bytes` with
  `channel_allocator_resident_bytes − channel_allocator_active_bytes`.
- [ ] **Step 2:** Validate the rules with promtool (inside a
  `prom/prometheus` container with `files/` mounted read-only) →
  SUCCESS.
- [ ] **Step 3:** Timeseries panel "channel-server memory" (bytes): the
  five gauges plus `channel_delta_bytes`, all `{job="channel_server"}`,
  next free panel id; `python3 -m json.tool` passes.
- [ ] **Step 4: Commit** "Alert and graph channel-server memory".

### Task 7: Workload reproduction and acceptance gate

Run on the workstation (not a production host), release builds, one
run at a time. Footprint: the 20 M template is a few GB (short blobs
only); each run's copy grows by its WAL and generations (tens of GB at
most); delete each copy after its run. Check ≥ 100 GB free before
starting and leave `--disk-reserve-bytes` at its default.

- [ ] **Step 1: Build first**, into separate dirs, before any
  calibration:
  - A = `main` + cherry-pick of the Task 4 commit + `[features]
    test-hooks = []` added to `channel-server/Cargo.toml`, in a
    temporary worktree, never committed to main or pushed. If the
    cherry-pick conflicts (the branch's `owner.rs`/`server.rs` have
    moved), re-apply the Task 4 hunks by hand; they are small and touch
    only the checkpoint job and serve start. Build with `--features
    test-hooks` and confirm the warning appears with the env set.
  - B = branch at the Task 2 commit (temporary worktree; no jemalloc).
  - C = branch head, `--features test-hooks`.
  Use `channel-load` from the branch head for every run.
- [ ] **Step 2: Calibrate on A.** Import 20 M channels into a template
  data dir. Find the highest `--scan-pages-per-sec` and `--rate` A
  sustains for 30 min with `pop_retries + busy_replies` < 1% of
  `writes_attempted` and `scan_pages_ok ≥ 0.95 × scan_pages_target`.
  Fix all `channel-load` arguments and server env for every later run.
- [ ] **Step 3: Scenario 1 (paged reconcile walk)** for A, B, C, each on
  a fresh copy of the template: warm-up 300 s, drive 1800 s with
  `--rss-seed-walk`, quiesce, drain 900 s; default checkpoints, hold
  unset.
- [ ] **Step 4: Scenario 2 (long checkpoint)** for A and C, fresh
  copies, identical `CHANNEL_SERVER_DELTA_CAP`, `--rate` and blob mix:
  pick the cap so the delta settles at 35-45% of `delta_hard` at the
  fixed rate (check `channel_delta_bytes` on A; record the delta's
  entry count E from `channel_delta_bytes` / mean `channel_bytes`),
  `CHANNEL_SERVER_TEST_CHECKPOINT_HOLD_SECS=300`, no walker, drive
  1500 s (at least 4 holds; checkpoints do not overlap), quiesce, drain
  900 s. Record W = entries written per hold.
- [ ] **Step 5: Expected C number for scenario 2**, computed and
  written down before the C run: per-hold retention bound R = min(W ×
  (1 + depth_bound(E/256) × NODE_ENTRIES), E) × `node_entry_bytes`
  (Task 2 Step 5; payloads excluded, they stay shared). Bound for C's
  growth: R + 1 GiB.
- [ ] **Step 6: Gate** (fixed before the runs):
  - Valid: every run has `writes_ok` within 10% of A's in the same
    scenario, retries + BUSY < 1% of attempts, `scan_errors = 0`, and
    in scenario 1 `scan_pages_ok ≥ 0.95 × scan_pages_target`.
  - A, scenario 1: `growth ≥ 4 GiB`; otherwise the harness is invalid:
    stop and report.
  - B, scenario 1: `growth ≤ 0.25 × A.growth`.
  - C, each scenario: `growth ≤ 0.15 × A.growth` (same scenario);
    `residual ≤ 0.5 GiB` (measured after quiesce + drain).
  - C, scenario 2: `growth ≤ R + 1 GiB` (Step 5).
  - C vs A: `p99_all_ms ≤ 1.2 × A`; `writes_ok_per_s ≥ 0.9 × A`.
- [ ] **Step 7:** Record every run's final block and R in a "Results"
  section of the spec and in the PR description. On any failed
  threshold, stop and report which, with the numbers.
- [ ] **Step 8:** Before the PR: `git rm` the root-level
  `2026-12-14-channel-delta-persistent-map-design.md` and
  `2026-12-14-channel-delta-persistent-map-plan.md`, commit, and scan
  the branch diff for hostnames/IPs.

### Task 8: Rollout (operations; each production step needs the user's approval)

- [ ] **Step 1:** Until the new image ships, the daily reconcile cron
  grows the old server's memory: ask the user whether to pause it or
  restart the server after it runs.
- [ ] **Step 2:** After merge, the user builds and pushes the image;
  with approval, recreate the channel-server container (shutdown can
  take up to the 15 min grace period).
- [ ] **Step 3:** Deploy the alert rule and Grafana panel from Task 6.
- [ ] **Step 4:** Watch the memory panel through the next daily
  reconcile: anonymous RSS stays within 2 GiB of its pre-run level.
  Report the numbers; if not, report and propose next steps.
