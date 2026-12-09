# Channel State Server Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Execution (owner decision):** subagent-driven, with the local Hermes
agent as the implementer: each task is sent as one agentbus `implement`
task (after the owner's OK for that send), Claude Code reviews the
resulting branch, runs the tests itself and asks before merging it into
`feature/channel-state-server`. Tasks run one at a time, in order.

Rev 4, after Hermes plan review round 1 (task 01M95K6516NANT4F99CNBES0QD,
25 findings, "Pn" markers), round 2 (task 01M95KRYG9G4SPV55YG093JYCS,
28 findings, "Qn") and round 3 (task 01M95MMMHPRH540MDHKN59KJ4W,
9 findings, "Tn").

**Goal:** Move YouTube channel scrape state for channel-ID members out of
Dragonfly into a new disk-backed Rust `channel-server`, with a Python
client behind the existing `ChannelScrapeQueue` interface and an offline
migration.

**Architecture:** `backlog-server/` becomes a Cargo workspace with a
shared `backlog-core` library, the unchanged video `backlog-server`
binary and a new `channel-server` binary (256 hash partitions of sorted
mmap'd records + blobs, in-RAM delta, WAL, per-partition merges, a
near-heap/hour-file schedule with durable leases). scrape-python gets
`BacklogChannelScrapeQueue`, a read-only `ChannelStateReader` for the
video and RSS scrapers, and export/verify/cleanup tools.

**Tech Stack:** Rust 2024 (tokio, memmap2, crc32fast, thiserror,
tempfile for tests); Python 3.14, `redis.asyncio`, pydantic-settings,
unittest, uv.

**Spec:** `channel-state-server-design.md` (rev 3). Read it before any
task; section names below refer to it. Where a task ports Python or Lua,
the code in `scrape_exchange/channel_scrape_queue.py` is the reference
and wins over any summary here.

## Global Constraints

- Python: `uv` for packages; `unittest` (never pytest); unit tests under
  `tests/unit`, integration tests under `tests/integration`.
- Python: lines ≤ 80 characters; type annotations on every variable;
  f-strings only; settings and CLI arguments via pydantic-settings.
- Rust: edition 2024, the repo's `rustfmt.toml`; every task ends with
  `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings`
  clean, run from `backlog-server/`.
- Public repo: no hostnames other than localhost and the scrape.exchange
  names, no IP addresses, no secrets, in code, tests or commit messages.
- Never change the video backlog-server's file formats, commands,
  replies or release profile (anti-goal).
- Channel RESP commands are named `CHANNEL.<NAME>`; the server listens
  on 6391 (RESP) and 9397 (metrics) by default.
- Data per channel: `RECORD_LEN = 112` bytes, `RECORD_LAYOUT_VERSION = 1`,
  `PARTITIONS = 256`; blob caps per the spec's table (listing_resume
  4096 B rejected; channel_title/name 256 B, handle/channel_handle
  128 B, note/last_error/last_partial_error 512 B truncated on a UTF-8
  char boundary; redirected_to/moved_to must be channel IDs).
- Lease touch every 300 s; default lease timeout 1800 s; near-heap cap
  10,000,000 entries; delta cap 2 GiB; WAL cap 4 GiB; reserved quota
  10% of each cap.
- `ChannelStateReader`: 2 s timeout, 3 retries, then raise.
- No new crates beyond what `backlog-server/Cargo.lock` already locks
  (implementation runs air-gapped). Randomness in tests and the load
  generator: `fastrand` (already locked via `tempfile`) as a
  dev-dependency; percentiles from a hand-rolled sorted sample, not
  `hdrhistogram` (Q23).
- Any step that runs against production (hws, Dragonfly, the scrapers)
  is marked **(owner OK)** and needs the owner's explicit OK first.
- Commits never name the AI agent; branch `feature/channel-state-server`.

## Review Focus

1. **Server restart during a long listing:** the worker still holds the
   channel; after restart its `TOUCH` must succeed and no other worker
   may pop that channel. Leases are durable (WAL `LeaseGrant`/`LeaseEnd`
   with wall-clock deadlines, plus the lease list in `MANIFEST`), a
   tightening of the spec's "in RAM". Tests in Task 11.
2. **A reconnect replays a non-idempotent command:** `MARKSOFT`,
   `BACKOFF`, `UPDATETIER` increment counters. The Python client does
   not auto-retry mutating commands after a connection error; it raises
   `ChannelServerUnavailable`. Reads are retried. Test in Task 23.
3. **Client clock skew:** scrapers on other hosts pass `now`. The server
   uses its own clock for "is it due" and for clamping
   (`due = max(due, server_now)`); client `now` only feeds interval
   arithmetic the Lua scripts did with ARGV. Test in Task 10.
4. **UTF-8 truncation:** a byte cap must never cut a multi-byte
   character. Tests in Task 6.
5. **Malformed channel IDs from the CLI or old data:** lowercase `uc`,
   surrounding whitespace, 23/25 chars, invalid last char. Reject with a
   message naming the ID, never panic, never import. Tests in Tasks 4
   and 23.

---

## Phase 0: workspace and shared crate (video store unchanged)

### Task 1: Golden compatibility fixtures for the video store (P1)

Captured **before** any refactor, with the current code. Three fixtures,
because a replayed transcript mutates state and `SNAPSHOT` replies
carry a timestamped path.

**Files:**
- Create: `backlog-server/tests/golden/README.md` (how each fixture was made)
- Create: `backlog-server/tests/golden/replies.txt` (request/reply pairs)
- Create: `backlog-server/tests/golden/pre/` (data dir before compaction) and `backlog-server/tests/golden/post/` (the generation files after one compaction of `pre/`)
- Create: `backlog-server/tests/golden_compat.rs`
- Modify: `backlog-server/src/server.rs`, `commands.rs` (feature `test-hooks`: `Running` keeps an `Arc` of the name → `QueueHandle` map it already builds for `Ctx`; a new `Request::ForceCompact` variant, compiled only with the feature, makes the owner call `start_compaction` at once; `pub async fn force_compact(&self, queue: &str) -> anyhow::Result<()>` on `Running` sends it (Q26))

**Interfaces:**
- Produces: `cargo test --test golden_compat --features test-hooks`; later tasks keep it green.

- [ ] **Step 1:** Add `force_compact` and the `test-hooks` feature.
- [ ] **Step 2:** Capture `replies.txt`: start the server
  (`server::start`) on an **empty** temp dir and send every `BACKLOG.*`
  command the dispatch in `backlog-server/src/commands.rs` accepts
  (enumerate them from the `match`; today ADD, POP, COMPLETE, MARK,
  TOUCH, FORCE, STATE, REQUEUE, REQUEUETOOOLD, UPLOADED, INFO, SNAPSHOT,
  CHECKPOINT and the rest found there), each with valid arguments and
  once with wrong arity, plus an unknown command and the generic
  commands (`PING`, `HELLO 2`, `HELLO 3`, `CLIENT SETNAME`/`GETNAME`,
  `AUTH` with a wrong password, `COMMAND`); also fetch `/metrics`.
  Record each reply (Q10). Normalisations, all listed in the README:
  the whole `SNAPSHOT` path → `<DATA>/snapshots/<STAMP>` (Q9); volatile
  `INFO` and metric values (uptime, timestamps, byte sizes) → `<N>`.
- [ ] **Step 3:** Capture `pre/` (a data dir after a deterministic
  sequence of ADD/MARK with fixed timestamps, no compaction) and
  `post/` (copy of `pre/`, then `Queue::open` + `start_compaction` +
  `compaction::run` + `finish_compaction` called directly; keep the
  generation files).
- [ ] **Step 4: Write `golden_compat.rs`**:
  `replies_unchanged` (empty dir, same requests, normalised replies
  equal `replies.txt`); `compaction_bytes_unchanged` (copy `pre/`, run
  the same direct compaction, generation files byte-identical to
  `post/`); `force_compact_works` (server on a copy of `pre/`,
  `force_compact`, then `INFO` reports the next generation).
- [ ] **Step 5:** `cargo test --test golden_compat --features test-hooks` → PASS on the unchanged code.
- [ ] **Step 6: Commit** `test: golden compatibility fixtures for backlog-server`.

### Task 2: Cargo workspace with root release profile (P11)

**Files:**
- Modify: `backlog-server/src/main.rs` (hidden `debug-panic` subcommand behind feature `test-panic`)
- Create: `backlog-server/tests/panic_abort.rs`
- Create: `backlog-server/Cargo.toml` as workspace root; move the package to `backlog-server/backlog-server/` (its `Cargo.toml`, `src/`, `tests/`)
- Modify: `backlog-server/Dockerfile` (build paths)

**Interfaces:**
- Produces: workspace members `backlog-server` (later `backlog-core`, `channel-server`); `[profile.release]` with `debug = 1` and `panic = "abort"` (comment kept) at the root only.

- [ ] **Step 1:** Add `debug-panic` (panics on purpose) behind
  `test-panic`, and `panic_abort.rs` with test `panic_aborts_process`:
  runs `cargo build --release --features test-panic --target-dir
  target/panic-test` once (marked `#[ignore]` so normal runs stay fast;
  run it with `--ignored`), executes the binary with `debug-panic`, and
  asserts the process died from `SIGABRT` (Unix signal 6), not exit
  code 101.
- [ ] **Step 2:** `cargo test --test panic_abort -- --ignored` → PASS on
  the current single package (profile applies).
- [ ] **Step 3:** Create the workspace root, move the package, copy the
  release profile verbatim to the root and delete it from the member.
  `Cargo.lock` and `rustfmt.toml` move to the workspace root; the
  Dockerfile copies the workspace root (`Cargo.toml`, `Cargo.lock`,
  member dirs) and builds `-p backlog_server` (Q25).
- [ ] **Step 4:** `cargo test -p backlog_server --features test-hooks`
  and `cargo test -p backlog_server --test panic_abort -- --ignored` →
  PASS, including `golden_compat`. `docker build` succeeds; when docker
  is not available in the implementer's container, skip it with a
  message and leave the image check to the reviewer **(owner OK)** (T9).
- [ ] **Step 5: Commit** `build: make backlog-server a cargo workspace`.

### Task 3: Extract `backlog-core` (P10)

**Files:**
- Create: `backlog-server/backlog-core/Cargo.toml`, `src/lib.rs`
- Move into core: `resp.rs`, `fsutil.rs`, `pacing.rs`, `fileformat.rs`, the snapshot helpers (`utc_stamp`, `link_snapshot`), WAL segment framing (`segment_path`, `segment_firsts`, `truncate_dir_before`, segment header read/write) as `walseg.rs`, process metrics (`ProcessStats`, `process_stats`)
- Create in core: `conn.rs` — the connection layer moved out of `server.rs`/`commands.rs`: accept loop, per-connection RESP parse/encode, connection limit, and the generic commands `AUTH`, `HELLO` (2/3), `PING`, `CLIENT SETNAME/GETNAME/SETINFO`, `SELECT`, `COMMAND`, `QUIT`, `INFO` server section; plus the HTTP `/metrics` server
- Modify: `backlog-server/backlog-server/src/*` to use `backlog_core::…`

**Interfaces:**
- Produces (crate `backlog_core`): `resp::{Parser, Value, Limits, encode, encode_proto, ProtocolError}`;
  `fsutil::{write_atomic, fsync_dir, tmp_path, remove_tmp_files, check_data_dir}`;
  `pacing::{Pacer, PacedFile, WritePacing, DropBehindReader}`;
  `fileformat::{Header, FileKind, KeyType, HEADER_LEN, FORMAT_VERSION}`;
  `walseg::{segment_path, segment_firsts, truncate_dir_before}`;
  `snapshot::{utc_stamp, link_snapshot}`; `metrics::{ProcessStats, process_stats}`;
  `conn::{ServerName, AppHandler, ServeOptions, serve, ConnState}` where
  `pub trait AppHandler: Send + Sync + 'static { fn call(&self, cmd: &[Vec<u8>], conn: &mut ConnState) -> BoxFuture<'_, Value>; fn info_sections(&self) -> String; fn metrics(&self) -> String; }`,
  `pub struct ServeOptions { pub name: ServerName, pub auth: Option<String>, pub limits: Limits, pub max_connections: usize, pub metrics_listener: Option<TcpListener>, pub stop: watch::Receiver<bool> }`
  and `pub async fn serve(listener: TcpListener, opts: ServeOptions, app: Arc<dyn AppHandler>) -> anyhow::Result<()>`
  (RESP accept loop with the connection semaphore, plus the HTTP
  `/metrics` server whose body is exactly `app.metrics()`; `serve`
  only routes and answers 404 for other paths; both stop when `stop`
  turns true) (Q1, T4). The video handler's `metrics()` calls today's
  `metrics::render` (per-queue families first, process families last),
  so its body stays byte-identical; the channel handler appends
  `process_stats` the same way.
  `ServerName` is the string reported in `INFO` (`backlog-server` for
  video, `channel-server` for channels). The video `AppHandler`
  reproduces today's metric text exactly; Task 1's `/metrics` capture
  pins it.
- `FileKind` gains `ChannelIds = 6, ChannelRecs = 7, ChannelBlobs = 8, SchedHour = 9, SchedNear = 10, ChannelWal = 11`; existing values unchanged.

- [ ] **Step 1:** Tests in core: `existing_file_kinds_keep_their_bytes`
  (`BaseIds as u8 == 1` … `Wal as u8 == 5`; a generation-1 header from
  `tests/golden/post/` parses (Q11)); `conn_hello_auth_ping_client` (a dummy
  `AppHandler`: `HELLO 2` and `HELLO 3` replies, `AUTH` wrong password
  → error, `CLIENT GETNAME` after `SETNAME`, `INFO` contains the
  `ServerName`).
- [ ] **Step 2:** Move the modules; video-specific types (`wal::Record`,
  `Queue`, `meta`, `codec`, lanes, compaction, `BACKLOG.*` dispatch)
  stay in `backlog-server`, which implements `AppHandler`.
- [ ] **Step 3:** `cargo test -p backlog_core` and
  `cargo test -p backlog_server --features test-hooks` → all pass,
  `golden_compat` unchanged (it is the parity test for the moved
  connection layer and the metrics text) (Q25).
- [ ] **Step 4: Commit** `refactor: extract backlog-core shared crate`.
- [ ] **Step 5 (owner OK):** build and deploy the video backlog-server
  from this commit on hws; watch it for one compaction cycle before
  Phase 1 code depends on the crate.

## Phase 1: channel-server (Rust)

All files below are under `backlog-server/channel-server/src/` unless
stated; package `channel_server`, binary `channel-server`.

### Task 4: Crate skeleton, channel ID codec, partition hash

**Files:** Create `Cargo.toml`, `lib.rs`, `id.rs`, `main.rs` (stub `serve` subcommand)

**Interfaces:**
- Produces: `pub struct ChannelId(pub u128)`;
  `ChannelId::parse(s: &str) -> Result<ChannelId, IdError>`;
  `impl Display for ChannelId` (back to `UC…`);
  `ChannelId::partition(&self) -> u8` = top 8 bits of a fixed
  multiplicative mix (never change it; it decides where data lives):
  `(self.0.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835) >> 120) as u8`;
  `pub const PARTITIONS: usize = 256`;
  `#[derive(thiserror::Error)] pub enum IdError { Length(String), Prefix(String), Char(String), LastChar(String) }`.

- [ ] **Step 1: Failing tests** in `id.rs`: `roundtrip_real_ids`
  (e.g. `UCIDDTKpFprPwQ36bbhYbSvw`, `UC6SOIzIoYSUqawUdE2MPMzA`,
  `UCc6h2MjQQD3XcuT8LyfLB2A`: `parse(s)?.to_string() == s`);
  `rejects_bad_last_char` (`UCIDDTKpFprPwQ36bbhYbSvx` → `LastChar`);
  `rejects_lowercase_prefix` (`ucIDDT…` → `Prefix`);
  `rejects_whitespace_and_length` (`" UC…"`, 23 and 25 chars → error
  whose message contains the input); `partition_spread` (1,000,000
  random valid IDs: each partition between 0.8× and 1.2× of 1/256).
- [ ] **Step 2:** `cargo test -p channel_server id::` → FAIL.
- [ ] **Step 3:** Implement. Base64url alphabet `A–Z a–z 0–9 - _`; the
  22nd char after `UC` must be one of `A Q g w`.
- [ ] **Step 4:** PASS. **Step 5: Commit** `feat(channel-server): channel ID codec`.

### Task 5: Fixed record and listing bucket

**Files:** Create `record.rs`

**Interfaces:**
- Produces: `pub const RECORD_LEN: usize = 112`, `pub const RECORD_LAYOUT_VERSION: u16 = 1`;
  `#[repr(u8)] pub enum State` (the 14 `ChannelState` values),
  `State::from_name(&str) -> Option<State>`, `State::name(self) -> &'static str`,
  `State::is_terminal(self) -> bool` (same set as `ChannelState.terminal_states()`);
  enums `Source`, `ForceMode`, `ForceSource`, `ErrorCode`,
  `ReconcileReason`, each with `from_name`/`name`; free text without a
  code goes to blobs;
  `pub enum ListingStatus { Complete, Partial, PreTracking, NeverScraped }` with Python names;
  `pub struct Record { state, tier: u8, source, flags: Flags, sched_seq: u32, next_due: u32, created: u32, state_changed: u32, last_attempt: u32, next_full_scrape: u32, video_ids_enumerated: u32, last_not_found: u32, next_retry: u32, last_sub_missing: u32, force_requested: u32, checked_at: u32, reconciled: u32, meta_subs: Opt32, meta_videos: Opt32, meta_views: Opt64, parked_subs: Opt32, parked_videos: Opt32, parked_views: Opt64, successful_scrapes: u16, unavailable_attempts: u8, not_found_attempts: u8, partial_attempts: u8, missing_sub_attempts: u8, retries_done: u8, force_mode, force_source, error_code, reconcile_reason }`;
  `Flags` bits: `TOPIC, SUBS_NOT_PUBLIC, PROGRESS_TRACKED, HAS_BLOBS, HAS_NEXT_DUE, NEXT_FULL_SET`;
  `Opt32`/`Opt64` with `u32::MAX`/`u64::MAX` meaning absent;
  `Record::encode(&self) -> [u8; RECORD_LEN]`, `Record::decode(b: &[u8]) -> Record`;
  `Record::field(&self, name: &str) -> Option<String>` (read view: every
  Python meta field name plus `state`, `tier`, `next_due`;
  `parked_subscriber_count`, `parked_video_count`, `parked_view_count`
  for the parked counts (P16));
  `Record::set_field(&mut self, name: &str, value: &str) -> Result<(), FieldError>`;
  `Record::clear_field(&mut self, name: &str) -> Result<(), FieldError>`;
  `pub const RESERVED_FIELDS: &[&str] = &["state", "tier", "next_due"]`
  and `pub const DERIVED_FIELDS: &[&str] = &["listing_bucket", "channel_id"]`
  (the single exclusion list; `FieldError::Reserved` for reserved names,
  `FieldError::Derived` for derived ones, both in `set_field` and
  `clear_field`) (Q18, Q22);
  `pub const FIELD_MAP: &[(&str, RecordField)]`: Python meta name →
  record field, e.g. `last_attempt_at`→`last_attempt`,
  `ts`→`state_changed`, `last_not_found_at`→`last_not_found`,
  `next_retry_at`→`next_retry`,
  `last_subscriber_count_missing_at`→`last_sub_missing`,
  `force_requested_at`→`force_requested`, `reconciled_at`→`reconciled`,
  `video_ids_enumerated_at`→`video_ids_enumerated`,
  `subscriber_count`→`meta_subs`, `parked_subscriber_count`→`parked_subs`
  (complete list from the field inventory in Task 19) (Q18);
  `pub fn listing_bucket(rec: &Record) -> Option<(u8, ListingStatus)>` (P3):
  `None` unless state is `scheduled`; otherwise `(tier, status)` with
  status `Complete` if `video_ids_enumerated` set; else if
  `PROGRESS_TRACKED` clear: `PreTracking` if `last_attempt` set, else
  `NeverScraped`; else `NeverScraped` if `successful_scrapes == 0`,
  else `Partial` — the rule of `_RECOUNT_LISTING_LUA`
  (`channel_scrape_queue.py:60-101`). The derived `listing_bucket` meta
  field is not stored.

- [ ] **Step 1: Failing tests**: `encode_decode_roundtrip` (every field
  set); `absent_counts_read_as_none`;
  `successful_scrapes_absent_unless_tracked`;
  `set_field_rejects_reserved`; `clear_field_rejects_reserved_and_derived`;
  `read_view_exposes_next_due_and_tier`;
  `listing_bucket_one_per_status` (one record per status plus a
  terminal one → `None`).
- [ ] **Steps 2–4:** FAIL, implement (little-endian, fields packed in
  the order listed, padded to 112), PASS.
- [ ] **Step 5: Commit** `feat(channel-server): fixed record`.

### Task 6: Blobs (P18)

**Files:** Create `blobs.rs`

**Interfaces:**
- Produces: `#[repr(u8)] pub enum BlobField { ListingResume, ChannelTitle, Name, Handle, ChannelHandle, RedirectedTo, MovedTo, Note, LastError, LastPartialError, SourceLabel }` with Python names
  (`SourceLabel`, wire name `source`, cap 256 B truncated on a char
  boundary: holds the original label when the record's source is
  `Source::Other` (open-ended labels such as `3rdparty:kaggle:<slug>`
  or a custom `DISCOVER_SOURCE`); the read view returns this label for
  `source` instead of `other`; it is cleared when the source is set to
  a fixed label. Added after the Task 5 review);
  `pub struct Blobs(BTreeMap<BlobField, String>)`;
  `Blobs::set(&mut self, f: BlobField, v: &str) -> Result<(), BlobError>` (cap table);
  `Blobs::encode(&self) -> Vec<u8>`, `Blobs::decode(&[u8]) -> Result<Blobs, BlobError>`;
  `BlobError::TooLarge { field, len }`, `BlobError::NotChannelId(String)`.

- [ ] **Step 1: Failing tests**: `listing_resume_over_cap_rejected`
  (4097 B → `TooLarge`); `title_truncated_on_char_boundary` (300 B of
  `"নমস্কার🙂"` repeated → ≤ 256 B, valid UTF-8);
  `handle_truncated_at_128`; `note_truncated_at_512_on_char_boundary`;
  `moved_to_must_be_channel_id`; `redirected_to_must_be_channel_id`;
  `encode_decode_roundtrip`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): per-channel blobs`.

### Task 7: Channel WAL

**Files:** Create `wal.rs`

**Interfaces:**
- Consumes: `backlog_core::walseg`, `fileformat::{Header, FileKind::ChannelWal}`.
- Produces: `pub enum Entry { Put { id: ChannelId, rec: Record }, Blob { id: ChannelId, field: BlobField, value: Option<String> }, Sched { tier: u8, id: ChannelId, due: u32, seq: u32 }, LeaseGrant { id: ChannelId, tier: u8, deadline: u32, token: u64 }, LeaseEnd { id: ChannelId } }`
  (`token` is the `LeaseToken` of Task 11; a touch is a new `LeaseGrant` with the same token and the new deadline);
  `pub struct Wal`; `Wal::open(dir: &Path) -> Result<Wal, WalError>`;
  `Wal::append(&mut self, entries: &[Entry]) -> Result<u64, WalError>`
  (one command's entries form one group; returns the group's LSN);
  `Wal::sync(&mut self) -> Result<(), WalError>`;
  `pub fn replay(dir: &Path, from: u64, f: impl FnMut(u64, Entry)) -> Result<u64, WalError>`;
  `Wal::size_bytes(&self) -> u64` (tracked in memory, no file system access); `Wal::truncate_before(&mut self, lsn: u64) -> Result<(), WalError>`.
  A failed group is a torn tail only when its body reaches end of file or the rest of the file is zeros; any other bad group is `WalError::Corrupt` (fixed after the Task 7 review).
  Groups are length-prefixed with a CRC32; a torn group at the tail is
  dropped on replay.

- [ ] **Step 1: Failing tests**: `append_replay_roundtrip`;
  `torn_tail_group_dropped`; `replay_from_lsn_skips_earlier`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): change log`.

### Task 8: Partition base generation

**Files:** Create `base.rs`, `counts.rs`

**Interfaces:**
- Produces: `pub struct Counts { pub by_state: [u64; 14], pub due_by_tier: Vec<u64>, pub listing: BTreeMap<(u8, ListingStatus), u64> }`
  where `due_by_tier` counts records with state `scheduled` and
  `HAS_NEXT_DUE` per tier, and `listing` counts `listing_bucket(rec)`;
  `Counts::add(&mut self, rec: &Record)`, `sub(&mut self, rec: &Record)`, `merge(&mut self, other: &Counts)`;
  `pub struct PartitionBase`; `PartitionBase::open(dir: &Path, p: u8, generation: u64) -> io::Result<PartitionBase>` (generation 0 = empty);
  `get(&self, id: ChannelId) -> Option<(Record, Option<Blobs>)>`;
  `iter(&self) -> impl Iterator<Item = (ChannelId, Record)> + '_`;
  `header_counts(&self) -> &Counts`; `wal_cut(&self) -> u64`;
  `pub fn write_generation(dir: &Path, p: u8, gen: u64, wal_cut: u64, items: impl Iterator<Item = (ChannelId, Record, Option<Blobs>)>, pacer: &Arc<Pacer>) -> io::Result<Counts>`
  (parameter named `generation`, `gen` is reserved in edition 2024; the shared pacer gives all merges one write budget)
  (writes `p<pp>/ids.<gen>`, `recs.<gen>`, `blobs.<gen>` as `.tmp`,
  fsyncs, renames; header carries `RECORD_LAYOUT_VERSION`, counts,
  `wal_cut`; counts computed from the records written);
  `const INDEX_STRIDE: usize = 4096`.

- [ ] **Step 1: Failing tests**: `write_open_get` (10,000 records, every
  7th with blobs); `header_counts_match_records`;
  `layout_version_mismatch_refused`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): partition base generation`.

### Task 9: Store, manifest and partition merge

**Files:** Create `manifest.rs`, `store.rs`, `merge.rs`

**Interfaces:**
- Consumes: Tasks 5–8.
- Produces: `pub struct Manifest { pub partitions: Vec<PartitionRef>, pub tiers: Vec<TierCursor>, pub leases: Vec<(ChannelId, u8, u32, u64)>, pub next_lease_token: u64, pub wal_start: u64, pub sched_lsn: u64, pub imported_at: Option<u32> }` (P7, P17; each lease is `(id, tier, deadline, token)`, and `next_lease_token` persists Task 11's never-reused token counter: on open it is `max(manifest value, highest token replayed from the WAL + 1)`),
  `PartitionRef { generation: u64, wal_cut: u64 }`, `TierCursor { hour: u32, near_file: String }`;
  `manifest::write(dir: &Path, m: &Manifest) -> io::Result<()>` (temp, fsync, rename, fsync dir), `manifest::read(dir: &Path) -> io::Result<Option<Manifest>>`;
  `pub struct Channel { pub rec: Record, pub blobs: Blobs }`;
  `pub struct Store`; `Store::open(dir: &Path, cfg: &StoreConfig) -> Result<Store>`
  (reads the manifest, opens partitions, deletes unpublished generation
  files, replays the WAL from `Manifest.wal_start`: `Put` and `Blob`
  entries are skipped when `lsn <= wal_cut` of their partition; `Sched`,
  `LeaseGrant` and `LeaseEnd` entries are replayed when `lsn > Manifest.sched_lsn` (the last LSN the persisted schedule and lease list cover; set by `checkpoint`; added after the Task 10 review so a restart does not re-add entries the schedule files hold) (idempotent:
  schedule entries are checked for validity at pop, leases keep the
  latest deadline); rebuilds counts = sum of headers + replay) (Q21).
  `wal_start` is computed by `Store::checkpoint` as
  `min(min over partitions of wal_cut, LSN of this checkpoint) + 1`,
  where a partition with no live or frozen changes counts as cut at
  the last LSN (fixed after the Task 9 review: otherwise a partition
  that never changes pins `wal_start` for ever),
  and WAL segments below it are deleted; snapshots link segments from
  the same `wal_start`;
  `Store::get(&self, id: ChannelId) -> Option<Channel>`;
  `Store::commit(&mut self, entries: Vec<Entry>) -> Result<u64>` (WAL
  append + group-commit sync, then apply to delta; counts updated by
  `sub(old)` / `add(new)` for every `Put`, which also moves the listing
  bucket (P3));
  `Store::counts(&self) -> &Counts`; `Store::dirty_partitions(&self) -> Vec<u8>`;
  `Store::freeze(&mut self, p: u8) -> Result<MergeJob>` (error when the partition is already frozen); `merge::run(job: MergeJob, pacer: &Arc<Pacer>) -> io::Result<MergeDone>` (background thread);
  `Store::publish(&mut self, done: MergeDone) -> Result<()>` (manifest rewrite with new gen and `wal_cut`, drop frozen delta, unlink old gen unless pinned by a snapshot);
  `Store::checkpoint(&mut self, tiers: Vec<TierCursor>, leases: Vec<(ChannelId, u8, u32, u64)>, next_lease_token: u64) -> Result<()>` (writes the manifest);
  `Store::delta_bytes(&self) -> u64`.

- [ ] **Step 1: Failing tests**: `commit_get_after_restart`;
  `merge_then_restart_counts_exact` (50,000 changes, merge half,
  restart; `counts()` equals a recount with `Counts::add` over every
  record read by `get`); `kill_during_merge_recovers` (`merge::run`
  without `publish`, reopen: old generation current, unpublished files
  deleted, nothing lost or doubled); `replay_skips_merged_entries`;
  `manifest_roundtrip_with_leases`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): store, manifest and merges`.

### Task 10: Schedule

**Files:** Create `schedule.rs`

**Interfaces:**
- Produces: `pub struct ScheduleConfig { pub tiers: u8, pub heap_cap: usize }` (default `heap_cap = NEAR_HEAP_CAP`) (Q24);
  `pub struct Schedule`; `Schedule::open(dir: &Path, cursors: &[TierCursor], cfg: ScheduleConfig, now: u32) -> io::Result<Schedule>`;
  `Schedule::add(&mut self, tier: u8, id: ChannelId, due: u32, seq: u32, now: u32) -> io::Result<()>`
  (clamps `due = max(due, now)` with the server's `now`; near window →
  near segment + heap, else hour file `sched/<tier>/<hour>.seg`);
  `Schedule::pop(&mut self, tier_order: &[u8], n: usize, now: u32, live: &mut dyn FnMut(ChannelId, u8, u32, u32) -> bool, leased: &dyn Fn(ChannelId) -> bool) -> Vec<(ChannelId, u8)>`
  (earliest due first per tier; skips dead entries, leased IDs and
  duplicates within the batch; when the cursor hour ends, loads the next
  hour file; stops loading while the heap holds `NEAR_HEAP_CAP = 10_000_000` or more, but a single hour file may take it past the cap so an oversized hour cannot stall the tier). Popped
  entries leave the heap but stay in the near segment until a
  checkpoint finds them dead;
  `Schedule::requeue(&mut self, tier: u8, id: ChannelId, due: u32, seq: u32)` (back on the heap; no file write);
  `Schedule::in_heap(&self, tier: u8, id: ChannelId) -> bool` (an
  entry for `id` waits in the heap, not yet popped; kept as a
  per-tier `HashSet` beside the heap);
  `Schedule::live_entries(&self, live: &mut dyn FnMut(ChannelId, u8, u32, u32) -> bool) -> Vec<u64>`
  (per tier: live entries in the heap, near segments and hour files;
  runs on a blocking thread over immutable copies of the file list)
  (Q20);
  `Schedule::checkpoint(&mut self, live: &mut dyn FnMut(ChannelId, u8, u32, u32) -> bool, leased: &dyn Fn(ChannelId) -> bool) -> io::Result<Vec<TierCursor>>`
  (rewrites near segments with entries that are live and either in the
  heap or leased; deletes hour files behind the cursor);
  `Schedule::heap_len(&self, tier: u8) -> usize`.

- [ ] **Step 1: Failing tests**: `pops_earliest_due_first`;
  `past_due_and_zero_due_are_popped`; `future_entries_wait`;
  `dead_and_duplicate_entries_skipped`; `server_clock_clamps_due`
  (Review Focus 3); `restart_rebuilds_heap` (1,000,000 mixed near
  entries, checkpoint, reopen, same pop order); `heap_cap_stops_loading`
  (`ScheduleConfig { heap_cap: 100, .. }`); `in_heap_false_after_pop`;
  `live_entries_counts_heap_and_files`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): schedule`.

### Task 11: Durable leases

**Files:** Create `leases.rs`; modify `store.rs` (replay of lease entries)

**Interfaces:**
- Produces: `pub type LeaseToken = u64` (a per-server counter persisted with the lease, never reused) (T1);
  `pub struct Leases`; `grant(&mut self, id: ChannelId, tier: u8, deadline: u32) -> LeaseToken`; `touch(&mut self, id: ChannelId, token: LeaseToken, deadline: u32) -> bool` (false when the token is not the current one); `end(&mut self, id: ChannelId) -> Option<(u8, LeaseToken)>` (server-side end, used by finishing commands); `holder(&self, id: ChannelId) -> Option<LeaseToken>`; `is_leased(&self, id: ChannelId) -> bool`; `expired(&mut self, now: u32) -> Vec<(ChannelId, u8)>`; `leased_by_tier(&self) -> Vec<u64>`; `snapshot(&self) -> Vec<(ChannelId, u8, u32, LeaseToken)>` (`Manifest.leases` and the `LeaseGrant` WAL entry carry the token).
  **Lease invariant (T2):** every command that reschedules, consumes or
  terminates a channel ends its lease (appends `LeaseEnd` in the same
  WAL group): `UPDATETIER` (both forms), `RETRYMISSING`,
  `NOTFOUNDCONFIRMED`, `MARKPARTIAL` (all replies), `MARKSOFT`, `MARK`,
  `UNMARK`, `FORCE`, `BACKOFF`, `PROMOTE`, `REAPSOFT`, and `ENQUEUE`
  when it re-adds a leased channel; `RELEASE` ends it only for the
  matching token. So a leased channel is always scheduled with
  `HAS_NEXT_DUE`, and `leased_by_tier[t] ≤ due_by_tier[t]`; the
  `COUNTS` subtractions still use `saturating_sub`.
  Every grant/touch/release is a WAL entry (`LeaseGrant` with the new
  deadline, `LeaseEnd`); `Store::open` rebuilds `Leases` from
  `Manifest.leases` plus WAL replay. Expiry: if the record's `sched_seq`
  still matches, `Schedule::requeue`; otherwise drop.

- [ ] **Step 1: Failing tests**: `touch_extends_deadline`;
  `expired_rechecks_record`; `lease_survives_restart` (grant, restart:
  `is_leased`, `touch` true, pop does not return it — Review Focus 1);
  `popped_entry_redelivered_after_restart` (P19: pop, checkpoint,
  reopen; pop before the lease expires → not returned; after expiry →
  returned exactly once); `release_is_idempotent`;
  `touch_with_stale_token_fails`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): durable leases`.

### Task 12: Core commands

> **Split for execution (owner OK, after Task 11):** 12a = `owner.rs`,
> `Request` parsing, `ENQUEUE`, `PROMOTE`, `POP`, `RELEASE`, `TOUCH`;
> 12b = `GETMETA`/`SETMETA`/`DELMETA`, `GETSTATE`, `MGETMETA`,
> `COUNTS`, `INFO`, `SCHEDSTATS` and the `AppHandler` impl. Decisions
> made when porting the enqueue scripts: priority enqueue keeps
> `due = 0` (the schedule clamps only non-zero dues, so it still sorts
> before every past-due entry, as today's score 0); `PROMOTE` drops
> `channel_id`, `listing_bucket`, `resolve_attempts` (an `h:`-only
> field) and `state` instead of failing on them; `ENQUEUE scheduled`
> sets a non-terminal, non-`scheduled` record (in practice
> `pending_resolution`) to `scheduled`, since an entry for it could not
> be popped otherwise. Review of 12a: schedule files are fsynced only
> at a checkpoint, so every command that adds a schedule entry must
> write its `Sched` WAL entry in the same group as the record (else a
> power loss orphans the channel); tier arguments are validated
> before anything is written, and a stored out-of-range tier is
> scheduled in tier 0. 12b (owner decision): `SETMETA`/`DELMETA` on a
> channel with no record reply `0` and write nothing (the server keeps
> no stateless records). `Owner` caches `imported_at` at open: Task
> 18's `IMPORT.END` must update it. The INFO section is rebuilt at most
> once a second. 13: `PROGRESS` on a channel with no record replies
> the initial values and writes nothing (no stateless records); on an
> expected-count mismatch `UPDATETIER` writes nothing and leaves the
> lease (the superseding command already ended it, or expiry
> requeues); without progress a negative tier is the client's "no
> subscriber count" signal and runs `RETRYMISSING`. 14:
> `MARKPARTIAL` `0` (retries used up) only counts the attempt, as the
> Lua does, and keeps due, `sched_seq` and the lease: the caller then
> finishes with `UPDATETIER` (this replaces the Task 14 text below
> that says the `0` branch clears `HAS_NEXT_DUE`). `MARK` replaces only
> end-state fields; meta counters (`unavailable_attempts`,
> `last_not_found`) survive it, and `UNMARK`/`FORCE` clear
> `unavailable_attempts` as their Lua does. `REAPSOFT` = read-only
> `soft_due` scan (inline until Task 16) + commits of ≤ 1,000 channels.
> 15 (caps, decided): full when delta ≥ 2 GiB or WAL ≥ 4 GiB; at full
> NewWork gets `-BUSY store full` and POP `[30, []]`; Finish runs
> from the reserve up to hard × 1.1, then every write is refused;
> reads and Admin always run; soft caps = hard / 2 only drive merges.
> `Request::kind()` is an exhaustive match. `Store::delta_bytes` is
> kept per partition (O(partitions)), as admission reads it per
> command. 16: `ScanView` holds base, frozen and live `Arc`s per
> partition; `Owner::dispatch` → `Reply::{Now, Scan(ScanJob)}`, scans
> run on `spawn_blocking` and reply from there; REAPSOFT scans in the
> background and applies on the owner; at most 4 scans run at once
> (more → `-BUSY too many scans in progress`), since a held view makes
> commits clone the partitions they touch; ITERSTATE without FIELDS
> returns every present field; a 0 page size is an error. 17: group
> commit = `Store` `SyncMode::Deferred` + `sync_pending`; the owner
> drains up to 256 commands, holds every reply and scan until one
> fsync, and aborts the process if that fsync fails. `--listen` /
> `--metrics-listen` (default loopback; non-loopback needs
> `CHANNEL_SERVER_PASSWORD`) replace `--port` / `--metrics-port`;
> `--tiers` (default 5) is reported in INFO. A failed merge
> `unfreeze`s and retries.
> 18: snapshots are hard links only (unlinking an original never
> touches the link; later appends to linked WAL/sched files are
> consistent later entries), so `pinned_generations` is gone; while
> `<data>/snapshots/` is non-empty merges are capped at
> `ceil(backup_merge_fraction * 256)` partitions (skip reason
> `backup`, gauge `channel_snapshots`). Import END works one
> partition at a time, starts the schedule cursor at the earliest
> due's hour, removes everything it wrote on failure and reopens
> keeping the sync mode; a row with `due` must be `scheduled`.
> 19: `dev_list_channel_fields.py` lists names written through
> run-time-built dicts in `RUNTIME_FIELDS`. 20: the video scraper uses
> `read_low_subs_released` / `forget_low_subs_released` (read at start,
> forget per released channel; no up-front clear) instead of
> `take_low_subs_released`; the recheck summary's `skipped_recent`
> becomes `not_due`; channel-state operations with no interface
> equivalent are Redis-only public methods on `RedisChannelScrapeQueue`
> (backfill, clear, key walks, retier move); `yt_channel_queue`
> handlers take `(ns, queue, redis)` and read non-channel keys
> (`youtube:creator_map`, `rss:youtube:*`) through `redis`.
> 21: reconcile reads channel state through `members_present(members,
> active_only)` (structure membership, never the meta `state` field)
> and `get_meta_fields`; on the server backend only the five
> channel/RSS cross-checks run (`_scan_state_missing_rss` added) and
> Redis-only repair modes raise; the server path of `_schedule_channel`
> is `enqueue_scheduled` + `set_meta(reconciled_at, reconcile_reason)`.
> `iter_parked` / `iter_scheduled` take `page_size` (default 1000).
> 22: the server reader validates ids client-side with
> `ChannelId::parse`'s rule (MGETMETA rejects a whole batch on one bad
> id) and sends at most 500 per command; after `channel_state` retries
> run out the video scraper calls the new
> `VideoScrapeQueue.return_to_queue` (Redis re-adds the in-flight
> video; backlog-server lets the lease expire), never `mark(FAILED)`;
> the RSS scraper keeps the channel's tier on `ChannelStateUnavailable`.

**Files:** Create `commands.rs` (`AppHandler` impl, argument parsing, dispatch), `owner.rs` (owner state: `Store`, `Schedule`, `Leases`, `Option<ImportState>`)

**Interfaces:**
- Produces `Owner::handle(&mut self, req: Request, now: u32) -> Reply` and RESP commands:
  - `CHANNEL.ENQUEUE <id> <mode: scheduled|new> <source> <priority 0|1> <tier>` → scheduled: `1`/`0` (0 = terminal); new: `enqueued`/`known`/`terminal`. Semantics: spec "Enqueue semantics". `<tier>` is used only when the record is created; an existing record's tier always wins (T7).
  - `CHANNEL.PROMOTE <id> <tier> <fields-json>` (Q4): port of the server half of `promote_to_scheduled` (`channel_scrape_queue.py:1294-1346`): creates or updates the `i:` record from the carried `h:` meta fields with HSETNX semantics (a field already set on the `i:` record is kept), in one command. Scheduling follows today's `ZADD NX` (T5): if the channel is already queued, its due and `sched_seq` are left alone → `0`; if the record is absent or not queued (and not terminal), state `scheduled`, due now, bump `sched_seq`, add the entry → `1`. Unknown field names → `-ERR unknown field <name>`.
  - `CHANNEL.POP <n> <tier,tier,…>` → `[0, [[id, tier, token]…]]`, or `[retry_after_seconds, []]` at the back-pressure cap (Task 15); grants leases.
  - `CHANNEL.RELEASE <id> <token>` (P6, Q5, T1; port of `_REQUEUE_INTERRUPTED_LUA`, `channel_scrape_queue.py:230-245`), one atomic step, deciding from the lease **before** ending it: (1) the channel's lease is held with `<token>`: if state is `scheduled`, end the lease, set `next_due = now`, keep `HAS_NEXT_DUE`, bump `sched_seq`, add an entry at now in the stored tier (tier < 0 or ≥ number of tiers → 0), reply `1`; otherwise end the lease, reply `0`; (2) any other case — no lease (never popped and still queued, or a finishing command already ended it, or the lease expired and was requeued), or a lease held with a different token (a stale caller) — reply `0` and change nothing. So a no-respawn channel is never re-added and a stale worker cannot release another worker's lease. Record validity alone never decides "already queued": a popped entry is still record-valid. Definition used throughout: **queued** = state `scheduled`, `HAS_NEXT_DUE`, no lease.
  - `CHANNEL.TOUCH <id> <token>` → `1`/`0` (0 when the token is not current).
  - `CHANNEL.GETMETA <id>` → map of present fields (record read view + blobs); `CHANNEL.SETMETA <id> <field> <value> …` → `OK` or `-ERR reserved field <name>` / `-ERR derived field <name>`; `CHANNEL.DELMETA <id> <field> …` → `OK` or the same two errors (Q22).
  - `CHANNEL.GETSTATE <id>` → state name or nil.
  - `CHANNEL.MGETMETA <n_fields> <field>… <id>…` → one element per ID: nil when the channel has no record (the "exists" flag), else an array with one value or nil per requested field (Q28; the design's exists flag plus nullable values), reader view: `subscriber_count`, `video_count`, `view_count` are the meta count when present, else the parked count (owner decision; spec "Reader view").
  - `CHANNEL.COUNTS` → map `state:<name>` (record counts for every state except `scheduled`), `state:scheduled` = `Σ due_by_tier − Σ leased_by_tier` (queued, as today's sum of zcards) (Q7), `tier:<n>` = `due_by_tier[n] − leased_by_tier[n]` computed at call time (P4), `listing:<tier>:<status>`.
  - `CHANNEL.INFO` → `imported_at`, counts summary, caps fill.
  - `CHANNEL.SCHEDSTATS` → per tier `live` (live schedule entries, `Schedule::live_entries`, on a blocking thread), `leased` and `queued = live − leased` (Q20, T6).

- [ ] **Step 1: Failing tests** (driving `Owner::handle`):
  `enqueue_scheduled_noop_when_queued` (priority too);
  `enqueue_scheduled_readds_when_leased`; `enqueue_refuses_terminal`;
  `enqueue_new_known_and_terminal`; `pop_follows_tier_order`;
  `release_requeues_popped` (pop, release, pop again returns it; also
  after a checkpoint + restart); `release_noop_when_already_queued`;
  `release_noop_when_terminal`; `release_after_no_respawn_is_noop`;
  `release_with_stale_token_is_noop` (lease expired and re-popped by a
  second worker; the first worker's RELEASE changes nothing);
  `every_finishing_command_ends_lease` (table-driven over the Task 11
  list: after each, `is_leased` is false and
  `leased_by_tier ≤ due_by_tier`); `promote_carries_fields_hsetnx`;
  `promote_queued_keeps_due`;
  `setmeta_rejects_reserved`; `delmeta_rejects_reserved_and_derived`;
  `counts_scheduled_is_queued` (a no-respawn channel and a leased one
  are not in `state:scheduled`); `schedstats_counts_live_entries`;
  `mgetmeta_falls_back_to_parked_counts` (marked `no_videos` with
  parked subscriber count 5 and no meta count → `subscriber_count`
  `"5"`); `mgetmeta_prefers_meta_count` (meta 7, parked 5 → `"7"`);
  `mgetmeta_nil_for_unknown`; `counts_exclude_leased_from_tier`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): core commands`.

### Task 13: Tier, progress and missing-subscriber commands

**Files:** Create `ops_tier.rs`; modify `commands.rs`

**Interfaces:**
- Produces:
  - `CHANNEL.UPDATETIER <id> <expected_count|-> <new_count|-> <next_full|-> <tier> <interval> <missing_base> <catch_all_tier> <catch_all_interval> <unpublished_retries> <full 0|1> <topic 0|1> <with_progress 0|1>`.
    With progress: port of `_COMPLETE_SCRAPE_LUA`
    (`channel_scrape_queue.py:117-198`) with its three reply shapes
    (P8): `0` (expected count mismatch), `1` (normal counted path),
    `[1, schedule_interval, missing_after, not_public]` (only when the
    completed tier is < 0, the missing-subscriber branch). Branches:
    stored count > 0 keeps the tier from the record, clamped to ≥ 0;
    `cap < 0 → delay = -1` (no respawn: clear `HAS_NEXT_DUE`, bump
    `sched_seq`); back-off exponent `min(attempts, 20)`; the
    never-counted → catch-all move; `unpublished_retries` →
    `SUBS_NOT_PUBLIC` and clear force fields; otherwise set force
    mode/source, increment `missing_sub_attempts`, set
    `last_sub_missing`, clear unavailable/partial counters.
    Also (Q3): the delay is `min(base * 2^min(attempts, 20), cap)` and
    is clamped only when `base > 0 and cap >= 0` (lines 165–170); when
    the completed tier is ≥ 0, clear `missing_sub_attempts` and
    `SUBS_NOT_PUBLIC` (lines 192–195); the stored tier is reset to 0
    when `tier < 0 or tier >= number of tiers`.
    Without progress (P24, Q2): port of `update_tier` lines 1402–1548
    as one command: (1) terminal state → `OK`, no change (lines
    1490–1497); (2) `sub_count` absent and not topic → run the
    `RETRYMISSING` logic below and reply as it does (lines 1478–1482);
    (3) else compute the tier, set state `scheduled`, tier,
    `last_attempt = now`, clear `unavailable_attempts`,
    `partial_attempts`, `missing_sub_attempts` and `SUBS_NOT_PUBLIC`
    (lines 1540–1546), and schedule: bump `sched_seq` (which kills any
    entry in the old tier) and add an entry in the new tier at the
    jittered interval; when the interval is < 0, clear `HAS_NEXT_DUE`
    and add no entry (T3) → `OK`.
  - `CHANNEL.PROGRESS <id> <existing 0|1>` (P2) → `[successful_scrapes, next_full_scrape]`; HSETNX semantics for both: if `PROGRESS_TRACKED` is clear, set `successful_scrapes` = 1 if existing else 0 and set the flag; if `NEXT_FULL_SET` is clear, set `next_full_scrape` = 11 if existing else 1 and set that flag.
  - `CHANNEL.RETRYMISSING <id> <now> <missing_base> <catch_all_tier> <catch_all_interval> <unpublished_retries>` (P5): port of the Python method `retry_missing_subscriber_count` (`channel_scrape_queue.py:1550-1680`), every branch, as one atomic command; reply `[schedule_interval, missing_after, not_public]`.
  - `CHANNEL.BACKOFF <id> <seconds>` (`requeue_with_backoff` for `i:` members, Q12): today's `ZADD XX` semantics: a no-op (`0`) unless the channel is queued (Task 12's definition: state `scheduled`, `HAS_NEXT_DUE`, no lease); when queued, set `next_due = now + seconds`, bump `sched_seq`, add the new entry → `1`. A popped (leased) channel is never re-added by BACKOFF.

- [ ] **Step 1: Failing tests**, expected values copied from the same
  branches in `tests/unit/test_channel_scrape_queue.py`:
  `complete_reschedules_in_tier` (reply `1`);
  `complete_count_mismatch_returns_zero`;
  `complete_keeps_stored_tier_on_miss`;
  `complete_no_respawn_cap_negative` (never popped, also after
  restart); `complete_clamps_backoff_exponent`;
  `complete_delay_capped_only_when_base_and_cap_valid`;
  `complete_recovered_count_clears_not_public`;
  `complete_out_of_range_tier_resets_to_zero`;
  `update_tier_without_count_runs_retrymissing`;
  `update_tier_clears_counters_and_moves_tier`;
  `update_tier_no_respawn_clears_next_due` (also after restart);
  `backoff_noop_when_popped`; `backoff_moves_queued_due`;
  `missing_subscriber_reply_array`; `never_counted_moves_to_catch_all`;
  `unpublished_after_retries_sets_not_public`;
  `update_tier_noop_when_terminal`;
  `progress_four_cases` (new/existing × first/second call);
  `retrymissing_matches_python_branches` (one case per branch of the
  Python method).
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): tier and progress commands`.

### Task 14: Terminal, partial and force commands

**Files:** Create `ops_terminal.rs`; modify `commands.rs`

**Interfaces:**
- Produces:
  - `CHANNEL.MARK <id> <state> <note|-> <last_error|-> <extra-json|->` (P23): the extra keys map as follows and any other key is `-ERR unknown extra <key>`: `subscriber_count`/`video_count`/`view_count` → parked counts; `channel_title`, `channel_handle`, `redirected_to`, `moved_to` → blobs; `retries_done`, `next_retry_at`, `checked_at` → record fields. Sets `state_changed`=now, clears `HAS_NEXT_DUE`, bumps `sched_seq`, ends any lease.
  - `CHANNEL.UNMARK <id> <score|-> <tier|->` (score 0 or absent → due now); clears the terminal-only fields (`note`, `last_error`, `retries_done`, `next_retry`, parked counts), as today's HDEL of the end-state hash does (Q14).
  - `CHANNEL.FORCE <id> <mode> <source>` (due now); `CHANNEL.CLEARFORCE <id>`.
  - `CHANNEL.MARKPARTIAL <id> <last_error|-> <retry_seconds> <max_retries> <progress…>` → `-1` superseded / `0` retries used up / `1` rescheduled (port of `_MARK_PARTIAL_LUA`, `channel_scrape_queue.py:201-227`). The `0` branch clears `HAS_NEXT_DUE` and bumps `sched_seq` (no respawn, also after a restart); the `1` branch sets `next_due`, bumps `sched_seq` and adds the entry (Q14).
  - `CHANNEL.MARKSOFT <id> <last_error|-> <hard_threshold> <retry_seconds>` (counter, hard threshold, `retries_done`).
  - `CHANNEL.REAPSOFT` → number reaped. For every `soft_unavailable` channel with `next_retry <= now` (server clock): state `scheduled`, `next_due = now`, `HAS_NEXT_DUE`, bump `sched_seq`, add an entry in its stored tier; clear `next_retry` (Q13).
  - `CHANNEL.NOTFOUNDCONFIRMED <id> <last_error|-> <threshold> <retry_seconds>` (Q15; port of `mark_not_found_confirmed`, `channel_scrape_queue.py:1832-1909`, with `threshold` = `channel_not_found_terminal_threshold` and `retry_seconds` = `channel_not_found_retry_seconds` from the client's settings): increment `not_found_attempts`; if it is ≥ threshold → `MARK not_found` with `last_error` and `retries_done = attempts − 1`, reply `1`; else state `scheduled`, `last_error`, `last_not_found = now`, `next_retry = now + retry_seconds`, `next_due = now + retry_seconds`, bump `sched_seq`, add the entry in the stored tier, reply `0`.
  - `CHANNEL.UPDATEPARKED <id> <state> <json>` → `1`, or `0` when not in that state; same key mapping as MARK.

- [ ] **Step 1: Failing tests**: `mark_then_pop_never_returns`;
  `mark_extra_keys_mapped` (`retries_done`, `next_retry_at`, parked
  counts, title); `mark_unknown_extra_rejected`;
  `unmark_score_zero_pops_now`; `force_pops_now_after_cursor_passed`;
  `markpartial_returns_minus1_0_1`;
  `markpartial_exhausted_not_popped_after_restart`;
  `marksoft_reaches_hard_threshold`; `reapsoft_only_due`;
  `reaped_channel_is_popped`; `unmark_clears_terminal_fields`;
  `notfoundconfirmed_below_threshold_requeues`;
  `notfoundconfirmed_at_threshold_marks`;
  `updateparked_false_when_not_parked`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): terminal and partial commands`.

### Task 15: Back-pressure (P9)

**Files:** Create `backpressure.rs`; modify `commands.rs`

**Interfaces:**
- Produces: `pub enum CommandKind { NewWork, Pop, Finish, Read, Admin }` with
  `fn kind_of(name: &str) -> CommandKind`:
  NewWork = `ENQUEUE`, `PROMOTE`, `FORCE`; Pop = `POP`; Finish = `MARK`,
  `MARKSOFT`, `MARKPARTIAL`, `RELEASE`, `TOUCH`, `UPDATETIER`, `UNMARK`,
  `BACKOFF`, `RETRYMISSING`, `NOTFOUNDCONFIRMED`, `UPDATEPARKED`,
  `PROGRESS`, `SETMETA`, `DELMETA`, `CLEARFORCE`, `REAPSOFT`; Read =
  `GETMETA`, `MGETMETA`, `GETSTATE`, `COUNTS`, `INFO`, `SCHEDSTATS`, `ITERSTATE`,
  `TOPSTATE`, `SEARCHMETA`; Admin = `SNAPSHOT`, `IMPORT.*`;
  `pub enum Admission { Accept, Reserve, Refuse }`;
  `fn admit(kind: CommandKind, delta_bytes: u64, wal_bytes: u64, caps: &Caps) -> Admission`
  where the byte arguments are the store's **current** fill (Q27);
  Admin: `SNAPSHOT` is admitted at any fill (it only hard-links) but
  refused below the disk reserve; `IMPORT.*` only on an empty store and
  never subject to the caps (import writes generation files directly,
  not the delta or WAL);
  `Caps { delta_soft, delta_hard, wal_soft, wal_hard, reserve_fraction: f64 }`.
  At the hard cap: NewWork → `-BUSY store full`; Pop →
  `[retry_after_seconds, []]`; Finish → accepted from the reserve, past
  it `-BUSY`; Read always accepted.

- [ ] **Step 1: Failing tests**: `enqueue_refused_at_cap`;
  `pop_returns_retry_after_at_cap`; `completion_accepted_from_reserve`;
  `reserve_exhausted_refuses_all_writes`; `reads_work_at_cap`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): back-pressure`.

### Task 16: Background scans (P14, P20, P21)

**Files:** Create `scan.rs`; modify `store.rs`, `merge.rs`, `commands.rs`

`Store::freeze(p)` moves that partition's `Arc` delta into the
`MergeJob` and starts an empty one; `Store::publish` swaps in the new
`PartitionBase` `Arc`. A scan that still holds the old `Arc` keeps
reading the old generation's mmap after it is unlinked (fine on Linux,
the only target) (T8).

**Interfaces:**
- Produces: the delta is stored per partition as `Vec<Arc<BTreeMap<ChannelId, Channel>>>` (Task 9's `Store` changes to this layout here); commits use `Arc::make_mut`, so a write clones only the one partition's map, and only while a scan holds it (≤ 1/256 of the delta) (Q16). No new crates.
  `pub struct ScanView { parts: Vec<Arc<PartitionBase>>, deltas: Vec<Arc<BTreeMap<ChannelId, Channel>>> }` from `Store::scan_view(&self) -> ScanView` (Arc clones only, on the owner task);
  `CHANNEL.ITERSTATE <state> <cursor> <count> [TIER <n>] [CHECKED_BEFORE <ts>] [FIELDS f…]` → `[next_cursor, [[id, {fields}]…]]`; cursor `"<partition>:<last id>"`, `"0"` to start and when done; results come in partition/ID order, not due order (callers must not rely on due order) (Q8); `TIER` filters on the record's tier; FIELDS may name any read-view field including `next_due` and `tier`;
  `CHANNEL.TOPSTATE <state> <n> <checked_before>` → up to n `[id, {subscriber_count, view_count, checked_at, parked_*…}]`, never-checked first, then largest subscriber count;
  `CHANNEL.SEARCHMETA <field> <glob> <cursor> <count>` → `[next_cursor, [id…]]`.
  All run on `tokio::task::spawn_blocking` over the `ScanView`.

- [ ] **Step 1: Failing tests**: `iterstate_pages_cover_all_once`
  (100,000 parked, page 1,000); `iterstate_checked_before_filters`;
  `iterstate_fields_include_next_due`; `iterstate_tier_filter`;
  `scan_does_not_block_commit` (commits during a scan clone only the
  touched partition); `topstate_order`;
  `searchmeta_glob_on_handle`; `owner_not_blocked_during_scan` (a POP
  completes in < 50 ms while a 1M-record scan runs).
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): background scans`.

### Task 17: Server process

**Files:** Create `config.rs`, `server.rs`, `metrics.rs`; modify `main.rs`

**Interfaces:**
- Consumes: `backlog_core::conn::{serve, AppHandler, ServerName}` with `ServerName("channel-server")`; `Owner`.
- Produces: `ServeConfig` (clap + env): `--data-dir`, `--port 6391`, `--metrics-port 9397`, `--password` (env), `--lease-timeout 1800`, caps from Global Constraints, `--merge-interval`, `--disk-reserve-bytes`, `--backup-merge-fraction 0.1`;
  `pub async fn run(cfg: ServeConfig) -> anyhow::Result<()>`: one owner task, timers (group-commit flush, lease expiry every 10 s, merge scheduler skipping when free space < reserve and limiting merges to 10% of partitions while a snapshot is pinned, checkpoint);
  metrics on `/metrics`: `channel_state_count{state}`, `channel_queued{tier}`, `channel_leases{kind}`, `channel_near_heap{tier}`, `channel_wal_bytes`, `channel_delta_bytes`, `channel_busy_replies_total`, `channel_merge_seconds`, `channel_fs_free_bytes`.

- [ ] **Step 1: Failing tests** (in-process, temp dir):
  `ping_hello_info_over_tcp` (`INFO` names `channel-server`);
  `metrics_endpoint_lists_counts`; `merge_waits_when_reserve_hit`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): server process`.

### Task 18: Snapshot, restore and import (P21)

**Files:** Create `snapshot.rs`, `import.rs`; modify `commands.rs`, `owner.rs` (`ImportState` held in `Owner`)

**Interfaces:**
- Produces: `CHANNEL.SNAPSHOT` (refused with `-ERR disk reserve` when
  free space is below the reserve) → path of a new directory
  `<data>/snapshots/<utc_stamp>` with hard links to `MANIFEST`, every
  current partition generation, `sched/` and WAL segments from
  `min(wal_cut)`, taken at one checkpoint. Restore = start the server
  with the snapshot dir as `--data-dir`.
- Import: `pub struct ImportState { spill: Vec<File>, rows: u64 }`;
  `CHANNEL.IMPORT.BEGIN` (refused unless the store is empty);
  `CHANNEL.IMPORT.BATCH <json-row>…`; `CHANNEL.IMPORT.END` → sorts each
  partition in RAM, writes generation 1, builds the schedule, writes
  `MANIFEST` with `imported_at = now`; replies with per-state and
  per-tier counts. **Row schema** (the contract Task 26 produces):
  `{"id": "UC…", "state": "<state name>", "tier": <int>, "due": <int|null>, "fields": {<Record::set_field names, incl. parked_subscriber_count/parked_video_count/parked_view_count>: "<str>"}, "blobs": {<BlobField names>: "<str>"}}`.
  The same rows in any batch order give byte-identical files.

- [ ] **Step 1: Failing tests**: `snapshot_restore_then_pop` (schedule
  and leases intact); `import_is_deterministic`;
  `import_refused_when_not_empty`; `import_counts_reply`;
  `import_rejects_unknown_field` (row naming an unmapped field →
  `-ERR` naming it and the row's id).
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat(channel-server): snapshot and import`.

## Phase 2: scrape-python

### Task 19: Interface additions on the Redis queue (P12)

**Files:**
- Modify: `scrape_exchange/channel_scrape_queue.py` (ABC + `RedisChannelScrapeQueue`)
- Create: `tools/dev_list_channel_fields.py`; it writes `backlog-server/channel-server/tests/fields_mapped.txt` and `fields_derived.txt`
- Test: `tests/unit/test_channel_scrape_queue_interface.py`; Rust test in `channel-server/src/record.rs`

**Interfaces:**
- Produces (abstract on `ChannelScrapeQueue`, implemented on Redis with today's behaviour):
  `backend: str` class attribute (`'redis'`);
  `async def touch(self, channel_id: str) -> bool` (Redis: True, no-op);
  `async def get_scrape_progress(self, channel_id: str, *, existing: bool) -> ChannelScrapeProgress` (moved up from the Redis class);
  `async def count_listing(self) -> dict[tuple[int, str], int]`;
  `async def mark_low_subs_released(self, channel_id: str) -> None`;
  `def iter_parked(self, state: ChannelState) -> AsyncIterator[tuple[str, dict[str, Any]]]` (async iterator; Redis: HSCAN pages);
  `async def top_parked(self, state: ChannelState, n: int, *, checked_before: float) -> list[tuple[str, dict[str, Any]]]`;
  `iter_parked` and `top_parked` yield `(member, record)` where `record`
  is the parked record as a dict (Redis: `json.loads` of today's value,
  `{}` when missing or not JSON; server: the ITERSTATE/TOPSTATE field
  map with parked counts under their Python names) (Q17).
  `parse_low_subs_entries` in `low_subs_recheck.py` changes in this task
  to take dicts;
  `def iter_scheduled(self, tier: int) -> AsyncIterator[tuple[str, float]]` (member, due);
  `def topic_tier(self, sub_count: int | None = None) -> int` (abstract).

- [ ] **Step 1: Failing tests** (fakeredis): `iter_parked_yields_all`;
  `top_parked_orders_never_checked_then_largest`;
  `touch_is_noop_true`; `iter_scheduled_yields_member_and_due`;
  `mark_low_subs_released_adds_to_set`.
- [ ] **Step 2:** `uv run python -m unittest tests.unit.test_channel_scrape_queue_interface -v` → FAIL.
- [ ] **Step 3:** Implement; update every caller of `iter_parked` to
  `async for`. `dev_list_channel_fields.py` collects field names written
  through `set_meta`, `hset`/`hsetnx` on meta keys, the Lua scripts and
  `mark` extras, and splits them: `fields_derived.txt` holds the names
  in `RESERVED_FIELDS` + `DERIVED_FIELDS` (Task 5), everything else goes
  to `fields_mapped.txt`.
- [ ] **Step 4:** Python tests PASS, plus the channel suites under
  `tests/unit`. Add Rust test `every_python_field_is_mapped`: every
  name in `fields_mapped.txt` maps to `Record::set_field` or a
  `BlobField` (through `FIELD_MAP`); every name in `fields_derived.txt`
  is in `RESERVED_FIELDS` or `DERIVED_FIELDS`, and vice versa. `cargo test -p channel_server record::` → PASS (fix
  Task 5/6 code for any gap).
- [ ] **Step 5: Commit** `refactor: extend ChannelScrapeQueue interface`.

### Task 20: Tools and recheck off private Redis keys (P13)

**Files:** Modify `tools/yt_channel_queue.py`, `scrape_exchange/youtube/low_subs_recheck.py`, `tools/yt_rss_prune_low_subs.py`, `tools/yt_channel_scrape.py`, `tools/yt_video_scrape.py`

- [ ] **Step 1: Failing test** `tests/unit/test_no_private_channel_keys.py`:
  for the files above, regexes `queue\._`, `\.recount_listing\(`,
  `_build_queue_keys`, `_tier_for_sub_count` and `'youtube:channel:`
  find nothing (allowed: `scrape_exchange/channel_scrape_queue.py`).
- [ ] **Step 2:** FAIL. **Step 3:** replace each use with the interface
  method; `low_subs_recheck` uses `top_parked` and
  `mark_low_subs_released`; the video scraper reads/clears
  `low_subs_released` through `async def take_low_subs_released(redis: aioredis.Redis) -> set[str]`
  in `low_subs_recheck.py`.
- [ ] **Step 4:** the new test and the existing suites for these tools PASS.
- [ ] **Step 5: Commit** `refactor: channel tools use the queue interface`.

### Task 21: Reconcile through the interface

**Files:** Modify `scrape_exchange/channel_queue_reconcile.py`, `tests/unit/test_no_private_channel_keys.py`

- [ ] **Step 1:** Add `tests/unit/test_reconcile_backend_checks.py`:
  `server_backend_skips_redis_only_checks` (fake queue with
  `backend == 'server'`: only `_scan_rss_missing`,
  `_scan_rss_suppression`, `_scan_rss_suppressed_active`,
  `_scan_identity_map_missing` run) and
  `repairs_use_state_commands` (a repair on the server backend calls
  `enqueue_scheduled`/`mark`/`unmark`/`update_tier`, never `set_meta`
  with `state`/`tier`).
- [ ] **Step 2:** FAIL. **Step 3:** RSS cross-checks use
  `iter_scheduled`, `iter_parked`, `in_state`, `get_meta`; Redis-only
  checks (meta orphans, multiple states, zset without meta, tier
  placement, meta cache) run only when `backend == 'redis'`.
- [ ] **Step 4:** existing reconcile tests and the new ones PASS; add
  this file to `test_no_private_channel_keys.py` for the server code
  paths (Redis-only check functions may keep key access; mark them with
  a `# redis-only` comment the test honours).
- [ ] **Step 5: Commit** `refactor: reconcile through the queue interface`.

### Task 22: ChannelStateReader (P22)

**Files:**
- Create: `scrape_exchange/channel_state_reader.py`
- Modify: `scrape_exchange/channel_scrape_queue.py` (`ChannelScrapeQueueSettings`), `scrape_exchange/youtube/privacy.py`, `tools/yt_video_scrape.py`, `tools/yt_rss_scrape.py`, `tools/yt_rss_prune_low_subs.py`
- Test: `tests/unit/test_channel_state_reader.py`

**Interfaces:**
- Produces: `ChannelScrapeQueueSettings` gains
  `channel_queue_backend: Literal['redis', 'server'] = 'redis'` (env
  `CHANNEL_QUEUE_BACKEND`) and `channel_server_dsn: str | None = None`
  (env `CHANNEL_SERVER_DSN`), with descriptions written for users new to
  the code base; the video and RSS scrapers build a
  `ChannelScrapeQueueSettings()` from the environment for the reader;
  `class ChannelStateUnavailable(Exception)`;
  `class ChannelStateReader(ABC)` with
  `async def lookup(self, channel_ids: list[str], fields: tuple[str, ...]) -> dict[str, dict[str, str | None] | None]`;
  `RedisChannelStateReader(redis: aioredis.Redis)` (pipelined HMGET + EXISTS);
  `ServerChannelStateReader(client: aioredis.Redis)` (`CHANNEL.MGETMETA`, 2 s timeout, 3 retries, then `ChannelStateUnavailable`);
  `def channel_state_reader_from_settings(settings: ChannelScrapeQueueSettings, redis: aioredis.Redis) -> ChannelStateReader`;
  `lookup_channel_privacy(reader: ChannelStateReader, channel_id: str | None) -> ChannelPrivacyRecord | None` (reader instead of redis);
  new video failure reason `channel_state`, produced by
  `_classify_scrape_error` for `ChannelStateUnavailable` and added to
  `_TRANSIENT_REASONS` in `tools/yt_video_scrape.py`, so the video is
  bumped and retried, never marked FAILED (Q6).

- [ ] **Step 1: Failing tests**: `redis_reader_none_vs_absent_fields`;
  `server_reader_maps_nil_and_values` (fake client);
  `server_reader_raises_after_retries`;
  `terminal_channel_with_parked_count_not_tiny` (server reader returns
  the parked count for a `no_videos` channel → the video is classified
  by that count and not saved as `.low_subs`);
  `video_privacy_fails_closed`
  (reader raises → video not saved, failure reason `channel_state`,
  never LARGE/UNKNOWN); `channel_state_failure_is_retried_not_failed`
  (through `_scrape_one_queued`: the queue gets a bump/retry, not
  `mark(FAILED)`); `rss_tier_fallback_uses_reader_when_backend_server`
  (gated on `channel_queue_backend`, not the creator-queue type);
  `rss_keeps_tier_on_reader_failure`.
- [ ] **Steps 2–4:** FAIL, implement, PASS (plus existing privacy and RSS tests).
- [ ] **Step 5: Commit** `feat: ChannelStateReader for video and RSS scrapers`.

### Task 23: BacklogChannelScrapeQueue (P14, P15)

**Files:**
- Create: `scrape_exchange/backlog_channel_queue.py`
- Modify: `scrape_exchange/channel_scrape_queue.py` (factory), `tools/yt_channel_scrape.py`, `tools/yt_channel_queue.py` (construct via the factory)
- Test: `tests/unit/test_backlog_channel_queue.py`

**Interfaces:**
- Produces: `class ChannelStoreFull(Exception)` (with `retry_after: float`), `class ChannelServerUnavailable(Exception)`;
  `class BacklogChannelScrapeQueue(ChannelScrapeQueue)`, `backend = 'server'`:
  `__init__(self, server: aioredis.Redis, redis: aioredis.Redis, settings: ChannelScrapeQueueSettings)`;
  `def channel_queue_from_settings(settings: ChannelScrapeQueueSettings, redis: aioredis.Redis) -> ChannelScrapeQueue`.
  Method → command table (`i:` members; `h:` members go to the embedded
  `RedisChannelScrapeQueue(redis, settings)` for every method that takes
  a member):

  | Method | Command |
  |---|---|
  | `enqueue_scheduled` / `enqueue_new` | `ENQUEUE` |
  | `enqueue_unresolved`, `pop_unresolved` | Redis only |
  | `pop_scheduled` | `POP` with `_weighted_tier_order()`; `[retry_after, []]` → `ChannelStoreFull` |
  | `promote_to_scheduled` | read `h:` meta from Redis, `PROMOTE` with the carried fields, then in one Redis transaction `DEL` the `h:` meta hash and `ZREM` it from `queue:unresolved` (Q4) |
  | `update_tier` | `UPDATETIER` |
  | `get_scrape_progress` | `PROGRESS` |
  | `retry_missing_subscriber_count` | `RETRYMISSING` |
  | `requeue_with_backoff` | `BACKOFF` (`unresolved=True` → Redis) |
  | `mark`, `mark_soft_unavailable`, `mark_partial`, `mark_not_found_confirmed` | `MARK`, `MARKSOFT`, `MARKPARTIAL`, `NOTFOUNDCONFIRMED` |
  | `requeue_interrupted` | `RELEASE <id> <token>` |
  | `touch` | `TOUCH <id> <token>` |

  The client keeps a `dict[str, int]` of channel ID → lease token from
  `POP` replies (T1); `touch`/`requeue_interrupted` look the token up
  (no token → `False` without a server call) and any finishing call
  drops it. Tokens live only in the process that popped the channel.
  | `unmark`, `force_rescrape`, `clear_force_rescrape`, `reap_soft_unavailable` | `UNMARK`, `FORCE`, `CLEARFORCE`, `REAPSOFT` |
  | `get_state`, `in_state`, `get_meta`, `set_meta`, `delete_meta` | `GETSTATE`, `GETSTATE`, `GETMETA`, `SETMETA`, `DELMETA` |
  | `iter_parked`, `top_parked`, `iter_scheduled(tier)` | `ITERSTATE`, `TOPSTATE`, `ITERSTATE scheduled TIER <tier> FIELDS next_due` (ID order, Q8) |
  | `update_parked_record` | `UPDATEPARKED` |
  | `count_by_state`, `count_by_tier`, `count_listing` | `COUNTS` (+ Redis-side counts for `h:` members and PENDING_RESOLUTION) |
  | `search_meta` | `SEARCHMETA` pages + Redis search, one list |
  | `mark_low_subs_released` | Redis |

  `-BUSY` → `ChannelStoreFull`; a connection error on a mutating
  command → `ChannelServerUnavailable`, no retry; reads retried 3×.

- [ ] **Step 1: Failing tests** (fake server client recording commands):
  `every_h_method_reaches_embedded_redis` (table-driven over every
  member-taking method); `every_i_method_sends_its_command`
  (table-driven over the table above);
  `promote_carries_fields_and_deletes_redis` (PROMOTE payload, then
  `DEL` meta + `ZREM queue:unresolved`);
  `promote_duplicate_skipped` (second resolution of the same handle
  after a crash between ENQUEUE and delete → no error, one channel);
  `busy_raises_store_full`; `pop_retry_after_raises_store_full`;
  `pop_tokens_used_by_touch_and_release`;
  `mutating_command_not_retried_on_disconnect` (Review Focus 2);
  `read_retried_on_disconnect`; `rejects_malformed_channel_ids`
  (Review Focus 5); `get_meta_returns_python_field_names`;
  `search_meta_merges_server_and_redis`.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat: BacklogChannelScrapeQueue client`.

### Task 24: Backend-parameterised behaviour tests

**Files:**
- Create: `tests/unit/channel_queue_behaviour.py` (mixin `ChannelQueueBehaviour`, abstract `async def make_queue(self) -> ChannelScrapeQueue`)
- Create: `tests/unit/test_channel_queue_behaviour_redis.py` (fakeredis)
- Create: `tests/integration/test_channel_queue_behaviour_server.py` (starts `channel-server` from `backlog-server/target/release/` on a temp dir and free ports; skipped with a message when the binary is missing)

- [ ] **Step 1:** Write the mixin's tests from the public behaviour of
  today's `tests/unit/test_channel_scrape_queue.py` (not its key
  inspections): enqueue/pop/complete per tier, no-respawn, partial
  retries and return values, soft/hard unavailable, not-found
  confirmed, force/unmark due now, requeue_interrupted, back-off of a
  queued vs a popped channel, low-subs park and recheck,
  `listing_resume` round trip, `get_scrape_progress` four cases,
  counts by state/tier/listing (`count_by_state()[SCHEDULED]` counts
  queued channels only: popped and no-respawn ones are excluded) (Q7).
- [ ] **Step 2:** Redis run PASS (today's behaviour); fix the server or
  the client where the server run fails, never the mixin's expectation
  unless the spec says otherwise.
- [ ] **Step 3:** `uv run python -m unittest tests.unit.test_channel_queue_behaviour_redis tests.integration.test_channel_queue_behaviour_server -v` → PASS.
- [ ] **Step 4: Commit** `test: channel queue behaviour on both backends`.

### Task 25: Channel scraper heartbeat and back-off

**Files:** Modify `tools/yt_channel_scrape.py`; test `tests/unit/test_yt_channel_scrape_heartbeat.py`

- [ ] **Step 1: Failing tests**: `touch_every_300s_during_listing`;
  `store_full_backs_off` (sleep for `retry_after`, failure reason
  `store_full`, `worker_sleep_seconds` set);
  `completion_retried_on_store_full_up_to_one_hour` (only
  `ChannelStoreFull` is retried; then logged and abandoned) (Q19);
  `completion_not_retried_on_disconnect` (`ChannelServerUnavailable`
  from a mutating command is logged and the scrape is left to the
  lease timeout; never re-sent);
  `shutdown_requeues_interrupted` (`requeue_interrupted` on cancel).
- [ ] **Steps 2–4:** FAIL, implement (a background task per listing,
  cancelled when it ends), PASS.
- [ ] **Step 5: Commit** `feat: lease heartbeat and store-full back-off`.

## Phase 3: migration and operations

### Task 26: Export tool (P16)

**Files:** Create `tools/yt_channel_state_export.py`; test `tests/unit/test_yt_channel_state_export.py`

**Interfaces:**
- Produces: CLI `uv run tools/yt_channel_state_export.py --redis-dsn … --channel-server-dsn … [--dry-run] [--report report.json]` (pydantic-settings); scans `youtube:channel:meta:i:*`, the end-state hashes (`i:` fields only), `tiers` and the scheduled zsets; applies the spec's Migration step 2 table; sends rows with `CHANNEL.IMPORT.BEGIN/BATCH/END`; `--dry-run` only writes the report.
  `def build_row(member: str, meta: dict[str, str], parked: dict[ChannelState, str], tier_hash: int | None, zsets: dict[int, float], tier_intervals: list[int], now: int) -> tuple[dict[str, Any] | None, list[str]]`
  returns a row in exactly Task 18's schema (or None) and the conflict
  classes hit. Report: per-class counts, quarantine list, partition
  histogram (computed with the same mix as `ChannelId::partition`).

- [ ] **Step 1: Failing tests**, one per table row: `tier_precedence`;
  `meta_state_wins_but_parked_fields_kept`;
  `scheduled_without_zset_deterministic_spread`;
  `scheduled_without_zset_no_respawn_has_no_due`;
  `zset_only_minimal_record`; `several_zsets_earliest_due`;
  `bad_id_quarantined`; `successful_scrapes_absent_not_tracked`;
  `h_members_skipped`; `row_matches_import_schema` (validates against
  the schema written in Task 18 and against `fields_mapped.txt`).
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat: channel state export tool`.

### Task 27: Verify tool

**Files:** Create `tools/yt_channel_state_verify.py`; test `tests/unit/test_yt_channel_state_verify.py`

- [ ] **Step 1: Failing tests** for each check in the spec's Migration
  step 4, using the export report and fake server replies:
  `tier_queued_equation`; `terminal_counts_per_state`;
  `schedule_entries_equal_queued` (per tier, `SCHEDSTATS` `live` =
  `tier:<n>` + `leased`; right after import `leased` is 0) (Q20, T6);
  `pop_release_sample_per_tier`;
  `field_sample_compares_listing_resume_and_title`;
  `privacy_sample_changes_only_parked_count_channels` (terminal
  channels with a parked count and no meta count move from TINY to the
  class of that count; every other sampled channel is unchanged). Each check prints PASS/FAIL with
  the numbers; exit code non-zero on any FAIL.
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat: channel state verify tool`.

### Task 28: Cleanup tool (P17)

**Files:** Create `tools/yt_channel_state_cleanup.py`; test `tests/unit/test_yt_channel_state_cleanup.py`

- [ ] **Step 1: Failing tests** (fakeredis + fake server):
  `deletes_only_i_members`; `keeps_allowlisted_keys`;
  `dry_run_changes_nothing`; `refuses_before_rollback_window` (reads
  `imported_at` from `CHANNEL.INFO`; less than 14 days ago → exit
  non-zero with a message; `--cutover-at` overrides when the operator
  cut over later than the import).
- [ ] **Steps 2–4:** FAIL, implement, PASS.
- [ ] **Step 5: Commit** `feat: channel state cleanup tool`.

### Task 29: Packaging and operations (P25)

**Files:** Modify `backlog-server/Dockerfile` (build and copy both binaries), `docker-compose.yml` (service `channel-server` in profile `backlog`: ports 6391/9397, volume `/mnt/backlog/channel`, uid 1002), `files/backlog-backup.sh` (`CHANNEL.SNAPSHOT`, then rsync like the video store), `files/grafana-youtube.json` (panels for Task 17's metrics), `files/prometheus-alerts-scrapers.yml` (Dragonfly `used_memory` > 80 GiB; `channel_fs_free_bytes` below the reserve; `channel_busy_replies_total` rising), `README.md` (a "Channel state server" section for operators: what it is, `CHANNEL_QUEUE_BACKEND`/`CHANNEL_SERVER_DSN`, ports, backup and restore).

- [ ] **Step 1:** `docker build` produces an image with both binaries;
  `docker run … channel-server --help` works. Without docker in the
  implementer's container: skip with a message; the reviewer runs it
  **(owner OK)** (T9).
- [ ] **Step 2:** `docker compose config -q` passes; `bash -n
  files/backlog-backup.sh` passes; `python -m json.tool
  files/grafana-youtube.json` parses; `promtool check rules
  files/prometheus-alerts-scrapers.yml` if promtool is available.
- [ ] **Step 3: Commit** `ops: package and monitor channel-server`.

### Task 30: Load and soak

**Files:** Create `backlog-server/channel-server/src/bin/channel-load.rs`

- [ ] **Step 1:** Load generator: imports N synthetic channels
  (`--channels`), then drives `POP`, `UPDATETIER`, `GETMETA`, `SETMETA
  listing_resume` at `--rate` for `--duration`, reporting p50/p99 per
  command, WAL/delta fill and partition skew.
- [ ] **Step 2:** Local run, 1M channels, 10 minutes, 5,000 ops/s:
  p99 < 5 ms.
- [ ] **Step 3 (owner OK):** run on hws against a scratch data dir on
  `/mnt/backlog` sized within the reserve: 100M channels, 6 h, p99 <
  5 ms, WAL under its cap. Record the results in the PR.
- [ ] **Step 4: Commit** `test: channel-server load generator`.

## Rollout runbook (every step is **(owner OK)**; not code tasks)

1. Dry run: restore a Dragonfly snapshot copy to a scratch instance,
   run export (`--dry-run`, then real against a scratch channel-server),
   verify. Fix and repeat until verify passes.
   *Done: 54,482,681 rows imported and verified — all seven checks PASS
   (tier_queued_equation, terminal_counts_per_state, both
   schedule_entries_equal_queued, pop_release_sample_per_tier,
   field_sample, privacy_sample).*
2. Deploy `channel-server` (empty) on hws; check metrics and backup.
   Confirm before moving on: `/metrics` serves `channel_state_count`,
   every published process metric is non-zero-length, the data dir is
   on `/mnt/backlog` with the reserve free, and `files/backlog-backup.sh`
   runs a `CHANNEL.SNAPSHOT` and rsyncs it without errors.
   *Done: `channel-server` up on hws (0.0.0.0:6391, metrics
   0.0.0.0:9397, `/mnt/backlog/channel`, uid 1002, nofile 65536).
   `CHANNEL_TIERS=6` is set in `.env` — the production queue has six
   cutoffs, and the compose default of 5 would file tier-5 records in
   tier 0. AUTH is enforced (a `PING` is answered before AUTH, as
   Redis does; `CHANNEL.*` and `INFO` reply NOAUTH). A snapshot taken
   through `redis-cli` inside the container rsyncs cleanly and is
   removed afterwards. `CHANNEL_BACKUP_TARGET` is still unset, so the
   nightly 03:30 backup copies the video store only: set it to
   `fileserver:/mnt/hdd/backups/channel` to include the channel store.*
3. Stop the channel scraper and channel tools; export; import; verify.
   **All six channel scrapers must be stopped, not one:** homeai,
   homeserver, dmzserver, mondriaan, eusvr, homedata. Homeserver also
   runs ad-hoc `tools/yt_channel_queue.py` jobs (a
   `reconcile --repair rss-seed` run was live during the first attempt) —
   check `docker ps` there for `scrape-python-yt-channel-run-*` too.
   RSS scrapers may stay up: they only add newly discovered channels
   (~2 keys/s in db 1), which the import misses and RSS rediscovers.
   Resume: stop the exporter, `docker stop channel-server`,
   `sudo rm -rf /mnt/backlog/channel/import` (the store is empty until
   `IMPORT.END`, so nothing is lost), `docker start channel-server`,
   re-run the export, then `docker start yt-channel` on all six hosts.
   Then confirm the schedule half of the verify by hand:
   `CHANNEL.SCHEDSTATS` must return (allow ~10 minutes at 25M entries —
   it reads every schedule file) and `channel_scans_running` must fall
   back to 0. A `backlog busy, retry` line in the server log means the
   scan ran past `SCAN_WAIT` (30 min) and was abandoned: check
   `channel_scans_running`, and run `CHANNEL.SCHEDSTATS` again before
   accepting the import.
4. Write-side cutover: `CHANNEL_QUEUE_BACKEND=server` on the channel
   scraper and tools; start; watch pop rate, leases, failures for 1 h.
5. Read-side cutover: same setting on the video and RSS scrapers and
   `yt_rss_prune_low_subs`; check privacy markers and RSS tiers.
6. After 14 days: cleanup tool (dry run, then real); lower Dragonfly
   `maxmemory` from 288gb to a value set from remaining usage, live and
   in `~/docker-compose-dragonfly-hws.yml`.
7. Before pushing the branch: nothing under `docs/superpowers` is
   committed; keeping or dropping the design and plan at the repo root
   is the owner's call.
