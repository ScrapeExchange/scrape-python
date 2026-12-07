# Channel Queue Bulk Add Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use
> superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task.
> Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `yt_channel_queue add --file F --ids-only` stream
arbitrarily large channel-ID files with bounded RAM, admit channels in
batched atomic Redis scripts, and resume from a local checkpoint.

**Architecture:** A binary line reader yields typed records; a batch
builder groups them under record and byte caps. Each batch runs three
pipelined stages (inventory precheck, atomic per-ID admission script,
listing recount), each wrapped by a retry runner that owns timeouts,
backoff and pool disconnects. After all stages succeed, a checkpoint
store fsyncs the next byte offset. Two queue fixes ship alongside: a
worker heal for stateless popped members and a non-reviving
`promote_to_scheduled`.

**Tech Stack:** Python 3, redis-py 8 asyncio (`redis.asyncio`),
Redis/Dragonfly Lua, pydantic-settings, unittest, fakeredis[lua] for
unit tests, live Redis at `redis://localhost:6379/1` for integration.

**Spec:** `channel-queue-bulk-add-design.md` (repo root, 950f51e).
Read it before any task; this plan only records decisions on top.

## Global Constraints

- Use `uv run`; tests use `unittest` (`uv run python -m unittest ...`).
- Unit tests in `tests/unit/`, tests needing live Redis in
  `tests/integration/` (they use db 1 and clear `youtube:channel:*`
  plus every key they write).
- Lines at most 80 characters; type every variable; f-strings only.
- No hostnames other than localhost / scrape.exchange family; no IPs.
- New options are validated by a pydantic-settings model; argparse only
  dispatches and captures raw values.
- Batch defaults: 1,000 records (1-5,000); 1 MiB per stage request
  (max 4 MiB); 64 KiB max input line; 30 s per attempt; retry window
  default `redis_slowdown_settings().max_wait_seconds` (600 s); backoff
  jittered exponential from 1 s capped at 30 s; progress every 5 s.
- Exit statuses: 0 success; 1 backend failure or retries exhausted;
  2 option/input validation error; 3 finished but invalid records were
  skipped (`--ids-only` only); 130 interrupted.
- Never change remove, mark, unmark, rescrape or import semantics.
- Never advance a checkpoint past a stage that raised.

**Plan decisions beyond the spec** (flag in review if wrong):

- `--checkpoint`/`--resume` require `--file` and `--ids-only`. Handle
  and JSON input keep the existing per-entry flow, now streamed.
- Exit status 3 applies only to `--ids-only`; the legacy parser keeps
  warning and exiting 0, so existing callers see no change.
- The admission stage is `RedisChannelScrapeQueue.enqueue_new_many`;
  the precheck is a separate `precheck_inventories` method so the
  runner can retry each stage on its own.
- The checkpoint and plan file live at repo root next to the design,
  as `channel-state-server-plan.md` does.

## Review Focus

1. A file whose last line has no newline and is a valid ID: it must be
   admitted and the checkpoint must end `completed` at file size.
2. Resume after a crash between recount and checkpoint save: the batch
   is replayed, admitted IDs report known, and nothing is rescheduled.
3. A Redis restart mid-import (LOADING for ~60 s): the import waits
   and continues instead of failing after the first 30 s attempt.
4. An input of only comments/blank/invalid lines: the importer reaches
   EOF, saves a completed checkpoint and exits 3 (or 0 if no invalid).
5. Ctrl-C during a stalled backend: the first press stops reading and
   gives up the in-flight batch after one attempt timeout; a second
   exits at once; both exit 130 with the prior checkpoint intact.

Each item has a named test in the owning task (Tasks 5, 7 and 8).

---

## File Structure

Source (`scrape_exchange/` unless noted):

- `channel_scrape_queue.py`: heal in `get_scrape_progress`;
  `_PROMOTE_LUA`; `_ADMIT_NEW_LUA`, `INVENTORY_KEYS`,
  `precheck_inventories`, `enqueue_new_many`.
- `channel_import_reader.py` (new): bounded binary line reader,
  `InputRecord`, `Batch`, `iter_batches`.
- `channel_import_stage.py` (new): `StagePolicy`, `run_stage`, error
  classification.
- `channel_import_checkpoint.py` (new): checkpoint state, lock, atomic
  save, resume validation.
- `channel_import_runner.py` (new): batch loop, counters, progress,
  interrupt handling.
- `tools/yt_channel_queue.py`: `ChannelImportSettings`, add options,
  input validation, streaming legacy path, summary.

Tests:

- `tests/unit/test_channel_scrape_queue_heal.py` (Task 1),
  `..._promote.py` (Task 2), `test_channel_import_reader.py` (Task 3),
  `test_channel_scrape_queue_admit.py` (Task 4),
  `test_channel_import_stage.py` (Task 5),
  `test_channel_import_checkpoint.py` (Task 6),
  `test_channel_import_runner.py` (Task 7),
  `test_yt_channel_queue_cli.py` (Task 8, extend `TestAddCommand`).
- `tests/integration/test_channel_import_redis.py`: live-Redis cases
  of Tasks 1, 2, 4, 5 and 7.
- `tests/integration/channel_import_benchmark.py`: Task 9, a manual
  script, not a test.

---

### Task 1: Worker heals a stateless popped member

**Files:**
- Modify: `scrape_exchange/channel_scrape_queue.py`
  (`get_scrape_progress`, ~line 1382; module-level metric)
- Test: `tests/unit/test_channel_scrape_queue_heal.py`,
  `tests/integration/test_channel_import_redis.py`

**Interfaces:**
- Produces: `CHANNEL_META_STATE_HEALED: Counter` named
  `channel_meta_state_healed_total`, no labels.
  `get_scrape_progress` signature unchanged.

- [ ] **Step 1: Write failing unit tests (fakeredis)**

`TestGetScrapeProgressHeal`:
- `test_stateless_member_gets_scheduled_state`: `ZADD` `i:UC…` into
  tier 0 with no meta, `pop_scheduled`, call
  `get_scrape_progress(cid, existing=False)`; assert meta has
  `state == 'scheduled'`, `channel_id == cid`, `created_at` an int
  string, counter incremented by 1, and a WARNING log containing `cid`.
- `test_existing_state_untouched`: meta `state='scheduled'`,
  `created_at='5'`; after the call `created_at == '5'`, counter
  unchanged, no warning.
- `test_heal_lets_update_tier_commit`: stateless popped member, heal,
  then `update_tier(cid, sub_count=10, now=…, progress=p,
  full_scrape=True, topic=False)` returns `True` and the member is
  back in a scheduled tier.

- [ ] **Step 2: Run; expect the state assertions to fail**

`uv run python -m unittest tests.unit.test_channel_scrape_queue_heal -v`

- [ ] **Step 3: Implement**

In the existing `transaction=True` pipeline add `hsetnx` for `state`
(`ChannelState.SCHEDULED.value`), `channel_id` and `created_at`
(`str(int(time.time()))`) before the `hmget`. The `state` HSETNX reply
is `1` only when healed: then `_LOGGER.warning(...)` with
`extra={'channel_id': channel_id}` and increment the counter. Update the
docstring.

- [ ] **Step 4: Add integration test** `test_heal_after_partial_admission`
in `tests/integration/test_channel_import_redis.py` running the same
sequence as `test_heal_lets_update_tier_commit` on live Redis.

- [ ] **Step 5: Run unit + integration tests; expect PASS. Run
`tests.unit.test_channel_scrape_queue` too (no regressions).**

- [ ] **Step 6: Commit** `feat: heal stateless popped channel members`

---

### Task 2: `promote_to_scheduled` leaves existing `i:` records alone

**Files:**
- Modify: `scrape_exchange/channel_scrape_queue.py`
  (`promote_to_scheduled`, ~line 1294; new `_PROMOTE_LUA`)
- Test: `tests/unit/test_channel_scrape_queue_promote.py`, integration

**Interfaces:**
- Produces: `promote_to_scheduled(handle, channel_id) -> str` returning
  `'promoted'` or `'existing'` (was `None`; no caller uses the value —
  verify with `grep -rn promote_to_scheduled`).

- [ ] **Step 1: Write failing tests**
- `test_promote_terminal_target_keeps_terminal`: `i:` meta
  `state='removed'` plus entry in the `removed` hash; `h:` unresolved
  with meta `{'note': 'x'}`. After promote: returns `'existing'`;
  `i:` state still `removed`; no scheduled-tier member; `h:` member and
  `h:` meta gone; `i:` `handle` set only if it was absent.
- `test_promote_scheduled_target_keeps_score`: `i:` in tier 2 with
  score 123.0 and `state='scheduled'`; after promote score is 123.0,
  tier unchanged, returns `'existing'`.
- `test_promote_stateful_unqueued_target_untouched`: `i:` meta
  `state='scheduled'` but no tier membership (popped, mid-scrape):
  returns `'existing'`, no `ZADD`.
- `test_promote_new_target_unchanged_behaviour`: no `i:` record;
  returns `'promoted'`; member in tier from tier map (default 0) with
  score 0.0; `state='scheduled'`, `handle`, `channel_id` set; carried
  fields copied with HSETNX; `h:` removed. Existing promote tests in
  `tests/unit/test_channel_scrape_queue.py` must still pass.

- [ ] **Step 2: Run; expect the three `existing` tests to fail**

- [ ] **Step 3: Implement `_PROMOTE_LUA`**

KEYS: `[i: meta, h: meta, unresolved zset, tier map, target tier,
all scheduled tiers..., terminal hashes...]`; ARGV: `[i: member,
h: member, channel_id, canonical handle, scheduled count S,
carried field/value pairs...]`. Always `ZREM` the `h:` member and
`DEL` the `h:` meta. Existing when: `i:` meta has `state`, or `i:` is
in any scheduled tier, or in any terminal hash → `HSETNX handle`, return
`'existing'`. Otherwise `ZADD NX` score 0 into the target tier,
`HSET` channel_id/handle/state, `HSETNX` each carried pair, return
`'promoted'`. Python still reads `h:` meta and the tier map before the
script (as today) and calls `recount_listing(i: member)` afterwards in
both cases. Register via `redis.register_script` in `__init__`.

- [ ] **Step 4: Integration test**
`test_promote_does_not_revive_terminal` on live Redis.

- [ ] **Step 5: Run unit (new + `test_channel_scrape_queue`) and
integration; expect PASS.**

- [ ] **Step 6: Commit** `fix: stop promote_to_scheduled reviving
existing channels`

Hand-off note (not a task here): tell the channel-state-server session
that its `PROMOTE` port must follow the same rule.

---

### Task 3: Bounded reader and batch builder

**Files:**
- Create: `scrape_exchange/channel_import_reader.py`
- Test: `tests/unit/test_channel_import_reader.py`

**Interfaces:**
- Produces:

```python
RecordKind = Literal['id', 'skip', 'invalid']

@dataclass(frozen=True)
class InputRecord:
    line_no: int          # 1-based physical line
    end_offset: int       # byte offset after this line's newline/EOF
    kind: RecordKind
    channel_id: str | None
    reason: str | None    # for 'invalid': 'too_long', 'utf8',
                          # 'not_channel_id'

def iter_id_records(
    stream: BinaryIO, *, start_offset: int = 0,
    start_line: int = 1, max_line_bytes: int = 65536,
) -> Iterator[InputRecord]: ...

@dataclass
class Batch:
    records: list[InputRecord]
    channel_ids: list[str]   # deduplicated, first-seen order
    end_offset: int
    end_line: int            # line_no of last record

def iter_batches(
    records: Iterable[InputRecord], *, max_records: int,
    max_bytes: int, request_bytes: Callable[[str], int],
) -> Iterator[Batch]: ...
```

- [ ] **Step 1: Write failing tests** (feed `io.BytesIO`):
- `test_lf_crlf_and_final_line_without_newline`: `b'UC…A\r\nUC…B'`
  yields two `id` records; second `end_offset == len(data)`.
- `test_bom_only_at_offset_zero`: BOM then ID is valid; BOM at start of
  line 2 is `invalid`/`not_channel_id`.
- `test_blank_and_comment_are_skip_and_advance_offset`.
- `test_strict_ids`: `'uc…'`, `'@UC…'`, 23-char and 25-char tokens,
  and `'UC…'` with a `+` are `invalid`/`not_channel_id`; surrounding
  spaces are stripped.
- `test_invalid_utf8_is_invalid_and_reading_continues`.
- `test_oversized_line_drained_in_chunks`: a 200 KiB line with
  `max_line_bytes=65536` yields one `invalid`/`too_long` record, the
  next valid line follows, and peak `bytes` held < 2 × 65536 (assert via
  a stream wrapper that records the largest `read`/`readline` size).
- `test_start_offset_and_line`: start at the second line's offset with
  `start_line=2`; first record has `line_no == 2`.
- `test_batches_respect_record_cap`, `test_batches_respect_byte_cap`
  (`request_bytes=lambda _: 400`, `max_bytes=1000` → 2 IDs per batch),
  `test_batch_dedups_within_batch_only`,
  `test_batch_of_only_skips_flushes_at_eof` (one batch,
  `channel_ids == []`, `end_offset == len(data)`),
  `test_batches_are_lazy` (generator consumed after reading only the
  first batch's lines: wrap stream and assert position < full length).

- [ ] **Step 2: Run; expect ImportError.**

- [ ] **Step 3: Implement.** Use `stream.readline(max_line_bytes + 1)`;
if the chunk lacks `\n` and is longer than the cap, keep reading
`readline(max_line_bytes)` chunks until newline/EOF and emit one
`too_long` record. Validate with
`YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(text.strip())` — no
`@` stripping, no case folding. A record that would push
`sum(request_bytes)` over `max_bytes` closes the current batch first;
a single ID always fits.

- [ ] **Step 4: Run; expect PASS.**

- [ ] **Step 5: Commit** `feat: bounded channel-ID reader and batcher`

---

### Task 4: Inventory precheck and atomic admission

**Files:**
- Modify: `scrape_exchange/channel_scrape_queue.py`
- Test: `tests/unit/test_channel_scrape_queue_admit.py`, integration

**Interfaces:**
- Produces (module level):

```python
KnownScope = Literal['queue', 'inventories']

INVENTORY_KEYS: tuple[tuple[str, Literal['hash', 'set']], ...] = (
    ('youtube:creator_map', 'hash'),
    ('rss:youtube:creators', 'hash'),
    ('rss:youtube:suppressed', 'hash'),
    ('rss:youtube:tiers', 'hash'),
    ('youtube:channel_country', 'hash'),
    ('youtube:channel_no_country', 'hash'),
    ('youtube:channels_with_category_counts', 'set'),
)
```

Import the constants that already exist (`KEY_CREATOR_MAP`,
`KEY_RSS_CREATORS`, `KEY_RSS_SUPPRESSED`, `CHANNEL_COUNTRY_HASH`,
`CHANNEL_NO_COUNTRY_HASH`, `CHANNELS_WITH_CATEGORY_COUNTS`) rather than
repeating strings, unless that creates an import cycle; then define
them here and note it.

- Methods on `RedisChannelScrapeQueue`:

```python
def admission_request_bytes(self, channel_id: str) -> int
    # max of precheck and admission RESP sizes for one ID
async def precheck_inventories(
    self, channel_ids: Sequence[str],
) -> set[str]                       # IDs present in any inventory
async def enqueue_new_many(
    self, channel_ids: Sequence[str], *, source: str, priority: bool,
) -> dict[str, str]                 # id -> outcome
```

Outcomes: `'new'`, any `ChannelState` value (meta has `state`),
`'no_state'` (meta without state), `'orphan'` (no meta but in a
scheduled tier, a terminal hash, or the tier map). Both methods build a
`pipeline(transaction=False)` and `execute(raise_on_error=True)`; any
exception propagates.

- [ ] **Step 1: Write failing unit tests (fakeredis)**
- `test_new_ids_admitted_tier0_due_now` / `..._priority_score_zero`:
  meta fields `channel_id, source, created_at, state='scheduled'`.
- `test_each_state_reported_and_untouched`: scheduled (score kept),
  popped (meta only), pending_resolution, each terminal state.
- `test_no_state_meta_reported`, `test_orphan_in_tier`,
  `test_orphan_in_terminal_hash`, `test_orphan_in_tier_map` — none
  written to.
- `test_duplicate_within_call_admitted_once` (second reply `'scheduled'`).
- `test_each_inventory_key_detected_including_empty_value` (loop over
  `INVENTORY_KEYS`; value `''`; set uses `SADD`).
- `test_wrong_type_inventory_key_raises` (`SET` a string at
  `rss:youtube:creators`) → `ResponseError`.
- `test_wrong_type_meta_or_tier0_raises_without_write` (meta key is a
  string → error, tier 0 unchanged; tier 0 is a hash → error, meta
  absent).
- `test_request_bytes_covers_precheck`: equals the encoded precheck
  size for a 24-char ID (compute expected from the seven commands).

- [ ] **Step 2: Run; expect AttributeError.**

- [ ] **Step 3: Implement `_ADMIT_NEW_LUA`**

KEYS: `[meta, tier map, tier 0, scheduled tiers 0..S-1, terminal
hashes...]`; ARGV: `[member, channel_id, score, source, created_at,
scheduled state, S]`. Order: `TYPE` meta ∈ {none, hash} and `TYPE`
tier 0 ∈ {none, zset}, else `return redis.error_reply('WRONGTYPE ...')`;
then `HGET state` → return it; `EXISTS meta` → `'no_state'`; any
`ZSCORE` in tiers, `HEXISTS` in terminal hashes, `HEXISTS tier map
channel_id` → `'orphan'`; else `ZADD NX`, `HSET`, return `'new'`.
Register in `__init__`; call with `client=pipe`.

- [ ] **Step 4: Integration tests (live Redis, real Lua)** in
`tests/integration/test_channel_import_redis.py`:
- `test_concurrent_admission_schedules_once`: two queues on separate
  connections run `enqueue_new_many` on the same 500 IDs with
  `asyncio.gather`; every ID has exactly one tier membership, and the
  `'new'` outcomes across both calls total 500.
- `test_admission_interleaved_with_worker_ops`: per ID, gather
  `enqueue_new_many` with `update_tier`, `mark(..., REMOVED)` and
  `promote_to_scheduled`; assert no ID ends in two tiers and no
  removed ID is scheduled.
- `test_script_reloaded_after_flush`: `SCRIPT FLUSH`, then call
  succeeds.

- [ ] **Step 5: Run unit + integration; expect PASS.**

- [ ] **Step 6: Commit** `feat: batched atomic channel admission`

---

### Task 5: Stage runner (timeouts, retries, disconnect)

**Files:**
- Create: `scrape_exchange/channel_import_stage.py`
- Test: `tests/unit/test_channel_import_stage.py`, integration

**Interfaces:**

```python
@dataclass(frozen=True)
class StagePolicy:
    attempt_timeout: float
    retry_window: float
    backoff_base: float = 1.0
    backoff_cap: float = 30.0

class StageExhausted(Exception):
    stage: str
    last_error: BaseException

def is_retryable_stage_error(error: BaseException) -> bool

async def run_stage[T](
    stage: str, attempt: Callable[[], Awaitable[T]], *,
    redis: aioredis.Redis, policy: StagePolicy,
    on_retry: Callable[[str, BaseException], None] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    clock: Callable[[], float] = time.monotonic,
    rng: random.Random | None = None,
    should_stop: Callable[[], bool] = lambda: False,
) -> T

class StageAbandoned(Exception):   # stop requested after a failure
    stage: str
```

Retryable: `asyncio.TimeoutError`, `is_redis_connection_error`,
`redis.exceptions.BusyLoadingError`, `is_redis_busy_script_error`,
`redis.exceptions.NoScriptError`. Everything else (including
`AuthenticationError`, `ResponseError` WRONGTYPE) re-raises at once.
After every retryable failure: `await
redis.connection_pool.disconnect()`, then sleep
`min(cap, base * 2**n) * rng.uniform(0.5, 1.0)`. Stop with
`StageExhausted` when the next sleep would pass `retry_window` measured
from the first attempt. If `should_stop()` is true after a failed
attempt, raise `StageAbandoned` instead of retrying, so a first Ctrl-C
gives up a stalled batch after at most one attempt timeout.
`CancelledError` propagates after a disconnect.

- [ ] **Step 1: Failing unit tests** with fake `clock`/`sleep`:
`test_success_first_try`, `test_timeout_retried_then_succeeds`
(attempt sleeps longer than `attempt_timeout`),
`test_disconnect_after_each_failure` (mock pool `disconnect` count),
`test_fatal_error_not_retried` (WRONGTYPE `ResponseError`,
`AuthenticationError`), `test_noscript_retried`,
`test_backoff_capped_and_jittered`,
`test_exhausts_after_retry_window` (raises `StageExhausted` with the
last error), `test_survives_loading_longer_than_one_attempt` (Review
Focus 3: attempts raise `BusyLoadingError` for 90 fake seconds with
`attempt_timeout=30`, `retry_window=600` → succeeds).
`test_stop_requested_abandons_after_failed_attempt` (raises
`StageAbandoned`, no further attempt).

- [ ] **Step 2: Run; expect ImportError.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Integration** `test_timeout_then_next_stage_reads_
correct_replies`: start a local TCP proxy (asyncio server forwarding
to localhost:6379) that stalls replies for the first pipeline; client
from `redis_from_url(..., max_connections=1)`; first `run_stage`
attempt times out, retry succeeds; a following stage's
`enqueue_new_many` returns outcomes matching each ID (no shifted
replies).
- [ ] **Step 5: Run; expect PASS.**
- [ ] **Step 6: Commit** `feat: retrying stage runner for channel import`

---

### Task 6: Checkpoint store

**Files:**
- Create: `scrape_exchange/channel_import_checkpoint.py`
- Test: `tests/unit/test_channel_import_checkpoint.py`

**Interfaces:**

```python
CHECKPOINT_VERSION: int = 1

@dataclass(frozen=True)
class FileIdentity:
    path: str; dev: int; ino: int; size: int
    mtime_ns: int; ctime_ns: int
    head_sha256: str; tail_sha256: str   # first/last 64 KiB

@dataclass
class CheckpointState:
    version: int
    input: FileIdentity
    known_scope: str; source: str; priority: bool
    backend_digest: str
    next_offset: int; next_line: int
    counters: dict[str, int]     # 'records','added','invalid',
                                 # 'retries', 'skipped:<reason>'...
    completed: bool

class CheckpointError(Exception): ...

def file_identity(fd: int, path: str) -> FileIdentity
def backend_digest(redis: aioredis.Redis, key_prefix: str) -> str
    # sha256 of host:port/db|prefix from connection_kwargs; no
    # password, username or DSN
class CheckpointStore:
    def __init__(self, path: str) -> None
    def acquire(self, *, resume: bool) -> CheckpointState | None
        # flock(path + '.lock', LOCK_EX | LOCK_NB) else
        # CheckpointError('in use'); resume=False and file exists ->
        # CheckpointError; resume=True and missing -> CheckpointError
    def save(self, state: CheckpointState) -> None
    def release(self) -> None
def validate_resume(
    state: CheckpointState, current: FileIdentity, *,
    known_scope: str, source: str, priority: bool,
    backend_digest: str, stream: BinaryIO,
) -> None
```

`save`: write `path + '.tmp'` with mode 0o600, `flush`, `os.fsync`,
`os.replace`, then open the directory and `os.fsync` it.
`validate_resume` rejects: version ≠ 1, any identity field change,
option or backend mismatch, `next_offset` > size, and an offset that is
not 0 where the byte at `next_offset - 1` is not `b'\n'` (unless
`next_offset == size`, which covers a final line without newline).

- [ ] **Step 1: Failing tests:** round trip; mode 0o600;
`test_existing_without_resume_refused`; `test_resume_missing_refused`;
`test_second_acquire_refused_while_locked` (second store, same path);
`test_lock_survives_replace` (save twice, lock still held);
`test_reject_changed_size/mtime/inode/head/tail`;
`test_reject_option_and_backend_mismatch`;
`test_reject_offset_mid_line`; `test_accept_eof_without_newline`;
`test_kill_during_save_leaves_old_or_new` (patch `os.replace` to raise
after tmp write; old file still parses; then patch `os.fsync` on the
tmp to raise before replace; old file still parses);
`test_backend_digest_has_no_password` (DSN with password; digest equal
to one built without it).
- [ ] **Step 2: Run; expect ImportError.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run; expect PASS.**
- [ ] **Step 5: Commit** `feat: resumable channel import checkpoints`

---

### Task 7: Import runner

**Files:**
- Create: `scrape_exchange/channel_import_runner.py`
- Test: `tests/unit/test_channel_import_runner.py`, integration

**Interfaces:**
- Consumes: Tasks 3-6.
- Produces:

```python
@dataclass
class ImportOptions:
    known_scope: KnownScope; source: str; priority: bool
    max_records: int; max_bytes: int; max_line_bytes: int
    policy: StagePolicy; progress_interval: float

@dataclass
class ImportResult:
    counters: dict[str, int]
    completed: bool
    interrupted: bool
    exit_status: int     # 0, 1, 3 or 130 per Global Constraints

class StopFlag:
    requested: bool      # set by first SIGINT

async def run_id_import(
    stream: BinaryIO, queue: RedisChannelScrapeQueue, *,
    options: ImportOptions, stop: StopFlag,
    checkpoint: CheckpointStore | None,
    state: CheckpointState | None,   # resume state or fresh state
    progress: TextIO = sys.stderr,
    clock: Callable[[], float] = time.monotonic,
) -> ImportResult
```

Per batch: (1) if `inventories`, `run_stage('precheck', ...)` →
hits reported `known_inventory`; (2) `run_stage('admit', ...)` on the
rest; (3) `run_stage('recount', lambda: queue.recount_listing(*[f'i:
{c}' for c in batch.channel_ids]))` — all batch IDs, precheck hits
included; (4) update counters; (5) if checkpointing, re-stat the
stream fd and compare to `state.input` (raise `CheckpointError` on
change), set `next_offset/next_line`, `save`. After EOF set
`completed=True` and save. When `stop.requested`, finish the current
batch, save, and return `interrupted=True`. `StageExhausted` → return
status 1 without saving. Pass `should_stop=lambda: stop.requested` to
every `run_stage`; `StageAbandoned` → return status 130 without saving
the in-flight batch. Progress line to `progress` at most every
`progress_interval`: lines, records, added, skipped by reason,
invalid, retries, records/s, committed line/offset. Never print IDs.

- [ ] **Step 1: Failing unit tests (fakeredis, tmp files):**
- `test_import_admits_and_completes` (Review Focus 1: last line without
  newline; completed checkpoint at file size).
- `test_only_skips_and_invalid_completes_with_status_3` (Review Focus
  4) and `..._status_0_when_no_invalid`.
- `test_replay_after_crash_before_save` (Review Focus 2: patch
  `CheckpointStore.save` to raise on batch 2; rerun with resume; batch
  2 IDs report `'scheduled'`, scores unchanged, counts consistent).
- `test_recount_failure_replayed`: make recount raise a fatal error
  once; status 1, checkpoint at batch 1; rerun → `listing_counts`
  match a full recount.
- `test_recount_covers_precheck_hits`: an ID admitted by a lost reply
  then added to `rss:youtube:creators`; replay still recounts it.
- `test_stop_finishes_batch_and_saves` (status 130, offset at batch
  end).
- `test_stop_during_stalled_stage_keeps_prior_checkpoint` (Review
  Focus 5: stage times out after stop is requested → status 130,
  checkpoint still at the previous batch).
- `test_input_changed_mid_run_raises`.
- `test_bounded_memory_shape`: 50,000 IDs with `max_records=1000`;
  assert the runner never holds more than one `Batch` (patch
  `iter_batches` to count live batches with a weakref set).
- `test_progress_has_no_ids`.

- [ ] **Step 2: Run; expect ImportError.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Integration**
`test_resume_end_to_end` (live Redis, 10,000 IDs, kill after batch 3
via patched save, resume, every ID scheduled once, listing counts
equal a fresh full recount).
- [ ] **Step 5: Run; expect PASS.**
- [ ] **Step 6: Commit** `feat: resumable batched channel import runner`

---

### Task 8: CLI wiring

**Files:**
- Modify: `tools/yt_channel_queue.py` (`_build_parser` add options and
  help text ~line 230; `_iter_key_inputs` → generator; `cmd_add`;
  `_write_classification_report` call; `main_async` SIGINT handling)
- Test: `tests/unit/test_yt_channel_queue_cli.py`

**Interfaces:**

```python
class ChannelImportSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix='CHANNEL_IMPORT_', extra='ignore')
    file: str | None = None
    ids_only: bool = False
    known_scope: KnownScope = 'queue'
    checkpoint: str | None = None
    resume: bool = False
    batch_records: int = Field(1000, ge=1, le=5000)
    batch_bytes: int = Field(1_048_576, ge=1, le=4_194_304)
    attempt_timeout_seconds: float = Field(30.0, gt=0)
    retry_window_seconds: float = Field(
        default_factory=lambda:
            redis_slowdown_settings().max_wait_seconds, gt=0)
    progress_interval_seconds: float = Field(5.0, gt=0)
    # model_validator(mode='after') enforces:
    #  inventories -> ids_only; checkpoint/resume -> file and ids_only;
    #  resume -> checkpoint
```

argparse adds `--file`, `--ids-only`, `--known-scope
{queue,inventories}`, `--checkpoint`, `--resume`; `cmd_add` builds
`ChannelImportSettings(**{k: v for k, v in raw.items() if v is not
None})` and maps `ValidationError` to stderr + exit 2.

- [ ] **Step 1: Failing tests** in `TestAddCommand` / new
`TestAddIdsOnly`:
- `test_inventories_requires_ids_only` → 2;
  `test_checkpoint_requires_file`, `test_resume_requires_checkpoint`,
  `test_file_and_keys_exclusive` → 2.
- `test_compressed_file_rejected` for gzip/bzip2/xz/zstd magic bytes,
  message names the format → 2; `test_non_regular_file_rejected`
  (`os.mkfifo` path) → 2.
- `test_ids_only_file_admits` (fakeredis) and
  `test_ids_only_stdin_streams` (no checkpoint).
- `test_summary_prints_processed_then_added`: stdout starts with
  `processed N input(s):` then `  added X, skipped Y already known`.
- `test_legacy_inputs_unchanged`: positional IDs, handles, JSON lines,
  `add -`; handles still go to `enqueue_unresolved`; exit 0 with a
  malformed line (only a warning).
- `test_legacy_stdin_is_streamed`: `_iter_key_inputs` returns an
  iterator; reading the first item consumes only the first line.
- `test_help_text_no_local_file_claim`: `add --help` no longer
  mentions `YOUTUBE_CHANNEL_DATA_DIR`.
- `test_first_sigint_sets_stop_second_cancels` (Review Focus 5):
  drive the handler directly; first call sets `StopFlag.requested`,
  second cancels the main task; exit 130.
- [ ] **Step 2: Run; expect failures.**
- [ ] **Step 3: Implement.** In `cmd_add`, the `--ids-only` path opens
`--file` (or `sys.stdin.buffer`) in binary, runs the validation, builds
`ImportOptions`/`CheckpointStore`, calls `run_id_import`, prints the
summary with `header='processed'` (and, with `--checkpoint`, a
cumulative line ending in `(added is a lower bound)`), and returns
`ImportResult.exit_status`. The legacy path keeps its loop but iterates
a generator and passes `header='processed'`. Install the SIGINT
handler with `loop.add_signal_handler` only for the `--ids-only` path.
- [ ] **Step 4: Run all CLI tests; expect PASS.** Also run
`uv run python -m unittest discover -s tests/unit` (no regressions).
- [ ] **Step 5: Commit** `feat: resumable --ids-only add for
yt_channel_queue`

---

### Task 9: Benchmark and operator check

**Files:**
- Create: `tests/integration/channel_import_benchmark.py` (script with
  `main()`; not collected as a test: no `Test*` classes)

- [ ] **Step 1: Write the script.** Against `redis://localhost:6379/1`
only (refuse any other DSN). Generate N fixed-size IDs to a temp file;
run the old sequential `cmd_add` path and the new path for all-known,
all-new and 50/50 inputs. Report records/s, Redis commands per ID
(`INFO commandstats` delta / N), p50/p99 command latency from
`commandstats`, and max RSS (`resource.getrusage`) for N = 1,000,000
and 10,000,000 (new path only for 10M).
- [ ] **Step 2: Run it** for N = 100,000 to smoke-test; record results
in the PR description. Targets: ≥ 5× throughput for all-known; < 5 MiB
RSS growth from 1M to 10M IDs. Missing a target is reported, not
hidden.
- [ ] **Step 3: Commit** `test: channel import benchmark script`

---

## Rollout (owner actions, not tasks)

1. Merge after review; deploy the channel scraper (Task 1 worker heal).
2. Before a production import: run read-only `TYPE` on every
   `INVENTORY_KEYS` entry and `MEMORY USAGE` on a sample of channel
   meta hashes; estimate backend growth for the new-ID count.
3. Run with `--known-scope inventories --ids-only --checkpoint` on a
   small sample file first.
