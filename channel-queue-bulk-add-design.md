# Efficient and resumable channel queue imports

Date: 2026-12-06
Status: proposed; owner decisions recorded 2026-12-07

## Purpose

Make `yt_channel_queue add` handle very large channel-ID files without
loading the input into RAM, making sequential backend round trips for
each ID, or restarting at the first line after an interruption.

The recommended implementation uses the existing Redis-backed channel
queue. It adds batched, atomic admission and a local resume checkpoint.
It does not require the proposed channel-state server or a new database.

The preceding discussion requested skipping channels previously seen by
the scraping tools. Current inventories can prove that an ID is known,
but cannot prove that a missing ID has never existed. This design makes
that distinction explicit instead of promising complete historical
knowledge from incomplete state.

## Current behavior

- `tools/yt_channel_queue.py:_iter_key_inputs` materializes stdin as a
  list. `_read_lines` also materializes the JSONL import file.
- `cmd_add` calls `_classify_pre_existing` for each input. That reads
  the entire channel metadata hash, although existence and state are
  enough to decide whether to skip it.
- New entries go through `enqueue_scheduled`, which reads the tier map,
  calls Lua, then recounts listing status. These operations are awaited
  serially for each channel.
- The precheck and insertion are separate. A concurrent discoverer can
  create a scheduled record between them; `enqueue_scheduled` is not
  an insert-only operation for every nonterminal state.
- `RedisChannelScrapeQueue.enqueue_new` already checks metadata and
  inserts atomically, but does not support bulk input or `--priority`.
- Existing CLI tests explicitly permit adding a channel that has only
  a local scraped file. Help text claiming that local files are skipped
  is stale and must be corrected.
- The exchange channel inventory is a Bloom filter, despite its wrapper
  being named `RedisExchangeChannelsSet`. It is not exact membership.
- `main_async` creates one Redis connection. Batching, rather than a
  large concurrent task population, fits this existing configuration.

## Goals and invariants

- Additional working memory depends on batch limits, not file length.
- Known, leased, pending and terminal channels keep their metadata,
  tier and scheduled time. `--priority` affects only new admissions.
- Duplicate input, concurrent imports and uncertain network outcomes
  cannot cause an accepted channel to be scheduled again by this import.
- A checkpoint never advances beyond acknowledged queue operations and
  their listing-count reconciliation.
- A failed backend read is an error, never evidence of absence.
- Invalid input cannot be silently interpreted as an unrelated handle
  in an explicitly channel-ID-only import.
- No per-channel HTTP requests or filesystem walks in the fast path.
- No changes to remove, mark, unmark or rescrape semantics.

## Known-channel policy

Expose `--known-scope queue|inventories`. Preserve `queue` as the
default for compatibility. Recommend `inventories` for the large-file
workflow discussed here; the owner approved these semantics.

`queue` skips an ID if any of these exact records exists:

- Its channel metadata hash, even if it has no state field.
- Membership in any configured scheduled tier.
- Membership in any channel terminal-state hash.
- Its channel tier-map entry.

The additional membership checks protect orphaned records as well as
the normal metadata-backed state. Metadata remains present while an
active worker has popped a channel from its scheduled set.

`inventories` also checks the ID-keyed hashes:

- `youtube:creator_map`;
- `rss:youtube:creators`;
- `rss:youtube:suppressed`;
- `rss:youtube:tiers`;
- `youtube:channel_country`.

Presence counts even when the stored value is empty. A channel can be
RSS-known without ever having had a channel scrape; this policy
deliberately skips it. Operators wanting to populate that missing work
use the existing backfill/reconciliation commands instead.

These are retained, queryable inventories, not a complete history of
every observation. Reverse-only identity remnants, local files on
other hosts, and deleted historical records are outside this policy.
Do not silently expand the policy when another inventory is added.

The exchange Bloom filter must not decide whether a channel is skipped:
false positives would permanently discard genuinely new work. It also
does not establish that an ID absent from the filter is new to RSS or
the channel queue. Exact uploaded-history coverage would require an
exact authoritative index or export; do not make a per-ID HTTP fallback
part of this importer.

## Command line

Keep current positional arguments, handles, JSON lines, `add -`, and
implicit stdin behavior. Stream them rather than building a list.

Add named-file mode for resumable imports:

```sh
uv run python tools/yt_channel_queue.py add \
  --file channels.txt --ids-only --known-scope inventories \
  --checkpoint channels.import.json

uv run python tools/yt_channel_queue.py add \
  --file channels.txt --ids-only --known-scope inventories \
  --checkpoint channels.import.json --resume
```

`--file` is mutually exclusive with positional keys. `--resume` requires
an existing checkpoint and the same options. A pre-existing checkpoint
without `--resume` is an error; never overwrite it implicitly. To start
again, use a different checkpoint path.

Stdin supports bounded streaming and replay from the beginning, but
cannot promise seek-based resume. Reject `--checkpoint`/`--resume` for
stdin and compressed files in this version. A named input must be an
immutable, seekable regular file containing UTF-8 text.

New settings and option validation use a typed pydantic-settings model.
Keep the existing argparse subcommand dispatch; adapt the new options
into that model rather than migrating unrelated commands.

Suggested defaults and enforced bounds:

| Setting | Default | Bound |
|---|---:|---:|
| Records per batch | 1,000 | 1 to 5,000 |
| Encoded batch bytes | 1 MiB | maximum 4 MiB |
| Input line bytes | 64 KiB | fixed limit |
| Attempts per backend operation | 4 | initial plus 3 retries |
| Backend operation timeout | 10 seconds | configurable positive value |
| Progress interval | 5 seconds | configurable positive value |

Byte limits include serialized request keys and arguments, not just
input text. Cap read length before allocating an arbitrary input line.
Drain an oversized line in bounded chunks and report it as invalid.

## Streaming and batching

Read files in binary mode and retain the byte offset immediately after
each complete physical line. Decode only that line. Support LF, CRLF,
a final line without a newline, and a UTF-8 BOM only at offset zero.

Yield a typed input record carrying its physical line number, ending
offset, parsed identity and classification. Blank/comment lines still
advance progress. Malformed lines count as invalid and are reported;
they do not stop valid later records. Finish with a distinct nonzero
status if any invalid records were skipped.

`--ids-only` accepts canonical channel IDs only. Use one shared strict
channel-ID validator, with round-trip-safe alphabet/length checks; keep
case significant and reject a malformed `UC...` token as invalid rather
than trying it as a handle. Preserve the legacy parser outside this
mode. Do not retain a whole-file deduplication set. Deduplicate inside
each batch only; backend admission handles duplicates across batches.

The first implementation optimizes ID-only input. Handle-only and mixed
JSON entries remain streamed through their existing resolution path,
with atomic insert-only admission once their target member is known.
An unresolved handle cannot satisfy the broader ID-inventory guarantee;
reject such entries with `--known-scope inventories` unless it resolves
to an ID. Do not make YouTube requests to resolve them during import.

## Backend interface and atomic admission

Add a queue-owned `enqueue_new_many` interface taking validated IDs,
source, priority and known scope. Return one bounded result per input
ID, including the existing state when available for reporting.

Implement it as a nontransactional Redis pipeline of registered Lua
scripts, one short admission script per ID. This avoids a long-running
Lua loop over thousands of IDs while replacing sequential client round
trips with bounded pipeline exchanges. Use EVALSHA with ordinary NOSCRIPT
recovery; never downgrade to a non-atomic Python check-and-write path.

Each script checks the applicable exact inventories and queue keys,
then writes the initial scheduled metadata and scheduled member only
when none exists. The check and admission execute without interleaving
another Redis command. Validate key types before mutation. Redis script
isolation is not rollback: a runtime error after writes may leave a
partial effect. Inspect every pipeline reply and treat any error as
unresolved work; never advance the checkpoint on it.

Use the existing initial state and scheduling rules: a genuinely new
channel enters tier zero, due now, or score zero with `--priority`.
Preserve the distinction between `new`, known states, `no_state`,
`known_inventory` and inconsistent/orphaned queue records. Never repair
an orphan or revive a terminal channel as an incidental import action.

Prepare deterministic script arguments once per batch. Make required
keys explicit, and document that this backend targets the current
single Redis/Dragonfly database, not Redis Cluster cross-slot scripts.

Replay must also handle a partially initialized record: any durable
admission path must write queue membership before metadata can become
a reason to skip permanently. Preflight all key types and use a tested,
idempotent recovery path for an import-created partial admission. Do
not auto-repair unrelated pre-existing orphan records. If recovery
cannot distinguish the two, fail with a diagnostic and leave the batch
uncheckpointed for explicit reconciliation.

After admissions, call the existing batched `recount_listing` for all
candidate members, including IDs reported known on replay. Recounting
only newly added IDs would miss an insertion accepted just before a
previous connection failure. The recount script reads current state,
so it must remain safe if a worker has already processed the channel.
Do not acknowledge the batch locally until both stages succeed.

The interface should later admit a channel-server implementation, but
this design neither changes its protocol nor assumes that cross-store
checks would remain atomic after that migration. That requires an
explicit backend-specific design.

## Checkpoints and restart behavior

Use a versioned JSON checkpoint with:

- Canonical input path; device, inode, size, mtime and ctime in ns.
- Digests of bounded first/last file samples, and the next byte offset.
- Next physical line number and committed progress counters.
- Input mode, known scope, source, priority and backend identity digest.
- Completion status and a format version.

The backend digest includes endpoint/database and queue namespace, but
never credentials. Do not persist a DSN, API token, input record, or
environment dump. Checkpoints are local operator artifacts, not files
to commit. Create them with owner-only permissions.

Stat the opened file and require an unchanged identity on resume and
before checkpoint updates. Sample digests help catch accidental file
replacement; they are not a full-file integrity proof. The immutability
requirement is explicit. Do not claim to detect arbitrary in-place
changes that also preserve all recorded metadata and samples.

Hold an exclusive lock on a stable sidecar lock file for the checkpoint
throughout the run. Do not lock the checkpoint inode that is replaced
on each save. Two processes may import the same source with different
checkpoints; atomic admission still prevents duplicate scheduling.

After every acknowledged batch, write a temporary checkpoint in the
same directory, flush and fsync it, atomically replace the old file,
then fsync the directory. Store only the offset after the last fully
acknowledged line, never the reader's ahead-of-work position. Flush a
batch at EOF even when it contains only skipped or invalid lines.

On resume, reject incompatible options, changed input, a different
backend identity, unsupported version, or an invalid/out-of-range
offset. A completed checkpoint produces a successful no-op unless it
records invalid input, in which case retain its validation exit status.

| Interruption | Resume behavior |
|---|---|
| Before a backend call | Replay the same batch |
| Some pipeline commands accepted, reply lost | Replay; skip accepted IDs |
| Admissions accepted, recount fails | Replay admission and recount |
| Recount succeeds, checkpoint save fails | Stop; replay on resume |
| Checkpoint saved | Seek directly to its next offset |
| Backend lost previously acknowledged data | Require reconciliation |

These are at-least-once delivery and idempotent admission guarantees,
not an exactly-once protocol. Progress counts describe acknowledged
outcomes; a replayed insertion may be reported as known. Do not claim
an exact lifetime count of newly inserted IDs without server receipts.
Backend restore/rollback is outside local checkpoint consistency;
backups and persistence remain the queue backend's responsibility.

## Failure handling and operator output

Retry only connection failures, timeouts and explicitly transient
backend loading/busy errors. Use bounded backoff with jitter around
1, 2 and 4 seconds. Do not retry invalid settings, authentication,
permissions, wrong key types or malformed script replies as outages.
On exhaustion, stop with the last acknowledged checkpoint untouched.

On the first interrupt stop reading and attempt to finish and save
the current bounded batch. If that cannot finish within the operation
budget, leave the prior checkpoint. A second interrupt exits promptly;
replay is safe. Report an interrupted exit status.

Print periodic progress to stderr: physical lines, acknowledged
records, added, skipped by reason, invalid, retries, records/second,
and the last committed line/byte position. Do not log each known ID.
Preserve the existing stdout summary headings for existing callers;
add fields rather than replacing their meaning. Unknown replay counts
must be described honestly, not presented as exact insertion totals.

Do not create a new metrics HTTP server for a short-lived CLI. Progress
and the existing queue metrics provide visibility in this scope.

## RAM and backend growth

The importer retains at most one bounded batch, its replies, parsing
buffers and a bounded retry context. It never retains all input IDs,
all known IDs, or all invalid records. Additional RAM is O(batch size).

With 1,000 ID records and a 1 MiB encoded request cap, budget an initial
10 to 30 MiB of working headroom above the idle Python process. This
is a measurement target, not a bound on Python allocation overhead;
measure maximum RSS with the actual client and largest configured key
inventory. It is independent of whether the source has ten million or
one billion lines. Mixed/oversized records remain subject to byte caps.

No additional full-population seen set is required by this version.
Newly admitted Redis metadata and sorted-set entries still consume
backend RAM proportional to new channels. Measure representative
`MEMORY USAGE` samples before a large admission and report projected
growth separately; faster ingestion does not make that growth free.

A future exact historical index could store losslessly packed channel
IDs in 16 bytes each before indexing overhead: about 153 MiB for ten
million IDs, 1.49 GiB for one hundred million, or 14.9 GiB for one
billion. That is storage payload, not a mandatory resident RAM size;
a disk-backed index can use a bounded cache. No Python `set[str]` or
probabilistic skip decision is proposed for this import.

## Strict lifetime history is separate fleet work

If the requirement is literally never observed at any time, introduce
a durable, non-expiring exact seen ledger owned by the shared state
service. Populate it from retained inventories and explicitly state
that deleted pre-bootstrap history cannot be reconstructed.

Every relevant channel discovery path must record observations there.
Initial admission must coordinate its seen write with durable pending
queue work, using one backend transaction or a durable outbox. A
separate insert-into-seen followed by enqueue could lose channels on a
crash. Existing terminal tombstones must survive cleanup and restore.
This CLI-only change must not masquerade as that fleet-wide guarantee.

## Verification and acceptance

Use unittest under `tests/unit` for parsing, batching, checkpoint and
recovery behavior. Put tests needing an actual Redis/Dragonfly process
under `tests/integration`; exercise real Lua, not only mocked calls.

- Bounded reads begin admission before exhausting a large input.
- Batch record and encoded-byte caps hold, including oversized lines.
- Existing argument, stdin, handle and JSON input behavior is retained.
- Strict IDs, UTF-8, BOM, CRLF, final-line and malformed-input cases.
- Known/terminal/leased/orphan records and priority semantics preserved.
- Each broader inventory skips exact presence, including empty values.
- Missing/failed inventory reads never become absence.
- Duplicates across batches and simultaneous importers schedule once.
- Partial acceptance and lost replies replay without moving due times.
- Failed recount is repaired on replay even when admission says known.
- Input/options/backend mismatch and concurrent checkpoint use refuse.
- Kill at every checkpoint-write boundary yields old or new valid JSON.
- SIGINT, retries, finite exhaustion, invalid exit status and EOF flush.
- Listing counters agree with state after retry/concurrent worker work.
- Redis key-type errors do not silently produce stranded work.
- Import progress stays bounded even with millions of invalid lines.

Run a local benchmark against the old sequential path with all-known,
all-new and mixed inputs. Compare records/second, backend request count,
server command latency and incremental importer RSS. Use an isolated
backend; no production write/load test without owner approval. Target
at least a fivefold throughput improvement for all-known input, and
less than 5 MiB RSS growth when increasing input from one million to
ten million fixed-size IDs at the same batch settings. Treat these as
acceptance targets to validate, not measured results.

## Scope and rollout

Modify the add input path and queue admission API, with small helpers
for bounded input and checkpoint persistence. Do not rewrite the CLI
module wholesale, migrate unrelated command settings, change queue
states, or start a new service.

`import` may reuse the streaming reader, but its destructive `--replace`
mode is not resumable in this scope. Never re-run clearing operations
as part of retry/resume. Do not silently change its known-channel policy.

Ship with queue-only compatibility by default and explicit inventory
scope for the new large-file workflow. Validate read-only membership
checks and inventory key types on a small sample before any production
import. An implementation plan and Hermes review follow approval of
this design; no implementation or production changes are authorized by
the existence of this document.

## Owner decisions (2026-12-07)

- RSS-only and identity-only observations suppress queue admission only
  when the operator passes `--known-scope inventories`. The default
  stays `queue`, which keeps today's behavior.
- "Previously seen" means the retained inventories listed above. A
  durable lifetime seen ledger is out of scope and remains separate
  fleet work, for example in the channel-state server.
