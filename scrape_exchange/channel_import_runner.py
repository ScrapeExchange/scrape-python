'''One import run: batches of input records go through an optional
inventory precheck, the atomic admission script and a listing recount,
each under a retrying stage runner; after all three stages of a batch
succeed the checkpoint records the batch's end offset.
'''

import logging
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from typing import BinaryIO, TextIO

import redis.asyncio as aioredis

from scrape_exchange.channel_import_checkpoint import (
    CheckpointError,
    CheckpointState,
    CheckpointStore,
    FileIdentity,
    file_identity,
)
from scrape_exchange.channel_import_reader import (
    Batch,
    iter_batches,
    iter_id_records,
)
from scrape_exchange.channel_import_stage import (
    StageAbandoned,
    StagePolicy,
    run_stage,
)
from scrape_exchange.channel_scrape_queue import (
    KnownScope,
    RedisChannelScrapeQueue,
)

_LOGGER: logging.Logger = logging.getLogger(__name__)


@dataclass
class ImportOptions:
    '''Everything the batch loop needs to know about this import.'''

    known_scope: KnownScope
    source: str
    priority: bool
    max_records: int
    max_bytes: int
    max_line_bytes: int
    policy: StagePolicy
    progress_interval: float


@dataclass
class ImportResult:
    '''Outcome of one run_id_import call.'''

    classifications: dict[str, int]
    stats: dict[str, int]
    cumulative: CheckpointState | None
    completed: bool
    interrupted: bool
    exit_status: int


@dataclass
class StopFlag:
    '''First SIGINT asks the loop to stop after the current batch.'''

    requested: bool = False


def _add(counts: dict[str, int], key: str, amount: int = 1) -> None:
    '''Add *amount* to counts[key], creating the key.'''
    counts[key] = counts.get(key, 0) + amount


def _progress_text(
    classifications: dict[str, int],
    stats: dict[str, int],
    elapsed: float,
    state: CheckpointState | None,
) -> str:
    '''One progress line; it must never contain a channel ID.'''
    lines: int = stats.get('lines', 0)
    invalid: int = stats.get('invalid', 0)
    retries: int = stats.get('retries', 0)
    added: int = classifications.get('new', 0)
    skipped: int = sum(
        value for key, value in classifications.items() if key != 'new'
    )
    rate: float = lines / elapsed if elapsed > 0 else 0.0
    if state is None:
        committed: str = 'no checkpoint'
    else:
        committed = f'line {state.next_line} byte {state.next_offset}'
    return (
        f'import: {lines} lines, added {added}, skipped {skipped}, '
        f'invalid {invalid}, retries {retries}, '
        f'{rate:.0f} lines/s, committed {committed}'
    )


async def run_id_import(
    stream: BinaryIO,
    queue: RedisChannelScrapeQueue,
    *,
    options: ImportOptions,
    stop: StopFlag,
    checkpoint: CheckpointStore | None,
    state: CheckpointState | None,
    redis: aioredis.Redis | None = None,
    progress: TextIO = sys.stderr,
    clock: Callable[[], float] = time.monotonic,
) -> ImportResult:
    '''Import every batch of *stream* into *queue*.

    Each batch runs precheck (only for the inventories scope), admit
    and recount through ``run_stage``; nothing is saved to the
    checkpoint until all three stages of a batch have succeeded, and
    a checkpoint error propagates to the caller instead of being
    retried. The runner passes ``redis`` to ``run_stage`` only so a
    retryable failure can drop a stale connection pool; the queue is
    still the only writer.
    '''
    classifications: dict[str, int] = {}
    stats: dict[str, int] = {}

    if state is not None and state.completed:
        return ImportResult(
            classifications={},
            stats={},
            cumulative=state,
            completed=True,
            interrupted=False,
            exit_status=(
                3 if state.stats.get('invalid', 0) > 0 else 0
            ),
        )

    start_offset: int = (
        state.next_offset if state is not None else 0
    )
    start_line: int = state.next_line if state is not None else 1
    records = iter_id_records(
        stream,
        start_offset=start_offset,
        start_line=start_line,
        max_line_bytes=options.max_line_bytes,
    )
    batches = iter_batches(
        records,
        max_records=options.max_records,
        max_bytes=options.max_bytes,
        request_bytes=queue.admission_request_bytes,
    )

    def on_retry(stage: str, error: BaseException) -> None:
        '''Count the retry and log which stage is retrying.'''
        _add(stats, 'retries')
        _LOGGER.warning(
            f'channel import stage {stage!r} retrying: {error!r}'
        )

    started: float = clock()
    last_progress: float = started
    batch: Batch
    for batch in batches:
        hits: set[str] = set()
        outcomes: dict[str, str] = {}
        stage: str = 'precheck'
        batch_ids: list[str] = batch.channel_ids
        try:
            if options.known_scope == 'inventories':
                hits = await run_stage(
                    'precheck',
                    partial(
                        queue.precheck_inventories, batch_ids,
                    ),
                    redis=redis,
                    policy=options.policy,
                    on_retry=on_retry,
                    should_stop=lambda: stop.requested,
                )
            remaining: list[str] = [
                cid for cid in batch.channel_ids if cid not in hits
            ]
            if remaining:
                stage = 'admit'
                outcomes = await run_stage(
                    'admit',
                    partial(
                        queue.enqueue_new_many,
                        remaining,
                        source=options.source,
                        priority=options.priority,
                    ),
                    redis=redis,
                    policy=options.policy,
                    on_retry=on_retry,
                    should_stop=lambda: stop.requested,
                )
            stage = 'recount'
            if batch.channel_ids:
                await run_stage(
                    'recount',
                    partial(
                        queue.recount_listing,
                        *[f'i:{cid}' for cid in batch_ids],
                    ),
                    redis=redis,
                    policy=options.policy,
                    on_retry=on_retry,
                    should_stop=lambda: stop.requested,
                )
        except StageAbandoned:
            return ImportResult(
                classifications,
                stats,
                state,
                completed=False,
                interrupted=True,
                exit_status=130,
            )
        except Exception as error:  # noqa: BLE001 - any stage failure
            _LOGGER.error(
                f'channel import stage {stage!r} failed: {error!r}'
            )
            return ImportResult(
                classifications,
                stats,
                state,
                completed=False,
                interrupted=False,
                exit_status=1,
            )
        batch_classifications: dict[str, int] = {}
        cid: str
        for cid in batch.channel_ids:
            if cid in hits:
                _add(batch_classifications, 'known_inventory')
            else:
                _add(
                    batch_classifications,
                    outcomes.get(cid, 'orphan'),
                )
        id_records: int = sum(
            1 for record in batch.records if record.kind == 'id'
        )
        duplicates: int = id_records - len(batch.channel_ids)
        if duplicates > 0:
            _add(
                batch_classifications,
                'duplicate_in_batch',
                duplicates,
            )
        batch_stats: dict[str, int] = {
            'lines': len(batch.records),
            'invalid': sum(
                1
                for record in batch.records
                if record.kind == 'invalid'
            ),
        }
        key: str
        value: int
        for key, value in batch_classifications.items():
            _add(classifications, key, value)
            if state is not None:
                _add(state.classifications, key, value)
        for key, value in batch_stats.items():
            _add(stats, key, value)
            if state is not None:
                _add(state.stats, key, value)
        if state is not None and checkpoint is not None:
            current: FileIdentity = file_identity(
                stream.fileno(),
                state.input.path,
            )
            if current != state.input:
                raise CheckpointError(
                    f'input file changed during the import '
                    f'({state.input.path})'
                )
            state.next_offset = batch.end_offset
            state.next_line = batch.end_line + 1
            checkpoint.save(state)
        now: float = clock()
        if now - last_progress >= options.progress_interval:
            progress.write(
                _progress_text(
                    classifications,
                    stats,
                    now - started,
                    state,
                )
                + '\n'
            )
            progress.flush()
            last_progress = now
        if stop.requested:
            return ImportResult(
                classifications,
                stats,
                state,
                completed=False,
                interrupted=True,
                exit_status=130,
            )

    if state is not None:
        state.completed = True
        if checkpoint is not None:
            checkpoint.save(state)
    invalid_total: int = (
        state.stats.get('invalid', 0)
        if state is not None
        else stats.get('invalid', 0)
    )
    return ImportResult(
        classifications,
        stats,
        state,
        completed=True,
        interrupted=False,
        exit_status=(3 if invalid_total > 0 else 0),
    )
