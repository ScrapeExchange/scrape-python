'''
Re-check of YouTube channels parked in the ``low_subs`` end state.

A channel below ``CHANNEL_MIN_SUBSCRIBERS`` is parked in the terminal
``low_subs`` state and its files are kept on disk with the ``.low_subs``
suffix. Channels grow, so the re-check fetches their current counts and
moves the ones that are no longer tiny back into their regular tier.
Channels it moves are added to the queue's ``low_subs_released`` set,
where the video scraper's re-check mode picks them up to release their
videos.
'''

import asyncio
import enum
import heapq
import json
import logging
import os
import tempfile
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import asdict, dataclass
from typing import Any

import redis.asyncio as aioredis

from ..channel_scrape_queue import (
    ChannelState,
    RedisChannelScrapeQueue,
    low_subs_released_key,
)
from .privacy import ChannelSize, classify_for_settings, parse_count
from .settings import YouTubeScraperSettings
from .youtube_channel import YouTubeChannel

_LOGGER: logging.Logger = logging.getLogger(__name__)

__all__ = [
    'BrowseResult',
    'LowSubsEntry',
    'RecheckAction',
    'RecheckSummary',
    'decide',
    'effective_count',
    'forget_low_subs_released',
    'parse_low_subs_entries',
    'read_low_subs_released',
    'recheck_low_subs_channels',
    'select_due',
]

SECONDS_PER_DAY: float = 86400.0

# The migration re-check spools the due entries of its single scan to
# temporary disk runs of this many entries, sorted per run, so the
# scan never holds more than one chunk in memory. The runs are re-read
# in priority order, merged in groups of this many files so the open
# file handles stay bounded however many records are parked.
_SPOOL_CHUNK: int = 512
_SPOOL_FANIN: int = 64


async def read_low_subs_released(redis: aioredis.Redis) -> set[str]:
    '''The channel IDs the channel pass moved out of ``low_subs``.'''
    raw: set[str] = await redis.smembers(low_subs_released_key())
    return set(raw)


async def forget_low_subs_released(
    redis: aioredis.Redis, channel_id: str,
) -> None:
    '''Drop *channel_id* from the ``low_subs`` release set.'''
    await redis.srem(low_subs_released_key(), channel_id)


@dataclass
class LowSubsEntry:
    '''A channel parked in ``low_subs``, from its state-hash record.'''

    member: str
    channel_id: str
    subscriber_count: int | None
    view_count: int | None
    checked_at: float | None
    record: dict[str, Any]


class RecheckAction(str, enum.Enum):
    REQUEUE = 'requeue'
    TOPIC = 'topic'
    STILL_TINY = 'still_tiny'


def _as_timestamp(value: Any) -> float | None:
    if value is None or value == '':
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def parse_low_subs_entries(
    entries: list[tuple[str, dict[str, Any]]],
) -> list[LowSubsEntry]:
    '''Turn the ``(member, record)`` pairs of the ``low_subs`` state
    hash into entries. Only channel-ID (``i:``) members are kept; a bad
    record counts as never checked with unknown counts.'''
    result: list[LowSubsEntry] = []
    member: str
    record: dict[str, Any]
    for member, record in entries:
        if not member.startswith('i:'):
            continue
        result.append(LowSubsEntry(
            member=member,
            channel_id=member[2:],
            subscriber_count=parse_count(record.get('subscriber_count')),
            view_count=parse_count(record.get('view_count')),
            checked_at=_as_timestamp(record.get('checked_at')),
            record=record,
        ))
    return result


def _priority_key(entry: LowSubsEntry) -> tuple[bool, bool, int]:
    '''The re-check order of one entry: never-checked first, then the
    largest stored subscriber count, unknown counts last. The sorts and
    the spool merge are stable, so equal keys keep their input order.'''
    return (
        entry.checked_at is not None,
        entry.subscriber_count is None,
        -(entry.subscriber_count or 0),
    )


def select_due(
    entries: list[LowSubsEntry],
    *,
    now: float,
    recheck_after_days: float,
    limit: int | None,
) -> tuple[list[LowSubsEntry], int]:
    '''The entries due for a re-check, in the order to check them, and
    the number skipped because they were checked recently.

    Never-checked channels come first; within each group the largest
    stored subscriber count comes first and unknown counts last.'''
    cutoff: float = now - recheck_after_days * SECONDS_PER_DAY
    due: list[LowSubsEntry] = [
        entry for entry in entries
        if entry.checked_at is None or entry.checked_at <= cutoff
    ]
    skipped: int = len(entries) - len(due)
    due.sort(key=_priority_key)
    if limit is not None:
        due = due[:limit]
    return due, skipped


def effective_count(fresh: int | None, stored: int | None) -> int | None:
    '''The fresh count, else the stored one: a single parse miss must
    not make a known channel tiny.'''
    return fresh if fresh is not None else stored


def decide(
    subscriber_count: int | None,
    view_count: int | None,
    is_topic: bool,
    settings: YouTubeScraperSettings,
) -> RecheckAction:
    '''What to do with a re-checked channel, from its effective
    counts.'''
    if is_topic:
        return RecheckAction.TOPIC
    size: ChannelSize = classify_for_settings(
        subscriber_count, view_count, settings,
    )
    if size is ChannelSize.TINY:
        return RecheckAction.STILL_TINY
    return RecheckAction.REQUEUE


@dataclass
class BrowseResult:
    '''An InnerTube browse of a channel: the response and whether its
    title makes it a YouTube topic channel.'''

    data: dict
    is_topic: bool


BrowseFn = Callable[[str], Awaitable[BrowseResult]]
MigrationFilterFn = Callable[[LowSubsEntry], Awaitable[bool]]


@dataclass
class RecheckSummary:
    '''Outcome counts of one channel pass. ``checked`` counts the due
    entries attempted, failed browses included.'''

    checked: int = 0
    requeued: int = 0
    topic: int = 0
    still_tiny: int = 0
    failed: int = 0
    not_due: int = 0
    filtered: int = 0
    lookups: int = 0

    def line(self, apply: bool) -> str:
        return (
            f'recheck-low-subs: checked={self.checked} '
            f'requeued={self.requeued} topic={self.topic} '
            f'still_tiny={self.still_tiny} failed={self.failed} '
            f'not_due={self.not_due} filtered={self.filtered} '
            f'lookups={self.lookups} '
            f'dry_run={str(not apply).lower()}'
        )


def _count_fields(
    subscriber_count: int | None, view_count: int | None,
) -> dict[str, str]:
    '''The counts that are known, as the strings the queue stores.'''
    fields: dict[str, str] = {}
    if subscriber_count is not None:
        fields['subscriber_count'] = str(subscriber_count)
    if view_count is not None:
        fields['view_count'] = str(view_count)
    return fields


async def _stamp_checked(
    queue: RedisChannelScrapeQueue,
    entry: LowSubsEntry,
    now: float,
    subscriber_count: int | None,
    view_count: int | None,
) -> None:
    fields: dict[str, Any] = {'checked_at': int(now)}
    fields.update(_count_fields(subscriber_count, view_count))
    await queue.update_parked_record(
        entry.member, ChannelState.LOW_SUBS, fields,
    )


async def _recheck_one(
    queue: RedisChannelScrapeQueue,
    settings: YouTubeScraperSettings,
    browse: BrowseFn,
    entry: LowSubsEntry,
    summary: RecheckSummary,
    *,
    apply: bool,
    now: float,
) -> None:
    summary.checked += 1
    meta: dict[str, str] = await queue.get_meta(entry.member)
    stored_subs: int | None = effective_count(
        parse_count(meta.get('subscriber_count')), entry.subscriber_count,
    )
    stored_views: int | None = effective_count(
        parse_count(meta.get('view_count')), entry.view_count,
    )
    try:
        result: BrowseResult = await browse(entry.channel_id)
    except Exception as exc:  # noqa: BLE001 - any failure is "failed"
        summary.failed += 1
        _LOGGER.info(
            'low_subs recheck: browse failed',
            extra={'channel_id': entry.channel_id, 'error': str(exc)},
        )
        if apply:
            await _stamp_checked(
                queue, entry, now, stored_subs, stored_views,
            )
        return

    fresh_subs: int | None
    fresh_subs, _ = YouTubeChannel.parse_subscriber_count_with_outcome(
        result.data,
    )
    fresh_views: int | None = YouTubeChannel.parse_view_count(result.data)
    subs: int | None = effective_count(fresh_subs, stored_subs)
    views: int | None = effective_count(fresh_views, stored_views)
    action: RecheckAction = decide(subs, views, result.is_topic, settings)
    if action is RecheckAction.TOPIC:
        summary.topic += 1
    elif action is RecheckAction.REQUEUE:
        summary.requeued += 1
    else:
        summary.still_tiny += 1
    if not apply:
        return

    fresh: dict[str, str] = _count_fields(fresh_subs, fresh_views)
    if fresh:
        await queue.set_meta(entry.member, **fresh)
    if action is RecheckAction.STILL_TINY:
        await _stamp_checked(queue, entry, now, subs, views)
        return
    tier: int
    if action is RecheckAction.TOPIC:
        await queue.set_meta(entry.member, topic='1')
        tier = queue.topic_tier(subs)
    else:
        tier = queue.tier_for_sub_count(subs or 0)
    await queue.unmark(entry.member, score=now, tier=tier)
    await queue.mark_low_subs_released(entry.channel_id)


def _write_spool_run(entries: list[LowSubsEntry], spool_dir: str) -> str:
    '''Write one priority-sorted spool run; return its path.'''
    entries.sort(key=_priority_key)
    fd: int
    path: str
    fd, path = tempfile.mkstemp(
        dir=spool_dir, prefix='run-', suffix='.jsonl',
    )
    with os.fdopen(fd, 'w', encoding='utf-8') as handle:
        entry: LowSubsEntry
        for entry in entries:
            handle.write(json.dumps(asdict(entry)))
            handle.write('\n')
    return path


def _read_spool_run(path: str) -> Iterator[LowSubsEntry]:
    '''The entries of one spool run, in its stored order.'''
    with open(path, encoding='utf-8') as handle:
        line: str
        for line in handle:
            values: dict[str, Any] = json.loads(line)
            yield LowSubsEntry(**values)


async def _spool_due_entries(
    queue: RedisChannelScrapeQueue,
    cutoff: float,
    spool_dir: str,
) -> tuple[list[str], int]:
    '''One scan of the ``low_subs`` state hash into temporary spool
    runs: every due entry is written in chunks of ``_SPOOL_CHUNK``,
    each chunk sorted, so the scan holds no more than one chunk in
    memory however many records are parked. ``iter_parked`` is
    unordered; the runs restore the priority order when they are
    re-read. Returns the run paths and the number of entries not due
    yet.'''
    runs: list[str] = []
    chunk: list[LowSubsEntry] = []
    not_due: int = 0
    async for member, record in queue.iter_parked(ChannelState.LOW_SUBS):
        parsed: list[LowSubsEntry] = parse_low_subs_entries(
            [(member, record)],
        )
        if not parsed:
            continue
        entry: LowSubsEntry = parsed[0]
        if entry.checked_at is not None and entry.checked_at > cutoff:
            not_due += 1
            continue
        chunk.append(entry)
        if len(chunk) >= _SPOOL_CHUNK:
            runs.append(_write_spool_run(chunk, spool_dir))
            chunk = []
    if chunk:
        runs.append(_write_spool_run(chunk, spool_dir))
    return runs, not_due


def _merge_spool_runs(runs: list[str], spool_dir: str) -> list[str]:
    '''Merge the spool runs in groups of ``_SPOOL_FANIN`` until few
    enough remain to re-read in one pass, bounding the open file
    handles. Merging keeps the priority order and the stable tie
    order, and removes the merged-away run files.'''
    while len(runs) > _SPOOL_FANIN:
        merged: list[str] = []
        for start in range(0, len(runs), _SPOOL_FANIN):
            group: list[str] = runs[start:start + _SPOOL_FANIN]
            if len(group) == 1:
                merged.append(group[0])
                continue
            fd: int
            path: str
            fd, path = tempfile.mkstemp(
                dir=spool_dir, prefix='merge-', suffix='.jsonl',
            )
            with os.fdopen(fd, 'w', encoding='utf-8') as out:
                for entry in heapq.merge(
                    *(_read_spool_run(run) for run in group),
                    key=_priority_key,
                ):
                    out.write(json.dumps(asdict(entry)))
                    out.write('\n')
            for run in group:
                os.unlink(run)
            merged.append(path)
        runs = merged
    return runs


async def _stream_eligible(
    runs: list[str],
    migration_filter: MigrationFilterFn,
    limit: int | None,
    summary: RecheckSummary,
) -> AsyncIterator[LowSubsEntry]:
    '''The spooled entries in priority order, each through
    *migration_filter*: eligible ones are yielded, excluded ones stay
    parked and are counted in ``filtered``. The stream stops as soon
    as *limit* entries are eligible, so no further lookups happen.'''
    selected: int = 0
    for entry in heapq.merge(
        *(_read_spool_run(run) for run in runs), key=_priority_key,
    ):
        if limit is not None and selected >= limit:
            return
        summary.lookups += 1
        if await migration_filter(entry):
            selected += 1
            yield entry
        else:
            summary.filtered += 1


async def _recheck_stream(
    queue: RedisChannelScrapeQueue,
    settings: YouTubeScraperSettings,
    browse: BrowseFn,
    summary: RecheckSummary,
    entries: AsyncIterator[LowSubsEntry],
    *,
    apply: bool,
    now: float,
    concurrency: int,
) -> None:
    '''Check the entries as they stream in, keeping at most
    ``max(concurrency, 1)`` browse tasks in flight however long the
    stream is.'''
    max_active: int = max(concurrency, 1)
    pending: set[asyncio.Task[None]] = set()
    async for entry in entries:
        pending.add(asyncio.create_task(
            _recheck_one(
                queue, settings, browse, entry, summary,
                apply=apply, now=now,
            ),
        ))
        if len(pending) >= max_active:
            done, pending = await asyncio.wait(
                pending, return_when=asyncio.FIRST_COMPLETED,
            )
            for task in done:
                task.result()
    if pending:
        await asyncio.gather(*pending)


async def _recheck_migration(
    queue: RedisChannelScrapeQueue,
    settings: YouTubeScraperSettings,
    browse: BrowseFn,
    *,
    apply: bool,
    now: float,
    recheck_after_days: float,
    limit: int | None,
    concurrency: int,
    migration_filter: MigrationFilterFn,
) -> RecheckSummary:
    '''The migration-filtered pass, bounded by the parked-record count
    and the limit alike: a single scan spools the due entries into a
    temporary disk spool in sorted chunks, the spool is re-read in
    priority order without repeated queue scans, the filter stops at
    *limit* eligible entries, and no more than *concurrency* browses
    run at once.'''
    summary: RecheckSummary = RecheckSummary()
    cutoff: float = now - recheck_after_days * SECONDS_PER_DAY
    with tempfile.TemporaryDirectory(prefix='low-subs-recheck-') as spool:
        runs, not_due = await _spool_due_entries(queue, cutoff, spool)
        if limit is None:
            summary.not_due = not_due
        merged: list[str] = await asyncio.to_thread(
            _merge_spool_runs, runs, spool,
        )
        await _recheck_stream(
            queue, settings, browse, summary,
            _stream_eligible(merged, migration_filter, limit, summary),
            apply=apply, now=now, concurrency=concurrency,
        )
    return summary


async def recheck_low_subs_channels(
    queue: RedisChannelScrapeQueue,
    settings: YouTubeScraperSettings,
    browse: BrowseFn,
    *,
    apply: bool,
    now: float,
    recheck_after_days: float,
    limit: int | None,
    concurrency: int,
    migration_filter: MigrationFilterFn | None = None,
) -> RecheckSummary:
    '''Re-check the channels parked in ``low_subs`` that are due, and
    in *apply* mode move those that are no longer tiny back into their
    tier. In dry-run nothing is written.

    When *migration_filter* is supplied, entries are streamed in
    priority order (never checked first, measured count descending,
    unknown last, stable ties) and the filter decides whether each may
    be checked; excluded entries stay parked and are counted in
    ``filtered``. That pass is bounded: one scan spools the due
    entries to a temporary disk spool that is re-read in priority
    order, lookups stop once *limit* entries are eligible, and no more
    than *concurrency* browses run at once, whatever the number of
    parked records or the limit.
    '''
    if migration_filter is not None:
        return await _recheck_migration(
            queue, settings, browse,
            apply=apply, now=now,
            recheck_after_days=recheck_after_days,
            limit=limit, concurrency=concurrency,
            migration_filter=migration_filter,
        )
    summary: RecheckSummary = RecheckSummary()
    if limit is not None:
        n: int = limit
    else:
        counts: dict[ChannelState, int] = await queue.count_by_state()
        n = counts.get(ChannelState.LOW_SUBS, 0)
    pairs: list[tuple[str, dict[str, Any]]] = await queue.top_parked(
        ChannelState.LOW_SUBS,
        n,
        checked_before=(
            now - recheck_after_days * SECONDS_PER_DAY
        ),
    )
    entries: list[LowSubsEntry] = parse_low_subs_entries(pairs)
    due: list[LowSubsEntry] = entries
    if limit is None:
        summary.not_due = max(n - len(entries), 0)
    semaphore: asyncio.Semaphore = asyncio.Semaphore(max(concurrency, 1))

    async def run(entry: LowSubsEntry) -> None:
        async with semaphore:
            await _recheck_one(
                queue, settings, browse, entry, summary,
                apply=apply, now=now,
            )

    await asyncio.gather(*(run(entry) for entry in due))
    return summary
