'''
Abstract queue interface for scraping platform creators
with two interchangeable backends.

* :class:`FileCreatorQueue` — wraps the existing in-process
  min-heap + JSON/TSV file persistence.  Single-host only.
* :class:`RedisCreatorQueue` — sorted set in Redis with
  per-creator claim locks.  Works across hosts.

Both expose the same async interface via :class:`CreatorQueue`
so ``worker_loop`` is backend-agnostic.  The interface
uses platform-neutral terminology (``creator_id`` /
``creator_name``) so it can serve platforms beyond
YouTube.

Priority tiers route high-subscriber creators to faster
polling intervals.  Tier 1 is highest priority (shortest
interval); the last tier is lowest priority.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import heapq
import logging
import os
import random
import shutil
import time

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, AsyncIterator

import aiofiles
import orjson

from scrape_exchange.file_management import (
    AssetFileManagement,
)
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.watchdog import Watchdog

_LOGGER: logging.Logger = logging.getLogger(__name__)

# Claim TTL in seconds.  If a worker crashes while
# processing a creator, the claim expires and
# ``populate()`` re-enqueues the orphan.
DEFAULT_CLAIM_TTL: int = 600

# Full creator orphan-recovery scans run at most once per day.
DEFAULT_ORPHAN_RECOVERY_INTERVAL_SECONDS: int = 24 * 60 * 60

# Channel ID to handle, kept up to date by the YouTube scrapers. The
# YouTube RSS queue reads its names here (``names_key``).
YOUTUBE_NAMES_KEY: str = 'youtube:creator_map'

# No-feeds entries expire after 24 hours in Redis so
# creators that were temporarily broken get retried.
_NO_FEEDS_TTL: int = 86400

BACKUP_SUFFIX: str = 'bak'

CHANNEL_FILENAME_PREFIX: str = 'channel-'
_SKIP_MARKER_SUFFIXES: tuple[str, str] = (
    '.not_found',
    '.unresolved',
)


def _load_skip_creator_markers(
    channel_fm: AssetFileManagement,
) -> set[str] | None:
    '''Load creator marker filenames from the channel directory.'''

    try:
        return {
            path.name for path in channel_fm.iter_marker_paths(
                channel_fm.base_dir, _SKIP_MARKER_SUFFIXES,
            )
        }
    except OSError:
        _LOGGER.warning(
            'Failed to snapshot creator marker files; falling back '
            'to individual path checks',
            exc_info=True,
            extra={'base_dir': str(channel_fm.base_dir)},
        )
        return None


def jittered_delay(
    delay_seconds: float, jitter: float, rng: random.Random,
) -> float:
    '''Scale *delay_seconds* by a random factor in ``[1 - jitter, 1]``
    so creators released together do not all come due together again.
    The result is never later than *delay_seconds*; a jitter of 0
    returns it unchanged.'''
    if jitter <= 0 or delay_seconds <= 0:
        return delay_seconds
    return delay_seconds * rng.uniform(1.0 - jitter, 1.0)


# -----------------------------------------------------------
# Tier configuration
# -----------------------------------------------------------

@dataclass(frozen=True)
class TierConfig:
    '''
    Configuration for a single priority tier.

    :param tier: 1-based tier number; 1 = highest
        priority (shortest interval).
    :param min_subscribers: Minimum subscriber count
        for creators to qualify for this tier.
        Use 0 for the catch-all lowest-priority tier.
    :param interval_hours: Polling interval in hours.
    '''

    tier: int
    min_subscribers: int
    interval_hours: float


def parse_priority_queues(spec: str) -> list[TierConfig]:
    '''
    Parse a tier specification string into a list of
    :class:`TierConfig` objects.

    Format: ``interval_hours:min_subscribers`` pairs
    separated by commas, ordered from highest to lowest
    priority.  Tier numbers are assigned 1..N in order.

    Example::

        parse_priority_queues('4:1000000,12:100000,24:10000,48:0')

    :param spec: Comma-separated
        ``interval_hours:min_subscribers`` pairs.
    :returns: List of :class:`TierConfig`, tier 1 first.
    :raises ValueError: On malformed input.
    '''

    tiers: list[TierConfig] = []
    for tier_num, pair in enumerate(
        spec.split(','), start=1,
    ):
        parts: list[str] = pair.strip().split(':')
        if len(parts) != 2:
            raise ValueError(
                f'Invalid tier pair {pair!r}; '
                f'expected interval_hours:min_subscribers'
            )
        interval_hours: float = float(parts[0])
        min_subscribers: int = int(parts[1])
        tiers.append(TierConfig(
            tier=tier_num,
            min_subscribers=min_subscribers,
            interval_hours=interval_hours,
        ))
    return tiers


def tier_for_subscriber_count(
    tiers: list[TierConfig],
    count: int | None,
) -> int:
    '''
    Return the tier number for a given subscriber count.

    Tiers must be ordered tier-1 first (highest priority).
    A creator is placed in the first tier where
    ``count >= tier.min_subscribers``.

    ``None`` means the subscriber count is genuinely
    unknown (never scraped); these go to tier 1 so new
    creators are scraped quickly.  ``0`` is treated as a
    known value and falls through to the normal threshold
    comparison (landing in the lowest tier).

    :param tiers: Ordered list of :class:`TierConfig`.
    :param count: Subscriber count, or ``None`` for
        unknown.
    :returns: 1-based tier number.
    '''

    if count is None:
        return 1
    for tc in tiers:
        if count >= tc.min_subscribers:
            return tc.tier
    # Fallback: last tier (lowest priority).
    return tiers[-1].tier


def _should_skip_creator(
    creator_name: str,
    creator_id: str,
    channel_fm: AssetFileManagement,
    skip_markers: set[str] | None,
) -> bool:
    '''
    Check whether a creator has a snapshotted ``.not_found`` or
    ``.unresolved`` marker filename.
    '''

    not_found: str = (
        f'{CHANNEL_FILENAME_PREFIX}'
        f'{creator_name}.not_found'
    )
    unresolved: str = (
        f'{CHANNEL_FILENAME_PREFIX}'
        f'{creator_id}.unresolved'
    )
    if skip_markers is None:
        return (
            channel_fm.resolve_path(channel_fm.base_dir, not_found).exists()
            or channel_fm.resolve_path(channel_fm.base_dir,
                                       unresolved).exists()
        )
    return not_found in skip_markers or unresolved in skip_markers


# -----------------------------------------------------------
# Abstract base
# -----------------------------------------------------------

SOFT_UNAVAILABLE: str = 'soft_unavailable'
HARD_UNAVAILABLE: str = 'hard_unavailable'


@dataclass(frozen=True)
class MissResult:
    '''What :meth:`RedisCreatorQueue.record_unavailable` did.'''

    # SOFT_UNAVAILABLE or HARD_UNAVAILABLE; None when the claim was
    # lost and nothing was written.
    availability: str | None
    # Misses in a row, this one included.
    count: int = 0
    # Seconds until the next try; None when there is none.
    delay_seconds: float | None = None
    # Due to become hard, but hard removals were not allowed.
    held_back: bool = False


class CreatorQueue(ABC):
    '''
    Abstract base for the RSS creator priority queue.

    Uses platform-neutral terminology so the same
    interface can serve YouTube channels, Twitch
    streamers, or any other platform's creators.

    Usage::

        q: CreatorQueue = RedisCreatorQueue(
            dsn, wid, 'youtube',
        )
        await q.populate(
            creator_map, fm, tiers, sub_counts,
        )
        batch = await q.claim_batch(12, wid)
        for cid, name in batch:
            ...
            await q.release(cid)
    '''

    @abstractmethod
    async def known_creator_ids(self) -> set[str]:
        '''
        Return the set of creator IDs already present
        in any tier queue.  Used by callers to skip
        expensive subscriber-count lookups for creators
        that are already enqueued.
        '''

    @abstractmethod
    async def populate(
        self,
        creators: dict[str, str],
        channel_fm: AssetFileManagement,
        tiers: list[TierConfig],
        subscriber_counts: dict[str, int],
    ) -> int:
        '''
        Add creators not already present in the queue.

        :param creators: Mapping of ``creator_id`` to
            ``creator_name``.
        :param channel_fm: File management instance used
            to check for skip-marker files.
        :param tiers: Ordered list of
            :class:`TierConfig` (tier 1 first).
        :param subscriber_counts: Mapping of
            ``creator_id`` to subscriber count.
        :returns: Count of newly added creators.
        '''

    @abstractmethod
    async def claim_batch(
        self,
        batch_size: int,
        worker_id: str,
        claim_ttl: int = DEFAULT_CLAIM_TTL,
        cutoff: float | None = None,
        claim_identity: str | None = None,
    ) -> list[tuple[str, str, float]]:
        '''
        Atomically pop up to *batch_size* creators that
        are due (score <= *cutoff*) and claim them.

        :param cutoff: Unix timestamp ceiling.
            Defaults to ``now`` when ``None``.
        :param claim_identity: Optional unique identity for
            this claim. Backends with expiring server-side
            claims store it as the claim's owner value so a
            later targeted recovery can verify the claim has
            not been superseded — a ``worker_id`` alone
            repeats across claims by the same worker.
            ``None`` (the default) keeps the historical
            behaviour of claiming under ``worker_id``.
            Backends without server-side claim identities
            accept and ignore it.

        Fills from tier 1 first, then tier 2, etc.

        :returns:
            ``[(creator_id, creator_name,
            scheduled_time), ...]`` where
            *scheduled_time* is the queue score
            (the time the channel was due).
        '''

    @abstractmethod
    async def release(
        self,
        creator_id: str,
        *,
        retry_interval_seconds: float | None = None,
        delay_seconds: float | None = None,
    ) -> None:
        '''
        Release a claim and re-enqueue the creator.

        The next check time is computed from the
        creator's current tier and the queue's
        ``eligibility_fraction`` (set at construction
        time, default ``1.0``):
        ``now + tier.interval_hours * 3600
        * eligibility_fraction``.

        :param retry_interval_seconds: When the last
            attempt for this creator failed, pass a
            floor on the next-check delay in seconds.
            The effective interval becomes
            ``max(tier.interval_hours * 3600,
            retry_interval_seconds)``. The floor is
            applied before ``eligibility_fraction``,
            matching the success path. ``None`` (the
            default) means no floor — i.e. the normal
            tier interval is used, which is the right
            choice for successful releases. Only a
            successful release is shortened by the
            queue's ``reschedule_jitter``.
        :param delay_seconds: An explicit absolute delay
            used only when migration status is unknown.
            It is not floored by the tier interval and
            not multiplied by ``eligibility_fraction``.
            Mutually exclusive with
            ``retry_interval_seconds``.
        '''

    @abstractmethod
    async def update_tier(
        self,
        creator_id: str,
        subscriber_count: int,
    ) -> None:
        '''
        Recompute the creator's tier from the given
        subscriber count and update internal state.

        If the creator is currently claimed (between
        ``claim_batch`` and ``release``), the new tier
        takes effect on the next ``release`` call.
        '''

    @abstractmethod
    async def get_tier(self, creator_id: str) -> int:
        '''Return the creator's current tier number.'''

    @abstractmethod
    def get_tier_interval(self, tier: int) -> float:
        '''
        Return the polling interval (in hours) for the
        given tier. Falls back to the last (lowest)
        tier's interval when the tier is unknown.
        '''

    @abstractmethod
    async def next_due_time(self) -> float | None:
        '''UTC timestamp of the earliest due creator.'''

    @abstractmethod
    async def get_no_feeds(
        self,
        creator_id: str,
    ) -> tuple[str, str, int] | None:
        '''Return ``(url, name, count)`` or ``None``.'''

    @abstractmethod
    async def set_no_feeds(
        self,
        creator_id: str,
        url: str,
        name: str,
        count: int,
    ) -> None:
        '''Create or update a no-feeds entry.'''

    @abstractmethod
    async def rollback_no_feeds(
        self,
        creator_id: str,
    ) -> None:
        '''Decrement the no-feeds ``count`` for *creator_id*
        by 1.

        Used by the RSS circuit breaker to undo the
        ``set_no_feeds(..., +1)`` increments applied by
        the F-1 404 reports that preceded a trip. Clears
        the entry entirely when the count reaches 0; clamps
        at 0 if the count is already 0 (defensive — another
        worker may have cleared it between the increment and
        the rollback).
        '''

    @abstractmethod
    async def clear_no_feeds(
        self,
        creator_id: str,
    ) -> None:
        '''Remove a no-feeds entry.'''

    @abstractmethod
    async def mark_had_feed(
        self,
        creator_id: str,
    ) -> None:
        '''
        Record that at least one RSS fetch for this
        creator has succeeded. Persistent across
        restarts. Idempotent: calling more than once
        is a no-op after the first call.
        '''

    @abstractmethod
    async def has_had_feed(
        self,
        creator_id: str,
    ) -> bool:
        '''
        Return ``True`` when :meth:`mark_had_feed` has
        been called for *creator_id* at any point in
        the past. Used to apply a more forgiving
        no-feed failure threshold to creators that
        have previously served a valid RSS feed, so
        transient soft-bans do not permanently remove
        them from the queue.
        '''

    @abstractmethod
    async def remove(
        self,
        creator_id: str,
    ) -> None:
        '''
        Permanently remove a creator from the queue.

        Removes the creator from all tier sorted sets
        and any active claim, but keeps the entry in
        the creators hash, tiers hash, and names index
        so ``populate()`` continues to skip the channel
        and does not re-add it.
        '''

    @abstractmethod
    async def park_low_subs(
        self,
        creator_id: str,
        follower_count: int | None = None,
        *,
        worker_id: str = '',
        proxy_ip: str = '',
    ) -> None:
        '''
        Park a creator whose follower count is below the scraper's
        ``MIN_SUBS`` threshold in the terminal ``low_subs`` state.

        The creator leaves every tier queue and the orphan-recovery
        path must not resurrect it; ``add_member`` or ``reschedule``
        are the restore paths.
        '''

    @abstractmethod
    async def queue_size(self) -> int:
        '''Current number of creators across all tiers.'''

    @abstractmethod
    async def queue_sizes_by_tier(
        self,
    ) -> dict[int, int]:
        '''Per-tier creator counts: ``{tier: count}``.'''

    @abstractmethod
    async def tier_population_summary(
        self,
    ) -> dict[int, int]:
        '''Per-tier total cid count from the tiers HASH:
        ``{tier: count}``.

        Counts every cid assigned to each tier regardless of
        whether it is currently queued, claimed, no-feeds, or
        orphan. One HSCAN traversal, no per-cid pipelined
        ZSCORE; on a hash of millions of cids that still costs
        Redis seconds of CPU, so metric loops read
        :meth:`cached_tier_population` instead.
        '''

    async def refresh_tier_population(
        self, min_interval_seconds: float,
    ) -> bool:
        '''Recompute the cached per-tier population. Backends
        without a shared cache compute it on every read, so there
        is nothing to refresh.

        :returns: True when this call ran a scan.
        '''
        return False

    async def cached_tier_population(self) -> dict[int, int]:
        '''Per-tier population for metrics: ``{tier: count}``.'''
        return await self.tier_population_summary()

    @abstractmethod
    async def cleanup_stale_claims(self) -> int:
        '''
        Re-enqueue creators whose claims expired
        (crash recovery).  Returns count recovered.
        '''

    @abstractmethod
    async def scan_and_recover_orphans(
        self,
        recover: bool = True,
    ) -> dict[int, dict[str, int]]:
        '''
        Scan the tier membership, classify each creator
        by state, and optionally re-enqueue orphans.

        States, in classification priority order (first
        match wins):

        * ``queued``   — cid appears in any tier queue
        * ``claimed``  — cid has an active claim key
        * ``no_feeds`` — cid has a no_feeds entry
        * ``orphan``   — cid is in the tiers record
                         but none of the above

        :param recover: When ``True`` (default), any
            creator classified as ``orphan`` is
            re-enqueued into the queue that matches its
            tier hash entry. When ``False`` the method
            is pure-read.

        :returns: ``{tier: {state: count}}`` — the
            per-tier, per-state breakdown captured
            **before** recovery, so callers see the
            per-cycle leak rate rather than
            post-recovery zeros.
        '''

    @abstractmethod
    async def scan_and_recover_orphans_with_fleet_lock(
        self,
        recover: bool = True,
        lock_ttl_seconds: int = (
            DEFAULT_ORPHAN_RECOVERY_INTERVAL_SECONDS
        ),
    ) -> dict[int, dict[str, int]] | None:
        '''
        Run :meth:`scan_and_recover_orphans` only when this worker
        acquires the fleet-wide recovery lock.

        Returns ``None`` when another scraper holds a fresh lock and
        this worker should skip the recovery pass.
        '''

    @abstractmethod
    async def reschedule_in(
        self, creator_id: str, delay_seconds: float,
    ) -> None:
        '''Re-enqueue *creator_id* at ``now + delay_seconds`` in its
        current tier, ignoring the tier interval (unlike release).'''

    @abstractmethod
    async def discard_member(self, creator_id: str) -> None:
        '''Hard-delete *creator_id* from every queue structure,
        leaving no residue (unlike remove, which retains the entry).'''

    @abstractmethod
    async def schedule_if_absent(
        self, creator_id: str, name: str, weight: int,
    ) -> bool:
        '''Atomically enqueue *creator_id* at its *weight* tier iff it
        is not already queued (any tier), claimed, or excluded. Returns
        whether it scheduled.'''


# -----------------------------------------------------------
# File-backed implementation (single host)
# -----------------------------------------------------------

class FileCreatorQueue(CreatorQueue):
    '''
    In-process per-tier min-heaps persisted to a JSON
    file.  No-feeds state is persisted to a TSV file.

    This wraps the existing queue logic so that
    ``worker_loop`` can use the :class:`CreatorQueue`
    interface without behavioural changes when
    ``REDIS_DSN`` is not set.

    Queue file format::

        {
          "tiers": [{"tier": 1, "min_subscribers": ...,
                     "interval_hours": ...}, ...],
          "queues": {"1": [[ts, name, cid], ...], ...},
          "creator_tiers": {"cid": tier, ...}
        }

    Legacy format (plain list) is accepted for migration:
    all entries are assigned to the last (lowest) tier.
    '''

    def __init__(
        self,
        queue_file: str,
        no_feeds_file: str,
        eligibility_fraction: float = 1.0,
        *,
        had_feed_file: str | None = None,
        reschedule_jitter: float = 0.0,
        rng: random.Random | None = None,
    ) -> None:
        self._queue_file: str = queue_file
        self._reschedule_jitter: float = reschedule_jitter
        self._rng: random.Random = rng or random.Random()
        self._no_feeds_file: str = no_feeds_file
        self._had_feed_file: str = (
            had_feed_file
            if had_feed_file is not None
            else self._derive_had_feed_file(no_feeds_file)
        )
        self._eligibility_fraction: float = eligibility_fraction

        # Per-tier heaps: tier number → heap of
        # (timestamp, name, creator_id).
        self._heaps: dict[
            int, list[tuple[float, str, str]]
        ] = {}

        # creator_id → tier number
        self._creator_tiers: dict[str, int] = {}

        # creator_id → creator_name
        self._names: dict[str, str] = {}

        self._no_feeds: dict[
            str, tuple[str, str, int]
        ] = {}
        self._had_feed: set[str] = set()
        self._claimed: set[str] = set()
        self._tiers: list[TierConfig] = []
        self._loaded: bool = False

    @staticmethod
    def _derive_had_feed_file(no_feeds_file: str) -> str:
        head: str
        tail: str
        head, tail = os.path.splitext(no_feeds_file)
        return f'{head}-had-feed{tail}'

    def _ensure_heap(self, tier: int) -> None:
        if tier not in self._heaps:
            self._heaps[tier] = []

    async def _read_queue_file(self) -> Any:
        '''
        Read and return parsed JSON from the queue
        file, falling back to the backup on failure.
        Returns ``None`` if neither file is readable.
        '''

        bak: str = (
            f'{self._queue_file}.{BACKUP_SUFFIX}'
        )
        if os.path.isfile(self._queue_file):
            try:
                async with aiofiles.open(
                    self._queue_file, 'rb',
                ) as fd:
                    data: bytes = await fd.read()
                raw: Any = orjson.loads(data)
                try:
                    shutil.copyfile(
                        self._queue_file, bak,
                    )
                except OSError:
                    pass
                return raw
            except Exception as exc:
                _LOGGER.warning(
                    'Failed to load queue file',
                    extra={
                        'exc': str(exc),
                        'queue_file': (
                            self._queue_file
                        ),
                    },
                )

        if not os.path.isfile(bak):
            return None
        try:
            shutil.copyfile(bak, self._queue_file)
            async with aiofiles.open(
                self._queue_file, 'rb',
            ) as fd:
                bak_data: bytes = await fd.read()
            _LOGGER.info('Using backup queue file')
            return orjson.loads(bak_data)
        except Exception:
            return None

    def _ingest_legacy(
        self,
        entries: list[Any],
        last_tier: int,
    ) -> None:
        '''Load a legacy (flat-list) queue file.'''

        _LOGGER.info(
            'Migrating legacy queue file to '
            'tiered format',
        )
        seen_names: set[str] = set()
        seen_ids: set[str] = set()
        self._ensure_heap(last_tier)
        for entry in entries:
            ts: float = entry[0]
            name: str = entry[1]
            cid: str = entry[2]
            if (name.lower() in seen_names
                    or cid.lower() in seen_ids):
                continue
            seen_names.add(name.lower())
            seen_ids.add(cid.lower())
            self._heaps[last_tier].append(
                (ts, name, cid),
            )
            self._creator_tiers[cid] = last_tier
            self._names[cid] = name
        heapq.heapify(self._heaps[last_tier])

    def _ingest_tiered(
        self, raw: dict[str, Any],
    ) -> None:
        '''Load a new tiered-format queue file.'''

        queues: dict[str, list[Any]] = (
            raw.get('queues', {})
        )
        creator_tiers: dict[str, int] = (
            raw.get('creator_tiers', {})
        )
        seen_names: set[str] = set()
        seen_ids: set[str] = set()
        for tier_str, entries in queues.items():
            tier_num: int = int(tier_str)
            self._ensure_heap(tier_num)
            for entry in entries:
                ts: float = entry[0]
                name: str = entry[1]
                cid: str = entry[2]
                if (name.lower() in seen_names
                        or cid.lower() in seen_ids):
                    continue
                seen_names.add(name.lower())
                seen_ids.add(cid.lower())
                self._heaps[tier_num].append(
                    (ts, name, cid),
                )
                self._names[cid] = name
            heapq.heapify(self._heaps[tier_num])
        for cid, t in creator_tiers.items():
            self._creator_tiers[cid] = t

    async def _load_queue(self) -> None:
        '''Load the queue from the JSON file on disk.'''

        raw: Any = await self._read_queue_file()
        if not raw:
            return

        num_tiers: int = len(self._tiers)
        last_tier: int = num_tiers if num_tiers else 1

        if isinstance(raw, list):
            self._ingest_legacy(raw, last_tier)
        else:
            self._ingest_tiered(raw)

    async def _load_no_feeds(self) -> None:
        '''Load no-feeds state from the TSV file.'''

        if not os.path.isfile(self._no_feeds_file):
            return
        async with aiofiles.open(
            self._no_feeds_file, 'r',
        ) as f:
            async for line in f:
                parts: list[str] = (
                    line.strip().split()
                )
                if len(parts) < 3:
                    continue
                cid: str = parts[0]
                url: str = parts[1]
                name: str = parts[2]
                count: int = 1
                if len(parts) >= 4:
                    try:
                        count = int(parts[3])
                    except ValueError:
                        pass
                if cid in self._no_feeds:
                    prev: int = (
                        self._no_feeds[cid][2]
                    )
                    self._no_feeds[cid] = (
                        url, name, prev + count,
                    )
                else:
                    self._no_feeds[cid] = (
                        url, name, count,
                    )

    async def _persist_queue(self) -> None:
        '''Write the current heaps to the JSON file.'''

        queues: dict[str, list[Any]] = {
            str(tier): list(heap)
            for tier, heap in self._heaps.items()
        }
        tiers_data: list[dict[str, Any]] = [
            {
                'tier': tc.tier,
                'min_subscribers': tc.min_subscribers,
                'interval_hours': tc.interval_hours,
            }
            for tc in self._tiers
        ]
        payload: dict[str, Any] = {
            'tiers': tiers_data,
            'queues': queues,
            'creator_tiers': self._creator_tiers,
        }
        try:
            async with aiofiles.open(
                self._queue_file, 'wb',
            ) as fd:
                await fd.write(orjson.dumps(
                    payload,
                    option=orjson.OPT_INDENT_2,
                ))
        except OSError as exc:
            _LOGGER.warning(
                'Failed to write queue file',
                extra={'exc': str(exc)},
            )

    async def _persist_no_feeds(self) -> None:
        '''Write the no-feeds dict to the TSV file.'''

        try:
            async with aiofiles.open(
                self._no_feeds_file, 'w',
            ) as f:
                for cid, (
                    url, name, count,
                ) in sorted(
                    self._no_feeds.items(),
                    key=lambda x: x[1][2],
                    reverse=True,
                ):
                    await f.write(
                        f'{cid}\t{url}\t{name}'
                        f'\t{count}\n'
                    )
        except OSError as exc:
            _LOGGER.warning(
                'Failed to write no-feeds file',
                extra={'exc': str(exc)},
            )

    async def _load_had_feed(self) -> None:
        '''Load the had-feed cid set from the text file.'''

        if not os.path.isfile(self._had_feed_file):
            return
        async with aiofiles.open(
            self._had_feed_file, 'r',
        ) as f:
            async for line in f:
                cid: str = line.strip()
                if cid:
                    self._had_feed.add(cid)

    async def _persist_had_feed(self) -> None:
        '''Write the had-feed cid set to the text file.'''

        try:
            async with aiofiles.open(
                self._had_feed_file, 'w',
            ) as f:
                for cid in sorted(self._had_feed):
                    await f.write(f'{cid}\n')
        except OSError as exc:
            _LOGGER.warning(
                'Failed to write had-feed file',
                extra={'exc': str(exc)},
            )

    def _tier_config(self, tier: int) -> TierConfig:
        '''Look up TierConfig by tier number.'''

        for tc in self._tiers:
            if tc.tier == tier:
                return tc
        return self._tiers[-1]

    def get_tier_interval(self, tier: int) -> float:
        return self._tier_config(tier).interval_hours

    def _retier_existing(
        self,
        tiers: list[TierConfig],
        subscriber_counts: dict[str, int],
    ) -> None:
        '''
        Move loaded creators to the correct tier
        based on *subscriber_counts*.  Called on first
        load so legacy entries (all in the lowest tier)
        get reassigned immediately.
        '''

        for cid in list(self._creator_tiers):
            if cid not in subscriber_counts:
                continue
            count: int = subscriber_counts[cid]
            new_tier: int = (
                tier_for_subscriber_count(
                    tiers, count,
                )
            )
            old_tier: int = self._creator_tiers[cid]
            if new_tier == old_tier:
                continue
            # Capture timestamp before removing.
            old_heap: list = self._heaps.get(
                old_tier, [],
            )
            ts: float = next(
                (
                    t for t, _, c in old_heap
                    if c == cid
                ),
                datetime.now(UTC).timestamp(),
            )
            name: str = self._names.get(cid, cid)
            # Remove from old heap and rebuild.
            self._heaps[old_tier] = [
                e for e in old_heap if e[2] != cid
            ]
            heapq.heapify(self._heaps[old_tier])
            # Insert into new heap.
            self._ensure_heap(new_tier)
            heapq.heappush(
                self._heaps[new_tier],
                (ts, name, cid),
            )
            self._creator_tiers[cid] = new_tier

    # -- CreatorQueue interface --------------------------------

    async def known_creator_ids(self) -> set[str]:
        return set(self._creator_tiers.keys())

    async def populate(
        self,
        creators: dict[str, str],
        channel_fm: AssetFileManagement,
        tiers: list[TierConfig],
        subscriber_counts: dict[str, int],
    ) -> int:
        self._tiers = tiers
        for tc in tiers:
            self._ensure_heap(tc.tier)

        if not self._loaded:
            await self._load_queue()
            await self._load_no_feeds()
            await self._load_had_feed()
            self._loaded = True

            # Re-tier existing entries whose subscriber
            # count is now known (migration from legacy
            # flat queue).
            self._retier_existing(
                tiers, subscriber_counts,
            )

        existing_ids: set[str] = set()
        existing_names: set[str] = set()
        for heap in self._heaps.values():
            for _, name, cid in heap:
                existing_ids.add(cid.lower())
                existing_names.add(name.lower())

        skip_markers: set[str] | None = _load_skip_creator_markers(
            channel_fm,
        )
        now: float = datetime.now(UTC).timestamp()
        added: int = 0
        for cid, name in creators.items():
            if (cid.lower() in existing_ids
                    or name.lower()
                    in existing_names):
                continue
            if _should_skip_creator(
                name, cid, channel_fm, skip_markers,
            ):
                continue
            count: int | None = subscriber_counts.get(cid)
            tier: int = tier_for_subscriber_count(
                tiers, count,
            )
            self._ensure_heap(tier)
            heapq.heappush(
                self._heaps[tier],
                (now, name, cid),
            )
            self._creator_tiers[cid] = tier
            existing_ids.add(cid.lower())
            existing_names.add(name.lower())
            self._names[cid] = name
            added += 1

        return added

    async def claim_batch(
        self,
        batch_size: int,
        worker_id: str,
        claim_ttl: int = DEFAULT_CLAIM_TTL,
        cutoff: float | None = None,
        claim_identity: str | None = None,
    ) -> list[tuple[str, str, float]]:
        # ``claim_identity`` is accepted for API symmetry with
        # the Redis backend and ignored: the in-memory claimed
        # set has no server-side claim identities to verify.
        ts: float = (
            cutoff
            if cutoff is not None
            else datetime.now(UTC).timestamp()
        )
        batch: list[tuple[str, str, float]] = []
        for tc in sorted(
            self._tiers, key=lambda t: t.tier,
        ):
            heap: list[tuple[float, str, str]] = (
                self._heaps.get(tc.tier, [])
            )
            while (
                heap
                and heap[0][0] <= ts
                and len(batch) < batch_size
            ):
                score: float
                name: str
                cid: str
                score, name, cid = heapq.heappop(heap)
                self._claimed.add(cid)
                self._names[cid] = name
                batch.append((cid, name, score))
            if len(batch) >= batch_size:
                break
        return batch

    async def release(
        self,
        creator_id: str,
        *,
        retry_interval_seconds: float | None = None,
        delay_seconds: float | None = None,
    ) -> None:
        if delay_seconds is not None and retry_interval_seconds is not None:
            raise ValueError(
                'release accepts either retry_interval_seconds or '
                'delay_seconds, not both',
            )
        self._claimed.discard(creator_id)
        tier: int = self._creator_tiers.get(
            creator_id,
            self._tiers[-1].tier if self._tiers else 1,
        )
        tc: TierConfig = self._tier_config(tier)
        now: float = datetime.now(UTC).timestamp()
        delay: float
        if delay_seconds is not None:
            if delay_seconds < 0:
                raise ValueError(
                    f'delay_seconds must be non-negative: '
                    f'{delay_seconds!r}',
                )
            delay = float(delay_seconds)
        else:
            interval_seconds: float = tc.interval_hours * 3600
            if retry_interval_seconds is not None:
                interval_seconds = max(
                    interval_seconds,
                    retry_interval_seconds,
                )
            delay = interval_seconds * self._eligibility_fraction
            if retry_interval_seconds is None:
                delay = jittered_delay(
                    delay, self._reschedule_jitter, self._rng,
                )
        next_check: float = now + delay
        name: str = self._names.get(
            creator_id, creator_id,
        )
        self._ensure_heap(tier)
        heapq.heappush(
            self._heaps[tier],
            (next_check, name, creator_id),
        )
        await self._persist_queue()

    async def reschedule_in(
        self, creator_id: str, delay_seconds: float,
    ) -> None:
        self._claimed.discard(creator_id)
        tier: int = self._creator_tiers.get(
            creator_id,
            self._tiers[-1].tier if self._tiers else 1,
        )
        now: float = datetime.now(UTC).timestamp()
        name: str = self._names.get(creator_id, creator_id)
        self._ensure_heap(tier)
        heapq.heappush(
            self._heaps[tier],
            (now + delay_seconds, name, creator_id),
        )
        await self._persist_queue()

    async def discard_member(self, creator_id: str) -> None:
        self._claimed.discard(creator_id)
        tier: int | None = self._creator_tiers.pop(creator_id, None)
        self._names.pop(creator_id, None)
        if tier is not None and tier in self._heaps:
            self._heaps[tier] = [
                entry for entry in self._heaps[tier]
                if entry[2] != creator_id
            ]
            heapq.heapify(self._heaps[tier])
        await self._persist_queue()

    async def schedule_if_absent(
        self, creator_id: str, name: str, weight: int,
    ) -> bool:
        if creator_id in self._claimed:
            return False
        for heap in self._heaps.values():
            if any(entry[2] == creator_id for entry in heap):
                return False
        tier: int = tier_for_subscriber_count(self._tiers, weight)
        now: float = datetime.now(UTC).timestamp()
        self._ensure_heap(tier)
        heapq.heappush(self._heaps[tier], (now, name, creator_id))
        self._creator_tiers[creator_id] = tier
        self._names[creator_id] = name
        await self._persist_queue()
        return True

    async def update_tier(
        self,
        creator_id: str,
        subscriber_count: int,
    ) -> None:
        new_tier: int = tier_for_subscriber_count(
            self._tiers, subscriber_count,
        )
        self._creator_tiers[creator_id] = new_tier
        # If not currently claimed, move in-heap entry.
        # We use lazy deletion: just update the tier
        # map; the stale heap entry will be skipped
        # when popped (creator_id check vs
        # _creator_tiers).  On release(), it will be
        # pushed to the correct heap.
        # No-op for in-flight claimed creators;
        # release() reads _creator_tiers on completion.

    async def get_tier(self, creator_id: str) -> int:
        return self._creator_tiers.get(
            creator_id,
            self._tiers[-1].tier if self._tiers else 1,
        )

    async def next_due_time(self) -> float | None:
        best: float | None = None
        for heap in self._heaps.values():
            if heap:
                ts: float = heap[0][0]
                if best is None or ts < best:
                    best = ts
        return best

    async def get_no_feeds(
        self, creator_id: str,
    ) -> tuple[str, str, int] | None:
        return self._no_feeds.get(creator_id)

    async def set_no_feeds(
        self,
        creator_id: str,
        url: str,
        name: str,
        count: int,
    ) -> None:
        if creator_id in self._no_feeds:
            prev_url: str
            prev_name: str
            prev_count: int
            prev_url, prev_name, prev_count = (
                self._no_feeds[creator_id]
            )
            self._no_feeds[creator_id] = (
                url or prev_url,
                name or prev_name,
                prev_count + count,
            )
        else:
            self._no_feeds[creator_id] = (
                url, name, count,
            )
        await self._persist_no_feeds()

    async def rollback_no_feeds(
        self,
        creator_id: str,
    ) -> None:
        if creator_id not in self._no_feeds:
            return
        url: str
        name: str
        count: int
        url, name, count = self._no_feeds[creator_id]
        new_count: int = count - 1
        if new_count <= 0:
            del self._no_feeds[creator_id]
        else:
            self._no_feeds[creator_id] = (
                url, name, new_count,
            )
        await self._persist_no_feeds()

    async def clear_no_feeds(
        self, creator_id: str,
    ) -> None:
        self._no_feeds.pop(creator_id, None)
        await self._persist_no_feeds()

    async def mark_had_feed(
        self, creator_id: str,
    ) -> None:
        if creator_id in self._had_feed:
            return
        self._had_feed.add(creator_id)
        await self._persist_had_feed()

    async def has_had_feed(
        self, creator_id: str,
    ) -> bool:
        return creator_id in self._had_feed

    async def remove(
        self, creator_id: str,
    ) -> None:
        self._claimed.discard(creator_id)
        tier: int | None = self._creator_tiers.get(
            creator_id,
        )
        # Keep creator_id in _creator_tiers and _names
        # so populate() still sees it in existing_ids /
        # existing_names and won't re-add the channel.
        if tier is not None and tier in self._heaps:
            self._heaps[tier] = [
                entry for entry in self._heaps[tier]
                if entry[2] != creator_id
            ]
            heapq.heapify(self._heaps[tier])
        await self._persist_queue()

    async def park_low_subs(
        self,
        creator_id: str,
        follower_count: int | None = None,
        *,
        worker_id: str = '',
        proxy_ip: str = '',
    ) -> None:
        '''Park *creator_id* below the follower threshold.

        The file backend keeps no scrape-state record, so the member
        is only dropped from its heap; it stays in ``_creator_tiers``
        and ``_names``, which is what stops ``populate()`` re-adding
        it.
        '''
        await self.remove(creator_id)

    async def queue_size(self) -> int:
        return sum(
            len(h) for h in self._heaps.values()
        )

    async def queue_sizes_by_tier(
        self,
    ) -> dict[int, int]:
        return {
            t: len(h)
            for t, h in self._heaps.items()
        }

    async def tier_population_summary(
        self,
    ) -> dict[int, int]:
        # File backend keeps tier membership in the heaps
        # themselves; population == queue size since orphan
        # / claimed / no-feeds states are not tracked.
        return await self.queue_sizes_by_tier()

    async def cleanup_stale_claims(self) -> int:
        # File backend is single-process; claims
        # are in-memory and never stale.
        return 0

    async def scan_and_recover_orphans(
        self,
        recover: bool = True,
    ) -> dict[int, dict[str, int]]:
        '''
        Single-process queue cannot produce orphans.

        Every cid in ``_creator_tiers`` is also in
        ``_heaps[tier]``, so there is nothing to
        recover. Returns all known cids as ``queued``
        regardless of ``recover``.
        '''

        breakdown: dict[int, dict[str, int]] = {
            tc.tier: {
                'queued': 0, 'claimed': 0,
                'no_feeds': 0, 'orphan': 0,
            }
            for tc in self._tiers
        }
        for cid, tier in self._creator_tiers.items():
            if tier in breakdown:
                breakdown[tier]['queued'] += 1
        return breakdown

    async def scan_and_recover_orphans_with_fleet_lock(
        self,
        recover: bool = True,
        lock_ttl_seconds: int = (
            DEFAULT_ORPHAN_RECOVERY_INTERVAL_SECONDS
        ),
    ) -> dict[int, dict[str, int]] | None:
        # File backend is single-process, so there is no fleet lock.
        return await self.scan_and_recover_orphans(recover=recover)


# -----------------------------------------------------------
# Redis-backed implementation (cross-host)
# -----------------------------------------------------------

# The Lua claim script iterates all tier queues in
# priority order, collecting due entries until the
# batch is full.
#
# KEYS[1..N]   = queue:1..queue:N (tier sorted sets)
# KEYS[N+1]    = creators hash
# KEYS[N+2]    = claims hash (creator id -> worker id, each field
#                expiring after claim_ttl)
# ARGV[1]      = now (unix timestamp as string)
# ARGV[2]      = batch_size
# ARGV[3]      = worker_id
# ARGV[4]      = claim_ttl (seconds)
#
# Claims live in one hash with a TTL per field, not in a key per
# creator, so the script only touches keys passed in KEYS (Dragonfly
# rejects scripts that access undeclared keys).

_LUA_CLAIM_BATCH: str = '''\
local num_tiers = #KEYS - 2
local claims = KEYS[num_tiers + 2]
local remaining = tonumber(ARGV[2])
local out = {}
for q = 1, num_tiers do
    if remaining <= 0 then break end
    -- Loop fetching candidates until we have ``remaining``
    -- successful claims or the tier is exhausted. Cids that
    -- already hold a live claim (stale claim from a worker that
    -- crashed without releasing) are skipped over via an
    -- advancing offset so the returned batch is filled, not
    -- short by the number of stale heads.
    local skipped = 0
    while remaining > 0 do
        local fetch_count = remaining * 2
        local due = redis.call(
            'ZRANGEBYSCORE', KEYS[q],
            '-inf', ARGV[1],
            'WITHSCORES',
            'LIMIT', skipped, fetch_count)
        if #due == 0 then break end
        local skipped_in_chunk = 0
        for i = 1, #due, 2 do
            if remaining <= 0 then break end
            local cid = due[i]
            local score = due[i + 1]
            local ok = redis.call('HSETNX', claims, cid, ARGV[3])
            if ok == 1 then
                redis.call(
                    'HEXPIRE', claims, tonumber(ARGV[4]),
                    'FIELDS', 1, cid)
                redis.call('ZREM', KEYS[q], cid)
                local name = redis.call(
                    'HGET', KEYS[num_tiers + 1],
                    cid) or ''
                out[#out + 1] = cid
                out[#out + 1] = name
                out[#out + 1] = score
                remaining = remaining - 1
            else
                skipped_in_chunk = skipped_in_chunk + 1
            end
        end
        skipped = skipped + skipped_in_chunk
        -- If the chunk returned fewer items than we asked, this
        -- tier has no more due cids; stop iterating it.
        if #due < fetch_count * 2 then break end
    end
end
return out
'''

# Schedule a creator unless it is excluded, claimed or already
# queued in any tier.
#
# KEYS[1..N]   = queue:1..queue:N
# KEYS[N+1]    = creators hash
# KEYS[N+2]    = tiers hash
# KEYS[N+3]    = names set
# KEYS[N+4]    = excluded set (operator-removed members)
# KEYS[N+5]    = claims hash
# KEYS[N+6]    = queue of the creator's tier
# ARGV[1]      = creator id
# ARGV[2]      = name
# ARGV[3]      = lower-cased name
# ARGV[4]      = tier (string)
# ARGV[5]      = score (now)
# ARGV[6]      = number of tier queues (N)
# ARGV[7]      = '1' when the name lives in another hash (names_key):
#                KEYS[N+1] is that hash and is only filled in

_LUA_SCHEDULE_IF_ABSENT: str = '''\
local num_q = tonumber(ARGV[6])
local cid = ARGV[1]
if redis.call('SISMEMBER', KEYS[num_q + 4], cid) == 1 then
    return 0
end
if redis.call('HEXISTS', KEYS[num_q + 5], cid) == 1 then
    return 0
end
for i = 1, num_q do
    if redis.call('ZSCORE', KEYS[i], cid) then
        return 0
    end
end
redis.call('ZADD', KEYS[num_q + 6], ARGV[5], cid)
redis.call('HSET', KEYS[num_q + 2], cid, ARGV[4])
if ARGV[7] == '1' then
    if ARGV[2] ~= '' and ARGV[2] ~= cid then
        redis.call('HSETNX', KEYS[num_q + 1], cid, ARGV[2])
    end
else
    redis.call('HSET', KEYS[num_q + 1], cid, ARGV[2])
    redis.call('SADD', KEYS[num_q + 3], ARGV[3])
end
return 1
'''


# Re-queue an orphan found by the periodic scan. The scan reads and
# writes in separate steps, so everything it saw is checked again
# here: a creator excluded, claimed or queued in between stays as it
# is. All keys are declared for Dragonfly.
#
# KEYS[1..N]   = queue:1..queue:N
# KEYS[N+1]    = claims hash
# KEYS[N+2]    = excluded set
# KEYS[N+3]    = the creator's no_feeds key
# KEYS[N+4]    = queue of the creator's tier
# ARGV[1]      = creator id
# ARGV[2]      = score
# ARGV[3]      = number of tier queues (N)
#
# Returns 1 when re-queued, else 0.

_LUA_RECOVER_ORPHAN: str = '''\
local num_q = tonumber(ARGV[3])
local cid = ARGV[1]
if redis.call('SISMEMBER', KEYS[num_q + 2], cid) == 1 then
    return 0
end
if redis.call('HEXISTS', KEYS[num_q + 1], cid) == 1 then
    return 0
end
if redis.call('EXISTS', KEYS[num_q + 3]) == 1 then
    return 0
end
for i = 1, num_q do
    if redis.call('ZSCORE', KEYS[i], cid) then
        return 0
    end
end
redis.call('ZADD', KEYS[num_q + 4], ARGV[2], cid)
return 1
'''


# Finish a claim after a missing profile: store the state record and
# either reschedule or exclude the creator, all in one step. Nothing
# changes when the claim is no longer held under this identity, so a
# late result cannot drop a creator another worker has claimed, or an
# operator has requeued, since.
#
# KEYS[1..N]   = queue:1..queue:N
# KEYS[N+1]    = tiers hash
# KEYS[N+2]    = claims hash
# KEYS[N+3]    = excluded set
# KEYS[N+4]    = creator state hash
# KEYS[N+5]    = queue of the creator's tier
# ARGV[1]      = creator id
# ARGV[2]      = claim identity
# ARGV[3]      = state record (json)
# ARGV[4]      = score, or '' to exclude the creator
# ARGV[5]      = number of tier queues (N)
# ARGV[6]      = the creator's tier
#
# Returns 1 when applied, 0 when the claim is stale.

_LUA_FINISH_MISS: str = '''\
local num_q = tonumber(ARGV[5])
local cid = ARGV[1]
if redis.call('HGET', KEYS[num_q + 2], cid) ~= ARGV[2] then
    return 0
end
redis.call('HSET', KEYS[num_q + 4], cid, ARGV[3])
redis.call('HDEL', KEYS[num_q + 2], cid)
for i = 1, num_q do
    redis.call('ZREM', KEYS[i], cid)
end
if ARGV[4] == '' then
    redis.call('SADD', KEYS[num_q + 3], cid)
else
    redis.call('ZADD', KEYS[num_q + 5], ARGV[4], cid)
    redis.call('HSETNX', KEYS[num_q + 1], cid, ARGV[6])
end
return 1
'''


# Reschedule a claimed creator at its claim expiry without
# releasing the claim, for a worker whose required state read
# failed. Guards against stale writes and never overwrites an
# existing schedule. All keys are declared for Dragonfly.
#
# KEYS[1..N]   = queue:1..queue:N
# KEYS[N+1]    = tiers hash
# KEYS[N+2]    = claims hash
# KEYS[N+3]    = excluded set
# ARGV[1]      = creator id
# ARGV[2]      = claim identity (must equal the claim value)
# ARGV[3]      = score (the claim's expiry)
# ARGV[4]      = number of tier queues (N)
# ARGV[5+i]    = tier number belonging to KEYS[i]
#
# Returns 1 when rescheduled, 0 when the claim is stale,
# 2 when the creator is excluded, 3 when already queued.

_LUA_RECOVER_CLAIM: str = '''\
local num_q = tonumber(ARGV[4])
local cid = ARGV[1]
-- Stale guard: the claim must still be held under this exact
-- identity. A worker_id alone repeats when the same worker
-- reacquires the creator after a claim expired, so the
-- identity is unique per claim.
if redis.call('HGET', KEYS[num_q + 2], cid) ~= ARGV[2] then
    return 0
end
-- Never reinsert an operator-removed member.
if redis.call('SISMEMBER', KEYS[num_q + 3], cid) == 1 then
    return 2
end
-- Never overwrite an existing schedule: a member already
-- queued in any tier keeps its current score, which also
-- makes repeat recoveries idempotent.
for i = 1, num_q do
    if redis.call('ZSCORE', KEYS[i], cid) then
        return 3
    end
end
-- Established tier from the tiers hash; when the entry is
-- missing, self-heal it like release() so the cid never
-- becomes a zset orphan. An unknown tier falls back to the
-- lowest-priority declared queue.
local tier = redis.call('HGET', KEYS[num_q + 1], cid)
local target = KEYS[num_q]
if tier then
    for i = 1, num_q do
        if ARGV[4 + i] == tier then
            target = KEYS[i]
            break
        end
    end
else
    redis.call('HSET', KEYS[num_q + 1], cid, ARGV[4 + num_q])
end
redis.call('ZADD', target, ARGV[3], cid)
return 1
'''


class RedisCreatorQueue(CreatorQueue):
    '''
    Redis-backed queue using per-tier sorted sets.

    Multiple workers across hosts share the sorted sets.
    Per-creator claims (``SET NX EX``) prevent duplicate
    processing.

    All Redis keys are prefixed with
    ``{key_namespace}:{platform}:`` so multiple platforms
    can coexist on the same Redis instance.  The default
    namespace is ``rss`` (YouTube legacy); TikTok uses
    ``scrape``.

    Tier queues: ``{prefix}:queue:1``, ``:queue:2``
    etc.  Tier membership: ``{prefix}:tiers``
    hash (``creator_id`` → tier number as string).
    Case-insensitive name index: ``{prefix}:names``
    set (lowercased channel names for dedup).

    With *names_key*, names come from that hash (creator ID to
    name), which other code keeps up to date. The queue then has
    no creators hash or names set of its own: the tiers hash says
    which creators it knows, and names are not used for dedup.

    Uses ``redis.asyncio`` following the pattern
    established by :class:`_RedisBackend` in
    ``scrape_exchange/rate_limiter.py``.
    '''

    def __init__(
        self,
        redis_dsn: str,
        worker_id: str,
        platform: str = 'youtube',
        eligibility_fraction: float = 1.0,
        key_namespace: str = 'rss',
        *,
        reschedule_jitter: float = 0.0,
        rng: random.Random | None = None,
        names_key: str | None = None,
    ) -> None:
        self._reschedule_jitter: float = reschedule_jitter
        self._rng: random.Random = rng or random.Random()
        self._shared_names: bool = names_key is not None
        self._redis = (
            redis_from_url(
                redis_dsn,
                component=f'{platform}-creator-queue',
                decode_responses=True,
            )
        )
        self._worker_id: str = worker_id
        self._platform: str = platform
        self._eligibility_fraction: float = eligibility_fraction
        self._key_prefix: str = (
            f'{key_namespace}:{platform}'
        )

        self._key_creators: str = (
            names_key or f'{self._key_prefix}:creators'
        )
        self._key_tiers: str = (
            f'{self._key_prefix}:tiers'
        )
        # The hash whose fields are the creators this queue knows.
        self._key_known: str = (
            self._key_tiers if self._shared_names
            else self._key_creators
        )
        # Per-tier cid counts from the last full scan of the tiers
        # hash, and the lock that spaces those scans fleet-wide.
        self._key_tier_population: str = (
            f'{self._key_prefix}:tier_population'
        )
        self._key_tier_population_lock: str = (
            f'{self._key_prefix}:tier_population:lock'
        )
        # Live claims: creator id -> worker id, each field expiring
        # after the claim TTL (HEXPIRE).
        self._key_claims: str = (
            f'{self._key_prefix}:claims'
        )
        self._no_feeds_prefix: str = (
            f'{self._key_prefix}:no_feeds:'
        )
        self._key_had_feed: str = (
            f'{self._key_prefix}:had_feed'
        )
        self._key_names: str = (
            f'{self._key_prefix}:names'
        )
        self._key_creator_state: str = (
            f'{self._key_prefix}:creator_state'
        )
        # Operator-excluded members ("removed" state). Never written
        # by the RSS scraper, so its recover/populate paths are
        # unaffected (an empty set makes the SISMEMBER guard a no-op).
        self._key_excluded: str = (
            f'{self._key_prefix}:excluded'
        )
        self._names_indexed: bool = False

        # Populated by populate(); tier queues keys.
        self._key_queues: list[str] = []
        self._tiers: list[TierConfig] = []

        self._claim_script: Any = None
        self._schedule_script: Any = None
        self._recover_script: Any = None
        self._recover_orphan_script: Any = None
        self._finish_miss_script: Any = None

    def use_queue_keys(self, keys: list[str]) -> None:
        '''Use *keys* as the tier queues for operations that must drop
        a member from every queue without a preceding ``populate()``.'''
        self._key_queues = list(keys)

    def _store_name(
        self, pipe: Any, creator_id: str, name: str,
    ) -> None:
        '''Queue the writes that record *name* on *pipe*. A shared
        names hash only gets a name it does not have yet.'''
        if not self._shared_names:
            pipe.hset(self._key_creators, creator_id, name)
            pipe.sadd(self._key_names, name.lower())
        elif name and name != creator_id:
            pipe.hsetnx(self._key_creators, creator_id, name)

    def _orphan_recovery_lock_key(self) -> str:
        return f'{self._key_prefix}:orphan_recovery_lock'

    async def _ensure_names_index(self) -> None:
        '''
        Populate the names set from the creators
        hash if the set does not yet exist.  Uses
        ``HSCAN`` to avoid loading the entire hash
        into Python memory at once.  Idempotent:
        ``SADD`` is a no-op for existing members,
        so concurrent workers running this are safe.
        '''

        if self._names_indexed or self._shared_names:
            return
        self._names_indexed = True

        if await self._redis.exists(self._key_names):
            return
        if not await self._redis.exists(
            self._key_creators,
        ):
            return

        _LOGGER.info(
            'Building names index from creators hash',
        )
        cursor: str | int = 0
        while True:
            cursor, data = await self._redis.hscan(
                self._key_creators,
                cursor,
                count=1000,
            )
            if data:
                lowered: list[str] = [
                    v.lower() for v in data.values()
                ]
                await self._redis.sadd(
                    self._key_names, *lowered,
                )
            if cursor == 0:
                break

    @property
    def redis_client(self) -> Any:
        '''The queue's Redis client (shared Redis instance).'''
        return self._redis

    def _queue_key(self, tier: int) -> str:
        return f'{self._key_prefix}:queue:{tier}'

    def _build_queue_keys(
        self, tiers: list[TierConfig],
    ) -> list[str]:
        return [
            self._queue_key(tc.tier)
            for tc in sorted(
                tiers, key=lambda t: t.tier,
            )
        ]

    def _ensure_lua_scripts(self) -> None:
        '''Register Lua scripts on first use.'''

        if self._claim_script is not None:
            return
        self._claim_script = (
            self._redis.register_script(
                _LUA_CLAIM_BATCH,
            )
        )
        self._schedule_script = (
            self._redis.register_script(
                _LUA_SCHEDULE_IF_ABSENT,
            )
        )
        self._recover_script = (
            self._redis.register_script(
                _LUA_RECOVER_CLAIM,
            )
        )
        self._recover_orphan_script = (
            self._redis.register_script(
                _LUA_RECOVER_ORPHAN,
            )
        )
        self._finish_miss_script = (
            self._redis.register_script(
                _LUA_FINISH_MISS,
            )
        )

    def get_tier_interval(self, tier: int) -> float:
        '''Return interval_hours for the given tier.'''

        for tc in self._tiers:
            if tc.tier == tier:
                return tc.interval_hours
        return self._tiers[-1].interval_hours

    @staticmethod
    def _count_added(results: list[Any]) -> int:
        '''
        Count how many ZADD NX operations succeeded.

        Pipeline results are grouped as (zadd, hset)
        per creator; only the zadd at index 0
        of each group indicates a new member.
        '''

        return sum(
            1
            for i in range(0, len(results), 2)
            if results[i]
        )

    async def _recover_orphans(self) -> int:
        '''Re-enqueue creators not in any queue.'''

        breakdown: dict[int, dict[str, int]] | None = (
            await self.scan_and_recover_orphans_with_fleet_lock(
                recover=True,
            )
        )
        if breakdown is None:
            return 0
        recovered: int = sum(
            counts.get('orphan', 0)
            for counts in breakdown.values()
        )
        if recovered:
            _LOGGER.info(
                'Recovered orphaned creators',
                extra={'recovered': recovered},
            )
        return recovered

    # -- CreatorQueue interface --------------------------------

    async def known_creator_ids(self) -> set[str]:
        '''Return the IDs of all creators the queue knows
        (superset of all tier queues).'''

        keys: list[str] = await self._redis.hkeys(
            self._key_known,
        )
        return set(keys)

    async def _migrate_legacy_key(
        self,
        tiers: list[TierConfig],
        subscriber_counts: dict[str, int],
    ) -> int:
        '''
        Migrate from the old single-queue sorted set
        to per-tier queues.  Returns the count of members
        migrated.

        Uses ``RENAME`` to atomically claim the old key so
        that concurrent scrapers starting at the same time
        don't both attempt the migration.  The renamed
        temporary key is deleted after all members have
        been distributed to tier queues.
        '''

        old_key: str = f'{self._key_prefix}:queue'
        tmp_key: str = (
            f'{self._key_prefix}:queue:_migrating'
            f':{self._worker_id}'
        )

        # Atomically grab the old key.  If another
        # worker already renamed it, this fails and
        # we skip the migration.
        try:
            await self._redis.rename(
                old_key, tmp_key,
            )
        except Exception:
            # Key doesn't exist or was already
            # renamed by another worker.
            return 0

        members: list[tuple[str, float]] = (
            await self._redis.zrange(
                tmp_key, 0, -1, withscores=True,
            )
        )
        if not members:
            await self._redis.delete(tmp_key)
            return 0

        _LOGGER.info(
            'Migrating legacy Redis queue to '
            'tiered format',
            extra={'members': len(members)},
        )
        pipe = self._redis.pipeline()
        for cid, score in members:
            count: int = subscriber_counts.get(
                cid, 0,
            )
            tier: int = tier_for_subscriber_count(
                tiers, count,
            )
            pipe.zadd(
                self._queue_key(tier),
                {cid: score},
                nx=True,
            )
            pipe.hset(
                self._key_tiers,
                cid, str(tier),
            )
        pipe.delete(tmp_key)
        await pipe.execute()

        _LOGGER.info(
            'Legacy queue migration complete',
            extra={
                'migrated': len(members),
            },
        )
        return len(members)

    async def prepare(
        self,
        tiers: list[TierConfig],
        subscriber_counts: dict[str, int] | None = None,
    ) -> None:
        '''
        Make the queue usable without adding any creators: set the
        tier configuration, load the Lua scripts, migrate the legacy
        single-queue key and backfill the names index once.

        :param tiers: the queue's tier configuration
        :param subscriber_counts: tiers for creators migrated from
            the legacy key; unknown counts get the lowest tier
        '''

        self._tiers = tiers
        self._key_queues = self._build_queue_keys(
            tiers,
        )
        self._ensure_lua_scripts()

        # Migrate old single-queue key if present.
        await self._migrate_legacy_key(
            tiers, subscriber_counts or {},
        )

        # One-time backfill of the names index from
        # the creators hash (uses HSCAN, not HGETALL).
        await self._ensure_names_index()

    async def populate(
        self,
        creators: dict[str, str],
        channel_fm: AssetFileManagement,
        tiers: list[TierConfig],
        subscriber_counts: dict[str, int],
    ) -> int:
        await self.prepare(tiers, subscriber_counts)

        # Local .not_found / .unresolved marker files are not
        # consulted: with Redis, the caller drops channels the
        # channel queue marks gone before calling populate.
        candidates: list[tuple[str, str]] = list(creators.items())

        now: float = datetime.now(UTC).timestamp()
        added: int = 0
        chunk_size: int = 500

        for i in range(
            0, len(candidates), chunk_size,
        ):
            # Startup runs before any streamer touches the
            # watchdog; over a high-latency Redis link this loop
            # can outlast the work timeout while progressing.
            Watchdog.get().touch_work()
            chunk: list[tuple[str, str]] = (
                candidates[i:i + chunk_size]
            )
            lowered: list[str] = [
                name.lower() for _, name in chunk
            ]

            # Batch membership check — one round-trip
            # per chunk, O(1) per creator in Redis.
            exists_flags: list[bool]
            if self._shared_names:
                exists_flags = [
                    tier is not None
                    for tier in await self._redis.hmget(
                        self._key_tiers, [cid for cid, _ in chunk],
                    )
                ]
            else:
                exists_flags = [
                    bool(flag)
                    for flag in await self._redis.smismember(
                        self._key_names, lowered,
                    )
                ]

            pipe = self._redis.pipeline()
            name_pipe = self._redis.pipeline()
            batch_count: int = 0
            for (cid, name), exists in zip(chunk, exists_flags):
                if exists:
                    continue
                count: int | None = (
                    subscriber_counts.get(cid)
                )
                tier: int = tier_for_subscriber_count(
                    tiers, count,
                )
                pipe.zadd(
                    self._queue_key(tier),
                    {cid: now},
                    nx=True,
                )
                pipe.hset(
                    self._key_tiers, cid, str(tier),
                )
                self._store_name(name_pipe, cid, name)
                batch_count += 1

            if batch_count:
                results: list[Any] = (
                    await pipe.execute()
                )
                added += self._count_added(results)
                await name_pipe.execute()

        added += await self._recover_orphans()
        return added

    async def add_creator(
        self,
        creator_id: str,
        creator_name: str,
        tiers: list[TierConfig],
        subscriber_count: int | None,
    ) -> bool:
        '''
        Enqueue one creator without the startup work of
        :meth:`populate` (legacy migration, names backfill, orphan
        scan). Used by the channel scraper once a new channel's first
        full scrape has completed.

        :param creator_id: the creator (channel) ID
        :param creator_name: display name; also used for dedup when
            the queue keeps its own names
        :param tiers: the queue's tier configuration
        :param subscriber_count: picks the tier; None for unknown
        :returns: True when the creator was added, False when it was
            already known or operator-excluded.
        '''

        pipe = self._redis.pipeline(transaction=False)
        pipe.hexists(self._key_known, creator_id)
        pipe.sismember(self._key_excluded, creator_id)
        if not self._shared_names:
            pipe.sismember(self._key_names, creator_name.lower())
        if any(await pipe.execute()):
            return False
        tier: int = tier_for_subscriber_count(tiers, subscriber_count)
        now: float = datetime.now(UTC).timestamp()
        pipe = self._redis.pipeline(transaction=True)
        pipe.zadd(self._queue_key(tier), {creator_id: now}, nx=True)
        pipe.hset(self._key_tiers, creator_id, str(tier))
        self._store_name(pipe, creator_id, creator_name)
        results: list[Any] = await pipe.execute()
        return bool(results[0])

    async def claim_batch(
        self,
        batch_size: int,
        worker_id: str,
        claim_ttl: int = DEFAULT_CLAIM_TTL,
        cutoff: float | None = None,
        claim_identity: str | None = None,
    ) -> list[tuple[str, str, float]]:
        self._ensure_lua_scripts()
        ts: float = (
            cutoff
            if cutoff is not None
            else datetime.now(UTC).timestamp()
        )
        raw: list = (
            await self._claim_script(
                keys=[
                    *self._key_queues,
                    self._key_creators,
                    self._key_claims,
                ],
                args=[
                    str(ts),
                    str(batch_size),
                    # The claim's owner value: the unique
                    # identity when the caller opts in, else
                    # the worker id (unchanged behaviour).
                    worker_id if claim_identity is None
                    else claim_identity,
                    str(claim_ttl),
                ],
            )
        )
        result: list[tuple[str, str, float]] = []
        for i in range(0, len(raw), 3):
            result.append((
                raw[i],
                raw[i + 1],
                float(raw[i + 2]),
            ))
        return result

    async def recover_claim(
        self,
        creator_id: str,
        claim_identity: str,
        *,
        claim_ttl: int = DEFAULT_CLAIM_TTL,
    ) -> bool:
        '''
        Reschedule a claimed creator at its claim expiry
        without releasing the claim.

        For a worker whose required state read failed:
        :meth:`claim_batch` removes the member from its tier
        queue and leaves only the field-TTL claim, so the
        channel would otherwise sit unqueued until the claim
        expires and a fleet-wide orphan scan re-queues it.
        This atomically puts the member back into its
        established tier at ``now + claim_ttl`` — the moment
        the claim lapses — while preserving the unexpired
        claim, so the member cannot be claimed early.

        Guards (one script, all keys declared for Dragonfly):

        * the claims hash must still map the creator to
          *claim_identity* (a ``worker_id`` alone repeats
          across claims by the same worker, so the identity
          is unique per claim);
        * excluded (operator-removed) members are never
          reinserted;
        * a member already queued in any tier keeps its
          existing schedule (repeat calls are idempotent).

        :param creator_id: the claimed creator id.
        :param claim_identity: the unique identity passed to
            :meth:`claim_batch` when this worker claimed the
            creator.
        :param claim_ttl: the claim TTL (seconds) the claim
            was taken with; the rescheduled score is
            ``now + claim_ttl``.
        :returns: ``True`` when the member was rescheduled;
            ``False`` when a guard skipped the write (stale
            identity, excluded, or already queued). Redis
            failures propagate — callers must keep their
            fallback recovery (the claim simply expires and
            the fleet orphan scan re-queues the member).
        '''

        if (
            not self._key_queues
            or len(self._tiers) != len(self._key_queues)
        ):
            # Nothing to schedule into before populate().
            return False
        self._ensure_lua_scripts()
        now: float = datetime.now(UTC).timestamp()
        tiers: list[str] = [
            str(tc.tier)
            for tc in sorted(self._tiers, key=lambda t: t.tier)
        ]
        result: int = int(
            await self._recover_script(
                keys=[
                    *self._key_queues,
                    self._key_tiers,
                    self._key_claims,
                    self._key_excluded,
                ],
                args=[
                    creator_id,
                    claim_identity,
                    str(now + claim_ttl),
                    str(len(self._key_queues)),
                    *tiers,
                ],
            )
        )
        return result == 1

    async def release(
        self,
        creator_id: str,
        *,
        retry_interval_seconds: float | None = None,
        delay_seconds: float | None = None,
    ) -> None:
        if delay_seconds is not None and retry_interval_seconds is not None:
            raise ValueError(
                'release accepts either retry_interval_seconds or '
                'delay_seconds, not both',
            )
        tier_str: str | None = (
            await self._redis.hget(
                self._key_tiers, creator_id,
            )
        )
        fallback_tier: int = (
            self._tiers[-1].tier if self._tiers else 1
        )
        tier: int = (
            int(tier_str) if tier_str else fallback_tier
        )
        now: float = datetime.now(UTC).timestamp()
        delay: float
        if delay_seconds is not None:
            if delay_seconds < 0:
                raise ValueError(
                    f'delay_seconds must be non-negative: '
                    f'{delay_seconds!r}',
                )
            delay = float(delay_seconds)
        else:
            interval_seconds: float = (
                self.get_tier_interval(tier) * 3600
            )
            if retry_interval_seconds is not None:
                interval_seconds = max(
                    interval_seconds,
                    retry_interval_seconds,
                )
            delay = interval_seconds * self._eligibility_fraction
            if retry_interval_seconds is None:
                delay = jittered_delay(
                    delay, self._reschedule_jitter, self._rng,
                )
        next_check: float = now + delay
        pipe = self._redis.pipeline()
        pipe.hdel(self._key_claims, creator_id)
        pipe.zadd(
            self._queue_key(tier),
            {creator_id: next_check},
        )
        # Self-heal: if the tier hash had no entry for this
        # creator, write the fallback so the cid never ends
        # up as a zset orphan (in queue:N but missing from
        # _key_tiers). Historical schema drift and partial
        # failures produce such orphans; this keeps the two
        # data structures in sync going forward.
        if tier_str is None:
            pipe.hset(
                self._key_tiers,
                creator_id,
                str(tier),
            )
        await pipe.execute()

    async def reschedule_in(
        self, creator_id: str, delay_seconds: float,
    ) -> None:
        tier: int = await self._member_tier(creator_id)
        now: float = datetime.now(UTC).timestamp()
        pipe = self._redis.pipeline()
        pipe.hdel(self._key_claims, creator_id)
        pipe.zadd(
            self._queue_key(tier),
            {creator_id: now + delay_seconds},
        )
        await pipe.execute()

    async def discard_member(self, creator_id: str) -> None:
        # Hard-delete: unlike remove(), erase the creators/tiers/names
        # entries too so no 'absent' residue remains. The names set
        # stores name.lower() (see add_member), so purge that form.
        # Shared names belong to other code and stay.
        name: str | None = None
        if not self._shared_names:
            name = await self._redis.hget(
                self._key_creators, creator_id,
            )
        pipe = self._redis.pipeline()
        for key in self._key_queues:
            pipe.zrem(key, creator_id)
        pipe.hdel(self._key_claims, creator_id)
        pipe.hdel(self._key_tiers, creator_id)
        pipe.srem(self._key_excluded, creator_id)
        if not self._shared_names:
            pipe.hdel(self._key_creators, creator_id)
            pipe.srem(self._key_names, (name or creator_id).lower())
        await pipe.execute()

    async def schedule_if_absent(
        self, creator_id: str, name: str, weight: int,
    ) -> bool:
        self._ensure_lua_scripts()
        tier: int = tier_for_subscriber_count(self._tiers, weight)
        now: float = datetime.now(UTC).timestamp()
        result: int = await self._schedule_script(
            keys=[
                *self._key_queues,
                self._key_creators,
                self._key_tiers,
                self._key_names,
                self._key_excluded,
                self._key_claims,
                self._queue_key(tier),
            ],
            args=[
                creator_id,
                name,
                name.lower(),
                str(tier),
                str(now),
                str(len(self._key_queues)),
                '1' if self._shared_names else '0',
            ],
        )
        return int(result) == 1

    async def update_tier(
        self,
        creator_id: str,
        subscriber_count: int,
    ) -> None:
        new_tier: int = tier_for_subscriber_count(
            self._tiers, subscriber_count,
        )
        await self._redis.hset(
            self._key_tiers,
            creator_id,
            str(new_tier),
        )
        # Creator is currently claimed; no sorted-set
        # manipulation needed.  release() will zadd to
        # the correct queue using the updated tier.

    async def get_tier(self, creator_id: str) -> int:
        tier_str: str | None = (
            await self._redis.hget(
                self._key_tiers, creator_id,
            )
        )
        if tier_str:
            return int(tier_str)
        return (
            self._tiers[-1].tier
            if self._tiers
            else 1
        )

    async def next_due_time(self) -> float | None:
        best: float | None = None
        for key in self._key_queues:
            items: list[tuple[str, float]] = (
                await self._redis.zrange(
                    key, 0, 0, withscores=True,
                )
            )
            if items:
                ts: float = items[0][1]
                if best is None or ts < best:
                    best = ts
        return best

    async def get_no_feeds(
        self, creator_id: str,
    ) -> tuple[str, str, int] | None:
        key: str = (
            f'{self._no_feeds_prefix}{creator_id}'
        )
        data: dict[str, str] = (
            await self._redis.hgetall(key)
        )
        if not data:
            return None
        return (
            data.get('url', ''),
            data.get('name', ''),
            int(data.get('count', '0')),
        )

    async def set_no_feeds(
        self,
        creator_id: str,
        url: str,
        name: str,
        count: int,
    ) -> None:
        key: str = (
            f'{self._no_feeds_prefix}{creator_id}'
        )
        existing: dict[str, str] = (
            await self._redis.hgetall(key)
        )
        prev_count: int = int(
            existing.get('count', '0')
        )
        pipe = self._redis.pipeline()
        pipe.hset(key, mapping={
            'url': url or existing.get('url', ''),
            'name': (
                name
                or existing.get('name', '')
            ),
            'count': str(prev_count + count),
        })
        pipe.expire(key, _NO_FEEDS_TTL)
        await pipe.execute()

    async def rollback_no_feeds(
        self,
        creator_id: str,
    ) -> None:
        key: str = (
            f'{self._no_feeds_prefix}{creator_id}'
        )
        existing: dict[str, str] = (
            await self._redis.hgetall(key)
        )
        if not existing:
            return
        prev_count: int = int(
            existing.get('count', '0')
        )
        new_count: int = prev_count - 1
        if new_count <= 0:
            await self._redis.delete(key)
            return
        pipe = self._redis.pipeline()
        pipe.hset(key, 'count', str(new_count))
        pipe.expire(key, _NO_FEEDS_TTL)
        await pipe.execute()

    async def clear_no_feeds(
        self, creator_id: str,
    ) -> None:
        await self._redis.delete(
            f'{self._no_feeds_prefix}{creator_id}',
        )

    async def mark_had_feed(
        self, creator_id: str,
    ) -> None:
        await self._redis.sadd(
            self._key_had_feed, creator_id,
        )

    async def has_had_feed(
        self, creator_id: str,
    ) -> bool:
        return bool(
            await self._redis.sismember(
                self._key_had_feed, creator_id,
            )
        )

    async def remove(
        self, creator_id: str,
    ) -> None:
        # Keep creator in _key_creators, _key_tiers,
        # and _key_names so populate() still sees it
        # and won't re-add the channel.
        pipe = self._redis.pipeline()
        for key in self._key_queues:
            pipe.zrem(key, creator_id)
        pipe.hdel(self._key_claims, creator_id)
        await pipe.execute()

    async def park_low_subs(
        self,
        creator_id: str,
        follower_count: int | None = None,
        *,
        worker_id: str = '',
        proxy_ip: str = '',
    ) -> None:
        '''Park *creator_id* in the terminal ``low_subs`` state.

        Records the ``low_subs`` scrape status with the measured
        follower count, then excludes the member: it leaves every tier
        queue and the orphan-recovery path will not re-enqueue it.
        ``add_member`` or ``reschedule`` restore it.
        '''
        state: dict[str, Any] = await self.get_scrape_state(
            creator_id,
        )
        now: str = self._utc_now_iso()
        state.update({
            'scrape_status': 'low_subs',
            'last_attempt_at': now,
            'last_success_at': now,
            'failure_count': 0,
            'worker_id': worker_id,
            'proxy_ip': proxy_ip,
        })
        self._clear_availability(state)
        if follower_count is not None:
            state['last_follower_count'] = int(follower_count)
        state.pop('last_error', None)
        await self._redis.hset(
            self._key_creator_state,
            creator_id,
            orjson.dumps(state).decode('utf-8'),
        )
        await self.exclude(creator_id)

    async def queue_size(self) -> int:
        total: int = 0
        for key in self._key_queues:
            total += await self._redis.zcard(key)
        return total

    async def queue_sizes_by_tier(
        self,
    ) -> dict[int, int]:
        sizes: dict[int, int] = {}
        for tc in self._tiers:
            sizes[tc.tier] = (
                await self._redis.zcard(
                    self._queue_key(tc.tier),
                )
            )
        return sizes

    async def tier_population_summary(
        self,
    ) -> dict[int, int]:
        '''Single-pass HSCAN over the tiers hash, counting
        cids by their assigned tier value. Yields control
        between batches so other coroutines run.
        '''
        counts: dict[int, int] = {
            tc.tier: 0 for tc in self._tiers
        }
        valid_tiers: set[int] = set(counts.keys())
        cursor: int = 0
        while True:
            cursor, data = await self._redis.hscan(
                self._key_tiers,
                cursor,
                count=1000,
            )
            for tier_str in data.values():
                try:
                    tier: int = int(tier_str)
                except (TypeError, ValueError):
                    continue
                if tier in valid_tiers:
                    counts[tier] += 1
            if cursor == 0:
                break
        return counts

    async def refresh_tier_population(
        self, min_interval_seconds: float,
    ) -> bool:
        '''Recount the tiers hash and store the counts in the
        tier-population cache, unless another worker anywhere in
        the fleet did so in the last *min_interval_seconds*.

        The lock is a ``SET NX EX`` that is left to expire rather
        than released, so it also spaces the scans: the tiers hash
        holds millions of cids and one scan costs Redis seconds of
        CPU.

        :returns: True when this call ran the scan.
        '''
        acquired: bool | None = await self._redis.set(
            self._key_tier_population_lock,
            self._worker_id,
            nx=True,
            ex=max(1, int(min_interval_seconds)),
        )
        if not acquired:
            return False
        counts: dict[int, int] = await self.tier_population_summary()
        mapping: dict[str, str] = {
            str(tier): str(count) for tier, count in counts.items()
        }
        mapping['updated_at'] = str(int(time.time()))
        pipe = self._redis.pipeline(transaction=True)
        pipe.delete(self._key_tier_population)
        pipe.hset(self._key_tier_population, mapping=mapping)
        await pipe.execute()
        return True

    async def cached_tier_population(self) -> dict[int, int]:
        '''Per-tier counts stored by the last
        :meth:`refresh_tier_population`; empty when no scan has
        stored counts yet.'''
        raw: dict[str, str] = await self._redis.hgetall(
            self._key_tier_population,
        )
        valid_tiers: set[int] = {tc.tier for tc in self._tiers}
        counts: dict[int, int] = {}
        for key, value in raw.items():
            try:
                tier: int = int(key)
                count: int = int(value)
            except (TypeError, ValueError):
                continue
            if tier in valid_tiers:
                counts[tier] = count
        return counts

    async def cleanup_stale_claims(self) -> int:
        return await self._recover_orphans()

    async def _scan_and_recover_orphans(
        self,
        recover: bool = True,
    ) -> tuple[dict[int, dict[str, int]], int]:
        '''Classify tier members and recover absent creators.

        Python-side HSCAN over ``_key_tiers`` in batches
        of 500. For each batch, one Redis pipeline
        issues ZSCORE against every tier queue, HEXISTS on
        the claims hash, EXISTS for the no_feeds key, and
        SISMEMBER for the excluded set. Orphan recovery (if
        ``recover=True``) runs as a second pipeline on the
        same batch.

        Smaller pipelined batches are preferred over a
        single blocking Lua scan because this path can run
        at boot and periodically; it must yield control
        between batches so other Redis clients are not held
        up.
        '''

        breakdown: dict[int, dict[str, int]] = {
            tc.tier: {
                'queued': 0, 'claimed': 0,
                'no_feeds': 0, 'orphan': 0,
            }
            for tc in self._tiers
        }
        if not self._tiers:
            return (breakdown, 0)

        valid_tiers: set[int] = set(breakdown.keys())
        num_queues: int = len(self._key_queues)
        ops_per_cid: int = num_queues + 3
        now: float = datetime.now(UTC).timestamp()
        cursor: int = 0
        recovered: int = 0

        while True:
            # Also runs at boot from populate(), before any
            # streamer touches the watchdog.
            Watchdog.get().touch_work()
            cursor, data = await self._redis.hscan(
                self._key_tiers,
                cursor,
                count=500,
            )
            if data:
                items: list[tuple[str, int]] = []
                pipe = self._redis.pipeline()
                for cid, tier_str in data.items():
                    try:
                        tier: int = int(tier_str)
                    except (TypeError, ValueError):
                        continue
                    if tier not in valid_tiers:
                        continue
                    items.append((cid, tier))
                    for key in self._key_queues:
                        pipe.zscore(key, cid)
                    pipe.hexists(self._key_claims, cid)
                    pipe.exists(
                        f'{self._no_feeds_prefix}{cid}',
                    )
                    pipe.sismember(
                        self._key_excluded, cid,
                    )

                if items:
                    results: list = await pipe.execute()
                    orphans: list[tuple[str, int]] = []
                    for idx, (cid, tier) in (
                        enumerate(items)
                    ):
                        offset: int = idx * ops_per_cid
                        zscores: list = (
                            results[
                                offset:offset + num_queues
                            ]
                        )
                        claim_exists: int = (
                            results[offset + num_queues]
                        )
                        no_feeds_exists: int = (
                            results[
                                offset + num_queues + 1
                            ]
                        )
                        excluded: int = (
                            results[
                                offset + num_queues + 2
                            ]
                        )
                        if any(
                            s is not None for s in zscores
                        ):
                            state: str = 'queued'
                        elif claim_exists:
                            state = 'claimed'
                        elif no_feeds_exists:
                            state = 'no_feeds'
                        elif excluded:
                            continue
                        else:
                            state = 'orphan'
                            orphans.append((cid, tier))
                        breakdown[tier][state] += 1

                    if recover and orphans:
                        self._ensure_lua_scripts()
                        # One script per creator; no transaction
                        # around the batch, so other clients are
                        # served in between.
                        rec_pipe = self._redis.pipeline(
                            transaction=False,
                        )
                        for cid, tier in orphans:
                            await self._recover_orphan_script(
                                keys=[
                                    *self._key_queues,
                                    self._key_claims,
                                    self._key_excluded,
                                    f'{self._no_feeds_prefix}{cid}',
                                    self._queue_key(tier),
                                ],
                                args=[cid, str(now), str(num_queues)],
                                client=rec_pipe,
                            )
                        rec_results: list = (
                            await rec_pipe.execute()
                        )
                        recovered += sum(
                            1 for result in rec_results
                            if result
                        )

            if cursor == 0:
                break

        return (breakdown, recovered)

    async def scan_and_recover_orphans(
        self,
        recover: bool = True,
    ) -> dict[int, dict[str, int]]:
        '''See ``CreatorQueue.scan_and_recover_orphans``.'''

        breakdown, _recovered = (
            await self._scan_and_recover_orphans(
                recover=recover,
            )
        )
        return breakdown

    async def scan_and_recover_orphans_with_fleet_lock(
        self,
        recover: bool = True,
        lock_ttl_seconds: int = (
            DEFAULT_ORPHAN_RECOVERY_INTERVAL_SECONDS
        ),
    ) -> dict[int, dict[str, int]] | None:
        '''Run orphan recovery only when the fleet lock is free.'''

        acquired: bool = bool(
            await self._redis.set(
                self._orphan_recovery_lock_key(),
                self._worker_id,
                ex=lock_ttl_seconds,
                nx=True,
            )
        )
        if not acquired:
            ttl: int = await self._redis.ttl(
                self._orphan_recovery_lock_key(),
            )
            _LOGGER.info(
                'Skipping orphan recovery; fleet lock is held',
                extra={
                    'lock_key': self._orphan_recovery_lock_key(),
                    'lock_ttl_seconds': ttl,
                },
            )
            return None

        return await self.scan_and_recover_orphans(
            recover=recover,
        )

    # -- operator helpers (queue admin tool) --------------------

    async def _member_tier(self, creator_id: str) -> int:
        tier_str: str | None = await self._redis.hget(
            self._key_tiers, creator_id,
        )
        if tier_str:
            return int(tier_str)
        return self._tiers[-1].tier if self._tiers else 1

    async def _queued_score(
        self, creator_id: str,
    ) -> float | None:
        for key in self._key_queues:
            score: float | None = await self._redis.zscore(
                key, creator_id,
            )
            if score is not None:
                return score
        return None

    async def claim_owner(self, creator_id: str) -> str | None:
        '''The worker id holding a live claim on *creator_id*, or
        None when it is not claimed or the claim expired.'''
        return await self._redis.hget(self._key_claims, creator_id)

    async def _state_of(
        self, creator_id: str,
    ) -> tuple[str, float | None]:
        '''Classify a member into queued|claimed|removed|absent.'''
        if await self._redis.sismember(
            self._key_excluded, creator_id,
        ):
            return 'removed', None
        if await self._redis.hexists(self._key_claims, creator_id):
            return 'claimed', None
        score: float | None = await self._queued_score(creator_id)
        if score is not None:
            return 'queued', score
        return 'absent', None

    @staticmethod
    def _utc_now_iso() -> str:
        return datetime.now(UTC).isoformat()

    @staticmethod
    def _decode_scrape_state(raw: str | bytes | None) -> dict[str, Any]:
        if raw is None:
            return {'scrape_status': 'never_scraped'}
        try:
            data: object = orjson.loads(raw)
        except orjson.JSONDecodeError:
            return {
                'scrape_status': 'other',
                'last_error': 'malformed creator_state json',
            }
        if not isinstance(data, dict):
            return {
                'scrape_status': 'other',
                'last_error': 'invalid creator_state shape',
            }
        status: object = data.get('scrape_status') or data.get('status')
        if not isinstance(status, str) or not status:
            data['scrape_status'] = 'never_scraped'
        elif 'scrape_status' not in data:
            data['scrape_status'] = status
        return data

    async def get_scrape_state(self, creator_id: str) -> dict[str, Any]:
        '''Return the last scrape-result state for *creator_id*.'''
        raw: str | None = await self._redis.hget(
            self._key_creator_state, creator_id,
        )
        return self._decode_scrape_state(raw)

    async def record_scrape_attempt(
        self,
        creator_id: str,
        *,
        worker_id: str = '',
        proxy_ip: str = '',
        evidence: dict[str, Any] | None = None,
    ) -> None:
        '''Record that a scrape attempt started for *creator_id*.'''
        state: dict[str, Any] = await self.get_scrape_state(creator_id)
        state['last_attempt_at'] = self._utc_now_iso()
        state['worker_id'] = worker_id
        state['proxy_ip'] = proxy_ip
        if evidence:
            state.update(evidence)
        await self._redis.hset(
            self._key_creator_state,
            creator_id,
            orjson.dumps(state).decode('utf-8'),
        )

    async def record_scrape_success(
        self,
        creator_id: str,
        *,
        follower_count: int | None,
        worker_id: str = '',
        proxy_ip: str = '',
        evidence: dict[str, Any] | None = None,
    ) -> None:
        '''Record success; keep the last count when the new one is unknown.'''
        state: dict[str, Any] = await self.get_scrape_state(creator_id)
        now: str = self._utc_now_iso()
        state.update({
            'scrape_status': 'scraped',
            'last_attempt_at': now,
            'last_success_at': now,
            'failure_count': 0,
            'worker_id': worker_id,
            'proxy_ip': proxy_ip,
        })
        self._clear_availability(state)
        if follower_count is not None:
            state['last_follower_count'] = int(follower_count)
        state.pop('last_error', None)
        if evidence:
            state.update(evidence)
        await self._redis.hset(
            self._key_creator_state,
            creator_id,
            orjson.dumps(state).decode('utf-8'),
        )

    async def record_scrape_failure(
        self,
        creator_id: str,
        *,
        status: str,
        error: str,
        worker_id: str = '',
        proxy_ip: str = '',
        evidence: dict[str, Any] | None = None,
    ) -> None:
        '''Record a failed creator scrape result.'''
        state: dict[str, Any] = await self.get_scrape_state(creator_id)
        failure_count: int = int(state.get('failure_count') or 0) + 1
        state.update({
            'scrape_status': status,
            'last_attempt_at': self._utc_now_iso(),
            'last_error': error,
            'failure_count': failure_count,
            'worker_id': worker_id,
            'proxy_ip': proxy_ip,
        })
        if evidence:
            state.update(evidence)
        await self._redis.hset(
            self._key_creator_state,
            creator_id,
            orjson.dumps(state).decode('utf-8'),
        )

    @staticmethod
    def _clear_availability(state: dict[str, Any]) -> None:
        '''Forget earlier misses in *state*.'''
        state['unavailable_count'] = 0
        for key in (
            'availability', 'first_missed_at', 'hard_unavailable_at',
        ):
            state.pop(key, None)

    @staticmethod
    def _miss_count(state: dict[str, Any]) -> int:
        '''Misses in a row so far. Counts without ``availability``
        predate the soft and hard states and start again.'''
        count: object = state.get('unavailable_count')
        if (
            state.get('availability')
            not in (SOFT_UNAVAILABLE, HARD_UNAVAILABLE)
            or isinstance(count, bool)
            or not isinstance(count, int)
        ):
            return 0
        return max(count, 0)

    async def record_unavailable(
        self,
        creator_id: str,
        claim: str,
        retry_intervals: list[float],
        *,
        allow_hard: bool = True,
        jitter_fraction: float = 0.0,
        error: str = '',
        worker_id: str = '',
        proxy_ip: str = '',
        evidence: dict[str, Any] | None = None,
    ) -> MissResult:
        '''Finish a claim on a creator whose profile does not exist.

        Each miss in a row waits for the next of *retry_intervals* as
        ``soft_unavailable``. The miss after the last interval makes
        the creator ``hard_unavailable``: it leaves the queue until an
        operator requeues it. Other failures in between neither count
        nor reset the count; a successful scrape resets it.

        :param claim: the identity the creator was claimed with.
        :param retry_intervals: seconds to wait after the first,
            second, ... miss; at least one.
        :param allow_hard: False keeps the creator soft, retried
            after the last interval.
        :param jitter_fraction: lengthens each delay by up to this
            fraction; delays are never shortened.
        '''
        if not retry_intervals:
            raise ValueError('retry_intervals must not be empty')
        self._ensure_lua_scripts()
        state: dict[str, Any] = await self.get_scrape_state(creator_id)
        count: int = self._miss_count(state) + 1
        due_hard: bool = count > len(retry_intervals)
        hard: bool = due_hard and allow_hard
        now: str = self._utc_now_iso()
        if evidence:
            state.update(evidence)
        failures: object = state.get('failure_count')
        state.update({
            'scrape_status': 'unavailable',
            'availability': HARD_UNAVAILABLE if hard else SOFT_UNAVAILABLE,
            'unavailable_count': count,
            'last_attempt_at': now,
            'last_error': error,
            'failure_count': (
                failures + 1 if isinstance(failures, int) else 1
            ),
            'worker_id': worker_id,
            'proxy_ip': proxy_ip,
        })
        if count == 1:
            state['first_missed_at'] = now
        state.pop('hard_unavailable_at', None)
        delay: float | None = None
        score: str = ''
        if hard:
            state['hard_unavailable_at'] = now
        else:
            base: float = retry_intervals[
                min(count, len(retry_intervals)) - 1
            ]
            delay = base * (
                1 + self._rng.uniform(0.0, max(jitter_fraction, 0.0))
            )
            score = str(datetime.now(UTC).timestamp() + delay)
        tier: int = await self._member_tier(creator_id)
        applied: int = int(await self._finish_miss_script(
            keys=[
                *self._key_queues,
                self._key_tiers,
                self._key_claims,
                self._key_excluded,
                self._key_creator_state,
                self._queue_key(tier),
            ],
            args=[
                creator_id,
                claim,
                orjson.dumps(state).decode('utf-8'),
                score,
                str(len(self._key_queues)),
                str(tier),
            ],
        ))
        if not applied:
            return MissResult(availability=None)
        return MissResult(
            availability=state['availability'],
            count=count,
            delay_seconds=delay,
            held_back=due_hard and not hard,
        )

    async def forget_unavailable(self, creator_id: str) -> None:
        '''Delete the state record of a creator with earlier misses,
        for scrapers that keep no record of healthy creators.'''
        state: dict[str, Any] = await self.get_scrape_state(creator_id)
        if 'availability' in state:
            await self._redis.hdel(self._key_creator_state, creator_id)

    async def reset_unavailable(self, creator_id: str) -> None:
        '''Clear the misses of *creator_id*, keeping its record.'''
        state: dict[str, Any] = await self.get_scrape_state(creator_id)
        if 'availability' not in state:
            return
        self._clear_availability(state)
        await self._redis.hset(
            self._key_creator_state,
            creator_id,
            orjson.dumps(state).decode('utf-8'),
        )

    async def requeue(
        self,
        creator_id: str,
        *,
        delay_seconds: float = 0.0,
        rebind: bool = False,
    ) -> None:
        '''Queue *creator_id* again for an operator, with its misses,
        exclusion and any claim cleared. A worker still holding the
        claim can no longer record a miss with it.

        :param rebind: also forget the stored ``user_id``, for a name
            that now belongs to another account.
        '''
        raw: str | None = await self._redis.hget(
            self._key_creator_state, creator_id,
        )
        tier: int = await self._member_tier(creator_id)
        now: float = datetime.now(UTC).timestamp()
        pipe = self._redis.pipeline()
        pipe.srem(self._key_excluded, creator_id)
        pipe.hdel(self._key_claims, creator_id)
        for key in self._key_queues:
            pipe.zrem(key, creator_id)
        pipe.zadd(
            self._queue_key(tier), {creator_id: now + delay_seconds},
        )
        pipe.hsetnx(self._key_tiers, creator_id, str(tier))
        if raw is not None:
            state: dict[str, Any] = self._decode_scrape_state(raw)
            self._clear_availability(state)
            if rebind:
                state.pop('user_id', None)
            pipe.hset(
                self._key_creator_state,
                creator_id,
                orjson.dumps(state).decode('utf-8'),
            )
        await pipe.execute()

    async def is_excluded(self, creator_id: str) -> bool:
        return bool(await self._redis.sismember(
            self._key_excluded, creator_id,
        ))

    async def _iter_scrape_states(
        self,
    ) -> AsyncIterator[tuple[str, dict[str, Any]]]:
        '''Stream every state record. ``HSCAN`` can repeat a creator.'''
        cursor: int = 0
        while True:
            cursor, data = await self._redis.hscan(
                self._key_creator_state, cursor, count=500,
            )
            for creator_id, raw in data.items():
                yield creator_id, self._decode_scrape_state(raw)
            if cursor == 0:
                break

    async def iter_hard_unavailable(
        self,
        since: datetime | None = None,
        until: datetime | None = None,
    ) -> AsyncIterator[str]:
        '''Yield creators that became ``hard_unavailable`` from *since*
        up to *until* (timezone-aware; None for no limit).'''
        async for creator_id, state in self._iter_scrape_states():
            if state.get('availability') != HARD_UNAVAILABLE:
                continue
            if since is not None or until is not None:
                try:
                    when: datetime = datetime.fromisoformat(
                        str(state.get('hard_unavailable_at')),
                    )
                except ValueError:
                    continue
                if since is not None and when < since:
                    continue
                if until is not None and when > until:
                    continue
            yield creator_id

    async def count_by_availability(self) -> dict[str, int]:
        '''Number of soft and hard unavailable creators. Reads every
        state record, so it is for operators, not for scrapers.'''
        counts: dict[str, int] = {
            SOFT_UNAVAILABLE: 0, HARD_UNAVAILABLE: 0,
        }
        async for _, state in self._iter_scrape_states():
            availability: object = state.get('availability')
            if availability in counts:
                counts[str(availability)] += 1
        return counts

    async def count_by_scrape_status(self) -> dict[str, int]:
        '''Count creators by their persisted scrape-result status.'''
        counts: dict[str, int] = {}
        cursor: int = 0
        while True:
            cursor, data = await self._redis.hscan(
                self._key_creator_state, cursor, count=500,
            )
            for raw in data.values():
                state: dict[str, Any] = self._decode_scrape_state(raw)
                status: str = str(
                    state.get('scrape_status') or 'never_scraped',
                )
                counts[status] = counts.get(status, 0) + 1
            if cursor == 0:
                break
        return counts

    async def add_member(
        self,
        creator_id: str,
        name: str,
        subscriber_count: int,
    ) -> bool:
        '''Queue *creator_id* at its follower-count tier (also the
        restore path for an excluded member). Returns whether it was
        newly queued.'''
        tier: int = tier_for_subscriber_count(
            self._tiers, subscriber_count,
        )
        now: float = datetime.now(UTC).timestamp()
        await self._redis.srem(self._key_excluded, creator_id)
        added: int = await self._redis.zadd(
            self._queue_key(tier),
            {creator_id: now},
            nx=True,
        )
        pipe = self._redis.pipeline()
        pipe.hset(self._key_tiers, creator_id, str(tier))
        self._store_name(pipe, creator_id, name)
        await pipe.execute()
        return bool(added)

    async def exclude(self, creator_id: str) -> None:
        '''Mark *creator_id* removed: drop it from every tier queue
        and its claim, and record it in the excluded set so the
        recover path will not resurrect it.'''
        pipe = self._redis.pipeline()
        for key in self._key_queues:
            pipe.zrem(key, creator_id)
        pipe.hdel(self._key_claims, creator_id)
        pipe.sadd(self._key_excluded, creator_id)
        await pipe.execute()

    async def unexclude(self, creator_id: str) -> None:
        await self._redis.srem(self._key_excluded, creator_id)

    async def reschedule(self, creator_id: str) -> bool:
        '''Make *creator_id* due now in its tier (clearing any
        excluded flag so it actually runs).'''
        tier: int = await self._member_tier(creator_id)
        now: float = datetime.now(UTC).timestamp()
        pipe = self._redis.pipeline()
        pipe.srem(self._key_excluded, creator_id)
        pipe.zadd(
            self._queue_key(tier),
            {creator_id: now},
        )
        await pipe.execute()
        return True

    async def show_member(
        self, creator_id: str,
    ) -> dict | None:
        '''Return ``{creator_id, name, state, tier, score}`` or
        ``None`` when the member is unknown.'''
        name: str | None = await self._redis.hget(
            self._key_creators, creator_id,
        )
        state: str
        score: float | None
        state, score = await self._state_of(creator_id)
        tier_str: str | None = await self._redis.hget(
            self._key_tiers, creator_id,
        )
        known: bool = (
            tier_str is not None if self._shared_names
            else name is not None
        )
        if not known and state == 'absent':
            return None
        scrape_state: dict[str, Any] = await self.get_scrape_state(
            creator_id,
        )
        availability: object = scrape_state.get('availability')
        return {
            'creator_id': creator_id,
            'name': name,
            'state': (
                HARD_UNAVAILABLE
                if state == 'removed' and availability == HARD_UNAVAILABLE
                else state
            ),
            'queue_state': state,
            'availability': availability,
            'tier': int(tier_str) if tier_str else None,
            'score': score,
            'scrape_status': scrape_state.get('scrape_status'),
            'scrape_state': scrape_state,
        }

    async def search_members(
        self, term: str, limit: int,
    ) -> list[dict]:
        '''Case-insensitive match of *term* against member id or
        name, each annotated with state/tier (bounded by *limit*).'''
        term_l: str = term.lower()
        results: list[dict] = []
        cursor: int = 0
        while True:
            cursor, data = await self._redis.hscan(
                self._key_known, cursor, count=500,
            )
            if self._shared_names and data:
                ids: list[str] = list(data)
                data = dict(zip(ids, await self._redis.hmget(
                    self._key_creators, ids,
                )))
            for cid, name in data.items():
                hay: str = f'{cid}\n{name or ""}'.lower()
                if term_l not in hay:
                    continue
                rec: dict | None = await self.show_member(cid)
                if rec is not None:
                    results.append(rec)
                if len(results) >= limit:
                    return results
            if cursor == 0:
                break
        return results

    async def count_by_state(self) -> dict[str, int]:
        '''Counts for the three operator states.'''
        queued: int = 0
        for key in self._key_queues:
            queued += await self._redis.zcard(key)
        removed: int = await self._redis.scard(self._key_excluded)
        claimed: int = await self._redis.hlen(self._key_claims)
        return {
            'queued': queued,
            'claimed': claimed,
            'removed': removed,
        }

    async def iter_members(self) -> AsyncIterator[dict]:
        '''Yield a ``show_member`` record for every known creator,
        including removed ones (they keep their record).
        Streams via ``HSCAN`` so the whole hash is never held in
        memory at once.'''
        cursor: int = 0
        while True:
            cursor, data = await self._redis.hscan(
                self._key_known, cursor, count=500,
            )
            for cid in data:
                rec: dict | None = await self.show_member(cid)
                if rec is not None:
                    yield rec
            if cursor == 0:
                break
