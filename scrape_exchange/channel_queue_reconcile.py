'''Auditor and safe repairer for channel/RSS queue drift.

This module implements Phase 1 of the design spec at
docs/superpowers/specs/2026-05-23-channel-rss-queue-drift-management-design.md.
It scans the channel scrape queue, channel terminal state
hashes, channel metadata, and the RSS creator inventory
and Phase 2's explicit safe repair modes. The auditor never
mutates Redis; the repairer only runs when the operator
passes a concrete ``--repair`` mode.

:maintainer: Boinko <boinko@scrape.exchange>
:copyright: Copyright 2026
:license: GPLv3
'''

from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from logging import Logger
from typing import Any

import redis.asyncio as aioredis
from prometheus_client import Counter, Gauge, Histogram

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueue,
    ChannelState,
    awaiting_first_full_scrape,
)


KEY_RSS_CREATORS: str = 'rss:youtube:creators'
KEY_RSS_SUPPRESSED: str = 'rss:youtube:suppressed'
KEY_CREATOR_MAP: str = 'youtube:creator_map'

RSS_SUPPRESSING_STATES: frozenset[ChannelState] = (
    frozenset({
        ChannelState.NOT_FOUND,
        ChannelState.INVALID_HANDLE,
        ChannelState.TERMINATED,
        ChannelState.REMOVED,
        ChannelState.HARD_UNAVAILABLE,
        ChannelState.TOPIC,
        ChannelState.NO_VIDEOS,
        ChannelState.LOW_SUBS,
        ChannelState.MOVED,
    })
)

# 24-character YouTube channel IDs (case-sensitive; the
# canonical form is always upper-UC plus 22 base64url-ish
# chars).
_CHANNEL_ID_RE: re.Pattern[str] = re.compile(
    r'^UC[A-Za-z0-9_-]{22}$',
)

DEFAULT_RSS_QUEUE_TIERS: tuple[int, ...] = (1, 2, 3, 4, 5)
DEFAULT_REPAIR_SPREAD_SECONDS: int = 24 * 60 * 60
DEFAULT_META_ORPHAN_SPREAD_SECONDS: int = 6 * 60 * 60

REPAIR_MODES: frozenset[str] = frozenset({
    'creator-map-missing',
    'rss-missing',
    'rss-seed',
    'rss-suppress',
    'meta-orphans',
    'meta-cache',
    'state-membership',
    'tier-placement',
    'unresolved-revive',
    'all-safe',
})

# Repair modes that only exist because channel state is spread over
# Redis keys; the channel-state server backend refuses them.
REDIS_ONLY_REPAIR_MODES: frozenset[str] = frozenset({
    'meta-orphans',
    'meta-cache',
    'state-membership',
    'tier-placement',
    'unresolved-revive',
})

# A channel_id-keyed member lands in the terminal ``unresolved`` hash with
# this ``last_error`` when the channel scraper could not find a handle in
# creator_map. Those channels are scrapable by channel_id and should be
# revived (see the 2026-05-31 channel-id-scrape design).
_NO_HANDLE_LAST_ERROR_PREFIX: str = 'no handle in creator_map'


def _record_is_no_handle(record: str | None) -> bool:
    '''True when an ``unresolved`` state-hash record's ``last_error``
    marks the creator-map-miss cause that revival targets.'''
    if not record:
        return False
    try:
        data: object = json.loads(record)
    except (ValueError, TypeError):
        return False
    if not isinstance(data, dict):
        return False
    last_error: str = data.get('last_error') or ''
    return last_error.startswith(_NO_HANDLE_LAST_ERROR_PREFIX)


def _extract_channel_ids(
    members: Iterable[str],
) -> list[str]:
    '''Filter an iterable of queue member keys to those
    that carry a valid channel ID.

    Keeps only ``i:``-prefixed members whose suffix matches
    ``_CHANNEL_ID_RE``. Handle-keyed members (``h:`` prefix)
    have no RSS analogue and are discarded.
    '''
    result: list[str] = []
    for m in members:
        if not m.startswith('i:'):
            continue
        cid: str = m[2:]
        if _CHANNEL_ID_RE.match(cid):
            result.append(cid)
    return result


def _is_present(value: object) -> bool:
    '''Return True for Redis membership check results that
    represent presence.

    ``ZSCORE`` can validly return ``0.0`` for score-zero
    members, while ``HEXISTS`` returns ``False`` for absence.
    '''
    return value is not None and value is not False


def _stable_jitter_seconds(
    key: str,
    spread_seconds: int,
) -> int:
    '''Deterministic jitter in ``[0, spread_seconds)``.

    Used by repairs so repeated dry-ish repair runs do not
    reshuffle the whole queue. ``spread_seconds <= 0`` means
    "no jitter".
    '''
    if spread_seconds <= 0:
        return 0
    digest: bytes = hashlib.sha256(
        key.encode('utf-8'),
    ).digest()
    return int.from_bytes(digest[:8], 'big') % spread_seconds


@dataclass
class DriftSample:
    '''A single example of a drift class occurrence.

    Phase 1 only stores the member ID and optional
    context for human review; later phases may attach
    suggested repair actions.
    '''

    member: str
    context: dict[str, str] = field(default_factory=dict)


@dataclass
class DriftClassReport:
    '''Per-drift-class aggregate from a single scan.'''

    kind: str
    count: int = 0
    samples: list[DriftSample] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            'kind': self.kind,
            'count': self.count,
            'samples': [s.member for s in self.samples],
            'sample_context': [
                s.context for s in self.samples
            ],
        }


@dataclass
class ReconcileReport:
    '''Top-level report returned by
    ``ChannelQueueAuditor.scan()``.

    ``inspected`` records cardinalities of the structures
    that were walked; ``drift`` maps each drift class name
    to its per-class report.
    '''

    inspected: dict[str, int] = field(default_factory=dict)
    drift: dict[str, DriftClassReport] = field(
        default_factory=dict,
    )
    dry_run: bool = True
    repaired: dict[str, int] = field(default_factory=dict)
    # Count of terminal ``unresolved`` i: members whose ``last_error`` is
    # the creator-map-miss cause that ``unresolved-revive`` would revive.
    # Read-only preview surfaced by a no-``--repair`` reconcile run.
    revivable_unresolved: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            'inspected': self.inspected,
            'drift': {
                kind: r.to_dict()
                for kind, r in self.drift.items()
            },
            'dry_run': self.dry_run,
            'repaired': self.repaired,
            'revivable_unresolved': self.revivable_unresolved,
        }


_LOGGER: Logger = logging.getLogger(__name__)

CHANNEL_QUEUE_DRIFT_SIZE: Gauge = Gauge(
    'channel_queue_drift_size',
    'Current channel/RSS queue drift count by class.',
    ['kind'],
)
CHANNEL_QUEUE_DRIFT_REPAIRED: Counter = Counter(
    'channel_queue_drift_repaired_total',
    'Channel/RSS queue drift repairs performed by mode.',
    ['kind', 'mode'],
)
RSS_CREATOR_SUPPRESSED: Counter = Counter(
    'rss_creator_suppressed_total',
    'RSS suppressions created by reconciliation or confirmation.',
    ['reason', 'source'],
)
CHANNEL_QUEUE_RECONCILE_LAST_SUCCESS: Gauge = Gauge(
    'channel_queue_reconcile_last_success_timestamp',
    'Unix timestamp of the last successful channel queue reconcile.',
)
CHANNEL_QUEUE_RECONCILE_DURATION: Histogram = Histogram(
    'channel_queue_reconcile_duration_seconds',
    'Runtime of a channel queue reconcile pass.',
    ['mode'],
)
CHANNEL_QUEUE_RECONCILE_SCAN_ERRORS: Counter = Counter(
    'channel_queue_reconcile_scan_errors_total',
    'Channel queue reconcile scan or repair failures.',
    ['phase'],
)


def publish_reconcile_metrics(
    report: ReconcileReport,
    *,
    mode: str,
    duration_seconds: float,
) -> None:
    '''Publish Prometheus metrics for a completed reconcile pass.

    The report carries aggregate repair counts by repair mode, not
    per drift class, so the repair counter uses the mode value for
    both labels. Drift gauges retain the exact stable class names
    used by JSON output.
    '''
    for kind, drift in report.drift.items():
        CHANNEL_QUEUE_DRIFT_SIZE.labels(kind=kind).set(
            drift.count,
        )
    for repair_mode, count in report.repaired.items():
        if count <= 0:
            continue
        CHANNEL_QUEUE_DRIFT_REPAIRED.labels(
            kind=repair_mode,
            mode=repair_mode,
        ).inc(count)
        if repair_mode == 'rss-suppress':
            RSS_CREATOR_SUPPRESSED.labels(
                reason='channel_terminal',
                source='reconcile',
            ).inc(count)
    CHANNEL_QUEUE_RECONCILE_LAST_SUCCESS.set(time.time())
    CHANNEL_QUEUE_RECONCILE_DURATION.labels(mode=mode).observe(
        duration_seconds,
    )


def record_reconcile_error(phase: str) -> None:
    '''Increment the reconcile error counter for *phase*.'''
    CHANNEL_QUEUE_RECONCILE_SCAN_ERRORS.labels(
        phase=phase,
    ).inc()


@dataclass
class _MetaOrphanReports:
    '''The three drift reports filled by the meta-orphan scan.'''

    scheduled: DriftClassReport
    pending: DriftClassReport
    terminal: DriftClassReport


class ChannelQueueAuditor:
    '''Read-only auditor for channel/RSS queue drift.

    Consumes:

    * ``ChannelScrapeQueue`` — the channel side goes through
      its interface (``iter_scheduled``, ``iter_parked``,
      ``members_present``, ``get_meta_fields``, the counts),
      so the audit works for both the Redis and the
      channel-state server backends.
    * ``redis.asyncio.Redis`` — used directly for
      RSS-side keys that the queue object does not own
      (``rss:youtube:creators``,
      ``rss:youtube:suppressed``, ``youtube:creator_map``).

    Checks that only exist because channel state is spread over
    Redis keys (meta orphans, the meta cache, tier placement,
    multiple states) run only on the Redis backend; the cross-checks
    against RSS and creator-map state run on both.

    Never mutates Redis. All repair modes belong in a
    later phase.
    '''

    def __init__(
        self,
        queue: ChannelScrapeQueue,
        redis_client: aioredis.Redis,
        *,
        batch_size: int = 1000,
        sample_size: int = 5,
        limit: int | None = None,
    ) -> None:
        self._queue: ChannelScrapeQueue = queue
        self._redis: aioredis.Redis = redis_client
        self._batch_size: int = batch_size
        self._sample_size: int = sample_size
        self._limit: int | None = limit

    def _limit_reached(self, inspected: int) -> bool:
        '''Whether *inspected* has reached the scan limit.'''
        return self._limit is not None and inspected >= self._limit

    def _within_limit(
        self, members: list[str], inspected: int,
    ) -> list[str]:
        '''The leading *members* that still fit under the scan
        limit, given *inspected* members so far.'''
        if self._limit is None:
            return members
        return members[:max(0, self._limit - inspected)]

    async def scan(self) -> ReconcileReport:
        '''Run the scans this backend supports and return a single
        consolidated report.

        The cross-checks against RSS and creator-map state run on
        both backends; checks that only exist because channel state
        was spread over Redis keys run only on the Redis backend and
        are absent from ``report.drift`` elsewhere.
        '''
        report: ReconcileReport = ReconcileReport(
            dry_run=True,
        )
        await self._populate_inspected(report)
        rss_missing: DriftClassReport = (
            await self._scan_rss_missing()
        )
        report.drift[rss_missing.kind] = rss_missing
        state_missing: DriftClassReport
        unseedable: DriftClassReport
        state_missing, unseedable = (
            await self._scan_state_missing_rss()
        )
        report.drift[state_missing.kind] = state_missing
        report.drift[unseedable.kind] = unseedable
        rss_suppress: DriftClassReport = (
            await self._scan_rss_suppression()
        )
        report.drift[rss_suppress.kind] = rss_suppress
        rss_suppressed_active: DriftClassReport = (
            await self._scan_rss_suppressed_active()
        )
        report.drift[rss_suppressed_active.kind] = (
            rss_suppressed_active
        )
        sched_orphans: DriftClassReport
        pending_orphans: DriftClassReport
        terminal_orphans: DriftClassReport
        if self._queue.backend == 'redis':
            sched_orphans, pending_orphans, terminal_orphans = (
                await self._scan_meta_orphans()
            )
            report.drift[sched_orphans.kind] = sched_orphans
            report.drift[pending_orphans.kind] = (
                pending_orphans
            )
            report.drift[terminal_orphans.kind] = (
                terminal_orphans
            )
            for drift in await self._scan_meta_cache():
                report.drift[drift.kind] = drift
            tier_mismatch: DriftClassReport = (
                await self._scan_tier_placement()
            )
            report.drift[tier_mismatch.kind] = tier_mismatch
        identity_missing: DriftClassReport = (
            await self._scan_identity_map_missing()
        )
        report.drift[identity_missing.kind] = (
            identity_missing
        )
        if self._queue.backend == 'redis':
            multi_state: DriftClassReport = (
                await self._scan_multiple_states()
            )
            report.drift[multi_state.kind] = multi_state
            report.revivable_unresolved = (
                await self._count_revivable_unresolved()
            )
        return report

    async def _count_revivable_unresolved(self) -> int:  # redis-only
        '''Count terminal ``unresolved`` i: members that the
        ``unresolved-revive`` repair would re-schedule (read-only).'''
        state_key: str = self._queue._k_state(ChannelState.UNRESOLVED)
        cursor: int = 0
        count: int = 0
        while True:
            cursor, items = await self._redis.hscan(
                state_key, cursor=cursor, count=self._batch_size,
            )
            for member, record in items.items():
                if member.startswith('i:') and _record_is_no_handle(
                    record,
                ):
                    count += 1
            if cursor == 0:
                break
        return count

    async def _scan_state_missing_rss(
        self,
    ) -> tuple[DriftClassReport, DriftClassReport]:
        '''Walk scheduled tiers + terminal hashes. For
        each channel-ID member, check RSS accounting.

        Returns two reports — the primary drift class and
        the "unseedable" sub-class for members missing a
        label.
        '''
        main: DriftClassReport = DriftClassReport(
            kind='channel_state_missing_rss_accounting',
        )
        sub: DriftClassReport = DriftClassReport(
            kind='channel_state_missing_rss_unseedable',
        )
        # Channel-ID members live in scheduled and
        # channel-ID terminal hashes. Handle-keyed
        # structures (unresolved + identity-failure
        # terminals) are out of scope for the RSS
        # accounting scan because
        # ``rss:youtube:creators`` is keyed by
        # channel_id.
        seen: set[str] = set()
        inspected: int = 0
        batch: list[str] = []
        done: bool = False

        async def flush() -> tuple[int, bool]:
            nonlocal batch
            result: tuple[int, bool] = (
                await self._emit_rss_accounting(
                    batch, seen, main, sub, inspected,
                )
            )
            batch = []
            return result

        tier: int
        for tier in range(self._queue.num_tiers):
            member: str
            _due: float
            async for member, _due in self._queue.iter_scheduled(
                tier, page_size=self._batch_size,
            ):
                batch.append(member)
                if len(batch) >= self._batch_size:
                    inspected, done = await flush()
                    if done:
                        return main, sub
        state: ChannelState
        for state in sorted(
            ChannelState.terminal_states(),
            key=lambda s: s.value,
        ):
            parked_member: str
            _record: dict[str, Any]
            async for parked_member, _record in (
                self._queue.iter_parked(
                    state, page_size=self._batch_size,
                )
            ):
                batch.append(parked_member)
                if len(batch) >= self._batch_size:
                    inspected, done = await flush()
                    if done:
                        return main, sub
        if batch:
            inspected, done = await flush()
        return main, sub

    async def _emit_rss_accounting(
        self,
        members: list[str],
        seen: set[str],
        main: DriftClassReport,
        sub: DriftClassReport,
        inspected: int,
    ) -> tuple[int, bool]:
        '''Check one page of channel-ID-keyed queue members
        against RSS accounting, in one pipeline, and record any
        drift.

        Skips members already in ``seen``, handle-keyed
        members, and malformed channel IDs. Mutates
        ``main`` and ``sub`` in place.

        :returns: the updated ``inspected`` count, and whether
            the scan limit was reached
        '''
        batch: list[str] = []
        done: bool = False
        member: str
        for member in members:
            if member not in seen:
                seen.add(member)
                if member.startswith('i:') and _CHANNEL_ID_RE.match(
                    member[2:],
                ):
                    batch.append(member)
            inspected += 1
            if self._limit is not None and inspected >= self._limit:
                done = True
                break
        if not batch:
            return inspected, done
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        for member in batch:
            channel_id: str = member[2:]
            pipe.hexists(KEY_RSS_CREATORS, channel_id)
            pipe.hexists(KEY_RSS_SUPPRESSED, channel_id)
            pipe.hget(KEY_CREATOR_MAP, channel_id)
        results: list[Any] = await pipe.execute()
        meta: dict[str, dict[str, str | None]] = (
            await self._queue.get_meta_fields(
                batch, ['handle', 'name'],
            )
        )
        index: int
        for index, member in enumerate(batch):
            (
                in_creators,
                in_suppressed,
                map_handle,
            ) = results[index * 3:(index + 1) * 3]
            fields: dict[str, str | None] = meta[member]
            meta_handle: str | None = fields['handle']
            meta_name: str | None = fields['name']
            if in_creators or in_suppressed:
                continue
            main.count += 1
            if len(main.samples) < self._sample_size:
                main.samples.append(DriftSample(member=member))
            label: str | None = (
                map_handle or meta_handle or meta_name
            )
            if not label:
                sub.count += 1
                if len(sub.samples) < self._sample_size:
                    sub.samples.append(
                        DriftSample(member=member),
                    )
        return inspected, done

    async def _scan_rss_missing(
        self,
    ) -> DriftClassReport:
        '''Scan ``rss:youtube:creators``. Report any
        channel_id that is absent from every channel-side
        active or terminal structure.
        '''
        report: DriftClassReport = DriftClassReport(
            kind='rss_creator_missing_channel_state',
        )
        batch: list[str] = []
        inspected: int = 0

        async def flush() -> None:
            nonlocal inspected
            if not batch:
                return
            members: list[str] = [
                f'i:{cid}' for cid in batch
            ]
            present: set[str] = await self._queue.members_present(
                members,
            )
            for i, cid in enumerate(batch):
                inspected += 1
                if members[i] not in present:
                    report.count += 1
                    if len(report.samples) < (
                        self._sample_size
                    ):
                        report.samples.append(
                            DriftSample(
                                member=f'i:{cid}',
                            ),
                        )
            batch.clear()

        cursor: int = 0
        while True:
            cursor, items = await self._redis.hscan(
                KEY_RSS_CREATORS,
                cursor=cursor,
                count=self._batch_size,
            )
            for cid, _label in items.items():
                if not _CHANNEL_ID_RE.match(cid):
                    continue
                batch.append(cid)
                if self._limit is not None and (
                    inspected + len(batch)
                    >= self._limit
                ):
                    break
                if len(batch) >= self._batch_size:
                    await flush()
            await flush()
            if cursor == 0 or (
                self._limit is not None
                and inspected >= self._limit
            ):
                break
        return report

    async def _scan_rss_suppression(
        self,
    ) -> DriftClassReport:
        '''Walk channel terminal states that should suppress
        RSS. Report any member that is missing from
        ``rss:youtube:suppressed``.

        Only ``i:``-prefixed (channel-ID-keyed) members are
        checked; handle-keyed members have no RSS analogue
        and are skipped.
        '''
        report: DriftClassReport = DriftClassReport(
            kind=(
                'channel_terminal_missing_rss_suppression'
            ),
        )
        inspected: int = 0
        for state in sorted(
            RSS_SUPPRESSING_STATES,
            key=lambda s: s.value,
        ):
            inspected = (
                await self._hscan_suppression_state(
                    state, report, inspected,
                )
            )
            if (
                self._limit is not None
                and inspected >= self._limit
            ):
                break
        return report

    async def _hscan_suppression_state(
        self,
        state: ChannelState,
        report: DriftClassReport,
        inspected: int,
    ) -> int:
        '''Walk one terminal state's parked members and check each
        channel-ID member against ``rss:youtube:suppressed``.

        Returns the updated ``inspected`` count.
        '''
        batch: list[str] = []
        member: str
        record: dict[str, Any]
        async for member, record in self._queue.iter_parked(
            state, page_size=self._batch_size,
        ):
            batch.extend(_extract_channel_ids([member]))
            if len(batch) >= self._batch_size:
                inspected = (
                    await self._check_suppression_batch(
                        batch, state, report, inspected,
                    )
                )
                batch = []
                if (
                    self._limit is not None
                    and inspected >= self._limit
                ):
                    return inspected
        if batch:
            inspected = await self._check_suppression_batch(
                batch, state, report, inspected,
            )
        return inspected

    async def _check_suppression_batch(
        self,
        channel_ids: list[str],
        state: ChannelState,
        report: DriftClassReport,
        inspected: int,
    ) -> int:
        '''Pipeline-check a batch of channel IDs against
        ``rss:youtube:suppressed`` and record any drift.

        Returns the updated ``inspected`` count.
        '''
        if not channel_ids:
            return inspected
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        for cid in channel_ids:
            pipe.hexists(KEY_RSS_SUPPRESSED, cid)
        results: list[bool] = await pipe.execute()
        for cid, exists in zip(channel_ids, results):
            inspected += 1
            if not exists:
                report.count += 1
                if (
                    len(report.samples)
                    < self._sample_size
                ):
                    report.samples.append(
                        DriftSample(
                            member=f'i:{cid}',
                            context={
                                'state': state.value,
                            },
                        ),
                    )
            if (
                self._limit is not None
                and inspected >= self._limit
            ):
                break
        return inspected

    async def _scan_meta_orphans(  # redis-only
        self,
    ) -> tuple[
        DriftClassReport,
        DriftClassReport,
        DriftClassReport,
    ]:
        '''Walk ``youtube:channel:meta:*``. Report meta
        records whose declared ``state`` is ``scheduled``
        or ``pending_resolution`` but whose member is
        absent from the corresponding active queue.

        Other meta/state mismatches (terminal, etc.) are
        Phase 2 scope.
        '''
        scheduled_missing: DriftClassReport = (
            DriftClassReport(
                kind='meta_scheduled_missing_zset',
            )
        )
        pending_missing: DriftClassReport = (
            DriftClassReport(
                kind='meta_pending_missing_unresolved',
            )
        )
        terminal_missing: DriftClassReport = (
            DriftClassReport(
                kind='meta_terminal_missing_hash',
            )
        )
        scheduled_keys: list[str] = [
            self._queue._k_scheduled(t)
            for t in range(self._queue.num_tiers)
        ]
        terminal_states: set[str] = {
            state.value
            for state in ChannelState.terminal_states()
        }
        unresolved_key: str = (
            self._queue._k_unresolved()
        )
        prefix: str = self._queue._k_meta('')
        reports: _MetaOrphanReports = _MetaOrphanReports(
            scheduled=scheduled_missing,
            pending=pending_missing,
            terminal=terminal_missing,
        )
        inspected: int = 0
        keys: list[str] = []
        async for key in self._redis.scan_iter(
            match=f'{prefix}*',
            count=self._batch_size,
        ):
            keys.append(key)
            inspected += 1
            limit_hit: bool = (
                self._limit is not None
                and inspected >= self._limit
            )
            if len(keys) >= self._batch_size or limit_hit:
                await self._check_meta_orphan_page(
                    keys, prefix, scheduled_keys, unresolved_key,
                    terminal_states, reports,
                )
                keys = []
            if limit_hit:
                break
        if keys:
            await self._check_meta_orphan_page(
                keys, prefix, scheduled_keys, unresolved_key,
                terminal_states, reports,
            )
        return scheduled_missing, pending_missing, terminal_missing

    async def _check_meta_orphan_page(  # redis-only
        self,
        keys: list[str],
        prefix: str,
        scheduled_keys: list[str],
        unresolved_key: str,
        terminal_states: set[str],
        reports: '_MetaOrphanReports',
    ) -> None:
        '''Check one page of meta keys in two pipelines: one
        reads each record's ``state``, the other checks the
        queue structure that state names.'''
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        key: str
        for key in keys:
            pipe.hget(key, 'state')
        states: list[str | None] = await pipe.execute()
        # (report, member, sample context, number of results)
        checks: list[
            tuple[DriftClassReport, str, dict[str, str], int]
        ] = []
        pipe = self._redis.pipeline(transaction=False)
        state_value: str | None
        for key, state_value in zip(keys, states):
            member: str = key[len(prefix):]
            if state_value == (
                ChannelState.SCHEDULED.value
            ) and member.startswith('i:'):
                for scheduled_key in scheduled_keys:
                    pipe.zscore(scheduled_key, member)
                checks.append(
                    (reports.scheduled, member, {},
                     len(scheduled_keys)),
                )
            elif state_value == (
                ChannelState.PENDING_RESOLUTION.value
            ) and member.startswith('h:'):
                pipe.zscore(unresolved_key, member)
                checks.append((reports.pending, member, {}, 1))
            elif state_value in terminal_states:
                state: ChannelState = ChannelState(state_value)
                pipe.hexists(self._queue._k_state(state), member)
                checks.append(
                    (reports.terminal, member,
                     {'state': state.value}, 1),
                )
        if not checks:
            return
        results: list[object] = await pipe.execute()
        offset: int = 0
        report: DriftClassReport
        context: dict[str, str]
        width: int
        for report, member, context, width in checks:
            group: list[object] = results[offset:offset + width]
            offset += width
            # ZSCORE returns 0.0 for a score-zero member; only
            # None (or False from HEXISTS) means absent.
            if any(_is_present(value) for value in group):
                continue
            report.count += 1
            if len(report.samples) < self._sample_size:
                report.samples.append(
                    DriftSample(member=member, context=context),
                )

    async def _scan_rss_suppressed_active(
        self,
    ) -> DriftClassReport:
        '''Report RSS-suppressed channels that still have
        active channel scrape work.

        This is informational: RSS feed suppression does not
        necessarily mean channel scraping should be terminalized.
        '''
        report: DriftClassReport = DriftClassReport(
            kind='rss_suppressed_channel_active',
        )
        inspected: int = 0
        cursor: int = 0
        while True:
            cursor, items = await self._redis.hscan(
                KEY_RSS_SUPPRESSED,
                cursor=cursor,
                count=self._batch_size,
            )
            channel_ids: list[str] = []
            for channel_id in items.keys():
                if not _CHANNEL_ID_RE.match(channel_id):
                    continue
                channel_ids.append(channel_id)
            if channel_ids:
                present: set[str] = (
                    await self._queue.members_present(
                        [f'i:{cid}' for cid in channel_ids],
                        active_only=True,
                    )
                )
                for channel_id in channel_ids:
                    inspected += 1
                    if f'i:{channel_id}' in present:
                        report.count += 1
                        if (
                            len(report.samples)
                            < self._sample_size
                        ):
                            report.samples.append(
                                DriftSample(
                                    member=f'i:{channel_id}',
                                ),
                            )
                    if (
                        self._limit is not None
                        and inspected >= self._limit
                    ):
                        return report
            if cursor == 0:
                break
        return report

    async def _scan_meta_cache(  # redis-only
        self,
    ) -> tuple[
        DriftClassReport,
        DriftClassReport,
        DriftClassReport,
    ]:
        '''Report queue/terminal members whose cached meta is
        missing or disagrees with terminal authority.
        '''
        zset_missing: DriftClassReport = DriftClassReport(
            kind='zset_missing_meta',
        )
        terminal_missing: DriftClassReport = DriftClassReport(
            kind='terminal_hash_missing_meta',
        )
        terminal_disagrees: DriftClassReport = DriftClassReport(
            kind='terminal_hash_meta_disagrees',
        )
        inspected: int = 0
        for tier in range(self._queue.num_tiers):
            inspected = await self._scan_zset_missing_meta_key(
                self._queue._k_scheduled(tier),
                ChannelState.SCHEDULED,
                zset_missing,
                inspected,
            )
            if self._limit is not None and inspected >= self._limit:
                return (
                    zset_missing,
                    terminal_missing,
                    terminal_disagrees,
                )
        inspected = await self._scan_zset_missing_meta_key(
            self._queue._k_unresolved(),
            ChannelState.PENDING_RESOLUTION,
            zset_missing,
            inspected,
        )
        if self._limit is not None and inspected >= self._limit:
            return zset_missing, terminal_missing, terminal_disagrees
        for state in sorted(
            ChannelState.terminal_states(),
            key=lambda item: item.value,
        ):
            inspected = await self._scan_terminal_meta_key(
                state,
                terminal_missing,
                terminal_disagrees,
                inspected,
            )
            if self._limit is not None and inspected >= self._limit:
                break
        return zset_missing, terminal_missing, terminal_disagrees

    async def _scan_zset_missing_meta_key(  # redis-only
        self,
        key: str,
        state: ChannelState,
        report: DriftClassReport,
        inspected: int,
    ) -> int:
        cursor: int = 0
        while True:
            cursor, items = await self._redis.zscan(
                key,
                cursor=cursor,
                count=self._batch_size,
            )
            members: list[str] = self._within_limit(
                [member for member, _score in items], inspected,
            )
            if members:
                pipe: aioredis.client.Pipeline = (
                    self._redis.pipeline(transaction=False)
                )
                member: str
                for member in members:
                    pipe.exists(self._queue._k_meta(member))
                found: list[int] = await pipe.execute()
                exists: int
                for member, exists in zip(members, found):
                    inspected += 1
                    if exists:
                        continue
                    report.count += 1
                    if len(report.samples) < self._sample_size:
                        report.samples.append(
                            DriftSample(
                                member=member,
                                context={'state': state.value},
                            ),
                        )
            if self._limit_reached(inspected):
                return inspected
            if cursor == 0:
                break
        return inspected

    async def _scan_terminal_meta_key(  # redis-only
        self,
        state: ChannelState,
        missing: DriftClassReport,
        disagrees: DriftClassReport,
        inspected: int,
    ) -> int:
        cursor: int = 0
        key: str = self._queue._k_state(state)
        while True:
            cursor, items = await self._redis.hscan(
                key,
                cursor=cursor,
                count=self._batch_size,
            )
            members: list[str] = self._within_limit(
                list(items.keys()), inspected,
            )
            if members:
                pipe: aioredis.client.Pipeline = (
                    self._redis.pipeline(transaction=False)
                )
                member: str
                for member in members:
                    meta_key: str = self._queue._k_meta(member)
                    # EXISTS + HGET state answers what HGETALL did:
                    # Redis drops a hash with no fields.
                    pipe.exists(meta_key)
                    pipe.hget(meta_key, 'state')
                results: list[Any] = await pipe.execute()
                index: int
                for index, member in enumerate(members):
                    inspected += 1
                    has_meta: int = results[2 * index]
                    meta_state: str | None = results[2 * index + 1]
                    if not has_meta:
                        missing.count += 1
                        if len(missing.samples) < self._sample_size:
                            missing.samples.append(
                                DriftSample(
                                    member=member,
                                    context={'state': state.value},
                                ),
                            )
                    elif meta_state != state.value:
                        disagrees.count += 1
                        if len(disagrees.samples) < self._sample_size:
                            disagrees.samples.append(
                                DriftSample(
                                    member=member,
                                    context={
                                        'terminal_state': state.value,
                                        'meta_state': meta_state or '',
                                    },
                                ),
                            )
            if self._limit_reached(inspected):
                return inspected
            if cursor == 0:
                break
        return inspected

    async def _scan_tier_placement(  # redis-only
        self,
    ) -> DriftClassReport:
        report: DriftClassReport = DriftClassReport(
            kind='scheduled_tier_mismatch',
        )
        inspected: int = 0
        for current_tier in range(self._queue.num_tiers):
            cursor: int = 0
            key: str = self._queue._k_scheduled(current_tier)
            while True:
                cursor, items = await self._redis.zscan(
                    key,
                    cursor=cursor,
                    count=self._batch_size,
                )
                members: list[str] = self._within_limit(
                    [member for member, _score in items], inspected,
                )
                inspected += len(members)
                channel_members: list[str] = [
                    member for member in members
                    if member.startswith('i:')
                ]
                if channel_members:
                    desired: list[str | None] = await self._redis.hmget(
                        self._queue._k_tiers(),
                        [member[2:] for member in channel_members],
                    )
                    self._record_tier_mismatches(
                        report, current_tier, channel_members, desired,
                    )
                if self._limit_reached(inspected):
                    return report
                if cursor == 0:
                    break
        return report

    def _record_tier_mismatches(
        self,
        report: DriftClassReport,
        current_tier: int,
        members: list[str],
        desired: list[str | None],
    ) -> None:
        '''Record members of *current_tier* whose stored tier
        (*desired*, from the tiers hash) names another valid tier.'''
        member: str
        raw: str | None
        for member, raw in zip(members, desired):
            if raw is None:
                continue
            try:
                desired_tier: int = int(raw)
            except ValueError:
                continue
            if not (
                0 <= desired_tier < self._queue.num_tiers
                and desired_tier != current_tier
            ):
                continue
            report.count += 1
            if len(report.samples) < self._sample_size:
                report.samples.append(
                    DriftSample(
                        member=member,
                        context={
                            'current_tier': str(current_tier),
                            'desired_tier': str(desired_tier),
                        },
                    ),
                )

    async def _scan_identity_map_missing(
        self,
    ) -> DriftClassReport:
        report: DriftClassReport = DriftClassReport(
            kind='identity_map_missing_for_channel_state',
        )
        seen: set[str] = set()
        inspected: int = 0
        batch: list[str] = []
        async for member in self._iter_channel_id_members():
            if member in seen:
                continue
            seen.add(member)
            inspected += 1
            batch.append(member)
            limit_hit: bool = self._limit_reached(inspected)
            if len(batch) >= self._batch_size or limit_hit:
                await self._check_identity_map_batch(batch, report)
                batch = []
            if limit_hit:
                break
        if batch:
            await self._check_identity_map_batch(batch, report)
        return report

    async def _check_identity_map_batch(
        self, members: list[str], report: DriftClassReport,
    ) -> None:
        '''Record the *members* missing from the creator map,
        checked in one pipeline.'''
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        member: str
        for member in members:
            pipe.hexists(KEY_CREATOR_MAP, member[2:])
        found: list[bool] = await pipe.execute()
        exists: bool
        for member, exists in zip(members, found):
            if exists:
                continue
            report.count += 1
            if len(report.samples) < self._sample_size:
                report.samples.append(DriftSample(member=member))

    async def _scan_multiple_states(  # redis-only
        self,
    ) -> DriftClassReport:
        report: DriftClassReport = DriftClassReport(
            kind='member_in_multiple_states',
        )
        states_by_member: dict[str, list[str]] = {}
        inspected: int = 0

        async def add(member: str, state: str) -> None:
            states_by_member.setdefault(member, []).append(state)

        for tier in range(self._queue.num_tiers):
            cursor: int = 0
            key: str = self._queue._k_scheduled(tier)
            while True:
                cursor, items = await self._redis.zscan(
                    key,
                    cursor=cursor,
                    count=self._batch_size,
                )
                for member, _score in items:
                    inspected += 1
                    await add(member, f'scheduled:{tier}')
                    if (
                        self._limit is not None
                        and inspected >= self._limit
                    ):
                        break
                if cursor == 0 or (
                    self._limit is not None
                    and inspected >= self._limit
                ):
                    break
        cursor = 0
        while True:
            cursor, items = await self._redis.zscan(
                self._queue._k_unresolved(),
                cursor=cursor,
                count=self._batch_size,
            )
            for member, _score in items:
                inspected += 1
                await add(member, 'pending_resolution')
                if (
                    self._limit is not None
                    and inspected >= self._limit
                ):
                    break
            if cursor == 0 or (
                self._limit is not None
                and inspected >= self._limit
            ):
                break
        for state in ChannelState.terminal_states():
            cursor = 0
            while True:
                cursor, items = await self._redis.hscan(
                    self._queue._k_state(state),
                    cursor=cursor,
                    count=self._batch_size,
                )
                for member in items.keys():
                    inspected += 1
                    await add(member, state.value)
                    if (
                        self._limit is not None
                        and inspected >= self._limit
                    ):
                        break
                if cursor == 0 or (
                    self._limit is not None
                    and inspected >= self._limit
                ):
                    break
        for member, states in states_by_member.items():
            if len(states) <= 1:
                continue
            report.count += 1
            if len(report.samples) < self._sample_size:
                report.samples.append(
                    DriftSample(
                        member=member,
                        context={'states': ','.join(states)},
                    ),
                )
        return report

    async def _iter_channel_id_members(self):
        tier: int
        for tier in range(self._queue.num_tiers):
            member: str
            _due: float
            async for member, _due in self._queue.iter_scheduled(
                tier, page_size=self._batch_size,
            ):
                if member.startswith('i:') and _CHANNEL_ID_RE.match(
                    member[2:],
                ):
                    yield member
        state: ChannelState
        for state in ChannelState.terminal_states():
            parked_member: str
            _record: dict[str, Any]
            async for parked_member, _record in (
                self._queue.iter_parked(
                    state, page_size=self._batch_size,
                )
            ):
                if parked_member.startswith('i:') and (
                    _CHANNEL_ID_RE.match(parked_member[2:])
                ):
                    yield parked_member

    async def _populate_inspected(
        self, report: ReconcileReport,
    ) -> None:
        '''Populate ``report.inspected`` with key
        cardinalities from both channel and RSS sides.'''
        if self._queue.backend == 'redis':
            await self._populate_inspected_redis(report)
            return
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        pipe.hlen(KEY_RSS_CREATORS)
        pipe.hlen(KEY_RSS_SUPPRESSED)
        results: list[int] = await pipe.execute()
        report.inspected['rss_creators'] = results[0]
        report.inspected['rss_suppressed'] = results[1]
        counts: dict[ChannelState, int] = (
            await self._queue.count_by_state()
        )
        report.inspected['unresolved_members'] = counts.get(
            ChannelState.UNRESOLVED, 0,
        )
        tiers: dict[int, int] = await self._queue.count_by_tier()
        report.inspected['scheduled_members'] = sum(
            tiers.values(),
        )

    async def _populate_inspected_redis(  # redis-only
        self, report: ReconcileReport,
    ) -> None:
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        pipe.hlen(KEY_RSS_CREATORS)
        pipe.hlen(KEY_RSS_SUPPRESSED)
        pipe.zcard(self._queue._k_unresolved())
        for t in range(self._queue.num_tiers):
            pipe.zcard(self._queue._k_scheduled(t))
        results: list[int] = await pipe.execute()
        report.inspected['rss_creators'] = results[0]
        report.inspected['rss_suppressed'] = results[1]
        report.inspected['unresolved_members'] = (
            results[2]
        )
        report.inspected['scheduled_members'] = sum(
            results[3:],
        )
        # Approximate channel_meta count via SCAN with
        # MATCH; HLEN is not available on a key glob.
        meta_count: int = 0
        async for _ in self._redis.scan_iter(
            match=f'{self._queue._k_meta("")}*',
            count=self._batch_size,
        ):
            meta_count += 1
        report.inspected['channel_meta'] = meta_count


@dataclass
class RepairOptions:
    '''Operator-selected options for Phase 2 repair runs.'''

    mode: str
    source: str = 'reconcile'
    due_now: bool = False
    max_repairs: int | None = None
    default_channel_tier: int | None = None
    default_rss_tier: int | None = None
    rss_queue_tiers: tuple[int, ...] = DEFAULT_RSS_QUEUE_TIERS
    spread_window_seconds: int = DEFAULT_REPAIR_SPREAD_SECONDS


class ChannelQueueRepairer:
    '''Safe Phase 2 repair actions for channel/RSS drift.

    Repairs are intentionally conservative: terminal channel
    state wins, existing channel tiers are preserved, RSS queue
    priorities are never copied into channel queue priorities,
    and unseedable RSS accounting is left for the report.
    '''

    def __init__(
        self,
        queue: ChannelScrapeQueue,
        redis_client: aioredis.Redis,
        *,
        batch_size: int = 1000,
    ) -> None:
        self._queue: ChannelScrapeQueue = queue
        self._redis: aioredis.Redis = redis_client
        self._batch_size: int = batch_size

    async def repair(
        self,
        options: RepairOptions,
    ) -> dict[str, int]:
        if options.mode not in REPAIR_MODES:
            raise ValueError(
                f'unknown repair mode: {options.mode!r}'
            )
        if (
            self._queue.backend != 'redis'
            and options.mode in REDIS_ONLY_REPAIR_MODES
        ):
            raise ValueError(
                f'repair mode {options.mode} needs the redis backend'
            )
        counts: dict[str, int] = {}
        modes: tuple[str, ...]
        if options.mode == 'all-safe':
            if self._queue.backend == 'redis':
                modes = (
                    'creator-map-missing',
                    'rss-missing',
                    'rss-seed',
                    'rss-suppress',
                    'meta-orphans',
                    'meta-cache',
                    'state-membership',
                    'tier-placement',
                    'unresolved-revive',
                )
            else:
                modes = (
                    'creator-map-missing',
                    'rss-missing',
                    'rss-seed',
                    'rss-suppress',
                )
        else:
            modes = (options.mode,)
        for mode in modes:
            if self._limit_reached(counts, options):
                break
            if mode == 'creator-map-missing':
                counts[mode] = await self._repair_creator_map_missing(
                    options, counts,
                )
            elif mode == 'rss-missing':
                counts[mode] = await self._repair_rss_missing(
                    options, counts,
                )
            elif mode == 'rss-seed':
                counts[mode] = await self._repair_rss_seed(
                    options, counts,
                )
            elif mode == 'rss-suppress':
                counts[mode] = await self._repair_rss_suppress(
                    options, counts,
                )
            elif mode == 'meta-orphans':
                counts[mode] = await self._repair_meta_orphans(
                    options, counts,
                )
            elif mode == 'meta-cache':
                counts[mode] = await self._repair_meta_cache(
                    options, counts,
                )
            elif mode == 'state-membership':
                counts[mode] = await self._repair_state_membership(
                    options, counts,
                )
            elif mode == 'tier-placement':
                counts[mode] = await self._repair_tier_placement(
                    options, counts,
                )
            elif mode == 'unresolved-revive':
                counts[mode] = await self._repair_unresolved_revive(
                    options, counts,
                )
        return counts

    async def _repair_unresolved_revive(  # redis-only
        self,
        options: RepairOptions,
        counts: dict[str, int],
    ) -> int:
        '''Re-schedule channel_id members stuck in terminal
        ``unresolved`` solely because creator_map lacked their handle.

        These channels are scrapable by channel_id, so they are
        ``unmark``-ed back to ``scheduled`` at a spread due-time (via
        ``_score_for_member``) to avoid a thundering herd.
        '''
        repaired: int = 0
        state_key: str = self._queue._k_state(ChannelState.UNRESOLVED)
        cursor: int = 0
        while True:
            cursor, items = await self._redis.hscan(
                state_key, cursor=cursor, count=self._batch_size,
            )
            for member, record in items.items():
                if not member.startswith('i:'):
                    continue
                if not _record_is_no_handle(record):
                    continue
                score: float = self._score_for_member(
                    member, options=options,
                )
                await self._queue.unmark(member, score=score)
                repaired += 1
                if self._budget_done(repaired, counts, options):
                    return repaired
            if cursor == 0:
                break
        return repaired

    @staticmethod
    def _limit_reached(
        counts: dict[str, int],
        options: RepairOptions,
    ) -> bool:
        if options.max_repairs is None:
            return False
        return sum(counts.values()) >= options.max_repairs

    def _remaining_budget(
        self,
        counts: dict[str, int],
        options: RepairOptions,
    ) -> int | None:
        if options.max_repairs is None:
            return None
        return max(0, options.max_repairs - sum(counts.values()))

    def _default_channel_tier(
        self, options: RepairOptions,
    ) -> int:
        if options.default_channel_tier is not None:
            return max(
                0,
                min(
                    options.default_channel_tier,
                    self._queue.num_tiers - 1,
                ),
            )
        # Second-to-last tier by default. The catch-all
        # lowest tier is deliberately reserved for channels
        # we care about least.
        return max(0, self._queue.num_tiers - 2)

    def _default_rss_tier(
        self, options: RepairOptions,
    ) -> int:
        if options.default_rss_tier is not None:
            return options.default_rss_tier
        if len(options.rss_queue_tiers) >= 2:
            return options.rss_queue_tiers[-2]
        return options.rss_queue_tiers[-1]

    async def _channel_present(self, member: str) -> bool:
        present: set[str] = await self._queue.members_present(
            [member],
        )
        return member in present

    def _score_for_member(
        self,
        member: str,
        *,
        options: RepairOptions,
        spread_seconds: int | None = None,
    ) -> float:
        if options.due_now:
            return 0.0
        spread: int = (
            options.spread_window_seconds
            if spread_seconds is None
            else spread_seconds
        )
        return float(
            int(time.time())
            + _stable_jitter_seconds(member, spread)
        )

    async def _tier_for_channel(  # redis-only
        self,
        channel_id: str,
        options: RepairOptions,
    ) -> int:
        raw: str | None = await self._redis.hget(
            self._queue._k_tiers(), channel_id,
        )
        if raw is not None:
            try:
                tier = int(raw)
            except ValueError:
                tier = self._default_channel_tier(options)
            return max(0, min(tier, self._queue.num_tiers - 1))
        tier = self._default_channel_tier(options)
        await self._redis.hsetnx(
            self._queue._k_tiers(),
            channel_id,
            str(tier),
        )
        return tier

    async def _schedule_channel(
        self,
        channel_id: str,
        *,
        reason: str,
        options: RepairOptions,
    ) -> bool:
        member: str = f'i:{channel_id}'
        if await self._channel_present(member):
            return False
        if self._queue.backend != 'redis':
            now: str = str(int(time.time()))
            queued: bool = await self._queue.enqueue_scheduled(
                channel_id, source=options.source,
            )
            if not queued:
                return False
            await self._queue.set_meta(
                member,
                reconciled_at=now,
                reconcile_reason=reason,
            )
            return True
        return await self._schedule_channel_redis(
            member, reason=reason, options=options,
        )

    async def _schedule_channel_redis(  # redis-only
        self,
        member: str,
        *,
        reason: str,
        options: RepairOptions,
    ) -> bool:
        channel_id: str = member[2:]
        tier: int = await self._tier_for_channel(
            channel_id, options,
        )
        score: float = self._score_for_member(
            member, options=options,
        )
        now: str = str(int(time.time()))
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=True)
        )
        pipe.zadd(
            self._queue._k_scheduled(tier),
            {member: score},
            nx=True,
        )
        pipe.hset(
            self._queue._k_meta(member),
            mapping={
                'channel_id': channel_id,
                'state': ChannelState.SCHEDULED.value,
                'source': options.source,
                'reconciled_at': now,
                'reconcile_reason': reason,
            },
        )
        pipe.hsetnx(
            self._queue._k_meta(member),
            'created_at',
            now,
        )
        results: list[object] = await pipe.execute()
        return int(results[0] or 0) == 1

    async def _repair_rss_missing(
        self,
        options: RepairOptions,
        counts: dict[str, int],
    ) -> int:
        repaired: int = 0
        cursor: int = 0
        while True:
            cursor, items = await self._redis.hscan(
                KEY_RSS_CREATORS,
                cursor=cursor,
                count=self._batch_size,
            )
            for channel_id in items.keys():
                if not _CHANNEL_ID_RE.match(channel_id):
                    continue
                if await self._schedule_channel(
                    channel_id,
                    reason='rss_creator_missing_channel_state',
                    options=options,
                ):
                    repaired += 1
                if self._budget_done(
                    repaired, counts, options,
                ):
                    return repaired
            if cursor == 0:
                break
        return repaired

    async def _repair_creator_map_missing(
        self,
        options: RepairOptions,
        counts: dict[str, int],
    ) -> int:
        '''Schedule creator-map channels the channel queue has never
        seen. Once the channel scraper completes such a channel's
        first full scrape it adds the channel to the RSS queue.'''
        repaired: int = 0
        cursor: int = 0
        while True:
            items: dict[str, str]
            cursor, items = await self._redis.hscan(
                KEY_CREATOR_MAP,
                cursor=cursor,
                count=self._batch_size,
            )
            channel_ids: list[str] = [
                channel_id for channel_id in items
                if _CHANNEL_ID_RE.match(channel_id)
            ]
            channel_id: str
            for channel_id in await self._absent_channel_ids(
                channel_ids,
            ):
                if await self._schedule_channel(
                    channel_id,
                    reason='creator_map_missing_channel_state',
                    options=options,
                ):
                    repaired += 1
                if self._budget_done(
                    repaired, counts, options,
                ):
                    return repaired
            if cursor == 0:
                break
        return repaired

    async def _absent_channel_ids(
        self, channel_ids: list[str],
    ) -> list[str]:
        '''The *channel_ids* that are in no channel-queue structure
        (unresolved queue, scheduled tiers, terminal states): the
        batched form of :meth:`_channel_present`.'''
        if not channel_ids:
            return []
        members: list[str] = [
            f'i:{channel_id}' for channel_id in channel_ids
        ]
        present: set[str] = await self._queue.members_present(
            members,
        )
        absent: list[str] = []
        index: int
        for index, channel_id in enumerate(channel_ids):
            if members[index] not in present:
                absent.append(channel_id)
        return absent

    async def _repair_rss_seed(
        self,
        options: RepairOptions,
        counts: dict[str, int],
    ) -> int:
        '''Seed channel-queue channels that are missing from the RSS
        queue. Members are checked a batch at a time, one pipeline
        per batch, so a pass over millions of members stays cheap
        enough to run on a schedule.'''
        repaired: int = 0
        batch: list[str] = []
        async for member in self._iter_channel_id_members():
            batch.append(member)
            if len(batch) < self._batch_size:
                continue
            repaired += await self._rss_seed_batch(
                batch, options, self._batch_budget(
                    repaired, counts, options,
                ),
            )
            batch = []
            if self._budget_done(repaired, counts, options):
                return repaired
        if batch:
            repaired += await self._rss_seed_batch(
                batch, options, self._batch_budget(
                    repaired, counts, options,
                ),
            )
        return repaired

    async def _iter_channel_id_members(self):
        tier: int
        for tier in range(self._queue.num_tiers):
            member: str
            _due: float
            async for member, _due in self._queue.iter_scheduled(
                tier, page_size=self._batch_size,
            ):
                if member.startswith('i:') and _CHANNEL_ID_RE.match(
                    member[2:],
                ):
                    yield member
        state: ChannelState
        for state in ChannelState.terminal_states():
            parked_member: str
            _record: dict[str, Any]
            async for parked_member, _record in (
                self._queue.iter_parked(
                    state, page_size=self._batch_size,
                )
            ):
                if parked_member.startswith('i:') and (
                    _CHANNEL_ID_RE.match(parked_member[2:])
                ):
                    yield parked_member

    def _batch_budget(
        self,
        repaired_in_mode: int,
        prior_counts: dict[str, int],
        options: RepairOptions,
    ) -> int | None:
        '''Repairs a batch may still apply, or None when unlimited.'''
        remaining: int | None = self._remaining_budget(
            prior_counts, options,
        )
        if remaining is None:
            return None
        return max(0, remaining - repaired_in_mode)

    async def _rss_seed_batch(
        self,
        members: list[str],
        options: RepairOptions,
        budget: int | None,
    ) -> int:
        '''Seed the members of one batch that belong in the RSS
        queue but are missing from it.

        A member is skipped when it is in an RSS-suppressing terminal
        state, explicitly suppressed, or has not completed its first
        full channel scrape. A member already in the RSS creators
        hash only gets its names index entry healed.

        :returns: number of repairs applied
        '''
        if self._queue.backend == 'redis':
            return await self._rss_seed_batch_redis(
                members, options, budget,
            )
        return await self._rss_seed_batch_server(
            members, options, budget,
        )

    async def _rss_seed_batch_redis(  # redis-only
        self,
        members: list[str],
        options: RepairOptions,
        budget: int | None,
    ) -> int:
        if budget == 0:
            return 0
        states: list[ChannelState] = sorted(
            ChannelState.terminal_states(),
            key=lambda state: state.value,
        )
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        member: str
        for member in members:
            channel_id: str = member[2:]
            for state in states:
                pipe.hexists(self._queue._k_state(state), member)
            pipe.hexists(KEY_RSS_SUPPRESSED, channel_id)
            pipe.hget(KEY_RSS_CREATORS, channel_id)
            pipe.hmget(
                self._queue._k_meta(member),
                [
                    'state', 'successful_scrapes',
                    'last_attempt_at', 'handle', 'name',
                ],
            )
            pipe.hget(KEY_CREATOR_MAP, channel_id)
        results: list[Any] = await pipe.execute()
        per_member: int = len(states) + 4
        repaired: int = 0
        done: set[str] = set()
        index: int
        for index, member in enumerate(members):
            if member in done:
                continue
            done.add(member)
            group: list[Any] = results[
                index * per_member:(index + 1) * per_member
            ]
            terminal: ChannelState | None = next(
                (
                    state for state, present
                    in zip(states, group[:len(states)])
                    if present
                ),
                None,
            )
            in_suppressed: Any
            existing_label: str | None
            meta: list[str | None]
            map_handle: str | None
            in_suppressed, existing_label, meta, map_handle = (
                group[len(states):]
            )
            if terminal in RSS_SUPPRESSING_STATES or in_suppressed:
                continue
            if existing_label is not None:
                if existing_label and await self._redis.sadd(
                    'rss:youtube:names', existing_label.lower(),
                ):
                    repaired += 1
            elif awaiting_first_full_scrape(
                meta[0], meta[1], meta[2],
            ):
                continue
            else:
                label: str | None = (
                    map_handle or meta[3] or meta[4]
                )
                if not label:
                    continue
                await self._write_rss_seed(
                    member[2:], label, options,
                )
                repaired += 1
            if budget is not None and repaired >= budget:
                break
        return repaired

    async def _rss_seed_batch_server(
        self,
        members: list[str],
        options: RepairOptions,
        budget: int | None,
    ) -> int:
        '''The server-backend form of :meth:`_rss_seed_batch`: the
        channel side goes through the queue interface.'''
        if budget == 0:
            return 0
        meta: dict[str, dict[str, str | None]] = (
            await self._queue.get_meta_fields(
                members,
                [
                    'state', 'successful_scrapes',
                    'last_attempt_at', 'handle', 'name',
                ],
            )
        )
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        member: str
        for member in members:
            channel_id: str = member[2:]
            pipe.hexists(KEY_RSS_SUPPRESSED, channel_id)
            pipe.hget(KEY_RSS_CREATORS, channel_id)
            pipe.hget(KEY_CREATOR_MAP, channel_id)
        results: list[Any] = await pipe.execute()
        repaired: int = 0
        done: set[str] = set()
        index: int
        for index, member in enumerate(members):
            if member in done:
                continue
            done.add(member)
            fields: dict[str, str | None] = meta[member]
            in_suppressed: Any
            existing_label: str | None
            map_handle: str | None
            (
                in_suppressed,
                existing_label,
                map_handle,
            ) = results[index * 3:(index + 1) * 3]
            terminal: ChannelState | None = None
            raw_state: str | None = fields['state']
            if raw_state:
                try:
                    candidate: ChannelState = ChannelState(raw_state)
                except ValueError:
                    candidate = None
                if (
                    candidate is not None
                    and candidate in ChannelState.terminal_states()
                ):
                    terminal = candidate
            if terminal in RSS_SUPPRESSING_STATES or in_suppressed:
                continue
            if existing_label is not None:
                if existing_label and await self._redis.sadd(
                    'rss:youtube:names', existing_label.lower(),
                ):
                    repaired += 1
            elif awaiting_first_full_scrape(
                fields['state'],
                fields['successful_scrapes'],
                fields['last_attempt_at'],
            ):
                continue
            else:
                label: str | None = (
                    map_handle
                    or fields['handle']
                    or fields['name']
                )
                if not label:
                    continue
                await self._write_rss_seed(
                    member[2:], label, options,
                )
                repaired += 1
            if budget is not None and repaired >= budget:
                break
        return repaired

    async def _repair_rss_suppress(
        self,
        options: RepairOptions,
        counts: dict[str, int],
    ) -> int:
        repaired: int = 0
        state: ChannelState
        for state in sorted(
            RSS_SUPPRESSING_STATES,
            key=lambda item: item.value,
        ):
            member: str
            record: dict[str, Any]
            async for member, record in self._queue.iter_parked(
                state, page_size=self._batch_size,
            ):
                if not member.startswith('i:'):
                    continue
                channel_id: str = member[2:]
                if not _CHANNEL_ID_RE.match(channel_id):
                    continue
                changed: bool = await self._write_rss_suppressed(
                    channel_id, state, options,
                )
                if changed:
                    repaired += 1
                if self._budget_done(
                    repaired, counts, options,
                ):
                    return repaired
        return repaired

    async def _repair_meta_orphans(  # redis-only
        self,
        options: RepairOptions,
        counts: dict[str, int],
    ) -> int:
        repaired: int = 0
        async for member, meta in self._iter_meta_records():
            state: str | None = meta.get('state')
            if await self._channel_present(member):
                continue
            if (
                state == ChannelState.SCHEDULED.value
                and member.startswith('i:')
            ):
                channel_id: str = member[2:]
                if not _CHANNEL_ID_RE.match(channel_id):
                    continue
                if await self._schedule_channel(
                    channel_id,
                    reason='meta_scheduled_missing_zset',
                    options=options,
                ):
                    repaired += 1
            elif (
                state
                == ChannelState.PENDING_RESOLUTION.value
                and member.startswith('h:')
            ):
                score: float = self._score_for_member(
                    member,
                    options=options,
                    spread_seconds=(
                        DEFAULT_META_ORPHAN_SPREAD_SECONDS
                    ),
                )
                added: int = await self._redis.zadd(
                    self._queue._k_unresolved(),
                    {member: score},
                    nx=True,
                )
                if added:
                    repaired += 1
            if self._budget_done(repaired, counts, options):
                return repaired
        return repaired

    async def _repair_meta_cache(  # redis-only
        self,
        options: RepairOptions,
        counts: dict[str, int],
    ) -> int:
        repaired: int = 0
        for tier in range(self._queue.num_tiers):
            cursor: int = 0
            key: str = self._queue._k_scheduled(tier)
            while True:
                cursor, items = await self._redis.zscan(
                    key,
                    cursor=cursor,
                    count=self._batch_size,
                )
                for member, _score in items:
                    if await self._ensure_meta_state(
                        member,
                        ChannelState.SCHEDULED,
                        options,
                    ):
                        repaired += 1
                    if self._budget_done(
                        repaired, counts, options,
                    ):
                        return repaired
                if cursor == 0:
                    break
        cursor = 0
        while True:
            cursor, items = await self._redis.zscan(
                self._queue._k_unresolved(),
                cursor=cursor,
                count=self._batch_size,
            )
            for member, _score in items:
                if await self._ensure_meta_state(
                    member,
                    ChannelState.PENDING_RESOLUTION,
                    options,
                ):
                    repaired += 1
                if self._budget_done(repaired, counts, options):
                    return repaired
            if cursor == 0:
                break
        for state in ChannelState.terminal_states():
            cursor = 0
            while True:
                cursor, items = await self._redis.hscan(
                    self._queue._k_state(state),
                    cursor=cursor,
                    count=self._batch_size,
                )
                for member in items.keys():
                    if await self._ensure_meta_state(
                        member, state, options,
                    ):
                        repaired += 1
                    if self._budget_done(
                        repaired, counts, options,
                    ):
                        return repaired
                if cursor == 0:
                    break
        return repaired

    async def _repair_tier_placement(  # redis-only
        self,
        options: RepairOptions,
        counts: dict[str, int],
    ) -> int:
        repaired: int = 0
        for current_tier in range(self._queue.num_tiers):
            cursor: int = 0
            current_key: str = self._queue._k_scheduled(
                current_tier,
            )
            while True:
                cursor, items = await self._redis.zscan(
                    current_key,
                    cursor=cursor,
                    count=self._batch_size,
                )
                for member, score in items:
                    if not member.startswith('i:'):
                        continue
                    channel_id: str = member[2:]
                    raw: str | None = await self._redis.hget(
                        self._queue._k_tiers(), channel_id,
                    )
                    if raw is None:
                        continue
                    try:
                        desired_tier = int(raw)
                    except ValueError:
                        continue
                    if (
                        desired_tier == current_tier
                        or desired_tier < 0
                        or desired_tier >= self._queue.num_tiers
                    ):
                        continue
                    pipe: aioredis.client.Pipeline = (
                        self._redis.pipeline(transaction=True)
                    )
                    pipe.zrem(current_key, member)
                    pipe.zadd(
                        self._queue._k_scheduled(desired_tier),
                        {member: float(score)},
                    )
                    await pipe.execute()
                    repaired += 1
                    if self._budget_done(
                        repaired, counts, options,
                    ):
                        return repaired
                if cursor == 0:
                    break
        return repaired

    async def _repair_state_membership(  # redis-only
        self,
        options: RepairOptions,
        counts: dict[str, int],
    ) -> int:
        '''Remove active queue memberships for terminal members.

        Terminal hashes are the authority for stopped channels. A member
        found in both a terminal hash and a scheduled/unresolved zset is
        unsafe to scrape again, and also causes RSS/channel drift reports
        to balloon. This repair leaves the terminal hash intact, removes
        active zset memberships, and refreshes the meta cache to match
        the terminal state.
        '''
        repaired: int = 0
        scheduled_keys: list[str] = [
            self._queue._k_scheduled(t)
            for t in range(self._queue.num_tiers)
        ]
        active_keys: list[str] = [
            self._queue._k_unresolved(),
            *scheduled_keys,
        ]
        for state in ChannelState.terminal_states():
            cursor: int = 0
            state_key: str = self._queue._k_state(state)
            while True:
                cursor, items = await self._redis.hscan(
                    state_key,
                    cursor=cursor,
                    count=self._batch_size,
                )
                for member in items.keys():
                    pipe: aioredis.client.Pipeline = (
                        self._redis.pipeline(transaction=True)
                    )
                    for key in active_keys:
                        pipe.zrem(key, member)
                    results: list[object] = await pipe.execute()
                    removed: int = sum(int(r or 0) for r in results)
                    changed_meta: bool = await self._ensure_meta_state(
                        member, state, options,
                    )
                    if removed or changed_meta:
                        repaired += 1
                    if self._budget_done(
                        repaired, counts, options,
                    ):
                        return repaired
                if cursor == 0:
                    break
        return repaired

    def _budget_done(
        self,
        repaired_in_mode: int,
        prior_counts: dict[str, int],
        options: RepairOptions,
    ) -> bool:
        remaining = self._remaining_budget(
            prior_counts, options,
        )
        return (
            remaining is not None
            and repaired_in_mode >= remaining
        )

    async def _write_rss_seed(
        self,
        channel_id: str,
        label: str,
        options: RepairOptions,
    ) -> None:
        tier: int = self._default_rss_tier(options)
        score: float = self._score_for_member(
            f'rss:{channel_id}',
            options=options,
        )
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=True)
        )
        pipe.hset(KEY_RSS_CREATORS, channel_id, label)
        pipe.hset('rss:youtube:tiers', channel_id, str(tier))
        pipe.sadd('rss:youtube:names', label.lower())
        pipe.zadd(f'rss:youtube:queue:{tier}', {channel_id: score})
        pipe.hdel(KEY_RSS_SUPPRESSED, channel_id)
        await pipe.execute()

    async def _write_rss_suppressed(
        self,
        channel_id: str,
        state: ChannelState,
        options: RepairOptions,
    ) -> bool:
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        pipe.hexists(KEY_RSS_SUPPRESSED, channel_id)
        pipe.hexists(KEY_RSS_CREATORS, channel_id)
        pipe.hget(KEY_RSS_CREATORS, channel_id)
        exists_suppressed, exists_creator, label = (
            await pipe.execute()
        )
        changed: bool = bool(
            not exists_suppressed or exists_creator
        )
        record: str = json.dumps({
            'state': state.value,
            'source': options.source,
            'ts': int(time.time()),
        })
        pipe = self._redis.pipeline(transaction=True)
        pipe.hset(KEY_RSS_SUPPRESSED, channel_id, record)
        pipe.hdel(KEY_RSS_CREATORS, channel_id)
        pipe.hdel('rss:youtube:tiers', channel_id)
        if label:
            pipe.srem('rss:youtube:names', label.lower())
        for tier in options.rss_queue_tiers:
            pipe.zrem(f'rss:youtube:queue:{tier}', channel_id)
        await pipe.execute()
        return changed

    async def _ensure_meta_state(  # redis-only
        self,
        member: str,
        state: ChannelState,
        options: RepairOptions,
    ) -> bool:
        meta_key: str = self._queue._k_meta(member)
        current: str | None = await self._redis.hget(
            meta_key, 'state',
        )
        mapping: dict[str, str] = {
            'state': state.value,
            'source': options.source,
            'reconciled_at': str(int(time.time())),
        }
        if member.startswith('i:'):
            mapping['channel_id'] = member[2:]
        elif member.startswith('h:'):
            mapping['handle'] = member[2:]
        if current == state.value:
            return False
        await self._redis.hset(meta_key, mapping=mapping)
        return True

    async def _iter_meta_records(self):  # redis-only
        async for key in self._redis.scan_iter(
            match=f'{self._queue._k_meta("")}*',
            count=self._batch_size,
        ):
            member: str = key.removeprefix(
                self._queue._k_meta(''),
            )
            meta: dict[str, str] = await self._redis.hgetall(
                key,
            )
            yield member, meta
