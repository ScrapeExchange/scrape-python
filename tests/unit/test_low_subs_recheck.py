'''
Re-check of channels parked in the ``low_subs`` state: selecting the
channels that are due and deciding what happens to each.
'''

import asyncio
import json
import unittest
from collections.abc import AsyncIterator
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis

from scrape_exchange.channel_scrape_queue import (
    LOW_SUBS_RELEASED_KEY,
    ChannelScrapeQueueSettings,
    ChannelState,
    RedisChannelScrapeQueue,
)
from scrape_exchange.youtube.low_subs_recheck import (
    BrowseResult,
    LowSubsEntry,
    RecheckAction,
    RecheckSummary,
    decide,
    effective_count,
    parse_low_subs_entries,
    recheck_low_subs_channels,
    select_due,
)
from scrape_exchange.youtube.low_subs_recheck import (
    forget_low_subs_released,
    read_low_subs_released,
)
from scrape_exchange.youtube.youtube_channel import YouTubeChannel
from scrape_exchange.youtube.rescrape import needs_migration_check

NOW: float = 1_000_000.0
DAY: float = 86400.0


def _settings() -> MagicMock:
    settings: MagicMock = MagicMock()
    settings.channel_min_subscribers = 100
    settings.channel_privacy_subscribers = 4000
    settings.channel_views_per_subscriber = 100
    return settings


def _entry(
    channel_id: str,
    subscriber_count: int | None,
    checked_at: float | None,
) -> LowSubsEntry:
    return LowSubsEntry(
        member=f'i:{channel_id}',
        channel_id=channel_id,
        subscriber_count=subscriber_count,
        view_count=None,
        checked_at=checked_at,
        record={},
    )


class TestSelection(unittest.TestCase):

    def test_parse_skips_handle_members(self) -> None:
        entries: list[LowSubsEntry] = parse_low_subs_entries([
            ('h:@x', {}),
            ('i:UCa', {'subscriber_count': '50'}),
        ])
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0].channel_id, 'UCa')
        self.assertEqual(entries[0].member, 'i:UCa')
        self.assertEqual(entries[0].subscriber_count, 50)

    def test_parse_bad_records(self) -> None:
        record: dict[str, object]
        for record in (
            {}, {'checked_at': 'soon'}, {'subscriber_count': 'n/a'},
        ):
            entries: list[LowSubsEntry] = parse_low_subs_entries(
                [('i:UCb', record)],
            )
            self.assertEqual(len(entries), 1, record)
            self.assertIsNone(entries[0].subscriber_count, record)
            self.assertIsNone(entries[0].checked_at, record)

    def test_parse_reads_views_and_checked_at(self) -> None:
        entries: list[LowSubsEntry] = parse_low_subs_entries([(
            'i:UCc',
            {'view_count': '1200', 'checked_at': 900000},
        )])
        self.assertEqual(entries[0].view_count, 1200)
        self.assertEqual(entries[0].checked_at, 900000.0)

    def test_select_skips_recent(self) -> None:
        recent: LowSubsEntry = _entry('UCa', 10, NOW - 10 * DAY)
        old: LowSubsEntry = _entry('UCb', 10, NOW - 31 * DAY)
        due: list[LowSubsEntry]
        skipped: int
        due, skipped = select_due(
            [recent, old], now=NOW, recheck_after_days=30, limit=None,
        )
        self.assertEqual(due, [old])
        self.assertEqual(skipped, 1)

    def test_select_order(self) -> None:
        checked: LowSubsEntry = _entry('UCa', 90, NOW - 40 * DAY)
        n20: LowSubsEntry = _entry('UCb', 20, None)
        unknown: LowSubsEntry = _entry('UCc', None, None)
        n80: LowSubsEntry = _entry('UCd', 80, None)
        due: list[LowSubsEntry]
        due, _ = select_due(
            [checked, n20, unknown, n80],
            now=NOW, recheck_after_days=30, limit=None,
        )
        self.assertEqual(due, [n80, n20, unknown, checked])

    def test_select_limit(self) -> None:
        n20: LowSubsEntry = _entry('UCb', 20, None)
        n80: LowSubsEntry = _entry('UCd', 80, None)
        n50: LowSubsEntry = _entry('UCe', 50, None)
        due: list[LowSubsEntry]
        due, _ = select_due(
            [n20, n80, n50], now=NOW, recheck_after_days=30, limit=2,
        )
        self.assertEqual(due, [n80, n50])


class TestDecide(unittest.TestCase):

    def test_effective_count(self) -> None:
        self.assertEqual(effective_count(None, 500), 500)
        self.assertEqual(effective_count(60, 500), 60)
        self.assertIsNone(effective_count(None, None))

    def test_decide(self) -> None:
        cases: list[tuple[int | None, int | None, bool, RecheckAction]] = [
            (150, None, False, RecheckAction.REQUEUE),
            (99, None, False, RecheckAction.STILL_TINY),
            (None, 10_000, False, RecheckAction.REQUEUE),
            (None, 9_999, False, RecheckAction.STILL_TINY),
            (None, None, False, RecheckAction.STILL_TINY),
            (5, None, True, RecheckAction.TOPIC),
        ]
        subs: int | None
        views: int | None
        topic: bool
        expected: RecheckAction
        for subs, views, topic, expected in cases:
            self.assertEqual(
                decide(subs, views, topic, _settings()), expected,
                (subs, views, topic),
            )


if __name__ == '__main__':
    unittest.main()


class TestReleaseSet(unittest.IsolatedAsyncioTestCase):
    '''The video scraper's read/forget of the low_subs release set.'''

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    async def test_read_returns_members(self) -> None:
        await self.redis.sadd(
            LOW_SUBS_RELEASED_KEY, 'UCa', 'UCb',
        )
        self.assertEqual(
            await read_low_subs_released(self.redis),
            {'UCa', 'UCb'},
        )

    async def test_forget_removes_one_member(self) -> None:
        await self.redis.sadd(
            LOW_SUBS_RELEASED_KEY, 'UCa', 'UCb',
        )
        await forget_low_subs_released(self.redis, 'UCa')
        self.assertEqual(
            await self.redis.smembers(LOW_SUBS_RELEASED_KEY),
            {'UCb'},
        )


class TestRecheckChannels(unittest.IsolatedAsyncioTestCase):
    '''The channel pass against a fakeredis-backed channel queue.'''

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.queue: RedisChannelScrapeQueue = RedisChannelScrapeQueue(
            self.redis, ChannelScrapeQueueSettings(),
        )
        self.fresh: dict[str, int | None] = {'subs': None, 'views': None}
        self.browse: AsyncMock = AsyncMock(
            return_value=BrowseResult(data={}, is_topic=False),
        )
        subs_patch = patch.object(
            YouTubeChannel, 'parse_subscriber_count_with_outcome',
            side_effect=lambda data: (self.fresh['subs'], 'found'),
        )
        views_patch = patch.object(
            YouTubeChannel, 'parse_view_count',
            side_effect=lambda data: self.fresh['views'],
        )
        subs_patch.start()
        views_patch.start()
        self.addCleanup(subs_patch.stop)
        self.addCleanup(views_patch.stop)

    async def _park(
        self, channel_id: str, subs: str = '50', **record: object,
    ) -> str:
        member: str = f'i:{channel_id}'
        await self.queue.mark(
            member, state=ChannelState.LOW_SUBS,
            extra={'subscriber_count': subs, **record},
        )
        return member

    async def _run(self, apply: bool = True) -> RecheckSummary:
        return await recheck_low_subs_channels(
            self.queue, _settings(), self.browse,
            apply=apply, now=NOW, recheck_after_days=30,
            limit=None, concurrency=4,
        )

    async def _record(self, member: str) -> dict:
        raw: str | None = await self.redis.hget(
            self.queue._k_state(ChannelState.LOW_SUBS), member,
        )
        return json.loads(raw)

    async def _snapshot(self) -> dict[str, object]:
        snapshot: dict[str, object] = {}
        key: str
        for key in await self.redis.keys('*'):
            kind: str = await self.redis.type(key)
            if kind == 'hash':
                snapshot[key] = await self.redis.hgetall(key)
            elif kind == 'zset':
                snapshot[key] = await self.redis.zrange(
                    key, 0, -1, withscores=True,
                )
            elif kind == 'set':
                snapshot[key] = await self.redis.smembers(key)
            else:
                snapshot[key] = (kind, await self.redis.dump(key))
        return snapshot

    async def test_filter_before_limit(self) -> None:
        '''Excluded entries are skipped and counted; an eligible entry
        behind them is still checked.'''
        await self._park('UCa', subs='80', checked_at=NOW - 40 * DAY)
        await self._park('UCb', subs='70', checked_at=NOW - 41 * DAY)
        await self._park('UCc', subs='10', checked_at=NOW - 42 * DAY)
        self.fresh['subs'] = 60
        seen: list[str] = []

        async def migration_filter(entry: LowSubsEntry) -> bool:
            seen.append(entry.channel_id)
            return entry.subscriber_count is not None and (
                entry.subscriber_count < 75
            )

        summary: RecheckSummary = await recheck_low_subs_channels(
            self.queue, _settings(), self.browse,
            apply=True, now=NOW, recheck_after_days=30,
            limit=1, concurrency=1,
            migration_filter=migration_filter,
        )
        self.assertEqual(summary.lookups, 2)
        self.assertEqual(summary.filtered, 1)
        self.assertEqual(summary.checked, 1)
        self.assertIsNotNone(self.browse.await_args)
        assert self.browse.await_args is not None
        self.assertEqual(self.browse.await_args.args, ('UCb',))

    async def test_all_filtered_batch_makes_no_mutations(self) -> None:
        await self._park('UCa', subs='80', checked_at=NOW - 40 * DAY)
        before: dict[str, object] = await self._snapshot()
        seen: list[str] = []

        async def migration_filter(entry: LowSubsEntry) -> bool:
            seen.append(entry.channel_id)
            return False

        summary: RecheckSummary = await recheck_low_subs_channels(
            self.queue, _settings(), self.browse,
            apply=False, now=NOW, recheck_after_days=30,
            limit=None, concurrency=1,
            migration_filter=migration_filter,
        )
        self.assertEqual(summary.checked, 0)
        self.assertEqual(summary.filtered, 1)
        self.assertEqual(summary.lookups, 1)
        self.browse.assert_not_awaited()
        self.assertEqual(await self._snapshot(), before)
        self.assertIn('filtered=1', summary.line(False))
        self.assertIn('lookups=1', summary.line(False))

    async def test_due_cutoff_applies_before_filter(self) -> None:
        await self._park(
            'UCrecent', subs='80', checked_at=NOW - 10.0,
        )
        await self._park('UCdue', subs='80', checked_at=NOW - 40 * DAY)
        seen: list[str] = []

        async def migration_filter(entry: LowSubsEntry) -> bool:
            seen.append(entry.channel_id)
            return True

        summary: RecheckSummary = await recheck_low_subs_channels(
            self.queue, _settings(), self.browse,
            apply=False, now=NOW, recheck_after_days=30,
            limit=None, concurrency=1,
            migration_filter=migration_filter,
        )
        self.assertEqual(seen, ['UCdue'])
        self.assertEqual(summary.not_due, 1)
        self.assertEqual(summary.lookups, 1)

    async def test_migration_spool_preserves_priority_and_ties(self) -> None:
        '''The migration pass re-reads its spool in priority order: never-checked first by descending
        count, unknown counts last, equal keys in scan order.'''
        scanned: list[tuple[str, dict[str, object]]] = [
            ('i:UCmid', {'subscriber_count': '50',
                         'checked_at': NOW - 40 * DAY}),
            ('i:UCtop', {'subscriber_count': '900'}),
            ('i:UChandle', {}),
            ('i:UCtieA', {'subscriber_count': '50'}),
            ('i:UCtieB', {'subscriber_count': '50'}),
            ('i:UCrecent', {'subscriber_count': '60',
                            'checked_at': NOW - 5 * DAY}),
            ('i:UCsmall', {'subscriber_count': '10',
                           'checked_at': NOW - 60 * DAY}),
        ]

        async def fake_iter(
            state: ChannelState, *, page_size: int = 1000,
        ) -> AsyncIterator[tuple[str, dict[str, object]]]:
            for member, record in scanned:
                yield member, record

        order: list[str] = []

        async def browse(channel_id: str) -> BrowseResult:
            order.append(channel_id)
            return BrowseResult(data={}, is_topic=False)

        async def migration_filter(entry: LowSubsEntry) -> bool:
            return True

        with patch.object(self.queue, 'iter_parked', fake_iter):
            summary: RecheckSummary = await recheck_low_subs_channels(
                self.queue, _settings(), browse,
                apply=False, now=NOW, recheck_after_days=30,
                limit=None, concurrency=1,
                migration_filter=migration_filter,
            )
        self.assertEqual(
            order,
            ['UCtop', 'UCtieA', 'UCtieB', 'UChandle', 'UCmid', 'UCsmall'],
        )
        self.assertEqual(summary.not_due, 1)
        self.assertEqual(summary.checked, 6)
        self.assertEqual(summary.lookups, 6)
        self.assertEqual(summary.filtered, 0)

    async def test_limit_counts_only_eligible(self) -> None:
        '''The limit counts entries the filter accepts: filtered
        leaders do not consume it, lookups stop once enough are
        eligible, and the not-due count stays unreported with a
        limit.'''
        await self._park('UClead1', subs='90', checked_at=NOW - 40 * DAY)
        await self._park('UClead2', subs='80', checked_at=NOW - 41 * DAY)
        await self._park('UCok1', subs='70', checked_at=NOW - 42 * DAY)
        await self._park('UCok2', subs='10', checked_at=NOW - 43 * DAY)
        await self._park('UCextra', subs='5', checked_at=NOW - 44 * DAY)
        await self._park('UCrecent', subs='60', checked_at=NOW - 5 * DAY)
        seen: list[str] = []

        async def migration_filter(entry: LowSubsEntry) -> bool:
            seen.append(entry.channel_id)
            return (
                entry.subscriber_count is not None
                and entry.subscriber_count < 75
            )

        summary: RecheckSummary = await recheck_low_subs_channels(
            self.queue, _settings(), self.browse,
            apply=False, now=NOW, recheck_after_days=30,
            limit=2, concurrency=1,
            migration_filter=migration_filter,
        )
        self.assertEqual(seen, ['UClead1', 'UClead2', 'UCok1', 'UCok2'])
        self.assertEqual(summary.lookups, 4)
        self.assertEqual(summary.filtered, 2)
        self.assertEqual(summary.checked, 2)
        self.assertEqual(summary.not_due, 0)
        browsed: list[str] = [
            call.args[0] for call in self.browse.await_args_list
        ]
        self.assertEqual(browsed, ['UCok1', 'UCok2'])

    async def test_unlimited_run_bounds_active_tasks(self) -> None:
        '''With no limit, the pass looks up and checks entries as
        slots free up: no more entries are looked up until a browse
        finishes, so at most ``concurrency`` tasks are ever active.'''
        for index in range(10):
            await self._park(f'UC{index:02d}', subs=str(10 + index))
        release: asyncio.Event = asyncio.Event()
        in_flight: int = 0
        max_in_flight: int = 0

        async def slow_browse(channel_id: str) -> BrowseResult:
            nonlocal in_flight, max_in_flight
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            await release.wait()
            in_flight -= 1
            return BrowseResult(data={}, is_topic=False)

        lookups: int = 0

        async def migration_filter(entry: LowSubsEntry) -> bool:
            nonlocal lookups
            lookups += 1
            return True

        task: asyncio.Task[RecheckSummary] = asyncio.create_task(
            recheck_low_subs_channels(
                self.queue, _settings(), slow_browse,
                apply=False, now=NOW, recheck_after_days=30,
                limit=None, concurrency=2,
                migration_filter=migration_filter,
            ),
        )
        for _ in range(200):
            if in_flight == 2:
                break
            await asyncio.sleep(0.01)
        self.assertEqual(in_flight, 2)
        self.assertEqual(lookups, 2)
        release.set()
        summary: RecheckSummary = await task
        self.assertEqual(summary.checked, 10)
        self.assertEqual(lookups, 10)
        self.assertEqual(max_in_flight, 2)

    async def test_cancellation_drains_active_browses(self) -> None:
        await self._park('UCa', subs='50')
        started = asyncio.Event()
        stopped = asyncio.Event()
        release = asyncio.Event()

        async def browse(channel_id: str) -> BrowseResult:
            started.set()
            try:
                await release.wait()
                return BrowseResult(data={}, is_topic=False)
            finally:
                stopped.set()

        async def migration_filter(entry: LowSubsEntry) -> bool:
            return True

        task = asyncio.create_task(recheck_low_subs_channels(
            self.queue, _settings(), browse,
            apply=True, now=NOW, recheck_after_days=30,
            limit=None, concurrency=1, migration_filter=migration_filter,
        ))
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(stopped.is_set())
        finally:
            release.set()

    async def test_dry_run_migration_writes_nothing(self) -> None:
        '''A filtered dry run counts lookups and decisions but writes
        nothing, even for a channel that would be re-queued.'''
        await self._park('UCa', subs='50', checked_at=NOW - 40 * DAY)
        await self._park('UCb', subs='60', checked_at=NOW - 41 * DAY)
        self.fresh['subs'] = 150
        before: dict[str, object] = await self._snapshot()

        async def migration_filter(entry: LowSubsEntry) -> bool:
            return (
                entry.subscriber_count is not None
                and entry.subscriber_count < 55
            )

        summary: RecheckSummary = await recheck_low_subs_channels(
            self.queue, _settings(), self.browse,
            apply=False, now=NOW, recheck_after_days=30,
            limit=None, concurrency=2,
            migration_filter=migration_filter,
        )
        self.assertEqual(summary.lookups, 2)
        self.assertEqual(summary.filtered, 1)
        self.assertEqual(summary.checked, 1)
        self.assertEqual(summary.requeued, 1)
        self.browse.assert_awaited_once_with('UCa')
        self.assertEqual(await self._snapshot(), before)
        self.assertIn('dry_run=true', summary.line(False))

    async def test_stored_count_requeues_for_week_without_browse(self) -> None:
        # A hard-coded 100,000 cutoff would reject this requeue.
        member: str = await self._park('UCa', subs='110000')
        await self.queue.set_meta(member, successful_scrapes='0')
        settings: MagicMock = _settings()
        settings.youtube_rescrape_min_subscribers = 120_000
        migration_filter = AsyncMock(return_value=False)
        summary: RecheckSummary = await recheck_low_subs_channels(
            self.queue, settings, self.browse,
            apply=True, now=NOW, recheck_after_days=30,
            limit=1, concurrency=1, migration_filter=migration_filter,
        )
        self.assertEqual(summary.requeued, 1)
        self.assertEqual(summary.checked, 0)
        migration_filter.assert_not_awaited()
        self.browse.assert_not_awaited()
        tier: int = self.queue.tier_for_sub_count(110_000)
        self.assertEqual(
            await self.redis.zscore(self.queue._k_scheduled(tier), member),
            NOW + 7 * DAY,
        )
        meta: dict[str, str] = await self.queue.get_meta(member)
        self.assertEqual(meta['successful_scrapes'], '0')
        self.assertTrue(needs_migration_check(
            meta, floor=settings.youtube_rescrape_min_subscribers,
        ))

    async def test_grown_channel_requeued(self) -> None:
        member: str = await self._park('UCa')
        self.fresh['subs'] = 150
        summary: RecheckSummary = await self._run()
        self.assertEqual(summary.requeued, 1)
        self.assertEqual(summary.checked, 1)
        self.assertNotEqual(
            await self.queue.get_state(member), ChannelState.LOW_SUBS,
        )
        meta: dict[str, str] = await self.queue.get_meta(member)
        self.assertEqual(meta['subscriber_count'], '150')
        self.assertTrue(
            await self.redis.sismember(LOW_SUBS_RELEASED_KEY, 'UCa'),
        )

    async def test_still_tiny_gets_checked_at(self) -> None:
        member: str = await self._park('UCa')
        self.fresh['subs'] = 60
        summary: RecheckSummary = await self._run()
        self.assertEqual(summary.still_tiny, 1)
        self.assertEqual(
            await self.queue.get_state(member), ChannelState.LOW_SUBS,
        )
        record: dict = await self._record(member)
        self.assertEqual(record['checked_at'], int(NOW))
        self.assertEqual(record['subscriber_count'], '60')
        self.assertFalse(
            await self.redis.sismember(LOW_SUBS_RELEASED_KEY, 'UCa'),
        )

    async def test_missing_fresh_count_uses_stored(self) -> None:
        member: str = await self._park('UCa')
        await self.queue.set_meta(member, subscriber_count='500')
        summary: RecheckSummary = await self._run()
        self.assertEqual(summary.requeued, 1)
        meta: dict[str, str] = await self.queue.get_meta(member)
        self.assertEqual(meta['subscriber_count'], '500')

    async def test_recent_skipped_no_browse(self) -> None:
        await self._park('UCa', checked_at=int(NOW - DAY))
        summary: RecheckSummary = await self._run()
        self.browse.assert_not_awaited()
        self.assertEqual(summary.not_due, 1)
        self.assertEqual(summary.checked, 0)

    async def test_browse_failure(self) -> None:
        member: str = await self._park('UCa')
        self.browse.side_effect = RuntimeError('blocked')
        summary: RecheckSummary = await self._run()
        self.assertEqual(summary.failed, 1)
        self.assertEqual(summary.checked, 1)
        self.assertEqual(
            await self.queue.get_state(member), ChannelState.LOW_SUBS,
        )
        record: dict = await self._record(member)
        self.assertEqual(record['checked_at'], int(NOW))

    async def test_topic_requeued_to_topic_tier(self) -> None:
        member: str = await self._park('UCa', subs='5')
        self.browse.return_value = BrowseResult(data={}, is_topic=True)
        summary: RecheckSummary = await self._run()
        self.assertEqual(summary.topic, 1)
        meta: dict[str, str] = await self.queue.get_meta(member)
        self.assertEqual(meta['topic'], '1')
        self.assertNotEqual(
            await self.queue.get_state(member), ChannelState.LOW_SUBS,
        )
        self.assertTrue(
            await self.redis.sismember(LOW_SUBS_RELEASED_KEY, 'UCa'),
        )

    async def test_dry_run_writes_nothing(self) -> None:
        await self._park('UCa')
        self.fresh['subs'] = 150
        before: dict[str, object] = await self._snapshot()
        summary: RecheckSummary = await self._run(apply=False)
        self.assertEqual(summary.requeued, 1)
        self.assertEqual(await self._snapshot(), before)

    def test_summary_line(self) -> None:
        summary: RecheckSummary = RecheckSummary(
            checked=2, requeued=1, still_tiny=1,
        )
        self.assertEqual(
            summary.line(apply=False),
            'recheck-low-subs: checked=2 requeued=1 topic=0 '
            'still_tiny=1 failed=0 not_due=0 filtered=0 lookups=0 '
            'dry_run=true',
        )
