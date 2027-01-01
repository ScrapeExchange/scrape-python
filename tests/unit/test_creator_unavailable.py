'''Soft and hard unavailable creators: queue, breaker and requeueing.'''

import os
import tempfile
import time
import unittest
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
from prometheus_client import REGISTRY
from pydantic import ValidationError

from scrape_exchange.creator_queue import (
    HARD_UNAVAILABLE,
    SOFT_UNAVAILABLE,
    MissResult,
    RedisCreatorQueue,
    TierConfig,
)
from scrape_exchange.creator_unavailable import (
    CreatorUnavailableSettings,
    build_breaker,
    record_miss,
)
from scrape_exchange.instagram.instagram_creator import (
    InstagramProfileUnavailableError,
)
from scrape_exchange.queue_admin import (
    ImportReport,
    InstagramCreatorQueueAdapter,
    TikTokCreatorQueueAdapter,
    TwitchCreatorQueueAdapter,
)
from scrape_exchange.unavailable_breaker import UnavailableBreaker
from tests.unit.test_tt_creator_scrape import _raw_user
from tests.unit.test_tt_creator_scrape import _settings as _tiktok_settings
from tools import ig_creator_scrape as ig_tool
from tools import tt_creator_scrape as tt_tool

_TIERS: list[TierConfig] = [
    TierConfig(tier=1, min_subscribers=10_000, interval_hours=24),
    TierConfig(tier=2, min_subscribers=0, interval_hours=168),
]
DAY: float = 86400.0
WEEK: float = 604800.0
INTERVALS: list[float] = [DAY, WEEK]
NAME: str = 'example'


def _unavailable_settings(**values: Any) -> CreatorUnavailableSettings:
    return CreatorUnavailableSettings(
        _env_file=None, _cli_parse_args=[], **values,
    )


class QueueTestCase(unittest.IsolatedAsyncioTestCase):
    platform: str = 'tiktok'

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        with patch('scrape_exchange.creator_queue.redis_from_url',
                   return_value=self.redis):
            self.queue: RedisCreatorQueue = RedisCreatorQueue(
                'redis://fake', 'w', self.platform, key_namespace='scrape',
            )
        self.queue._tiers = _TIERS
        self.queue._key_queues = self.queue._build_queue_keys(_TIERS)

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    async def claim(self, name: str = NAME, claim: str = 'c') -> None:
        '''Queue *name* if it is new, then claim it as if it was due.'''
        await self.queue.schedule_if_absent(name, name, 0)
        claimed: list[tuple[str, str, float]] = await self.queue.claim_batch(
            1, 'w', claim_identity=claim, cutoff=time.time() + 90 * DAY,
        )
        self.assertEqual([item[0] for item in claimed], [name])

    async def miss(
        self, name: str = NAME, **values: Any,
    ) -> MissResult:
        await self.claim(name)
        return await self.queue.record_unavailable(
            name, 'c', INTERVALS, **values,
        )

    async def make_hard(self, name: str = NAME) -> None:
        for _ in range(3):
            result: MissResult = await self.miss(name)
        self.assertEqual(result.availability, HARD_UNAVAILABLE)

    async def state(self, name: str = NAME) -> dict[str, Any]:
        return await self.queue.get_scrape_state(name)

    async def shown(self, name: str = NAME) -> dict[str, Any]:
        record: dict[str, Any] | None = await self.queue.show_member(name)
        assert record is not None
        return record


class TestRecordUnavailable(QueueTestCase):
    async def test_soft_soft_hard(self) -> None:
        now: float = time.time()
        count: int
        delay: float
        for count, delay in ((1, DAY), (2, WEEK)):
            result: MissResult = await self.miss(error='gone')
            self.assertEqual(result, MissResult(
                SOFT_UNAVAILABLE, count=count, delay_seconds=delay,
            ))
            record: dict[str, Any] = await self.shown()
            self.assertEqual(record['state'], 'queued')
            self.assertEqual(record['availability'], SOFT_UNAVAILABLE)
            self.assertAlmostEqual(record['score'], now + delay, delta=30)
        first: str = (await self.state())['first_missed_at']

        result = await self.miss()
        self.assertEqual(result, MissResult(HARD_UNAVAILABLE, count=3))
        record = await self.shown()
        self.assertEqual(record['state'], HARD_UNAVAILABLE)
        self.assertEqual(record['queue_state'], 'removed')
        state: dict[str, Any] = await self.state()
        self.assertEqual(state['first_missed_at'], first)
        self.assertIn('hard_unavailable_at', state)
        self.assertEqual(await self.queue.claim_owner(NAME), None)

    async def test_hard_creator_stays_out(self) -> None:
        await self.make_hard()
        await self.queue.scan_and_recover_orphans(recover=True)
        self.assertFalse(await self.queue.schedule_if_absent(NAME, NAME, 9))
        self.assertEqual(await self.queue.queue_size(), 0)

    async def test_held_back_then_hard(self) -> None:
        await self.miss()
        await self.miss()
        result: MissResult = await self.miss(allow_hard=False)
        self.assertEqual(result, MissResult(
            SOFT_UNAVAILABLE, count=3, delay_seconds=WEEK, held_back=True,
        ))
        self.assertEqual((await self.shown())['state'], 'queued')
        self.assertEqual(
            (await self.miss()).availability, HARD_UNAVAILABLE,
        )

    async def test_jitter_only_adds_time(self) -> None:
        index: int
        for index in range(20):
            result: MissResult = await self.miss(
                f'u{index}', jitter_fraction=0.25,
            )
            assert result.delay_seconds is not None
            self.assertGreaterEqual(result.delay_seconds, DAY)
            self.assertLessEqual(result.delay_seconds, DAY * 1.25)

    async def test_late_result_changes_nothing(self) -> None:
        await self.miss()
        await self.miss()
        await self.claim(claim='new')
        before: dict[str, Any] = await self.state()
        result: MissResult = await self.queue.record_unavailable(
            NAME, 'old', INTERVALS,
        )
        self.assertEqual(result, MissResult(None))
        self.assertEqual(await self.state(), before)
        self.assertEqual(await self.queue.claim_owner(NAME), 'new')
        self.assertFalse(await self.queue.is_excluded(NAME))

    async def test_requeue_during_a_scrape_wins(self) -> None:
        await self.miss()
        await self.miss()
        await self.claim()
        await self.queue.requeue(NAME)
        result: MissResult = await self.queue.record_unavailable(
            NAME, 'c', INTERVALS,
        )
        self.assertIsNone(result.availability)
        self.assertEqual((await self.shown())['state'], 'queued')
        self.assertEqual((await self.state())['unavailable_count'], 0)

    async def test_other_failure_neither_counts_nor_resets(self) -> None:
        await self.miss()
        await self.claim()
        await self.queue.record_scrape_failure(
            NAME, status='rate_limit', error='blocked',
        )
        await self.queue.reschedule_in(NAME, 60)
        self.assertEqual((await self.miss()).count, 2)

    async def test_success_clears_misses(self) -> None:
        await self.miss(evidence={'user_id': '7'})
        await self.claim()
        await self.queue.record_scrape_success(NAME, follower_count=1)
        await self.queue.release(NAME)
        state: dict[str, Any] = await self.state()
        self.assertNotIn('availability', state)
        self.assertNotIn('first_missed_at', state)
        self.assertEqual(state['user_id'], '7')
        self.assertEqual((await self.miss()).count, 1)

    async def test_old_and_broken_records_start_again(self) -> None:
        raw: str
        for raw in (
            '{"scrape_status":"unavailable","unavailable_count":2}',
            '{"availability":"soft_unavailable","unavailable_count":"2"}',
            '{"availability":"soft_unavailable","unavailable_count":-4}',
            'not json', '[]',
        ):
            with self.subTest(raw=raw):
                await self.redis.hset(
                    self.queue._key_creator_state, NAME, raw,
                )
                self.assertEqual((await self.miss()).count, 1)

    async def test_forget_only_touches_creators_with_misses(self) -> None:
        await self.miss()
        await self.queue.forget_unavailable(NAME)
        self.assertEqual(
            await self.redis.hlen(self.queue._key_creator_state), 0,
        )
        await self.queue.record_scrape_success('other', follower_count=5)
        await self.queue.forget_unavailable('other')
        self.assertEqual(
            (await self.state('other'))['last_follower_count'], 5,
        )


class TestBreakerDecision(QueueTestCase):
    def breaker(self, missing: int) -> UnavailableBreaker:
        breaker: UnavailableBreaker = build_breaker(
            _unavailable_settings(), 'tiktok', 'w',
        )
        for _ in range(missing):
            breaker.record(previously_scraped=False, unavailable=True)
        return breaker

    async def record(self, breaker: UnavailableBreaker) -> MissResult:
        await self.claim()
        return await record_miss(
            self.queue, NAME, 'c', _unavailable_settings(), 'tiktok',
            breaker=breaker, previously_scraped=False, jitter_fraction=0,
            error='gone', worker_id='w',
        )

    def counted(self, state: str) -> float:
        return REGISTRY.get_sample_value(
            'creator_unavailable_total',
            {'platform': 'tiktok', 'state': state},
        ) or 0

    async def test_miss_that_opens_the_breaker_is_held_back(self) -> None:
        await self.miss()
        await self.miss()
        breaker: UnavailableBreaker = self.breaker(missing=49)
        self.assertFalse(breaker.is_open)
        held: float = self.counted('held_back')
        self.assertTrue((await self.record(breaker)).held_back)
        self.assertTrue(breaker.is_open)
        self.assertEqual(self.counted('held_back'), held + 1)
        self.assertEqual(REGISTRY.get_sample_value(
            'creator_unavailable_breaker_open',
            {'platform': 'tiktok', 'worker_id': 'w'},
        ), 1)

    async def test_closed_breaker_lets_third_miss_through(self) -> None:
        await self.miss()
        await self.miss()
        hard: float = self.counted(HARD_UNAVAILABLE)
        result: MissResult = await self.record(self.breaker(missing=0))
        self.assertEqual(result.availability, HARD_UNAVAILABLE)
        self.assertEqual(self.counted(HARD_UNAVAILABLE), hard + 1)

    def test_settings_are_validated(self) -> None:
        values: dict[str, Any]
        for values in (
            {'creator_unavailable_retry_intervals': ''},
            {'creator_unavailable_retry_intervals': '60,x'},
            {'creator_unavailable_retry_intervals': '60,0'},
            {'creator_unavailable_retry_intervals': 'nan'},
            {'creator_unavailable_breaker_window': 10},
        ):
            with self.subTest(values=values), self.assertRaises(
                ValidationError,
            ):
                _unavailable_settings(**values)


class TestOperator(QueueTestCase):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.adapter: TikTokCreatorQueueAdapter = TikTokCreatorQueueAdapter(
            self.queue, _TIERS,
        )

    async def set_hard_at(self, name: str, when: datetime) -> None:
        await self.make_hard(name)
        with patch.object(
            self.queue, '_utc_now_iso', return_value=when.isoformat(),
        ):
            await self.queue.requeue(name)
            await self.make_hard(name)

    async def test_requeue_by_name_gives_three_new_tries(self) -> None:
        await self.make_hard()
        self.assertEqual(await self.adapter.rescrape([NAME]), 1)
        record: dict[str, Any] = await self.shown()
        self.assertEqual(record['state'], 'queued')
        self.assertIsNone(record['availability'])
        self.assertEqual((await self.miss()).count, 1)

    async def test_requeue_by_period_limit_and_dry_run(self) -> None:
        day: datetime = datetime(2027, 1, 10, tzinfo=UTC)
        index: int
        for index in range(4):
            await self.set_hard_at(f'u{index}', day + timedelta(days=index))
        await self.queue.exclude('by-hand')
        period: dict[str, datetime] = {
            'since': day + timedelta(days=1),
            'until': day + timedelta(days=2),
        }
        self.assertEqual(await self.adapter.rescrape_hard_unavailable(
            **period, dry_run=True,
        ), 2)
        self.assertEqual(await self.queue.queue_size(), 0)
        before: float = time.time()
        self.assertEqual(await self.adapter.rescrape_hard_unavailable(
            **period, spread_seconds=100,
        ), 2)
        for index in (1, 2):
            score: float = (await self.shown(f'u{index}'))['score']
            self.assertGreaterEqual(score, before)
            self.assertLessEqual(score, time.time() + 100)
        self.assertEqual(
            await self.adapter.rescrape_hard_unavailable(limit=1), 1,
        )
        self.assertEqual(await self.adapter.rescrape_hard_unavailable(), 1)
        self.assertEqual(await self.queue.queue_size(), 4)
        self.assertTrue(await self.queue.is_excluded('by-hand'))

    async def test_removed_by_hand_is_not_requeued_by_state(self) -> None:
        await self.make_hard()
        await self.adapter.remove(NAME)
        self.assertEqual((await self.shown())['state'], 'removed')
        self.assertEqual(await self.adapter.rescrape_hard_unavailable(), 0)

    async def test_counts_keep_states_apart(self) -> None:
        await self.make_hard('hard')
        await self.miss('soft')
        await self.adapter.add([('gone', 0)])
        await self.adapter.remove('gone')
        self.assertEqual(await self.adapter.count_by_state(), {
            'queued': 1, 'claimed': 0, 'removed': 1,
            HARD_UNAVAILABLE: 1, SOFT_UNAVAILABLE: 1,
        })

    async def import_names(self, *names: str, force: bool) -> ImportReport:
        with tempfile.TemporaryDirectory() as directory:
            path: str = os.path.join(directory, 'names.txt')
            with open(path, 'w') as file:
                file.write('\n'.join(names))
            return await self.adapter.import_members(path, force=force)

    async def test_import_restores_only_with_force(self) -> None:
        adapter: TikTokCreatorQueueAdapter
        for adapter in (
            self.adapter, InstagramCreatorQueueAdapter(self.queue, _TIERS),
        ):
            with self.subTest(adapter=type(adapter).__name__):
                self.adapter = adapter
                await self.make_hard()
                report: ImportReport = await self.import_names(
                    NAME, 'new', 'new', force=False,
                )
                self.assertEqual(
                    (report.added, report.duplicates, report.excluded),
                    (1, 1, 1),
                )
                self.assertEqual(
                    (await self.shown())['state'], HARD_UNAVAILABLE,
                )
                report = await self.import_names(NAME, force=True)
                self.assertEqual(report.added, 1)
                self.assertEqual((await self.shown())['state'], 'queued')
                self.assertEqual(
                    (await self.state())['unavailable_count'], 0,
                )
                await self.queue.discard_member('new')

    async def test_rebind_is_for_twitch(self) -> None:
        await self.miss(evidence={'user_id': '7'})
        with self.assertRaises(ValueError):
            await self.adapter.rescrape_rebind([NAME])
        twitch: TwitchCreatorQueueAdapter = TwitchCreatorQueueAdapter(
            self.queue, _TIERS,
        )
        await twitch.rescrape([NAME])
        self.assertEqual((await self.state())['user_id'], '7')
        self.assertEqual(await twitch.rescrape_rebind([NAME]), 1)
        self.assertNotIn('user_id', await self.state())


class TestTikTokScraper(QueueTestCase):
    '''The scraper against a real queue.'''

    async def scrape(
        self, detail: dict, breaker: UnavailableBreaker | None = None,
        known: bool = False,
    ) -> str | None:
        await self.claim()
        maps: MagicMock = MagicMock()
        maps.username_to_user_id.contains = AsyncMock(return_value=known)
        maps.username_to_user_id.put = AsyncMock()
        maps.user_id_to_username.put = AsyncMock()

        async def fetch(*args: Any) -> Any:
            return tt_tool._creator_from_detail(detail, NAME)

        with patch.object(tt_tool, 'save_scrape', AsyncMock()):
            return await tt_tool._process_creator(
                NAME, 'http://localhost:1', MagicMock(scrape=fetch),
                self.queue, None, MagicMock(), _tiktok_settings(), 'w', 'ip',
                maps, 'c', breaker,
            )

    async def test_banned_account_goes_hard_and_page_returning_clears(
        self,
    ) -> None:
        banned: dict = {'statusCode': 10221}
        self.assertEqual(await self.scrape(banned), 'unavailable')
        self.assertEqual(await self.scrape(banned), 'unavailable')
        self.assertIsNone(await self.scrape(_raw_user(NAME)))
        self.assertEqual(
            await self.redis.hlen(self.queue._key_creator_state), 0,
        )
        for _ in range(3):
            await self.scrape(banned)
        self.assertEqual((await self.shown())['state'], HARD_UNAVAILABLE)

    async def test_restricted_account_never_leaves_the_queue(self) -> None:
        for _ in range(5):
            self.assertEqual(
                await self.scrape({'statusCode': 209002}), 'restricted',
            )
        record: dict[str, Any] = await self.shown()
        self.assertEqual(record['state'], 'queued')
        self.assertIsNone(record['availability'])

    async def test_breaker_sees_all_outcomes(self) -> None:
        breaker: UnavailableBreaker = build_breaker(
            _unavailable_settings(), 'tiktok', 'w',
        )
        await self.scrape({'statusCode': 10221}, breaker, known=True)
        await self.scrape({'statusCode': 209002}, breaker, known=False)
        await self.scrape(_raw_user(NAME), breaker, known=True)
        self.assertEqual(list(breaker._all), [True, False, False])
        self.assertEqual(list(breaker._known), [True, False])


class TestInstagramScraper(QueueTestCase):
    platform: str = 'instagram'

    async def test_missing_profile_goes_hard(self) -> None:
        settings: ig_tool.CreatorSettings = ig_tool.CreatorSettings(
            _env_file=None, _cli_parse_args=[],
        )
        breaker: UnavailableBreaker = build_breaker(
            settings, 'instagram', 'w',
        )
        state: str
        for state in ('queued', 'queued', HARD_UNAVAILABLE):
            await self.claim()
            with patch.object(
                ig_tool, '_fetch_profile_data',
                AsyncMock(side_effect=InstagramProfileUnavailableError(NAME)),
            ):
                self.assertEqual(await ig_tool._process_creator(
                    NAME, 'http://localhost:1', MagicMock(), self.queue,
                    MagicMock(), settings, 'w', 'ip', 'c', breaker,
                ), 'unavailable')
            self.assertEqual((await self.shown())['state'], state)
        self.assertEqual((await self.state())['unavailable_count'], 3)


if __name__ == '__main__':
    unittest.main()
