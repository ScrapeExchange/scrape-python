'''Redis creator queue scheduling, polling and recovery for OnlyFans.'''

import asyncio
import logging
import tempfile
import time
import unittest
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
from pydantic import ValidationError

from scrape_exchange.creator_queue import RedisCreatorQueue
from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.onlyfans.onlyfans_browser import (
    ProfileBlockedError,
    ProfileUnavailableError,
)
from scrape_exchange.onlyfans.onlyfans_creator import extract_profile
from scrape_exchange.onlyfans.settings import OnlyFansScraperSettings
from scrape_exchange.onlyfans.unavailable_breaker import UnavailableBreaker
from scrape_exchange.queue_admin import OperatorQueue, get_adapter
from tests.unit.test_onlyfans_creator import account_id, public_profile
from tools.of_creator_scrape import (
    _retry_creator,
    build_queue,
    process_queued_creator,
    queue_worker,
)
from tests.unit._fake_freshness import (
    fake_freshness,
    published,
    version_of,
)


class TestOnlyFansQueue(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.directory: tempfile.TemporaryDirectory[str] = (
            tempfile.TemporaryDirectory()
        )
        self.settings: OnlyFansScraperSettings = OnlyFansScraperSettings(
            _env_file=None, _cli_parse_args=[],
            redis_dsn='redis://localhost', proxies_env=None, proxy_files=None,
            creator_data_directory=self.directory.name,
            creator_priority_queues='1:100,24:0',
            creator_retry_interval_seconds=300,
        )
        with patch('scrape_exchange.creator_queue.redis_from_url',
                   return_value=self.redis):
            self.queue: RedisCreatorQueue = build_queue(self.settings, 'test')
        self.fm: AssetFileManagement = AssetFileManagement(self.directory.name)
        self.context: MagicMock = MagicMock()
        self.limiter: MagicMock = MagicMock()
        self.owner: str = 'test:task-1'
        # Freeze the worker's monotonic clock so sleep lengths are exact;
        # individual tests patch it again to simulate elapsed time.
        clock_patch = patch(
            'tools.of_creator_scrape.monotonic', return_value=1000.0,
        )
        clock_patch.start()
        self.addCleanup(clock_patch.stop)

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()
        self.directory.cleanup()

    async def claim(self, weight: int = 0) -> None:
        await self.queue.add_member('example', 'example', weight)
        claimed: list[tuple[str, str, float]] = await self.queue.claim_batch(
            1, self.owner,
        )
        self.assertEqual(claimed[0][0], 'example')

    async def process(self, **values: Any) -> str:
        with patch('tools.of_creator_scrape.fetch_profile', AsyncMock(
            return_value=extract_profile(public_profile(**values), 'example'),
        )):
            return await process_queued_creator(
                'example', self.context, self.queue, self.fm, self.settings,
                self.limiter, 'http://localhost:8888', self.owner,
            )

    async def test_scrape_time_is_published(self) -> None:
        index_redis: Any = fake_freshness(self)
        await self.claim()
        self.assertEqual(await self.process(), 'scraped')
        record: dict[str, Any] = await self.fm.read_file(
            'onlyfans-creatorid-123.json.br',
        )
        self.assertEqual(await published(index_redis), {
            'fresh:1:onlyfans:creator:123': version_of(record),
        })

    async def test_success_reschedules_by_likes_not_fans(self) -> None:
        await self.claim()
        before: float = time.time()
        self.assertEqual(await self.process(
            favoritedCount=100, subscribersCount=0,
        ), 'scraped')
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['tier'], 1)
        self.assertGreaterEqual(record['score'], before + 3600)
        self.assertLess(record['score'], time.time() + 3601)
        self.assertEqual(await self.queue.claim_batch(1, 'other'), [])
        saved: dict[str, Any] = await self.fm.read_file(
            'onlyfans-creatorid-123.json.br',
        )
        self.assertEqual(saved['like_count'], 100)
        state: dict[str, Any] = await self.queue.get_scrape_state('example')
        self.assertEqual(state['last_like_count'], 100)
        self.assertNotIn('last_follower_count', state)

    async def test_zero_likes_moves_to_catch_all_despite_many_fans(
        self,
    ) -> None:
        await self.claim(100)
        before: float = time.time()
        await self.process(favoritedCount=0, subscribersCount=1000000)
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['tier'], 2)
        self.assertGreaterEqual(record['score'], before + 86400)

    async def test_unknown_likes_preserve_tier_and_previous_observation(
        self,
    ) -> None:
        await self.claim(100)
        await self.queue.record_scrape_success(
            'example', follower_count=None, evidence={'last_like_count': 123},
        )
        await self.process(favoritedCount=None)
        self.assertEqual(await self.queue.get_tier('example'), 1)
        self.assertEqual((await self.queue.get_scrape_state('example'))[
            'last_like_count'
        ], 123)

    async def test_failed_scrape_is_retained_for_retry_without_output(
        self,
    ) -> None:
        await self.claim()
        before: float = time.time()
        with patch('tools.of_creator_scrape.fetch_profile', AsyncMock(
            side_effect=ProfileBlockedError('blocked'),
        )):
            outcome: str = await process_queued_creator(
                'example', self.context, self.queue, self.fm, self.settings,
                self.limiter, None, self.owner,
            )
        self.assertEqual(outcome, 'rate_limit')
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertGreaterEqual(record['score'], before + 301)
        self.assertEqual(list(Path(self.directory.name).glob('*.json.br')), [])

    async def seed_unavailable_count(self, count: int) -> None:
        await self.queue.record_scrape_failure(
            'example', status='unavailable', error='seed',
            evidence={'unavailable_count': count},
        )

    async def fail_with(
        self, exc: BaseException, claim: bool = True,
        settings: OnlyFansScraperSettings | None = None,
        breaker: UnavailableBreaker | None = None,
    ) -> str:
        if claim:
            await self.claim()
        with patch('tools.of_creator_scrape.fetch_profile', AsyncMock(
            side_effect=exc,
        )):
            return await process_queued_creator(
                'example', self.context, self.queue, self.fm,
                settings or self.settings, self.limiter, None, self.owner,
                breaker=breaker,
            )

    async def scrape_state(self) -> dict[str, Any]:
        return await self.queue.get_scrape_state('example')

    async def reclaim(self) -> None:
        await self.queue.reschedule('example')
        claimed: list[tuple[str, str, float]] = await self.queue.claim_batch(
            1, self.owner,
        )
        self.assertEqual(claimed[0][0], 'example')

    async def test_first_and_second_404_reschedule_about_a_day_out(
        self,
    ) -> None:
        now: float = time.time()
        self.assertEqual(
            await self.fail_with(ProfileUnavailableError('gone')),
            'unavailable',
        )
        self.assertEqual((await self.scrape_state())['unavailable_count'], 1)
        await self.reclaim()
        self.assertEqual(
            await self.fail_with(ProfileUnavailableError('gone'), False),
            'unavailable',
        )
        state: dict[str, Any] = await self.scrape_state()
        self.assertEqual(state['unavailable_count'], 2)
        self.assertEqual(state['scrape_status'], 'unavailable')
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['state'], 'queued')
        self.assertGreaterEqual(record['score'], now + 64800)
        self.assertLessEqual(record['score'], time.time() + 108000)

    async def test_third_404_excludes_and_resets_count(self) -> None:
        await self.claim()
        await self.seed_unavailable_count(2)
        self.assertEqual(
            await self.fail_with(ProfileUnavailableError('gone'), False),
            'unavailable_removed',
        )
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['state'], 'removed')
        state: dict[str, Any] = await self.scrape_state()
        self.assertEqual(state['unavailable_count'], 0)
        self.assertEqual(state['scrape_status'], 'unavailable')

    async def test_excluded_creator_survives_orphan_recovery(self) -> None:
        await self.claim()
        await self.seed_unavailable_count(2)
        await self.fail_with(ProfileUnavailableError('gone'), False)
        await self.queue.scan_and_recover_orphans_with_fleet_lock()
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['state'], 'removed')
        self.assertEqual(await self.queue.claim_batch(1, 'x'), [])

    async def test_rescrape_after_removal_gives_fresh_window(self) -> None:
        await self.claim()
        await self.seed_unavailable_count(2)
        await self.fail_with(ProfileUnavailableError('gone'), False)
        await self.reclaim()
        self.assertEqual(
            await self.fail_with(ProfileUnavailableError('gone'), False),
            'unavailable',
        )
        self.assertEqual((await self.scrape_state())['unavailable_count'], 1)
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['state'], 'queued')

    async def test_removal_blocked_defers(self) -> None:
        await self.claim()
        await self.seed_unavailable_count(2)
        outcome: str = await _retry_creator(
            'example', self.queue, self.settings, self.owner,
            ProfileUnavailableError('gone'), removal_allowed=False,
        )
        self.assertEqual(outcome, 'unavailable_deferred')
        self.assertEqual((await self.scrape_state())['unavailable_count'], 3)
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['state'], 'queued')

    async def test_other_failure_resets_streak(self) -> None:
        await self.claim()
        await self.seed_unavailable_count(2)
        now: float = time.time()
        self.assertEqual(
            await self.fail_with(RuntimeError('boom'), False), 'failed',
        )
        self.assertEqual((await self.scrape_state())['unavailable_count'], 0)
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertGreaterEqual(record['score'], now + 225)
        self.assertLessEqual(record['score'], time.time() + 375)

    async def test_connectivity_failure_logs_at_debug(self) -> None:
        await self.claim()
        with self.assertLogs('tools.of_creator_scrape', 'DEBUG') as logs:
            await _retry_creator(
                'example', self.queue, self.settings, self.owner,
                TimeoutError(),
            )
        self.assertEqual(
            [record.levelno for record in logs.records], [logging.DEBUG],
        )

    async def test_non_connectivity_failure_logs_at_warning(self) -> None:
        await self.claim()
        with self.assertLogs('tools.of_creator_scrape', 'DEBUG') as logs:
            await _retry_creator(
                'example', self.queue, self.settings, self.owner,
                ValueError('No public profile response received'),
            )
        self.assertEqual(
            [record.levelno for record in logs.records], [logging.WARNING],
        )

    async def test_rate_limit_due_strictly_after_worker_wake(self) -> None:
        settings: OnlyFansScraperSettings = self.settings.model_copy(
            update={'creator_retry_jitter_fraction': 0.0},
        )
        await self.claim()
        await self.seed_unavailable_count(1)
        now: float = time.time()
        self.assertEqual(
            await self.fail_with(
                ProfileBlockedError('blocked'), False, settings,
            ),
            'rate_limit',
        )
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertGreaterEqual(record['score'], now + 301)
        self.assertEqual((await self.scrape_state())['unavailable_count'], 0)

    async def test_claim_lost_before_retry_leaves_state(self) -> None:
        await self.claim()

        async def fetch(*args: Any) -> Any:
            await self.redis.hset(
                'scrape:onlyfans:claims', 'example', 'replacement',
            )
            raise ProfileUnavailableError('gone')

        with patch('tools.of_creator_scrape.fetch_profile', fetch):
            outcome: str = await process_queued_creator(
                'example', self.context, self.queue, self.fm, self.settings,
                self.limiter, None, self.owner,
            )
        self.assertEqual(outcome, 'claim_lost')
        self.assertNotIn('unavailable_count', await self.scrape_state())
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertNotEqual(record['state'], 'removed')

    def breaker(
        self, known_ok: int = 0, known_404: int = 0, new_404: int = 0,
    ) -> UnavailableBreaker:
        breaker: UnavailableBreaker = UnavailableBreaker(
            window=200, min_samples=50, threshold=0.2,
            overall_threshold=0.8, worker_id='test',
        )
        for _ in range(known_ok):
            breaker.record(previously_scraped=True, unavailable=False)
        for _ in range(known_404):
            breaker.record(previously_scraped=True, unavailable=True)
        for _ in range(new_404):
            breaker.record(previously_scraped=False, unavailable=True)
        return breaker

    async def test_open_breaker_defers_third_404(self) -> None:
        breaker: UnavailableBreaker = self.breaker(new_404=50)
        self.assertTrue(breaker.is_open)
        await self.claim()
        await self.seed_unavailable_count(2)
        self.assertEqual(await self.fail_with(
            ProfileUnavailableError('gone'), False, breaker=breaker,
        ), 'unavailable_deferred')
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['state'], 'queued')

    async def test_restore_while_open_counts_from_one(self) -> None:
        breaker: UnavailableBreaker = self.breaker(new_404=50)
        self.assertEqual(await self.fail_with(
            ProfileUnavailableError('gone'), breaker=breaker,
        ), 'unavailable')
        self.assertEqual((await self.scrape_state())['unavailable_count'], 1)

    async def test_third_miss_that_opens_breaker_is_deferred(self) -> None:
        breaker: UnavailableBreaker = self.breaker(known_ok=39, known_404=10)
        self.assertFalse(breaker.is_open)
        await self.claim()
        await self.queue.record_scrape_success('example', follower_count=None)
        await self.seed_unavailable_count(2)
        self.assertEqual(await self.fail_with(
            ProfileUnavailableError('gone'), False, breaker=breaker,
        ), 'unavailable_deferred')
        self.assertTrue(breaker.is_open)
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['state'], 'queued')

    async def test_previously_scraped_flag_comes_from_prior_state(
        self,
    ) -> None:
        never: UnavailableBreaker = self.breaker()
        await self.fail_with(ProfileUnavailableError('gone'), breaker=never)
        self.assertEqual(len(never._known), 0)
        self.assertEqual(len(never._all), 1)
        await self.reclaim()
        await self.queue.record_scrape_success('example', follower_count=None)
        before: UnavailableBreaker = self.breaker()
        await self.fail_with(
            ProfileUnavailableError('gone'), False, breaker=before,
        )
        self.assertEqual(list(before._known), [True])

    async def test_success_is_recorded_in_breaker(self) -> None:
        breaker: UnavailableBreaker = self.breaker()
        await self.claim()
        with patch('tools.of_creator_scrape.fetch_profile', AsyncMock(
            return_value=extract_profile(public_profile(), 'example'),
        )):
            self.assertEqual(await process_queued_creator(
                'example', self.context, self.queue, self.fm, self.settings,
                self.limiter, None, self.owner, breaker=breaker,
            ), 'scraped')
        self.assertEqual(list(breaker._all), [False])

    async def test_lost_claim_does_not_write_or_reschedule(self) -> None:
        await self.claim()
        await self.redis.hset(
            'scrape:onlyfans:claims', 'example', 'another-owner',
        )
        self.assertEqual(await self.process(), 'claim_lost')
        self.assertEqual(await self.redis.hget(
            'scrape:onlyfans:claims', 'example',
        ), 'another-owner')
        self.assertEqual(await self.queue.queue_size(), 0)
        self.assertEqual(list(Path(self.directory.name).glob('*.json.br')), [])

    async def test_claim_lost_during_scrape_does_not_overwrite_new_owner(
        self,
    ) -> None:
        await self.claim()

        async def fetch(*args: Any) -> Any:
            await self.redis.hset(
                'scrape:onlyfans:claims', 'example', 'replacement',
            )
            return extract_profile(public_profile(), 'example')

        with patch('tools.of_creator_scrape.fetch_profile', fetch):
            outcome: str = await process_queued_creator(
                'example', self.context, self.queue, self.fm, self.settings,
                self.limiter, None, self.owner,
            )
        self.assertEqual(outcome, 'claim_lost')
        self.assertEqual(await self.queue.queue_size(), 0)
        self.assertEqual(list(Path(self.directory.name).glob('*.json.br')), [])

    async def test_worker_saves_due_creator_then_waits_for_future_work(
        self,
    ) -> None:
        await self.queue.add_member('example', 'example', 0)
        proxies: list[str | None] = []

        @asynccontextmanager
        async def browser(
            proxy: str | None, settings: OnlyFansScraperSettings,
        ) -> AsyncIterator[MagicMock]:
            proxies.append(proxy)
            yield self.context

        delay: AsyncMock = AsyncMock(side_effect=asyncio.CancelledError)
        fetch: AsyncMock = AsyncMock(return_value=extract_profile(
            public_profile(favoritedCount=100), 'example',
        ))
        with (
            patch('tools.of_creator_scrape.anonymous_browser', browser),
            patch('tools.of_creator_scrape.fetch_profile', fetch),
            patch('tools.of_creator_scrape.sleep', delay),
            self.assertRaises(asyncio.CancelledError),
        ):
            await queue_worker(
                ['http://localhost:8888'], self.queue, self.fm,
                self.settings, self.limiter, self.owner,
            )
        self.assertEqual(proxies, ['http://localhost:8888'])
        self.assertEqual(fetch.await_args.args[3], 'http://localhost:8888')
        self.assertEqual(delay.await_args.args, (60,))
        self.assertEqual(await self.queue.get_tier('example'), 1)
        self.assertEqual((await self.fm.read_file(
            'onlyfans-creatorid-123.json.br',
        ))['like_count'], 100)

    async def test_browser_startup_failure_retains_creator_for_retry(
        self,
    ) -> None:
        await self.queue.add_member('example', 'example', 0)
        before: float = time.time()
        startup_sleep: AsyncMock = AsyncMock(
            side_effect=asyncio.CancelledError,
        )
        with (
            patch('tools.of_creator_scrape.anonymous_browser',
                  side_effect=RuntimeError('browser failed')),
            patch('tools.of_creator_scrape.sleep', startup_sleep),
            self.assertRaises(asyncio.CancelledError),
        ):
            await queue_worker(
                [None], self.queue, self.fm, self.settings, self.limiter,
                self.owner,
            )
        self.assertEqual(startup_sleep.await_args.args, (300,))
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['state'], 'queued')
        self.assertGreaterEqual(record['score'], before + 301)

    async def test_browser_startup_is_not_cancelled_at_its_deadline(
        self,
    ) -> None:
        '''anonymous_browser enforces browser_timeout_seconds through
        Playwright; the worker's own timeout is only a safety net with
        a margin, so it does not cancel launch mid-flight.'''
        await self.queue.add_member('example', 'example', 0)
        cancelled: list[bool] = []
        settings: OnlyFansScraperSettings = self.settings.model_copy(
            update={'browser_timeout_seconds': 0.05},
        )

        @asynccontextmanager
        async def slow_browser(
            proxy: str | None, settings: OnlyFansScraperSettings,
        ) -> AsyncIterator[MagicMock]:
            try:
                await asyncio.sleep(0.1)
            except asyncio.CancelledError:
                cancelled.append(True)
                raise
            raise TimeoutError('Playwright launch timeout')
            yield self.context

        with (
            patch('tools.of_creator_scrape.anonymous_browser', slow_browser),
            patch('tools.of_creator_scrape.sleep',
                  AsyncMock(side_effect=asyncio.CancelledError)),
            self.assertRaises(asyncio.CancelledError),
        ):
            await queue_worker(
                [None], self.queue, self.fm, settings, self.limiter,
                self.owner,
            )
        self.assertEqual(cancelled, [])

    async def advance(self, seconds: float) -> None:
        '''Simulate time passing: move every queued score earlier.'''
        key: str
        for key in self.queue._key_queues:
            members: list[tuple[str, float]] = await self.redis.zrange(
                key, 0, -1, withscores=True,
            )
            if members:
                await self.redis.zadd(key, {
                    member: score - seconds for member, score in members
                })

    def browser_factory(
        self, failures: list[bool],
    ) -> Any:
        '''Browser fake: pops *failures*; True means start-up fails.'''
        @asynccontextmanager
        async def browser(
            proxy: str | None, settings: OnlyFansScraperSettings,
        ) -> AsyncIterator[MagicMock]:
            if failures and failures.pop(0):
                raise RuntimeError('browser failed')
            yield self.context

        return browser

    def fetch_by_name(self, errors: dict[str, BaseException]) -> Any:
        async def fetch(
            context: Any, username: str, *args: Any, **kwargs: Any,
        ) -> Any:
            if username in errors:
                raise errors[username]
            return extract_profile(
                public_profile(
                    favoritedCount=100, username=username,
                    id=account_id(username),
                ),
                username,
            )

        return fetch

    def stopping_sleep(
        self, delays: list[float], stop_after: int,
        advance: bool = False,
    ) -> Any:
        async def sleep(delay: float) -> None:
            delays.append(delay)
            if advance:
                await self.advance(delay)
            if len(delays) >= stop_after:
                raise asyncio.CancelledError

        return sleep

    async def run_worker(
        self, proxies: list[str | None], browser: Any, fetch: Any,
        sleep: Any, settings: OnlyFansScraperSettings | None = None,
    ) -> None:
        with (
            patch('tools.of_creator_scrape.anonymous_browser', browser),
            patch('tools.of_creator_scrape.fetch_profile', fetch),
            patch('tools.of_creator_scrape.sleep', sleep),
            self.assertRaises(asyncio.CancelledError),
        ):
            await queue_worker(
                proxies, self.queue, self.fm, settings or self.settings,
                self.limiter, self.owner,
            )

    def scraped(self, username: str) -> bool:
        path: Path = self.fm.storage_path(
            self.fm.base_dir,
            f'onlyfans-creatorid-{account_id(username)}.json.br',
        )
        return path.exists()

    async def test_startup_backoff_doubles_and_caps(self) -> None:
        name: str
        for name in ('c1', 'c2', 'c3', 'c4', 'c5', 'c6'):
            await self.queue.add_member(name, name, 100)
        delays: list[float] = []
        await self.run_worker(
            [None], self.browser_factory([True] * 10), self.fetch_by_name({}),
            self.stopping_sleep(delays, 5),
        )
        self.assertEqual(delays, [300, 600, 1200, 1200, 1200])

    async def test_startup_backoff_resets_after_success(self) -> None:
        name: str
        for name in ('c1', 'c2', 'c3'):
            await self.queue.add_member(name, name, 100)
        delays: list[float] = []
        await self.run_worker(
            ['http://localhost:8001', 'http://localhost:8002'],
            self.browser_factory([True, False, True]),
            self.fetch_by_name({}), self.stopping_sleep(delays, 3),
        )
        self.assertEqual(delays[:2], [300, 300])

    async def test_startup_failure_keeps_unavailable_count(self) -> None:
        await self.queue.add_member('example', 'example', 0)
        await self.seed_unavailable_count(2)
        delays: list[float] = []
        await self.run_worker(
            [None], self.browser_factory([True]), self.fetch_by_name({}),
            self.stopping_sleep(delays, 1),
        )
        self.assertEqual((await self.scrape_state())['unavailable_count'], 2)
        record: dict[str, Any] = await self.queue.show_member('example')
        self.assertEqual(record['state'], 'queued')

    async def test_startup_retry_is_due_after_backoff(self) -> None:
        name: str
        for name in ('c1', 'c2', 'c3', 'c4'):
            await self.queue.add_member(name, name, 100)
        checked: list[bool] = []

        async def sleep(delay: float) -> None:
            states: list[tuple[str, dict[str, Any]]] = [
                (n, await self.queue.get_scrape_state(n))
                for n in ('c1', 'c2', 'c3', 'c4')
            ]
            latest: str = max(
                (pair for pair in states
                 if pair[1].get('last_attempt_at')),
                key=lambda pair: pair[1]['last_attempt_at'],
            )[0]
            record: dict[str, Any] = await self.queue.show_member(latest)
            checked.append(record['score'] > time.time() + delay)
            if len(checked) == 4:
                raise asyncio.CancelledError

        await self.run_worker(
            [None], self.browser_factory([True] * 10), self.fetch_by_name({}),
            sleep,
        )
        self.assertEqual(checked, [True, True, True, True])

    async def test_other_creator_claimed_first_after_startup_recovers(
        self,
    ) -> None:
        settings: OnlyFansScraperSettings = self.settings.model_copy(
            update={'creator_retry_jitter_fraction': 0.0},
        )
        await self.queue.add_member('first', 'first', 100)
        await self.queue.add_member('second', 'second', 0)
        delays: list[float] = []
        await self.run_worker(
            [None], self.browser_factory([True, False]),
            self.fetch_by_name({}),
            self.stopping_sleep(delays, 2, advance=True), settings,
        )
        self.assertTrue(self.scraped('second'))
        self.assertFalse(self.scraped('first'))

    async def test_processing_exception_does_not_trigger_startup_backoff(
        self,
    ) -> None:
        await self.queue.add_member('example', 'example', 0)
        delays: list[float] = []
        with (
            patch('tools.of_creator_scrape.process_queued_creator',
                  AsyncMock(side_effect=RuntimeError('redis down'))),
            patch('tools.of_creator_scrape._retry_creator',
                  AsyncMock()) as retry,
        ):
            await self.run_worker(
                [None], self.browser_factory([]), self.fetch_by_name({}),
                self.stopping_sleep(delays, 1),
            )
        retry.assert_not_called()
        self.assertEqual(delays, [300])
        self.assertEqual(
            await self.redis.hget('scrape:onlyfans:claims', 'example'),
            self.owner,
        )

    async def test_failed_creator_does_not_pause_worker(self) -> None:
        await self.queue.add_member('bad', 'bad', 100)
        await self.queue.add_member('good', 'good', 100)
        delays: list[float] = []
        await self.run_worker(
            [None], self.browser_factory([]),
            self.fetch_by_name({'bad': RuntimeError('boom')}),
            self.stopping_sleep(delays, 1),
        )
        self.assertTrue(self.scraped('good'))
        self.assertEqual(delays, [60])

    async def test_unavailable_tier1_creator_does_not_block_queue(
        self,
    ) -> None:
        name: str
        for name in ('gone', 'a', 'b', 'c'):
            await self.queue.add_member(name, name, 100)
        delays: list[float] = []
        now: float = time.time()
        await self.run_worker(
            [None], self.browser_factory([]),
            self.fetch_by_name({'gone': ProfileUnavailableError('gone')}),
            self.stopping_sleep(delays, 1),
        )
        self.assertEqual(delays, [60])
        for name in ('a', 'b', 'c'):
            self.assertTrue(self.scraped(name), name)
        record: dict[str, Any] = await self.queue.show_member('gone')
        self.assertEqual(record['state'], 'queued')
        self.assertGreaterEqual(record['score'], now + 64800)

    async def test_rate_limit_still_pauses_worker(self) -> None:
        await self.queue.add_member('example', 'example', 0)
        delays: list[float] = []
        await self.run_worker(
            [None], self.browser_factory([]),
            self.fetch_by_name({'example': ProfileBlockedError('blocked')}),
            self.stopping_sleep(delays, 1),
        )
        self.assertEqual(delays, [300])

    async def test_rate_limit_sleep_subtracts_browser_close_time(
        self,
    ) -> None:
        await self.queue.add_member('example', 'example', 0)
        clock: list[float] = [1000.0]

        @asynccontextmanager
        async def slow_close_browser(
            proxy: str | None, settings: OnlyFansScraperSettings,
        ) -> AsyncIterator[MagicMock]:
            try:
                yield self.context
            finally:
                clock[0] += 5.0

        delays: list[float] = []
        with patch('tools.of_creator_scrape.monotonic',
                   lambda: clock[0]):
            await self.run_worker(
                [None], slow_close_browser,
                self.fetch_by_name(
                    {'example': ProfileBlockedError('blocked')},
                ),
                self.stopping_sleep(delays, 1),
            )
        self.assertEqual(delays, [295.0])

    async def test_disk_error_pauses_worker_and_keeps_claim(self) -> None:
        await self.queue.add_member('example', 'example', 0)
        delays: list[float] = []
        with patch('tools.of_creator_scrape.save_creator',
                   AsyncMock(side_effect=OSError('disk full'))):
            await self.run_worker(
                [None], self.browser_factory([]), self.fetch_by_name({}),
                self.stopping_sleep(delays, 1),
            )
        self.assertEqual(delays, [300])
        self.assertEqual(
            await self.redis.hget('scrape:onlyfans:claims', 'example'),
            self.owner,
        )
        self.assertNotEqual(
            (await self.scrape_state()).get('scrape_status'), 'failed',
        )

    async def test_consecutive_failures_back_off_like_startup(self) -> None:
        name: str
        for name in ('c1', 'c2', 'c3', 'c4', 'c5'):
            await self.queue.add_member(name, name, 100)
        delays: list[float] = []
        errors: dict[str, BaseException] = {
            name: RuntimeError('proxy down')
            for name in ('c1', 'c2', 'c3', 'c4', 'c5')
        }
        await self.run_worker(
            [None], self.browser_factory([]), self.fetch_by_name(errors),
            self.stopping_sleep(delays, 4),
        )
        self.assertEqual(delays, [300, 600, 1200, 60])

    async def test_success_resets_consecutive_failure_backoff(self) -> None:
        name: str
        for name in ('c1', 'c2', 'c3', 'c4', 'c5', 'c6', 'c7'):
            await self.queue.add_member(name, name, 100)
        delays: list[float] = []
        errors: dict[str, BaseException] = {
            name: RuntimeError('proxy down')
            for name in ('c1', 'c2', 'c3', 'c5', 'c6', 'c7')
        }
        await self.run_worker(
            [None], self.browser_factory([]), self.fetch_by_name(errors),
            self.stopping_sleep(delays, 2),
        )
        self.assertEqual(delays, [300, 300])

    async def test_expired_claim_can_be_recovered(self) -> None:
        await self.claim()
        await self.redis.hdel('scrape:onlyfans:claims', 'example')
        await self.queue.scan_and_recover_orphans_with_fleet_lock()
        claimed: list[tuple[str, str, float]] = await self.queue.claim_batch(
            1, 'replacement',
        )
        self.assertEqual(claimed[0][0], 'example')

    async def test_cancelled_scrape_leaves_claim_for_recovery(self) -> None:
        await self.claim()
        started: asyncio.Event = asyncio.Event()

        async def fetch(*args: Any, **kwargs: Any) -> None:
            started.set()
            await asyncio.Event().wait()

        with patch('tools.of_creator_scrape.fetch_profile', fetch):
            task: asyncio.Task[str] = asyncio.create_task(
                process_queued_creator(
                    'example', self.context, self.queue, self.fm,
                    self.settings, self.limiter, None, self.owner,
                ),
            )
            await asyncio.wait_for(started.wait(), timeout=5)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual(
            await self.redis.hget('scrape:onlyfans:claims', 'example'),
            self.owner,
        )
        self.assertEqual(
            list(Path(self.directory.name).glob('*.json.br')), [],
        )
        await self.redis.hdel('scrape:onlyfans:claims', 'example')
        await self.queue.scan_and_recover_orphans_with_fleet_lock()
        claimed: list[tuple[str, str, float]] = await self.queue.claim_batch(
            1, 'replacement',
        )
        self.assertEqual(claimed[0][0], 'example')

    async def test_no_due_work_polls_every_sixty_seconds_without_browser(
        self,
    ) -> None:
        await self.queue.add_member('example', 'example', 0)
        await self.queue.reschedule_in('example', 3600)
        delays: list[float] = []

        async def sleep(delay: float) -> None:
            delays.append(delay)
            if len(delays) == 2:
                raise asyncio.CancelledError

        with (
            patch('tools.of_creator_scrape.sleep', sleep),
            patch('tools.of_creator_scrape.anonymous_browser') as browser,
            self.assertRaises(asyncio.CancelledError),
        ):
            await queue_worker(
                [None], self.queue, self.fm, self.settings, self.limiter,
                self.owner,
            )
        self.assertEqual(delays, [60, 60])
        browser.assert_not_called()

    async def test_operator_and_scraper_use_same_namespace_and_like_tiers(
        self,
    ) -> None:
        settings: SimpleNamespace = SimpleNamespace(
            redis_dsn='redis://localhost', worker_id='operator',
            onlyfans_creator_priority_queues='1:100,24:0',
        )
        with patch('scrape_exchange.creator_queue.redis_from_url',
                   return_value=self.redis):
            adapter: OperatorQueue = get_adapter(
                'onlyfans', 'creator', settings,
            )
        self.assertEqual(await adapter.add([('@Example', 100)]), 1)
        self.assertEqual((await adapter.show('@Example'))['tier'], 1)
        claimed: list[tuple[str, str, float]] = await self.queue.claim_batch(
            1, self.owner,
        )
        self.assertEqual(claimed[0][0], 'example')
        self.assertTrue(all(
            key.startswith('scrape:onlyfans:')
            for key in await self.redis.keys('*')
        ))


class TestOnlyFansQueueSettings(unittest.TestCase):
    def test_rejects_invalid_tiers_and_short_claim_lifetime(self) -> None:
        changes: dict[str, Any]
        for changes in (
            {'creator_priority_queues': '1:100'},
            {'creator_priority_queues': '0:100,24:0'},
            {'creator_priority_queues': 'nan:100,24:0'},
            {'creator_priority_queues': '1:0,24:100'},
            {'creator_claim_ttl_seconds': 90},
            {'creator_unavailable_breaker_window': 10,
             'creator_unavailable_breaker_min_samples': 11},
            {'creator_unavailable_breaker_threshold': 1.0},
            {'creator_unavailable_breaker_overall_threshold': 0.0},
        ):
            with self.subTest(changes=changes), self.assertRaises(
                ValidationError,
            ):
                OnlyFansScraperSettings(
                    _env_file=None, _cli_parse_args=[], **changes,
                )
