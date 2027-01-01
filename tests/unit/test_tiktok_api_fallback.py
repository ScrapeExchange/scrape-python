'''Unit tests for the TikTok API lookup of restricted creators.'''

import asyncio
import os
import tempfile
import unittest
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.rate_limiter import RateLimitWaitExceeded
from scrape_exchange.tiktok import tiktok_api_fallback as module
from scrape_exchange.tiktok.tiktok_api_fallback import (
    ApiFallback,
    ApiFallbackError,
    FallbackOutcome,
)
from scrape_exchange.tiktok.tiktok_metrics import API_FALLBACK_TOTAL
from scrape_exchange.tiktok.tiktok_response_validation import (
    ResponseOutcome,
    TikTokResponseValidationError,
)
from scrape_exchange.tiktok.tiktok_types import TikTokCallType
from tests.unit.test_tt_creator_scrape import _raw_user, _settings
from tools import tt_creator_scrape as tool

PROXY: str = 'http://reserved:8080'
HTTP_PROXY: str = 'http://p1:8080'


class FakeBrowser:
    '''Answers from a list; an asyncio.Event means "hang until set".'''

    def __init__(self, answers: list[Any]) -> None:
        self.answers: list[Any] = answers
        self.asked: list[str] = []
        self.closed: int = 0

    async def fetch(self, username: str) -> tuple[int | None, dict]:
        self.asked.append(username)
        answer: Any = self.answers.pop(0)
        if isinstance(answer, asyncio.Event):
            await answer.wait()
            answer = {'statusCode': 10202}
        if isinstance(answer, Exception):
            raise answer
        return 200, answer

    async def close(self) -> None:
        self.closed += 1


def _count(outcome: str) -> float:
    return API_FALLBACK_TOTAL.labels(
        platform='tiktok', scraper='test', outcome=outcome,
        worker_id='0',
    )._value.get()


class FallbackTestCase(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.limiter: MagicMock = MagicMock()
        self.limiter.acquire = AsyncMock(return_value=PROXY)
        self.browsers: list[FakeBrowser] = []
        self.opened: int = 0

    def fallback(
        self, *browsers: Any, max_age_seconds: float = 0.0,
    ) -> ApiFallback:
        '''A lookup whose launches return *browsers* in turn.'''
        launches: list[Any] = list(browsers)

        async def open_browser() -> FakeBrowser:
            self.opened += 1
            launch: Any = launches.pop(0)
            if isinstance(launch, Exception):
                raise launch
            if isinstance(launch, tuple):
                event, launch = launch
                await event.wait()
            self.browsers.append(launch)
            return launch

        result: ApiFallback = ApiFallback(
            PROXY, self.limiter, open_browser, tool._creator_from_detail,
            platform='tiktok', scraper_label='test', worker_id='0',
            max_age_seconds=max_age_seconds,
        )
        self.addAsyncCleanup(result.close)
        return result

    async def outcome(
        self, fallback: ApiFallback, name: str = 'a',
        seconds: float = 60.0,
    ) -> FallbackOutcome:
        with self.assertRaises(ApiFallbackError) as ctx:
            await fallback.lookup(name, seconds)
        return ctx.exception.result


class TestAnswers(FallbackTestCase):

    async def test_success_reuses_the_browser(self) -> None:
        browser: FakeBrowser = FakeBrowser(
            [_raw_user('a', followers=5), _raw_user('b', followers=6)],
        )
        fallback: ApiFallback = self.fallback(browser)
        before: float = _count('success')
        self.assertEqual(
            (await fallback.lookup('a', 60)).follower_count, 5,
        )
        self.assertEqual((await fallback.lookup('b', 60)).username, 'b')
        self.assertEqual(self.opened, 1)
        self.assertEqual(_count('success') - before, 2)
        self.assertEqual(
            [call.args[0] for call in self.limiter.acquire.mock_calls],
            [
                TikTokCallType.BOOTSTRAP, TikTokCallType.CREATOR_API,
                TikTokCallType.CREATOR_API,
            ],
        )
        for call in self.limiter.acquire.mock_calls:
            self.assertEqual(call.kwargs['proxy'], PROXY)

    async def test_private_account_is_a_profile(self) -> None:
        body: dict = _raw_user('a', followers=5)
        body['statusCode'] = 10222
        body['userInfo']['user']['privateAccount'] = True
        creator: Any = await self.fallback(
            FakeBrowser([body]),
        ).lookup('a', 60)
        self.assertTrue(creator.private_account)
        self.assertEqual(creator.follower_count, 5)

    async def test_gone_account_is_a_miss(self) -> None:
        for status in (10221, 10202):
            browser: FakeBrowser = FakeBrowser(
                [{'statusCode': status, 'status_code': 0}],
            )
            fallback: ApiFallback = self.fallback(browser)
            before: float = _count('missing')
            with self.assertRaises(TikTokResponseValidationError) as ctx:
                await fallback.lookup('a', 60)
            self.assertIs(ctx.exception.outcome, ResponseOutcome.FINAL)
            self.assertIn(f'status={status}', str(ctx.exception))
            self.assertEqual(len(browser.asked), 1)
            self.assertEqual(_count('missing') - before, 1)

    async def test_unusable_answers_are_tried_twice(self) -> None:
        no_count: dict = _raw_user('a', followers=5)
        for stats in ('stats', 'statsV2'):
            no_count['userInfo'].get(stats, {}).pop(
                'followerCount', None,
            )
        for body in (no_count, _raw_user('other', followers=5)):
            browser: FakeBrowser = FakeBrowser([body, body])
            self.assertIs(
                await self.outcome(self.fallback(browser)),
                FallbackOutcome.UNUSABLE,
            )
            self.assertEqual(len(browser.asked), 2)

    async def test_second_try_can_succeed(self) -> None:
        browser: FakeBrowser = FakeBrowser([
            RuntimeError('TikTok bot detection: empty response body'),
            _raw_user('a', followers=5),
        ])
        creator: Any = await self.fallback(browser).lookup('a', 60)
        self.assertEqual(creator.username, 'a')
        self.assertEqual(self.opened, 1)


class TestLimits(FallbackTestCase):

    async def test_fourth_lookup_is_refused_at_once(self) -> None:
        gate: asyncio.Event = asyncio.Event()
        fallback: ApiFallback = self.fallback(FakeBrowser(
            [gate, {'statusCode': 10202}, {'statusCode': 10202}],
        ))
        waiting: list[asyncio.Task] = [
            asyncio.create_task(fallback.lookup(name, 60))
            for name in 'abc'
        ]
        await asyncio.sleep(0.01)
        self.assertIs(
            await self.outcome(fallback, 'd'), FallbackOutcome.BUSY,
        )
        gate.set()
        results: list[Any] = await asyncio.gather(
            *waiting, return_exceptions=True,
        )
        self.assertEqual(
            [result.outcome for result in results],
            [ResponseOutcome.FINAL] * 3,
        )
        self.assertEqual(fallback._admitted, 0)

    async def test_no_time_left_sends_nothing(self) -> None:
        fallback: ApiFallback = self.fallback()
        self.assertIs(
            await self.outcome(fallback, seconds=-1),
            FallbackOutcome.TIMEOUT,
        )
        self.assertEqual(self.opened, 0)

    async def test_empty_bucket_is_not_a_failure(self) -> None:
        browser: FakeBrowser = FakeBrowser([])
        fallback: ApiFallback = self.fallback(browser)

        async def acquire(
            call_type: TikTokCallType, **kwargs: Any,
        ) -> None:
            if call_type is TikTokCallType.CREATOR_API:
                raise RateLimitWaitExceeded('creator', PROXY, 0, 1)

        self.limiter.acquire = acquire
        self.assertIs(
            await self.outcome(fallback), FallbackOutcome.TIMEOUT,
        )
        self.assertEqual(browser.asked, [])
        self.assertEqual(fallback._failures, 0)

    async def test_waiter_is_released_at_its_deadline(self) -> None:
        gate: asyncio.Event = asyncio.Event()
        browser: FakeBrowser = FakeBrowser(
            [gate, _raw_user('c', followers=5)],
        )
        fallback: ApiFallback = self.fallback(browser)
        first: asyncio.Task = asyncio.create_task(
            self.outcome(fallback, 'a', 0.05),
        )
        second: asyncio.Task = asyncio.create_task(
            self.outcome(fallback, 'b', 0.05),
        )
        self.assertIs(await first, FallbackOutcome.TIMEOUT)
        self.assertIs(await second, FallbackOutcome.TIMEOUT)
        gate.set()
        # 'b' expired while 'a' was running, so it is never asked.
        await fallback.lookup('c', 60)
        self.assertEqual(browser.asked, ['a', 'c'])

    async def test_late_answer_cannot_reach_the_next_lookup(
        self,
    ) -> None:
        stuck: FakeBrowser = FakeBrowser([asyncio.Event()])
        fresh: FakeBrowser = FakeBrowser([_raw_user('a', followers=5)])
        fallback: ApiFallback = self.fallback(stuck, fresh)
        with patch.object(module, 'REQUEST_TIMEOUT_SECONDS', 0.02):
            creator: Any = await fallback.lookup('a', 60)
        self.assertEqual(creator.username, 'a')
        self.assertEqual(stuck.closed, 1)

    async def test_old_browser_is_replaced(self) -> None:
        old: FakeBrowser = FakeBrowser([_raw_user('a', followers=5)])
        new: FakeBrowser = FakeBrowser([_raw_user('b', followers=5)])
        fallback: ApiFallback = self.fallback(
            old, new, max_age_seconds=0.01,
        )
        await fallback.lookup('a', 60)
        await asyncio.sleep(0.02)
        await fallback.lookup('b', 60)
        self.assertEqual((old.closed, new.closed), (1, 0))


class TestFailures(FallbackTestCase):

    async def test_late_launch_is_closed_not_used(self) -> None:
        gate: asyncio.Event = asyncio.Event()
        late: FakeBrowser = FakeBrowser([])
        fallback: ApiFallback = self.fallback(
            (gate, late), FakeBrowser([_raw_user('b', followers=5)]),
        )
        with patch.object(module, 'LAUNCH_TIMEOUT_SECONDS', 0.02):
            self.assertIs(
                await self.outcome(fallback),
                FallbackOutcome.BROWSER_DOWN,
            )
            # Still launching: the second try starts no other browser.
            self.assertEqual(self.opened, 1)
            gate.set()
            await asyncio.sleep(0.01)
            self.assertEqual(late.closed, 1)
            await fallback.lookup('b', 60)
        self.assertEqual(late.asked, [])

    async def test_cooldown_after_repeated_failures(self) -> None:
        fallback: ApiFallback = self.fallback(
            *[OSError('no browser')] * 20,
        )
        for _ in range(module.FAILURE_LIMIT):
            await self.outcome(fallback)
        opened: int = self.opened
        self.assertIs(
            await self.outcome(fallback), FallbackOutcome.BROWSER_DOWN,
        )
        self.assertEqual(self.opened, opened)
        first: float = fallback._cooldown_until
        fallback._cooldown_until = 0.0
        for _ in range(module.FAILURE_LIMIT):
            await self.outcome(fallback)
        self.assertAlmostEqual(
            fallback._cooldown_until - first,
            module.COOLDOWN_SECONDS, delta=5,
        )

    async def test_consumer_survives_an_unexpected_error(self) -> None:
        fallback: ApiFallback = self.fallback(
            FakeBrowser([_raw_user('b', followers=5)]),
        )
        self.limiter.acquire.side_effect = [
            ConnectionError('store down'), None, None,
        ]
        self.assertIs(
            await self.outcome(fallback), FallbackOutcome.BROWSER_DOWN,
        )
        await fallback.lookup('b', 60)

    async def test_close_ends_everything(self) -> None:
        idle: FakeBrowser = FakeBrowser([_raw_user('a', followers=5)])
        fallback: ApiFallback = self.fallback(idle)
        await fallback.lookup('a', 60)
        await fallback.close()
        self.assertEqual(idle.closed, 1)
        self.assertIs(
            await self.outcome(fallback), FallbackOutcome.BROWSER_DOWN,
        )
        launching: ApiFallback = self.fallback(
            (asyncio.Event(), FakeBrowser([])),
        )
        waiter: asyncio.Task = asyncio.create_task(
            self.outcome(launching, seconds=0.1),
        )
        await asyncio.sleep(0.01)
        await launching.close()
        self.assertTrue(launching._launch.cancelled())
        await waiter


class TestCreatorScraper(unittest.IsolatedAsyncioTestCase):

    def _fetcher(self, page: Any) -> tool.HttpCreatorFetcher:
        fallback: MagicMock = MagicMock()
        fallback.lookup = AsyncMock(return_value='profile')
        fallback.close = AsyncMock()
        fetcher: tool.HttpCreatorFetcher = tool.HttpCreatorFetcher(
            MagicMock(), '0', fallback,
        )
        fetcher._scrape_page = AsyncMock(side_effect=[page])
        return fetcher

    async def test_only_restricted_creators_are_looked_up(self) -> None:
        fetcher: tool.HttpCreatorFetcher = self._fetcher(
            tool.TikTokProfileResponseError({'statusCode': 209002}, ''),
        )
        self.assertEqual(
            await fetcher.scrape(HTTP_PROXY, 'a', _settings()),
            'profile',
        )
        name, seconds = fetcher._api_fallback.lookup.await_args.args
        self.assertEqual(name, 'a')
        self.assertAlmostEqual(seconds, 480, delta=1)
        fetcher = self._fetcher(
            tool.TikTokProfileResponseError({'statusCode': 10221}, ''),
        )
        with self.assertRaises(tool.TikTokProfileResponseError):
            await fetcher.scrape(HTTP_PROXY, 'a', _settings())
        fetcher._api_fallback.lookup.assert_not_awaited()
        await fetcher.close()
        fetcher._api_fallback.close.assert_awaited_once()

    async def test_no_answer_retries_after_a_day(self) -> None:
        queue: MagicMock = MagicMock()
        queue.release = AsyncMock()
        reason: str = await tool._handle_failure(
            ApiFallbackError(FallbackOutcome.BLOCKED), 'a', queue,
            _settings(),
        )
        # Not 'rate_limit', which would count against the HTTP proxy.
        self.assertEqual(reason, 'restricted')
        queue.release.assert_awaited_once_with(
            'a', delay_seconds=86400.0,
        )


class TestReservedProxy(unittest.TestCase):

    def _main(self, count: int, **env: str) -> tuple[Any, dict, str]:
        with tempfile.TemporaryDirectory() as folder:
            path: str = os.path.join(folder, 'proxies.txt')
            with open(path, 'w') as handle:
                handle.write('\n'.join(
                    f'http://p{i}:8080' for i in range(count)
                ))
            argv: list[str] = [
                'tt_creator_scrape.py',
                '--redis-dsn', 'redis://h:6379/0',
                '--tiktok-creator-data-dir', folder,
            ]
            with patch.dict(
                os.environ, {'PROXY_FILES': path, **env}, clear=True,
            ), patch.object(tool.sys, 'argv', argv), patch.object(
                tool, 'ScraperRunner',
            ) as runner:
                runner.return_value.run_sync.return_value = 0
                with self.assertRaises(SystemExit):
                    tool.main()
                flag: str = os.environ.get(
                    'TIKTOK_CREATOR_API_FALLBACK', '',
                )
        kwargs: dict = runner.call_args.kwargs
        return kwargs['settings'], kwargs, flag

    def test_uses_a_spare_proxy(self) -> None:
        settings, kwargs, _ = self._main(
            5, TIKTOK_CREATOR_API_FALLBACK='true',
            TIKTOK_CREATOR_CONCURRENCY='4',
        )
        self.assertEqual(kwargs['concurrency'], 4)
        self.assertEqual(len(settings.proxies), 4)
        self.assertNotIn(
            settings._api_fallback_proxy, settings.proxies,
        )
        self.assertTrue(kwargs['browser_tmpdir'])

    def test_off_by_default_or_when_it_cannot_run(self) -> None:
        on: dict[str, str] = {'TIKTOK_CREATOR_API_FALLBACK': 'true'}
        cases: list[tuple[int, dict[str, str]]] = [
            (5, {}),
            (1, on),
            (5, {**on, 'TIKTOK_CREATOR_FETCH_MODE': 'browser'}),
            (5, {**on, 'TIKTOK_CREATOR_NUM_PROCESSES': '2'}),
        ]
        for count, env in cases:
            with self.subTest(count=count, env=env):
                settings, _, flag = self._main(count, **env)
                self.assertIsNone(settings._api_fallback_proxy)
                self.assertEqual(len(settings.proxies), count)
                if 'TIKTOK_CREATOR_NUM_PROCESSES' in env:
                    self.assertEqual(flag, 'false')


if __name__ == '__main__':
    unittest.main()
