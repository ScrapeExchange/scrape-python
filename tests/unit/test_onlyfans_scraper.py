'''Browser boundaries, proxy configuration and compressed output.'''

import asyncio
import json
import os
import tempfile
import unittest
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.redis_client import redis_slowdown_settings
from scrape_exchange.onlyfans.endpoints import PROFILE_BASE_URL
from scrape_exchange.onlyfans.onlyfans_browser import (
    ProfileBlockedError,
    ProfileUnavailableError,
    anonymous_browser,
    browser_proxy,
    fetch_profile,
)
from scrape_exchange.onlyfans.onlyfans_creator import (
    OnlyFansCreator,
    extract_profile,
)
from scrape_exchange.onlyfans.onlyfans_rate_limiter import (
    OnlyFansCallType,
    OnlyFansRateLimiter,
)
from scrape_exchange.onlyfans.settings import OnlyFansScraperSettings
from tests.unit.test_onlyfans_creator import account_id, public_profile
from tools.of_creator_scrape import (
    PREFIX_RANKINGS,
    USERNAME_PREFIXES,
    load_creators,
    save_creator,
    scrape_creators,
)
from tests.unit._fake_freshness import (
    fake_freshness,
    published,
    version_of,
)


def settings(**overrides: Any) -> OnlyFansScraperSettings:
    return OnlyFansScraperSettings(
        _env_file=None, _cli_parse_args=[], redis_dsn='',
        rate_limiter_state_dir='', proxy_files=None, proxies_env=None,
        **overrides,
    )


class TestOnlyFansSettings(unittest.TestCase):
    def test_existing_proxy_file_loader_and_cli(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path: Path = Path(directory) / 'proxies.txt'
            path.write_text('http://localhost:8888\nhttp://localhost:8889\n')
            with patch.dict('os.environ', {}, clear=True):
                config: OnlyFansScraperSettings = OnlyFansScraperSettings(
                    _env_file=None, _cli_parse_args=[
                        '--username', '@Example', '--proxy-files', str(path),
                        '--creator-rpm', '3',
                    ],
                )
            self.assertEqual(list(config.proxies), [
                'http://localhost:8888', 'http://localhost:8889',
            ])
            self.assertEqual(load_creators(config), ['example'])
            self.assertEqual(config.creator_rpm, 3)

    def test_proxy_credentials_go_to_browser_not_server_url(self) -> None:
        self.assertEqual(browser_proxy('http://u:p%40ss@localhost:8888'), {
            'server': 'http://localhost:8888',
            'username': 'u', 'password': 'p@ss',
        })
        self.assertIsNone(browser_proxy(None))
        with self.assertRaises(ValueError):
            browser_proxy('local://localhost')

    def test_creator_file_deduplicates_and_preserves_order(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path: Path = Path(directory) / 'creators.txt'
            path.write_text('# creators\n@Example\nexample\nsecond\n')
            self.assertEqual(load_creators(settings(creator_file=path)), [
                'example', 'second',
            ])
        with self.assertRaises(ValueError):
            load_creators(settings())


class TestOnlyFansBrowser(unittest.IsolatedAsyncioTestCase):
    async def test_browser_launch_uses_configured_proxy(self) -> None:
        driver: MagicMock = MagicMock()
        browser: MagicMock = MagicMock()
        browser.new_context = AsyncMock(return_value=self.context)
        browser.close = AsyncMock()
        driver.firefox.launch = AsyncMock(return_value=browser)
        manager: MagicMock = MagicMock()
        manager.__aenter__ = AsyncMock(return_value=driver)
        manager.__aexit__ = AsyncMock(return_value=False)
        with (
            patch(
                'scrape_exchange.onlyfans.onlyfans_browser.async_playwright',
                return_value=manager,
            ),
            patch(
                'scrape_exchange.onlyfans.onlyfans_browser.'
                'camoufox_launch_options',
                return_value={'executable_path': '/tmp/test-browser'},
            ),
        ):
            async with anonymous_browser(
                'http://u:p%40ss@localhost:8888', settings(),
            ) as context:
                self.assertIs(context, self.context)
        self.assertEqual(driver.firefox.launch.await_args.kwargs['proxy'], {
            'server': 'http://localhost:8888',
            'username': 'u', 'password': 'p@ss',
        })
        self.assertNotIn('storage_state', browser.new_context.await_args.kwargs)
        self.assertTrue(browser.close.await_count)

    async def test_slow_browser_launch_times_out_inside_playwright(
        self,
    ) -> None:
        '''firefox.launch gets the start-up deadline as its Playwright
        timeout and is never cancelled by an asyncio timeout.'''
        cancelled: list[bool] = []

        async def slow_launch(**kwargs: Any) -> None:
            try:
                await asyncio.sleep(kwargs['timeout'] / 1000)
            except asyncio.CancelledError:
                cancelled.append(True)
                raise
            raise PlaywrightTimeoutError('Timeout exceeded')

        driver: MagicMock = MagicMock()
        driver.firefox.launch = AsyncMock(side_effect=slow_launch)
        manager: MagicMock = MagicMock()
        manager.__aenter__ = AsyncMock(return_value=driver)
        manager.__aexit__ = AsyncMock(return_value=False)
        with (
            patch(
                'scrape_exchange.onlyfans.onlyfans_browser.async_playwright',
                return_value=manager,
            ),
            patch(
                'scrape_exchange.onlyfans.onlyfans_browser.'
                'camoufox_launch_options',
                return_value={'executable_path': '/tmp/test-browser'},
            ),
            self.assertRaises(PlaywrightTimeoutError),
        ):
            async with anonymous_browser(
                None, settings(browser_timeout_seconds=0.05),
            ):
                pass
        self.assertEqual(cancelled, [])
        self.assertLessEqual(
            driver.firefox.launch.await_args.kwargs['timeout'], 50,
        )

    def setUp(self) -> None:
        self.proxy: str = 'http://localhost:8888'
        self.limiter: MagicMock = MagicMock()
        self.limiter.acquire = AsyncMock()
        self.limiter.penalise = AsyncMock()
        self.page: MagicMock = MagicMock()
        self.page.url = f'{PROFILE_BASE_URL}/example'
        self.page.main_frame = object()
        self.page.route = AsyncMock()
        self.page.unroute = AsyncMock()
        self.page.close = AsyncMock()
        self.context: MagicMock = MagicMock()
        self.context.new_page = AsyncMock(return_value=self.page)
        self.status: int = 200
        self.payload: object = public_profile()
        self.routes: list[MagicMock] = []
        self.page.goto = AsyncMock(side_effect=self.navigate)

    async def navigate(self, url: str, **kwargs: Any) -> SimpleNamespace:
        gate: Any = self.page.route.call_args.args[1]
        path: str
        for path, kind in ((url, 'document'), (
            f'{PROFILE_BASE_URL}/api2/v2/users/example', 'fetch',
        )):
            route: MagicMock = MagicMock()
            route.request.url = path
            route.request.resource_type = kind
            route.request.frame = self.page.main_frame
            route.continue_ = AsyncMock()
            route.abort = AsyncMock()
            self.routes.append(route)
            await gate(route)
            if route.abort.called:
                return SimpleNamespace(status=200)
        response: MagicMock = MagicMock()
        response.url = f'{PROFILE_BASE_URL}/api2/v2/users/example'
        response.request.method = 'GET'
        response.status = self.status
        response.headers = {}
        response.body = AsyncMock(
            return_value=json.dumps(self.payload).encode(),
        )
        listener: Any = self.page.on.call_args.args[1]
        listener(response)
        return SimpleNamespace(status=200)

    async def test_profile_requests_use_bound_proxy_and_save_round_trip(
        self,
    ) -> None:
        creator: OnlyFansCreator = await fetch_profile(
            self.context, 'example', self.limiter, self.proxy, settings(),
        )
        self.assertEqual(creator.like_count, 500)
        self.assertEqual(self.limiter.acquire.await_args_list[0].args, (
            OnlyFansCallType.CREATOR,
        ))
        self.assertEqual(self.limiter.acquire.await_args_list[1].args, (
            OnlyFansCallType.DATA,
        ))
        for call in self.limiter.acquire.await_args_list:
            self.assertEqual(call.kwargs['proxy'], self.proxy)
        self.assertTrue(self.page.close.await_count)
        with tempfile.TemporaryDirectory() as directory:
            fm: AssetFileManagement = AssetFileManagement(directory)
            await save_creator(creator, fm)
            record: dict[str, Any] = await fm.read_file(
                'onlyfans-creatorid-123.json.br',
            )
            self.assertEqual(record['like_count'], 500)
            self.assertEqual(record['subscription_status'], 'paid')

    async def test_reassigned_username_keeps_both_files(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            fm: AssetFileManagement = AssetFileManagement(
                directory, prefix_rankings=PREFIX_RANKINGS,
                username_prefixes=USERNAME_PREFIXES,
            )
            old: Path = fm.uploaded_dir / 'onlyfans-creator-example.json.br'
            old.parent.mkdir(exist_ok=True)
            old.write_bytes(b'old')
            os.utime(old, (1, 1))
            stable_id: int
            for stable_id in (1, 2):
                await save_creator(extract_profile(
                    public_profile(id=stable_id), 'example',
                ), fm)
            self.assertEqual(
                sorted(p.name for p in fm.base_dir.glob('*.json.br')),
                [
                    'onlyfans-creatorid-1.json.br',
                    'onlyfans-creatorid-2.json.br',
                ],
            )
            self.assertTrue(old.exists())

    async def test_rate_limiter_failure_aborts_requests_and_closes_page(
        self,
    ) -> None:
        self.limiter.acquire.side_effect = ConnectionError('backend failed')
        with self.assertRaises(ConnectionError):
            await fetch_profile(
                self.context, 'example', self.limiter, self.proxy, settings(),
            )
        self.assertFalse(self.routes[0].continue_.called)
        self.assertTrue(self.page.close.await_count)

    async def test_blocked_response_penalises_proxy_and_never_emits_profile(
        self,
    ) -> None:
        self.status = 429
        with self.assertRaises(ProfileBlockedError):
            await fetch_profile(
                self.context, 'example', self.limiter, self.proxy, settings(),
            )
        self.assertTrue(self.limiter.penalise.await_count)
        for call in self.limiter.penalise.await_args_list:
            self.assertEqual(call.kwargs['proxy'], self.proxy)

    async def test_missing_profile_is_distinct_from_blocked(self) -> None:
        self.status = 404
        with self.assertRaises(ProfileUnavailableError):
            await fetch_profile(
                self.context, 'example', self.limiter, self.proxy, settings(),
            )
        self.assertFalse(self.limiter.penalise.called)

    async def test_404_after_a_redirect_is_blocked_not_missing(
        self,
    ) -> None:
        '''Both the profile request and the page itself can 404.'''
        path: str
        for path in ('/login', '/somewhere-else'):
            self.page.url = f'{PROFILE_BASE_URL}{path}'
            with self.subTest(path=path, source='api'):
                self.status = 404
                self.page.goto.side_effect = self.navigate
                with self.assertRaises(ProfileBlockedError):
                    await fetch_profile(
                        self.context, 'example', self.limiter, self.proxy,
                        settings(),
                    )
            with self.subTest(path=path, source='page'):
                self.page.goto.side_effect = None
                self.page.goto.return_value = SimpleNamespace(status=404)
                with self.assertRaises(ProfileBlockedError):
                    await fetch_profile(
                        self.context, 'example', self.limiter, self.proxy,
                        settings(),
                    )

    async def test_page_404_on_the_profile_itself_is_missing(self) -> None:
        self.page.goto.side_effect = None
        self.page.goto.return_value = SimpleNamespace(status=404)
        with self.assertRaises(ProfileUnavailableError):
            await fetch_profile(
                self.context, 'example', self.limiter, self.proxy, settings(),
            )

    async def test_captured_profile_wins_over_page_404(self) -> None:
        async def navigate(url: str, **kwargs: Any) -> SimpleNamespace:
            await self.navigate(url, **kwargs)
            await asyncio.sleep(0.01)
            return SimpleNamespace(status=404)

        self.page.goto.side_effect = navigate
        creator: OnlyFansCreator = await fetch_profile(
            self.context, 'example', self.limiter, self.proxy, settings(),
        )
        self.assertEqual(creator.like_count, 500)

    async def test_timeout_closes_page_without_a_profile(self) -> None:
        self.page.goto.side_effect = None
        self.page.goto.return_value = SimpleNamespace(status=200)
        with self.assertRaises(TimeoutError):
            await fetch_profile(
                self.context, 'example', self.limiter, self.proxy,
                settings(profile_timeout_seconds=0.02),
            )
        self.assertTrue(self.page.close.await_count)

    async def test_slow_navigation_times_out_inside_playwright(
        self,
    ) -> None:
        '''A slow goto must hit Playwright's own timeout, never be
        cancelled by fetch_profile: a cancelled goto leaves Playwright's
        reply future orphaned, and page.close() then sets an exception
        on it that asyncio logs as "Future exception was never
        retrieved".'''
        cancelled: list[bool] = []

        async def slow_goto(url: str, **kwargs: Any) -> None:
            try:
                await asyncio.sleep(kwargs['timeout'] / 1000)
            except asyncio.CancelledError:
                cancelled.append(True)
                raise
            raise PlaywrightTimeoutError('Timeout exceeded')

        self.page.goto.side_effect = slow_goto
        with self.assertRaises(PlaywrightTimeoutError):
            await fetch_profile(
                self.context, 'example', self.limiter, self.proxy,
                settings(profile_timeout_seconds=0.05),
            )
        self.assertEqual(cancelled, [])
        self.assertTrue(self.page.close.await_count)

    async def test_profile_wait_shares_the_navigation_deadline(
        self,
    ) -> None:
        '''goto and the wait for the profile response share one
        profile_timeout_seconds budget.'''
        budget: float = 0.2

        async def half_budget_goto(
            url: str, **kwargs: Any,
        ) -> SimpleNamespace:
            self.assertLessEqual(kwargs['timeout'], budget * 1000)
            await asyncio.sleep(budget * 0.6)
            return SimpleNamespace(status=200)

        self.page.goto.side_effect = half_budget_goto
        loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
        started: float = loop.time()
        with self.assertRaises(TimeoutError):
            await fetch_profile(
                self.context, 'example', self.limiter, self.proxy,
                settings(profile_timeout_seconds=budget),
            )
        self.assertLess(loop.time() - started, budget * 1.4)

    async def test_wrong_profile_and_login_redirect_are_not_saved(self) -> None:
        self.payload = public_profile(username='other')
        with self.assertRaises(ValueError):
            await fetch_profile(
                self.context, 'example', self.limiter, self.proxy, settings(),
            )
        self.payload = public_profile()
        self.page.url = f'{PROFILE_BASE_URL}/login'
        with self.assertRaises(ProfileBlockedError):
            await fetch_profile(
                self.context, 'example', self.limiter, self.proxy, settings(),
            )


class TestOnlyFansLimiter(unittest.IsolatedAsyncioTestCase):
    async def test_metrics_do_not_expose_proxy_credentials(self) -> None:
        from prometheus_client import REGISTRY
        limiter: OnlyFansRateLimiter = OnlyFansRateLimiter(settings())
        await limiter.acquire(
            OnlyFansCallType.DATA,
            'http://test-user:private-test-token@localhost:8888',
        )
        labels: list[str] = [
            str(sample.labels)
            for metric in REGISTRY.collect() for sample in metric.samples
            if sample.labels.get('platform') == 'onlyfans'
        ]
        self.assertTrue(labels)
        self.assertFalse(any('private-test-token' in label for label in labels))

    async def test_file_state_does_not_penalise_other_platforms(self) -> None:
        from scrape_exchange.twitch.settings import TwitchScraperSettings
        from scrape_exchange.twitch.twitch_rate_limiter import (
            TwitchCallType,
            TwitchRateLimiter,
        )
        with tempfile.TemporaryDirectory() as directory:
            config: OnlyFansScraperSettings = settings()
            config.rate_limiter_state_dir = directory
            onlyfans: OnlyFansRateLimiter = OnlyFansRateLimiter(config)
            twitch: TwitchRateLimiter = TwitchRateLimiter(TwitchScraperSettings(
                _env_file=None, _cli_parse_args=[], redis_dsn='',
                rate_limiter_state_dir=directory,
                creator_disable_proxies=True,
            ))
            await onlyfans.penalise(OnlyFansCallType.CREATOR, None, 60)
            async with asyncio.timeout(2):
                await twitch.acquire(TwitchCallType.CREATOR)

    async def test_redis_backend_shares_penalties_and_does_not_fall_back(
        self,
    ) -> None:
        import fakeredis.aioredis

        client: fakeredis.aioredis.FakeRedis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        config: OnlyFansScraperSettings = settings()
        config.redis_dsn = 'redis://localhost:6379/0'
        # Give up on the first connection error instead of retrying
        # for the default 600 s outage window.
        redis_slowdown_settings.cache_clear()
        self.addCleanup(redis_slowdown_settings.cache_clear)
        with (
            patch.dict(
                os.environ, {'REDIS_SLOWDOWN_MAX_WAIT_SECONDS': '0'},
            ),
            patch('scrape_exchange.rate_limiter.redis_from_url',
                  return_value=client),
        ):
            first: OnlyFansRateLimiter = OnlyFansRateLimiter(config)
            second: OnlyFansRateLimiter = OnlyFansRateLimiter(config)
        try:
            await first.penalise(OnlyFansCallType.DATA, None, 60)
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(0.03):
                    await second.acquire(OnlyFansCallType.DATA)
            self.assertTrue(await client.keys('rl:onlyfans:*'))
            with (
                patch.object(client, 'evalsha', side_effect=ConnectionError),
                self.assertLogs('scrape_exchange.rate_limiter', level='WARNING'),
                self.assertRaises(ConnectionError),
            ):
                await second.acquire(OnlyFansCallType.DATA)
        finally:
            await client.aclose()

    async def test_file_backend_shares_proxy_penalty_between_instances(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as directory:
            config: OnlyFansScraperSettings = settings()
            config.rate_limiter_state_dir = directory
            first: OnlyFansRateLimiter = OnlyFansRateLimiter(config)
            second: OnlyFansRateLimiter = OnlyFansRateLimiter(config)
            await first.penalise(
                OnlyFansCallType.CREATOR, 'http://localhost:8888', 30,
            )
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(0.03):
                    await second.acquire(
                        OnlyFansCallType.CREATOR, 'http://localhost:8888',
                    )
            async with asyncio.timeout(2):
                await second.acquire(
                    OnlyFansCallType.CREATOR, 'http://localhost:8889',
                )


class TestOnlyFansBatch(unittest.IsolatedAsyncioTestCase):
    async def test_scrape_time_is_published(self) -> None:
        redis: Any = fake_freshness(self)

        @asynccontextmanager
        async def browser(*args: Any) -> AsyncIterator[object]:
            yield object()

        with tempfile.TemporaryDirectory() as directory, patch(
            'tools.of_creator_scrape.anonymous_browser', browser,
        ), patch('tools.of_creator_scrape.fetch_profile', AsyncMock(
            return_value=extract_profile(public_profile(), 'example'),
        )):
            config: OnlyFansScraperSettings = settings(
                creator_data_directory=directory,
            )
            config.redis_dsn = 'redis://localhost'
            with patch(
                'tools.of_creator_scrape.OnlyFansRateLimiter',
                return_value=AsyncMock(),
            ):
                self.assertEqual(
                    await scrape_creators(['example'], config), 0,
                )
            record: dict[str, Any] = await AssetFileManagement(
                directory,
            ).read_file('onlyfans-creatorid-123.json.br')
        self.assertEqual(await published(redis), {
            'fresh:1:onlyfans:creator:123': version_of(record),
        })

    async def test_all_proxies_are_used_and_failures_do_not_write_files(
        self,
    ) -> None:
        calls: list[tuple[str, str | None]] = []
        active: int = 0
        peak: int = 0

        @asynccontextmanager
        async def browser(
            proxy: str | None, config: OnlyFansScraperSettings,
        ) -> AsyncIterator[object]:
            nonlocal active, peak
            active += 1
            peak = max(active, peak)
            try:
                yield proxy
            finally:
                active -= 1

        async def fetch(
            context: object, username: str, limiter: OnlyFansRateLimiter,
            proxy: str | None, config: OnlyFansScraperSettings,
        ) -> OnlyFansCreator:
            self.assertEqual(context, proxy)
            calls.append((username, proxy))
            if username == 'blocked':
                raise ProfileBlockedError('blocked')
            return extract_profile(
                public_profile(username=username, id=account_id(username)),
                username,
            )

        with tempfile.TemporaryDirectory() as directory:
            config: OnlyFansScraperSettings = settings(
                creator_data_directory=directory, concurrency=1,
            )
            object.__setattr__(config, 'proxies', [
                'http://localhost:8888', 'http://localhost:8889',
            ])
            with (
                patch('tools.of_creator_scrape.anonymous_browser', browser),
                patch('tools.of_creator_scrape.fetch_profile', fetch),
            ):
                failed: int = await scrape_creators(
                    ['first', 'blocked', 'third', 'skipped'], config,
                )
            self.assertEqual(failed, 2)
            self.assertEqual(peak, 1)
            self.assertEqual(calls, [
                ('first', 'http://localhost:8888'),
                ('third', 'http://localhost:8888'),
                ('blocked', 'http://localhost:8889'),
            ])
            self.assertEqual({
                path.name for path in Path(directory).glob('*.json.br')
            }, {
                f'onlyfans-creatorid-{account_id(name)}.json.br'
                for name in ('first', 'third')
            })
