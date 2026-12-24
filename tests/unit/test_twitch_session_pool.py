'''Session locking and cleanup without an external browser.'''

import asyncio
import logging
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from camoufox.exceptions import InvalidIP
from playwright.async_api import TimeoutError as PlaywrightTimeoutError

from scrape_exchange.twitch.settings import TwitchScraperSettings
from scrape_exchange.twitch.twitch_session_pool import TwitchSessionPool


class TestTwitchSessionPool(unittest.IsolatedAsyncioTestCase):
    async def test_transient_ip_lookup_failure_retries_before_launch(
        self,
    ) -> None:
        settings: TwitchScraperSettings = TwitchScraperSettings(
            _env_file=None, _cli_parse_args=[],
        )
        pool: TwitchSessionPool = TwitchSessionPool(
            [], settings, MagicMock(), 'test',
        )
        launch: AsyncMock = AsyncMock()
        pool._playwright = MagicMock()
        pool._playwright.firefox.launch = launch
        with patch(
            'scrape_exchange.twitch.twitch_session_pool.'
            'camoufox_launch_options',
            side_effect=[InvalidIP('lookup failed'), {
                'executable_path': '/tmp/browser',
            }],
        ) as options, patch(
            'scrape_exchange.twitch.twitch_session_pool.asyncio.sleep',
            new_callable=AsyncMock,
        ) as sleep:
            await pool._launch('direct')
        self.assertEqual(options.call_count, 2)
        sleep.assert_awaited_once_with(2)
        launch.assert_awaited_once()

    async def test_persistent_ip_lookup_failure_stops_after_three_attempts(
        self,
    ) -> None:
        settings: TwitchScraperSettings = TwitchScraperSettings(
            _env_file=None, _cli_parse_args=[],
        )
        pool: TwitchSessionPool = TwitchSessionPool(
            [], settings, MagicMock(), 'test',
        )
        launch: AsyncMock = AsyncMock()
        pool._playwright = MagicMock()
        pool._playwright.firefox.launch = launch
        with patch(
            'scrape_exchange.twitch.twitch_session_pool.'
            'camoufox_launch_options', side_effect=InvalidIP('lookup failed'),
        ) as options, patch(
            'scrape_exchange.twitch.twitch_session_pool.asyncio.sleep',
            new_callable=AsyncMock,
        ) as sleep, self.assertRaises(InvalidIP):
            await pool._launch('direct')
        self.assertEqual(options.call_count, 3)
        self.assertEqual(sleep.await_count, 2)
        launch.assert_not_awaited()

    async def test_slow_launch_times_out_inside_playwright(self) -> None:
        '''firefox.launch gets the bootstrap deadline as its Playwright
        timeout and is never cancelled by an asyncio timeout.'''
        cancelled: list[bool] = []

        async def slow_launch(**kwargs: object) -> None:
            try:
                await asyncio.sleep(float(kwargs['timeout']) / 1000)
            except asyncio.CancelledError:
                cancelled.append(True)
                raise
            raise PlaywrightTimeoutError('Timeout exceeded')

        settings: TwitchScraperSettings = TwitchScraperSettings(
            _env_file=None, _cli_parse_args=[],
            session_bootstrap_timeout_seconds=0.05,
        )
        pool: TwitchSessionPool = TwitchSessionPool(
            [], settings, MagicMock(acquire=AsyncMock()), 'test',
        )
        pool._playwright = MagicMock()
        pool._playwright.firefox.launch = AsyncMock(side_effect=slow_launch)
        with patch(
            'scrape_exchange.twitch.twitch_session_pool.'
            'camoufox_launch_options',
            return_value={'executable_path': '/tmp/browser'},
        ):
            self.assertFalse(await pool._bootstrap_one('direct'))
        self.assertEqual(cancelled, [])
        self.assertLessEqual(
            pool._playwright.firefox.launch.await_args.kwargs['timeout'],
            50,
        )

    async def test_connectivity_startup_failure_logs_at_debug(self) -> None:
        settings: TwitchScraperSettings = TwitchScraperSettings(
            _env_file=None, _cli_parse_args=[],
        )
        pool: TwitchSessionPool = TwitchSessionPool(
            [], settings, MagicMock(acquire=AsyncMock()), 'test',
        )
        error: Exception
        for error, level in (
            (InvalidIP('lookup failed'), logging.DEBUG),
            (ValueError('bad options'), logging.WARNING),
        ):
            with self.subTest(error=type(error).__name__), patch.object(
                pool, '_launch', AsyncMock(side_effect=error),
            ), self.assertLogs(
                'scrape_exchange.twitch.twitch_session_pool', 'DEBUG',
            ) as logs:
                self.assertFalse(await pool._bootstrap_one('direct'))
            self.assertEqual(
                [record.levelno for record in logs.records], [level],
            )

    async def test_pages_are_closed_and_same_proxy_is_serialized(
        self,
    ) -> None:
        settings: TwitchScraperSettings = TwitchScraperSettings(
            _env_file=None, _cli_parse_args=[],
        )
        browser: MagicMock = MagicMock(close=AsyncMock())
        context: MagicMock = MagicMock(close=AsyncMock())
        page: MagicMock = MagicMock(close=AsyncMock())
        context.new_page = AsyncMock(return_value=page)
        browser.new_context = AsyncMock(return_value=context)
        pool: TwitchSessionPool = TwitchSessionPool(
            [], settings, MagicMock(acquire=AsyncMock()), 'test',
        )
        pool._playwright = MagicMock(stop=AsyncMock())
        with patch.object(pool, '_launch', AsyncMock(return_value=browser)):
            await pool.bootstrap()
        entered: asyncio.Event = asyncio.Event()

        async def second() -> None:
            async with pool.session_for('direct'):
                entered.set()

        async with pool.session_for('direct'):
            task: asyncio.Task[None] = asyncio.create_task(second())
            await asyncio.sleep(0)
            self.assertFalse(entered.is_set())
        await task
        self.assertTrue(entered.is_set())
        self.assertEqual(page.close.await_count, 2)
        await pool.shutdown()
        self.assertEqual(pool.ready_proxies(), [])
        browser.close.assert_awaited_once()

    async def test_failed_context_creation_closes_browser(self) -> None:
        settings: TwitchScraperSettings = TwitchScraperSettings(
            _env_file=None, _cli_parse_args=[],
        )
        browser: MagicMock = MagicMock(
            new_context=AsyncMock(side_effect=RuntimeError('failed')),
            close=AsyncMock(),
        )
        pool: TwitchSessionPool = TwitchSessionPool(
            [], settings, MagicMock(acquire=AsyncMock()), 'test',
        )
        pool._playwright = MagicMock(stop=AsyncMock())
        with patch.object(pool, '_launch', AsyncMock(return_value=browser)):
            await pool.bootstrap()
        self.assertEqual(pool.ready_proxies(), [])
        browser.close.assert_awaited_once()
        await pool.shutdown()
