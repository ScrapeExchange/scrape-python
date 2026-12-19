'''Tests for the temporary YouTube rescrape subscriber floor helpers.'''

import asyncio
import os
import unittest
from unittest import mock

from scrape_exchange.scrape_api import get_data_by_content
from scrape_exchange.youtube.rescrape import (
    MigrationResult,
    _migration_deadline,
    below_rescrape_floor,
    check_channel_migration,
    historical_subscribers,
    is_numbered_volume_url,
    migration_set_key,
    needs_migration_check,
    normalize_exchange_origin,
)
from scrape_exchange.youtube.settings import YouTubeScraperSettings
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch


def _settings(env: dict[str, str]) -> YouTubeScraperSettings:
    with mock.patch.dict(os.environ, env, clear=True):
        return YouTubeScraperSettings(
            _env_file=None,
            _cli_parse_args=[],
        )


class TestRescrapeSettings(unittest.TestCase):
    '''Both settings accept absent, zero and positive values and reject
    negative and malformed values.'''

    def test_defaults(self) -> None:
        settings: YouTubeScraperSettings = _settings({})
        self.assertEqual(settings.youtube_rescrape_min_subscribers, 0)

    def test_env_aliases(self) -> None:
        settings: YouTubeScraperSettings = _settings({
            'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS': '100000',
        })
        self.assertEqual(settings.youtube_rescrape_min_subscribers, 100000)
        field_settings: YouTubeScraperSettings = _settings({
            'youtube_rescrape_min_subscribers': '55',
        })
        self.assertEqual(field_settings.youtube_rescrape_min_subscribers, 55)

    def test_legacy_unknown_retry_env_is_ignored(self) -> None:
        # The removed YOUTUBE_RESCRAPE_UNKNOWN_RETRY_SECONDS knob must
        # not break startup or change scheduling when a stale host
        # still exports it: unknown variables are ignored, and the
        # remaining gate keeps its configured value.
        settings: YouTubeScraperSettings = _settings({
            'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS': '100000',
            'YOUTUBE_RESCRAPE_UNKNOWN_RETRY_SECONDS': '120',
            'youtube_rescrape_unknown_retry_seconds': '60',
        })
        self.assertFalse(hasattr(
            settings, 'youtube_rescrape_unknown_retry_seconds',
        ))
        self.assertEqual(settings.youtube_rescrape_min_subscribers, 100000)

    def test_zero_and_negative_and_malformed(self) -> None:
        self.assertEqual(
            _settings({
                'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS': '0',
            }).youtube_rescrape_min_subscribers,
            0,
        )
        for env in (
            {'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS': '-1'},
            {'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS': 'bad'},
        ):
            with self.subTest(env=env):
                with self.assertRaises(Exception):
                    _settings(env)


class TestFloorBoundary(unittest.TestCase):

    def test_floor_boundary(self) -> None:
        self.assertEqual(
            [
                below_rescrape_floor(n, 100000)
                for n in (None, -1, 0, 1, 99999, 100000, 100001)
            ],
            [False, False, False, True, True, False, False],
        )
        self.assertFalse(below_rescrape_floor(1, 0))
        self.assertFalse(below_rescrape_floor(1, -1))

    def test_threshold_change(self) -> None:
        self.assertTrue(below_rescrape_floor(99999, 100000))
        self.assertFalse(below_rescrape_floor(99999, 50000))


class TestFirstAttemptWins(unittest.TestCase):

    def test_first_attempt_wins(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            subscriber_count='55',
            last_attempt_at='123',
        )
        self.assertEqual(historical_subscribers(meta), 55)
        self.assertTrue(needs_migration_check(meta, floor=100000))
        for value in ('0', '-1', '', 'bad'):
            self.assertIsNone(
                historical_subscribers(
                    dict(meta, successful_scrapes=value),
                ),
            )
            self.assertFalse(
                needs_migration_check(
                    dict(meta, successful_scrapes=value), floor=100000,
                ),
            )

    def test_new_id_ignores_small_discovery_estimate(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled', subscriber_count='55',
        )
        self.assertIsNone(historical_subscribers(meta))
        self.assertFalse(needs_migration_check(meta, floor=100000))

    def test_missing_state_is_not_history(self) -> None:
        meta: dict[str, str] = dict(
            subscriber_count='55',
            successful_scrapes='1',
            last_attempt_at='123',
        )
        self.assertIsNone(historical_subscribers(meta))
        self.assertFalse(needs_migration_check(meta, floor=100000))

    def test_legacy_record_with_attempt(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            subscriber_count='55',
            last_attempt_at='123',
        )
        self.assertEqual(historical_subscribers(meta), 55)
        bad_attempt: dict[str, str] = dict(
            state='scheduled',
            subscriber_count='55',
            last_attempt_at='bad',
        )
        self.assertIsNone(historical_subscribers(bad_attempt))

    def test_missing_hidden_negative_malformed_and_zero(self) -> None:
        base: dict[str, str] = dict(
            state='scheduled', successful_scrapes='2',
        )
        for count in (None, '', '0', '-1', 'bad'):
            meta: dict[str, str] = dict(base)
            if count is not None:
                meta['subscriber_count'] = count
            self.assertIsNone(
                historical_subscribers(meta), msg=str(count),
            )
            self.assertFalse(
                needs_migration_check(meta, floor=100000),
                msg=str(count),
            )

    def test_hidden_channel_with_previous_count(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            successful_scrapes='2',
            subscriber_count='55',
            subscriber_count_not_public='123',
        )
        self.assertEqual(historical_subscribers(meta), 55)
        self.assertTrue(needs_migration_check(meta, floor=100000))

    def test_threshold_boundary(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            successful_scrapes='2',
            subscriber_count='100000',
        )
        self.assertEqual(historical_subscribers(meta), 100000)
        self.assertFalse(needs_migration_check(meta, floor=100000))
        self.assertTrue(needs_migration_check(meta, floor=100001))

    def test_topic_with_measured_count(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            successful_scrapes='1',
            subscriber_count='55',
            topic='1',
        )
        self.assertTrue(needs_migration_check(meta, floor=100000))


class TestParkedHistory(unittest.TestCase):

    def test_parked_requires_allow_flag(self) -> None:
        meta: dict[str, str] = dict(
            state='low_subs',
            successful_scrapes='1',
            subscriber_count='55',
        )
        self.assertIsNone(historical_subscribers(meta))
        self.assertEqual(
            historical_subscribers(meta, allow_parked=True), 55,
        )
        self.assertTrue(
            needs_migration_check(
                meta, floor=100000, allow_parked=True,
            ),
        )
        self.assertFalse(
            needs_migration_check(meta, floor=100000),
        )

    def test_other_terminal_state_is_not_parked_history(self) -> None:
        meta: dict[str, str] = dict(
            state='not_found',
            successful_scrapes='1',
            subscriber_count='55',
        )
        self.assertIsNone(historical_subscribers(meta, allow_parked=True))


class TestMigrationPathAndKey(unittest.TestCase):

    def test_numbered_volume_url_examples(self) -> None:
        cases: list[tuple[object, bool]] = [
            ('https://files.scrape.exchange/data-03/v1/c.json.br', True),
            ('https://files.scrape.exchange/data-03/v2/c.json.br', True),
            ('https://files.scrape.exchange/data/v2/c.json.br', False),
            ('https://files.scrape.exchange/data-3/c.json.br', False),
            ('https://files.scrape.exchange/data-003/c.json.br', False),
            (
                'https://files.scrape.exchange/archive/data-03/v2/c',
                False,
            ),
            (
                'https://files.scrape.exchange/data-03/../data/v2/c',
                False,
            ),
            ('https://files.scrape.exchange/data-03/c.json.br', False),
            (
                'https://files.scrape.exchange/data/v1/c?x=/data-03/v1/',
                False,
            ),
            (
                'https://files.scrape.exchange/data-03/v1/a%2F..%2Fb',
                False,
            ),
            ('ftp://files.scrape.exchange/data-03/v1/c', False),
            ('/data-03/v1/c.json.br', False),
            (None, False),
        ]
        for data_url, expected in cases:
            with self.subTest(data_url=data_url):
                self.assertEqual(
                    is_numbered_volume_url(data_url), expected,
                )

    def test_malformed_url_returns_false_without_raising(self) -> None:
        cases: list[object] = [
            'https://files.scrape.exchange/data-03/v1',
            r'https://files.scrape.exchange/data-03/v1/a\..\c',
            'https://files.scrape.exchange/data-03/v1/c%zz',
            'https://files.scrape.exchange/data-03/v1/c%',
            'https://files.scrape.exchange/data-03/v1/c%2',
            # Invalid bracketed hosts (urlsplit raises ValueError).
            'https://[::1/data-03/v1/c',
            'https://]/data-03/v1/c',
            'https://[/data-03/v1/c',
            'https://[localhost]/data-03/v1/c',
            # Invalid ports.
            'https://localhost:notaport/data-03/v1/c',
            'https://localhost:70000/data-03/v1/c',
            'https://localhost:-1/data-03/v1/c',
            'https://localhost:0/data-03/v1/c',
            # Whitespace and control characters.
            ' https://files.scrape.exchange/data-03/v1/c',
            '\thttps://files.scrape.exchange/data-03/v1/c',
            'https://files.scrape.exchange /data-03/v1/c',
            'https://files.scrape.exchange/data-03/v1/c\n',
            'https://files.scrape.exchange/data-03/v1/c\r\n',
            'https://files.scrape.exchange/data-03/v1/\x00c',
            # Missing host.
            'https:///data-03/v1/c',
            'https://?x=/data-03/v1/c',
            # Non-HTTP(S) schemes.
            'ftp://files.scrape.exchange/data-03/v1/c',
            'file:///data-03/v1/c',
            'data:text/html,x',
            # Encoded traversal / separator ambiguity.
            'https://files.scrape.exchange/data-03/v1/%2e%2e/c',
            'https://files.scrape.exchange/data-03/v1/%2E/c',
            'https://files.scrape.exchange/data-03/v1/a%5Cb',
            'https://files.scrape.exchange/data-03/v1/%252e/c',
            # Non-string input.
            None,
            123,
            b'https://files.scrape.exchange/data-03/v1/c',
            ['https://files.scrape.exchange/data-03/v1/c'],
        ]
        for data_url in cases:
            with self.subTest(data_url=data_url):
                self.assertFalse(is_numbered_volume_url(data_url))

    def test_well_formed_percent_escape_in_asset_name(self) -> None:
        self.assertTrue(is_numbered_volume_url(
            'https://files.scrape.exchange/data-03/v2/a%20b.json.br',
        ))

    def test_origin_normalization_and_key_encoding(self) -> None:
        self.assertEqual(
            normalize_exchange_origin('http://Scrape.Exchange/'),
            'https://scrape.exchange',
        )
        self.assertEqual(
            normalize_exchange_origin('https://scrape.exchange:443/x'),
            'https://scrape.exchange',
        )
        self.assertEqual(
            normalize_exchange_origin('https://scrape.exchange:8443/x'),
            'https://scrape.exchange:8443',
        )
        self.assertEqual(
            migration_set_key('https://scrape.exchange', 'a:b'),
            migration_set_key('http://SCRAPE.exchange/', 'a:b'),
        )
        self.assertNotEqual(
            migration_set_key('https://scrape.exchange', 'a:b'),
            migration_set_key('https://scrape.exchange', 'a'),
        )


def _client(username: str | None = 'acct') -> SimpleNamespace:
    return SimpleNamespace(
        authenticated_username=username,
        exchange_url='https://scrape.exchange',
    )


def _node(
    *,
    username: str = 'acct',
    data_url: object = 'https://files.scrape.exchange/data-03/v2/c',
    content_id: str = 'UC1',
    platform: str = 'youtube',
    entity: str = 'channel',
) -> SimpleNamespace:
    return SimpleNamespace(
        username=username,
        data_url=data_url,
        platform_content_id=content_id,
        platform=platform,
        entity=entity,
    )


def _page(
    nodes: list[SimpleNamespace],
    *,
    has_next: bool = False,
    cursor: str | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        edges=[SimpleNamespace(node=node, cursor='c') for node in nodes],
        page_info=SimpleNamespace(
            has_next_page=has_next, end_cursor=cursor,
        ),
    )


class TestCheckChannelMigration(
    unittest.IsolatedAsyncioTestCase,
):

    def _redis(self) -> AsyncMock:
        redis: AsyncMock = AsyncMock()
        redis.sismember.return_value = False
        redis.sadd.return_value = 1
        return redis

    async def test_unavailable_identity(self) -> None:
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
        ) as api:
            result: MigrationResult = await check_channel_migration(
                _client(None), self._redis(), 'UC1',
                scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'unknown')
        self.assertEqual(result.reason, 'unavailable_identity')
        api.assert_not_awaited()

    async def test_cache_hit_skips_api(self) -> None:
        redis: AsyncMock = self._redis()
        redis.sismember.return_value = True
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
        ) as api:
            result: MigrationResult = await check_channel_migration(
                _client(), redis, 'UC1', scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'migrated')
        api.assert_not_awaited()

    async def test_cache_read_error_falls_back_to_api(self) -> None:
        redis: AsyncMock = self._redis()
        redis.sismember.side_effect = ConnectionError('down')
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            return_value=_page([_node()]),
        ) as api:
            result: MigrationResult = await check_channel_migration(
                _client(), redis, 'UC1', scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'migrated')
        api.assert_awaited_once()
        redis.sadd.assert_awaited_once()

    async def test_all_account_nodes_must_be_numbered(self) -> None:
        page: SimpleNamespace = _page([
            _node(
                data_url='https://files.scrape.exchange/data/v1/c',
            ),
        ])
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            return_value=page,
        ):
            result: MigrationResult = await check_channel_migration(
                _client(), self._redis(), 'UC1',
                scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'not_migrated')
        self.assertTrue(result.should_defer(count_missing=True))
        self.assertTrue(result.exchange_exists)

    async def test_multi_page_mixed_accounts(self) -> None:
        pages: list[SimpleNamespace] = [
            _page(
                [
                    _node(
                        username='other',
                        data_url='https://files.scrape.exchange/data-03/v2/c',
                    ),
                    _node(content_id='UCother'),
                ],
                has_next=True,
                cursor='next1',
            ),
            _page([_node()]),
        ]
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            side_effect=pages,
        ) as api:
            result: MigrationResult = await check_channel_migration(
                _client(), self._redis(), 'UC1',
                scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'migrated')
        self.assertEqual(api.await_count, 2)

    async def test_account_node_unnumbered_then_numbered_defers(self) -> None:
        pages: list[SimpleNamespace] = [
            _page(
                [_node(data_url='https://files.scrape.exchange/data/v1/c')],
                has_next=True,
                cursor='next1',
            ),
            _page([_node()]),
        ]
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            side_effect=pages,
        ):
            result: MigrationResult = await check_channel_migration(
                _client(), self._redis(), 'UC1',
                scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'not_migrated')

    async def test_repeated_cursor_is_unknown(self) -> None:
        pages: list[SimpleNamespace] = [
            _page([], has_next=True, cursor='same'),
            _page([], has_next=True, cursor='same'),
        ]
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            side_effect=pages,
        ):
            result: MigrationResult = await check_channel_migration(
                _client(), self._redis(), 'UC1',
                scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'unknown')
        self.assertEqual(result.reason, 'lookup_error')

    async def test_initial_404_is_not_migrated(self) -> None:
        import httpx2
        client = _client()
        request = httpx2.Request('GET', 'https://scrape.exchange/x')
        response = httpx2.Response(404, request=request)
        client.get = AsyncMock(return_value=response)
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'not_migrated')
        self.assertFalse(result.should_defer(count_missing=True))
        self.assertFalse(result.exchange_exists)
        redis.sadd.assert_not_awaited()

    async def test_429_is_unknown_and_not_cached(self) -> None:
        # A real httpx2 429 whose Retry-After is longer than the fixed
        # one-week deferral: the hint no longer exists on the result,
        # the classification stays unknown, and nothing is cached.
        import httpx2
        client = _client()
        request = httpx2.Request('GET', 'https://scrape.exchange/x')
        response = httpx2.Response(
            429, request=request, headers={'Retry-After': '1209600'},
        )
        client.get = AsyncMock(return_value=response)
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'unknown')
        self.assertEqual(result.reason, 'lookup_error')
        self.assertFalse(hasattr(result, 'retry_delay'))
        redis.sadd.assert_not_awaited()

    async def test_503_is_unknown_and_not_cached(self) -> None:
        import httpx2
        client = _client()
        request = httpx2.Request('GET', 'https://scrape.exchange/x')
        response = httpx2.Response(
            503, request=request, headers={'Retry-After': '45'},
        )
        client.get = AsyncMock(return_value=response)
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'unknown')
        self.assertEqual(result.reason, 'lookup_error')
        self.assertFalse(hasattr(result, 'retry_delay'))
        redis.sadd.assert_not_awaited()

    async def test_later_page_404_is_unknown(self) -> None:
        import httpx2
        client = _client()
        request = httpx2.Request('GET', 'https://scrape.exchange/x')
        first_page = httpx2.Response(
            200,
            request=request,
            json={
                'total_count': 0,
                'edges': [],
                'page_info': {'has_next_page': True, 'end_cursor': 'c'},
            },
        )
        second_page = httpx2.Response(404, request=request)
        client.get = AsyncMock(side_effect=[first_page, second_page])
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'unknown')
        self.assertIsNone(result.exchange_exists)
        self.assertEqual(result.reason, 'lookup_error')
        redis.sadd.assert_not_awaited()

    async def test_malformed_response_is_unknown(self) -> None:
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            side_effect=ValueError('bad json'),
        ):
            result: MigrationResult = await check_channel_migration(
                _client(), self._redis(), 'UC1',
                scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'unknown')

    async def test_cache_write_failure_still_migrated(self) -> None:
        redis: AsyncMock = self._redis()
        redis.sadd.side_effect = ConnectionError('down')
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            return_value=_page([_node()]),
        ):
            result: MigrationResult = await check_channel_migration(
                _client(), redis, 'UC1',
                scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'migrated')

    async def test_graph_missing_url_counts_unnumbered(self) -> None:
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            return_value=_page([_node(data_url=None)]),
        ):
            result: MigrationResult = await check_channel_migration(
                _client(), self._redis(), 'UC1',
                scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'not_migrated')


class _StubResponse:
    '''Minimal stand-in for an httpx response with one empty page.'''

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict:
        return {
            'total_count': 0,
            'edges': [],
            'page_info': {'has_next_page': False, 'end_cursor': None},
        }


class _StubGetClient:
    '''ExchangeClient stand-in recording the GET kwargs it receives.'''

    exchange_url = 'https://scrape.exchange'

    def __init__(self) -> None:
        self.calls: list[dict] = []

    async def get(self, url: str, **kwargs: object) -> _StubResponse:
        self.calls.append(kwargs)
        return _StubResponse()


class TestGetDataReaderetries(unittest.IsolatedAsyncioTestCase):
    '''``retries`` is an opt-in forward to ``ExchangeClient.get``.'''

    async def test_default_call_keeps_previous_get_kwargs(self) -> None:
        client = _StubGetClient()
        await get_data_by_content(
            client,  # type: ignore[arg-type]
            platform='youtube',
            entity='channel',
            platform_content_id='UC1',
            after='cur',
            first=7,
        )
        self.assertEqual(len(client.calls), 1)
        self.assertEqual(
            client.calls[0], {'params': {'first': '7', 'after': 'cur'}},
        )

    async def test_explicit_retries_is_forwarded(self) -> None:
        client = _StubGetClient()
        await get_data_by_content(
            client,  # type: ignore[arg-type]
            platform='youtube',
            entity='channel',
            platform_content_id='UC1',
            retries=0,
        )
        self.assertEqual(
            client.calls[0],
            {'params': {'first': '100'}, 'retries': 0},
        )


class TestMigrationDeadline(unittest.IsolatedAsyncioTestCase):
    '''One ``asyncio.timeout`` budget bounds the whole migration check.

    The deadline covers the Dragonfly membership read, every API page
    together (including rate limiter waits) and the positive-cache
    ``SADD`` write. Budgets are patched short and the slow legs are
    event-driven so the tests are deterministic.
    '''

    def _redis(self) -> AsyncMock:
        redis: AsyncMock = AsyncMock()
        redis.sismember.return_value = False
        redis.sadd.return_value = 1
        return redis

    def _client(self, read: object = None) -> SimpleNamespace:
        return SimpleNamespace(
            authenticated_username='acct',
            exchange_url='https://scrape.exchange',
            timeout=SimpleNamespace(read=read),
        )

    def test_deadline_budget_selection(self) -> None:
        import scrape_exchange.youtube.rescrape as module

        default = module._MIGRATION_TIMEOUT_SECONDS
        self.assertEqual(default, 5.0)
        with patch.object(module, '_MIGRATION_TIMEOUT_SECONDS', 0.25):
            self.assertEqual(_migration_deadline(self._client()), 0.25)
            # A shorter positive numeric read timeout narrows the
            # budget; longer, zero, negative and malformed values keep
            # the cap.
            self.assertEqual(
                _migration_deadline(self._client(read=0.1)), 0.1,
            )
            self.assertEqual(
                _migration_deadline(self._client(read=30)), 0.25,
            )
            self.assertEqual(
                _migration_deadline(self._client(read=0)), 0.25,
            )
            self.assertEqual(
                _migration_deadline(self._client(read=-1)), 0.25,
            )
            self.assertEqual(
                _migration_deadline(self._client(read='abc')), 0.25,
            )
        # A client without a timeout object keeps the cap.
        plain = SimpleNamespace(
            authenticated_username='acct',
            exchange_url='https://scrape.exchange',
        )
        self.assertEqual(_migration_deadline(plain), 5.0)

    async def test_single_deadline_spans_all_pages(self) -> None:
        started = asyncio.Event()

        async def fake_page(*args: object, **kwargs: object) -> object:
            if kwargs.get('after') is None:
                # First page spends part of the budget.
                await asyncio.sleep(0.05)
                return _page([_node()], has_next=True, cursor='next1')
            started.set()
            # Second page hangs forever: only a single overall
            # deadline (not a per-page budget) can end the check.
            await asyncio.Event().wait()
            raise AssertionError('unreachable')

        with patch(
            'scrape_exchange.youtube.rescrape._MIGRATION_TIMEOUT_SECONDS',
            0.2,
        ), patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            side_effect=fake_page,
        ):
            redis = self._redis()
            try:
                result: MigrationResult = (
                    await asyncio.wait_for(
                        check_channel_migration(
                            self._client(), redis, 'UC1',
                            scraper='channel_scraper',
                        ),
                        timeout=3,
                    )
                )
            except TimeoutError:
                self.fail(
                    'per-page budget instead of one overall deadline',
                )
        self.assertEqual(result.outcome, 'unknown')
        self.assertEqual(result.reason, 'lookup_error')
        self.assertTrue(started.is_set())
        redis.sadd.assert_not_awaited()

    async def test_slow_cache_read_times_out_before_confirmation(
        self,
    ) -> None:
        redis = self._redis()

        async def slow_read(*args: object) -> object:
            await asyncio.Event().wait()
            raise AssertionError('unreachable')

        redis.sismember.side_effect = slow_read
        with patch(
            'scrape_exchange.youtube.rescrape._MIGRATION_TIMEOUT_SECONDS',
            0.05,
        ), patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
        ) as api:
            result = await check_channel_migration(
                self._client(), redis, 'UC1', scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'unknown')
        self.assertEqual(result.reason, 'lookup_error')
        api.assert_not_awaited()
        redis.sadd.assert_not_awaited()

    async def test_slow_cache_write_keeps_confirmed_migration(
        self,
    ) -> None:
        redis = self._redis()

        async def slow_write(*args: object) -> object:
            await asyncio.Event().wait()
            raise AssertionError('unreachable')

        redis.sadd.side_effect = slow_write
        with patch(
            'scrape_exchange.youtube.rescrape._MIGRATION_TIMEOUT_SECONDS',
            0.05,
        ), patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            return_value=_page([_node()]),
        ), patch(
            'scrape_exchange.youtube.rescrape.record_migration_outcome',
        ) as record:
            result = await check_channel_migration(
                self._client(), redis, 'UC1', scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'migrated')
        self.assertTrue(result.exchange_exists)
        self.assertEqual(result.reason, 'migrated')
        reasons = [
            call.args[1] for call in record.call_args_list
            if len(call.args) > 1
        ]
        self.assertIn('cache_write_error', reasons)

    async def test_external_cancellation_propagates(self) -> None:
        called = asyncio.Event()

        async def fake_page(*args: object, **kwargs: object) -> object:
            called.set()
            await asyncio.Event().wait()
            raise AssertionError('unreachable')

        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            side_effect=fake_page,
        ):
            task = asyncio.create_task(
                check_channel_migration(
                    self._client(), self._redis(), 'UC1',
                    scraper='channel_scraper',
                ),
            )
            await asyncio.wait_for(called.wait(), timeout=3)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_migration_requests_disable_retries(self) -> None:
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new_callable=AsyncMock,
            return_value=_page([_node()]),
        ) as api:
            result: MigrationResult = await check_channel_migration(
                _client(), self._redis(), 'UC1',
                scraper='channel_scraper',
            )
        self.assertEqual(result.outcome, 'migrated')
        self.assertEqual(api.await_args.kwargs.get('retries'), 0)


def _record_payload(**overrides: object) -> dict:
    '''A valid channel-record JSON payload; keys can be overridden.'''
    record: dict = {
        'item_id': '11111111-1111-1111-1111-111111111111',
        'username': 'acct',
        'schema_username': 'acct',
        'platform': 'youtube',
        'entity': 'channel',
        'version': '1.0.0',
        'platform_content_id': 'UC1',
        'source_url': 'https://localhost/watch?v=x',
        'last_modified_timestamp': '2026-01-01T00:00:00Z',
        'created_timestamp': '2026-01-01T00:00:00Z',
        'data_url': 'https://files.scrape.exchange/data-03/v1/c.json.br',
    }
    record.update(overrides)
    return record


def _page_payload(
    records: list[dict],
    *,
    has_next: bool = False,
    cursor: str | None = None,
) -> dict:
    return {
        'total_count': len(records),
        'edges': [{'cursor': 'c', 'node': record} for record in records],
        'page_info': {'has_next_page': has_next, 'end_cursor': cursor},
    }


def _content_client(*pages: dict) -> SimpleNamespace:
    '''A client whose GET returns real httpx2 JSON page responses.'''
    import httpx2
    client = _client()
    request = httpx2.Request('GET', 'https://scrape.exchange/x')
    client.get = AsyncMock(side_effect=[
        httpx2.Response(200, request=request, json=page)
        for page in pages
    ])
    return client


class TestMigrationLenientDataUrl(unittest.IsolatedAsyncioTestCase):
    '''A missing/non-string/malformed node data_url is unnumbered.

    Driven through ``check_channel_migration`` with real httpx2 JSON
    responses so the lenient ``MigrationDataResponseModel`` and the
    hardened ``is_numbered_volume_url`` are exercised end to end.
    '''

    def _redis(self) -> AsyncMock:
        redis: AsyncMock = AsyncMock()
        redis.sismember.return_value = False
        redis.sadd.return_value = 1
        return redis

    async def test_missing_data_url_is_unnumbered_not_cached(self) -> None:
        record = _record_payload()
        record.pop('data_url')
        client = _content_client(_page_payload([record]))
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'not_migrated')
        self.assertTrue(result.exchange_exists)
        redis.sadd.assert_not_awaited()

    async def test_null_data_url_is_unnumbered(self) -> None:
        client = _content_client(
            _page_payload([_record_payload(data_url=None)]),
        )
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'not_migrated')
        self.assertTrue(result.exchange_exists)
        redis.sadd.assert_not_awaited()

    async def test_non_string_data_url_is_unnumbered(self) -> None:
        client = _content_client(
            _page_payload([_record_payload(data_url=123)]),
        )
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'not_migrated')
        self.assertTrue(result.exchange_exists)
        redis.sadd.assert_not_awaited()

    async def test_malformed_account_url_not_migrated_not_cached(self) -> None:
        # An invalid bracketed host used to raise ValueError out of
        # the migration check; it must now classify as unnumbered,
        # return not_migrated and never be cached.
        client = _content_client(
            _page_payload([
                _record_payload(data_url='https://[::1/data-03/v1/c'),
            ]),
        )
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'not_migrated')
        self.assertTrue(result.exchange_exists)
        redis.sadd.assert_not_awaited()

    async def test_lenient_model_still_validates_other_fields(self) -> None:
        # Only data_url is lenient: a bad item_id must still reject
        # the response, surfacing as unknown/lookup_error rather than
        # a silently accepted not_migrated.
        client = _content_client(
            _page_payload([_record_payload(item_id='not-a-uuid')]),
        )
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'unknown')
        self.assertEqual(result.reason, 'lookup_error')
        redis.sadd.assert_not_awaited()

    async def test_strict_get_data_by_content_rejects_missing_data_url(
        self,
    ) -> None:
        # The default (strict) path used by every other caller must
        # still reject a record with a missing data_url.
        from pydantic import ValidationError
        record = _record_payload()
        record.pop('data_url')
        client = _content_client(_page_payload([record]))
        with self.assertRaises(ValidationError):
            await get_data_by_content(
                client,  # type: ignore[arg-type]
                platform='youtube',
                entity='channel',
                platform_content_id='UC1',
            )

    async def test_pagination_requires_all_matching_records_numbered(
        self,
    ) -> None:
        # Page 1 carries a matching record whose data_url is missing
        # (unnumbered) plus has_next_page; page 2 carries a matching
        # numbered record. The all-records requirement means one
        # unnumbered match keeps the channel not_migrated, and the
        # second page must be fetched with the first page's cursor.
        missing = _record_payload()
        missing.pop('data_url')
        numbered = _record_payload(
            data_url='https://files.scrape.exchange/data-03/v1/c.json.br',
        )
        client = _content_client(
            _page_payload([missing], has_next=True, cursor='cur1'),
            _page_payload([numbered]),
        )
        redis: AsyncMock = self._redis()
        result: MigrationResult = await check_channel_migration(
            client, redis, 'UC1', scraper='channel_scraper',
        )
        self.assertEqual(result.outcome, 'not_migrated')
        self.assertTrue(result.exchange_exists)
        redis.sadd.assert_not_awaited()
        self.assertEqual(client.get.await_count, 2)
        second_params: dict = client.get.await_args_list[1].kwargs['params']
        self.assertEqual(second_params['after'], 'cur1')


if __name__ == '__main__':
    unittest.main()
