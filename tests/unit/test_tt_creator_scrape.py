'''
Unit tests for ``tools.tt_creator_scrape`` — the TikTok creator
scrape daemon. The TikTokSessionPool, CreatorQueue, and
AssetFileManagement collaborators are mocked or run against
tmpdirs; the live browser path is covered by the gated integration
test.
'''

import asyncio
import json
import os
import tempfile
import logging
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.creator_queue import MissResult
from scrape_exchange.file_management import (
    AssetFileManagement,
)
from scrape_exchange.tiktok.tiktok_metrics import (
    API_CALL_DURATION_SECONDS,
    API_CALL_TOTAL,
)
from tools import tt_creator_scrape as tool
from tests.unit._fake_freshness import (
    fake_freshness,
    published,
    version_of,
)


def _raw_user(
    username: str = 'someone',
    followers: int = 5,
    sec_uid: str = 'SEC',
    user_id: str = '123',
    video_count: int = 0,
) -> dict:
    '''A minimal raw User.info envelope that from_user_info accepts.'''
    return {
        'userInfo': {
            'user': {
                'uniqueId': username,
                'secUid': sec_uid,
                'id': user_id,
                'nickname': 'Nick',
            },
            'stats': {
                'followerCount': followers,
                'videoCount': video_count,
            },
            'statsV2': {},
        },
    }


class _FakeSessionCtx:
    '''Async context manager standing in for pool.session_for.'''

    def __init__(self, api: object) -> None:
        self._api: object = api

    async def __aenter__(self) -> object:
        return self._api

    async def __aexit__(self, *exc: object) -> bool:
        return False


def _api_returning(resp: object) -> MagicMock:
    api: MagicMock = MagicMock()
    user_obj: MagicMock = MagicMock()
    user_obj.info = AsyncMock(return_value=resp)
    user_obj.videos = MagicMock(return_value=_async_items([]))
    user_obj.liked = MagicMock(return_value=_async_items([]))
    user_obj.playlists = MagicMock(return_value=_async_items([]))
    api.user = MagicMock(return_value=user_obj)
    api.make_request = AsyncMock(
        return_value={'itemList': [], 'hasMore': False},
    )
    return api


async def _async_items(items: list[object]) -> object:
    for item in items:
        yield item


def _video_item(video_id: str, username: str = 'author') -> MagicMock:
    item: MagicMock = MagicMock()
    item.as_dict = {
        'id': video_id,
        'author': {'uniqueId': username},
    }
    return item


def _playlist_item(
    playlist_id: str,
    name: str = 'Series',
    video_count: int = 7,
) -> MagicMock:
    item: MagicMock = MagicMock()
    item.id = playlist_id
    item.name = name
    item.video_count = video_count
    item.cover_url = 'https://example.com/cover.jpg'
    return item


def _settings(**overrides: object) -> MagicMock:
    s: MagicMock = MagicMock()
    s.creator_data_directory = overrides.get(
        'creator_data_directory', '/tmp/x',
    )
    s.redis_dsn = overrides.get('redis_dsn', 'redis://h:6379/0')
    s.freshness_generation = 1
    s.freshness_ttl_days = 60
    s.session_state_dir = overrides.get(
        'session_state_dir', '/tmp/state',
    )
    s.session_bootstrap_timeout_ms = overrides.get(
        'session_bootstrap_timeout_ms', 90000,
    )
    s.creator_concurrency = overrides.get('creator_concurrency', 0)
    s.creator_max_browsers = overrides.get('creator_max_browsers', 12)
    s.creator_fetch_mode = overrides.get('creator_fetch_mode', 'browser')
    s.creator_num_processes = overrides.get('creator_num_processes', 1)
    s._api_fallback_proxy = overrides.get('api_fallback_proxy')
    s.creator_retry_interval_seconds = overrides.get(
        'creator_retry_interval_seconds', 300,
    )
    s.creator_rate_limit_retry_interval_seconds = overrides.get(
        'creator_rate_limit_retry_interval_seconds', 1800,
    )
    s.creator_retry_jitter_fraction = overrides.get(
        'creator_retry_jitter_fraction', 0,
    )
    s.creator_bot_failure_threshold = overrides.get(
        'creator_bot_failure_threshold', 1,
    )
    s.creator_bot_cooldown_seconds = overrides.get(
        'creator_bot_cooldown_seconds', 1800,
    )
    s.creator_bot_cooldown_max_seconds = overrides.get(
        'creator_bot_cooldown_max_seconds', 3600,
    )
    s.creator_claim_ttl_seconds = overrides.get(
        'creator_claim_ttl_seconds', 600,
    )
    s.creator_queue_idle_poll_seconds = overrides.get(
        'creator_queue_idle_poll_seconds', 30,
    )
    s.creator_orphan_recovery_interval_seconds = overrides.get(
        'creator_orphan_recovery_interval_seconds', 86400,
    )
    s.creator_video_ref_count = overrides.get(
        'creator_video_ref_count', 0,
    )
    s.creator_playlist_ref_count = overrides.get(
        'creator_playlist_ref_count', 0,
    )
    s.worker_id = overrides.get('worker_id', '0')
    s.creator_short_url_resolve_timeout_seconds = overrides.get(
        'creator_short_url_resolve_timeout_seconds', 10,
    )
    s.creator_short_url_retry_interval_seconds = overrides.get(
        'creator_short_url_retry_interval_seconds', 300,
    )
    s.creator_short_url_user_agent = overrides.get(
        'creator_short_url_user_agent', 'ua',
    )
    s.creator_priority_queues = overrides.get(
        'creator_priority_queues',
        '168:1000000,336:100000,720:10000,4320:0',
    )
    s.min_subs = overrides.get('min_subs', 0)
    s.creator_unavailable_retry_intervals = '86400,604800'
    s.creator_unavailable_breaker_window = 200
    s.creator_unavailable_breaker_min_samples = 50
    s.creator_unavailable_breaker_threshold = 0.2
    s.creator_unavailable_breaker_overall_threshold = 0.8
    return s


# ---------------------------------------------------------------
# _validate_settings
# ---------------------------------------------------------------

class TestCreatorSettings(unittest.TestCase):

    def test_default_metrics_port_avoids_bulk_worker(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            settings: tool.CreatorSettings = tool.CreatorSettings(
                _env_file=None,
                _cli_parse_args=[],
            )
        self.assertEqual(settings.metrics_port, 9930)

    def test_generic_log_flags_feed_creator_logging(self) -> None:
        s = tool.CreatorSettings(
            _env_file=None,
            _cli_parse_args=[
                '--log-file', '/dev/stdout',
                '--log-level', 'debug',
            ],
        )
        self.assertEqual(s.creator_log_file, '/dev/stdout')
        self.assertEqual(s.creator_log_level, 'DEBUG')

    def test_creator_concurrency_defaults_to_auto(self) -> None:
        s = tool.CreatorSettings(
            _env_file=None,
            _cli_parse_args=[],
        )
        self.assertEqual(s.creator_concurrency, 0)

    def test_orphan_recovery_defaults_to_once_per_day(self) -> None:
        s = tool.CreatorSettings(
            _env_file=None,
            _cli_parse_args=[],
        )

        self.assertEqual(
            s.creator_orphan_recovery_interval_seconds,
            86400,
        )

    def test_auto_creator_concurrency_uses_proxy_process_ratio(
        self,
    ) -> None:
        self.assertEqual(tool._auto_creator_concurrency(18, 1), 18)
        self.assertEqual(tool._auto_creator_concurrency(18, 2), 18)
        self.assertEqual(tool._auto_creator_concurrency(18, 4), 18)
        self.assertEqual(tool._auto_creator_concurrency(0, 4), 1)

    def test_auto_creator_concurrency_capped_by_max_browsers(
        self,
    ) -> None:
        s: MagicMock = _settings()
        self.assertEqual(
            tool._resolve_creator_concurrency(s, proxy_count=67), 12,
        )
        self.assertEqual(
            tool._resolve_creator_concurrency(s, proxy_count=5), 5,
        )

    def test_zero_max_browsers_disables_creator_cap(self) -> None:
        s: MagicMock = _settings(creator_max_browsers=0)
        self.assertEqual(
            tool._resolve_creator_concurrency(s, proxy_count=67), 67,
        )

    def test_explicit_creator_concurrency_not_capped(self) -> None:
        s: MagicMock = _settings(creator_concurrency=30)
        self.assertEqual(
            tool._resolve_creator_concurrency(s, proxy_count=67), 30,
        )

    def test_explicit_creator_concurrency_wins(self) -> None:
        s: MagicMock = _settings(
            creator_concurrency=3,
            creator_num_processes=9,
        )
        self.assertEqual(
            tool._resolve_creator_concurrency(s, proxy_count=18),
            3,
        )


class TestMain(unittest.TestCase):

    def test_generic_log_flags_pass_to_runner(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            argv: list[str] = [
                'tt_creator_scrape.py',
                '--redis-dsn', 'redis://h:6379/0',
                '--tiktok-creator-data-dir', d,
                '--log-file', '/dev/stdout',
                '--log-level', 'debug',
            ]
            with patch.object(tool.sys, 'argv', argv), patch.object(
                tool, 'ScraperRunner',
            ) as runner_cls:
                runner_cls.return_value.run_sync.return_value = 0
                with self.assertRaises(SystemExit) as cm:
                    tool.main()
            self.assertEqual(cm.exception.code, 0)
            self.assertEqual(
                runner_cls.call_args.kwargs['log_file'],
                '/dev/stdout',
            )
            self.assertEqual(
                runner_cls.call_args.kwargs['log_level'],
                'DEBUG',
            )
            self.assertTrue(
                runner_cls.call_args.kwargs['split_proxy_pool'],
            )
            self.assertEqual(
                runner_cls.call_args.kwargs['concurrency'],
                1,
            )

    def test_main_auto_concurrency_uses_proxy_count(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            proxy_file: str = os.path.join(d, 'proxies.txt')
            with open(proxy_file, 'w') as f:
                f.write(
                    'http://p1:8080\n'
                    'http://p2:8080\n'
                    'http://p3:8080\n'
                )
            argv: list[str] = [
                'tt_creator_scrape.py',
                '--redis-dsn', 'redis://h:6379/0',
                '--tiktok-creator-data-dir', d,
            ]
            env: dict[str, str] = {
                'PROXY_FILES': proxy_file,
            }
            with patch.dict(os.environ, env, clear=True), patch.object(
                tool.sys, 'argv', argv,
            ), patch.object(
                tool, 'ScraperRunner',
            ) as runner_cls:
                runner_cls.return_value.run_sync.return_value = 0
                with self.assertRaises(SystemExit) as cm:
                    tool.main()
                self.assertEqual(
                    os.environ['TIKTOK_CREATOR_CONCURRENCY'],
                    '3',
                )
            self.assertEqual(cm.exception.code, 0)
            self.assertEqual(
                runner_cls.call_args.kwargs['concurrency'],
                3,
            )

    def test_main_explicit_concurrency_is_fleet_wide_cap(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as d:
            proxy_file: str = os.path.join(d, 'proxies.txt')
            with open(proxy_file, 'w') as f:
                f.write('\n'.join(
                    f'http://p{i}:8080' for i in range(1, 11)
                ))
            argv: list[str] = [
                'tt_creator_scrape.py',
                '--redis-dsn', 'redis://h:6379/0',
                '--tiktok-creator-data-dir', d,
            ]
            env: dict[str, str] = {
                'PROXY_FILES': proxy_file,
                'TIKTOK_CREATOR_NUM_PROCESSES': '4',
                'TIKTOK_CREATOR_CONCURRENCY': '5',
            }
            sampled: list[str] = [
                'http://p10:8080', 'http://p3:8080',
                'http://p8:8080', 'http://p1:8080',
                'http://p6:8080',
            ]
            with patch.dict(os.environ, env, clear=True), patch.object(
                tool.sys, 'argv', argv,
            ), patch.object(
                tool, 'random_proxy_subset', return_value=sampled,
            ) as proxy_subset, patch.object(
                tool, 'ScraperRunner',
            ) as runner_cls:
                runner_cls.return_value.run_sync.return_value = 0
                with self.assertRaises(SystemExit):
                    tool.main()

            proxy_subset.assert_called_once()
            self.assertEqual(
                runner_cls.call_args.kwargs['settings'].proxies,
                sampled,
            )
            self.assertEqual(
                runner_cls.call_args.kwargs['num_processes'],
                4,
            )
            self.assertEqual(
                runner_cls.call_args.kwargs['concurrency'],
                5,
            )
            self.assertEqual(
                runner_cls.call_args.kwargs['child_concurrencies'],
                [2, 1, 1, 1],
            )
            self.assertEqual(
                runner_cls.call_args.kwargs['concurrency_env_var'],
                'TIKTOK_CREATOR_CONCURRENCY',
            )


class TestValidateSettings(unittest.TestCase):

    def test_missing_redis_exits(self) -> None:
        s: MagicMock = _settings(redis_dsn='')
        with self.assertRaises(SystemExit):
            tool._validate_settings(s)

    def test_missing_data_dir_exits(self) -> None:
        s: MagicMock = _settings(creator_data_directory='')
        with self.assertRaises(SystemExit):
            tool._validate_settings(s)

    def test_valid_creates_missing_dir(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            data_dir: str = os.path.join(d, 'data')
            s: MagicMock = _settings(
                creator_data_directory=data_dir,
            )
            tool._validate_settings(s)
            self.assertTrue(os.path.isdir(data_dir))


# ---------------------------------------------------------------
# _handle_failure
# ---------------------------------------------------------------

class TestHandleFailure(unittest.IsolatedAsyncioTestCase):

    def _queue(self) -> MagicMock:
        q: MagicMock = MagicMock()
        q.release = AsyncMock()
        q.remove = AsyncMock()
        q.forget_unavailable = AsyncMock()
        q.record_unavailable = AsyncMock(return_value=MissResult(
            availability='soft_unavailable', count=1,
            delay_seconds=86400.0,
        ))
        return q

    async def test_transient_releases_with_retry(self) -> None:
        q: MagicMock = self._queue()
        s: MagicMock = _settings()
        reason: str = await tool._handle_failure(
            TimeoutError('navigation timeout'), 'u', q, s,
        )
        self.assertEqual(reason, 'transient')
        q.release.assert_awaited_once()
        self.assertEqual(
            q.release.call_args.kwargs['retry_interval_seconds'],
            300,
        )
        q.remove.assert_not_awaited()

    async def test_connectivity_failure_logs_at_debug(self) -> None:
        error: BaseException
        for error, level in (
            (TimeoutError('navigation timeout'), logging.DEBUG),
            (RuntimeError('TikTok bot detection: empty response body'),
             logging.WARNING),
        ):
            with self.subTest(error=type(error).__name__), self.assertLogs(
                'tools.tt_creator_scrape', 'DEBUG',
            ) as logs:
                await tool._handle_failure(
                    error, 'u', self._queue(), _settings(),
                )
            levels: list[int] = [
                record.levelno for record in logs.records
                if record.getMessage() == 'Creator scrape failed'
            ]
            self.assertEqual(levels, [level])

    async def test_rate_limit_releases_with_long_retry(self) -> None:
        q: MagicMock = self._queue()
        s: MagicMock = _settings(
            creator_rate_limit_retry_interval_seconds=1800,
        )
        reason: str = await tool._handle_failure(
            RuntimeError('TikTok bot detection: empty response body'),
            'u', q, s,
        )
        self.assertEqual(reason, 'rate_limit')
        q.release.assert_awaited_once()
        self.assertEqual(
            q.release.call_args.kwargs['retry_interval_seconds'],
            1800,
        )

    async def test_banned_account_is_a_miss(self) -> None:
        q: MagicMock = self._queue()
        s: MagicMock = _settings()
        reason: str = await tool._handle_failure(
            tool.TikTokProfileResponseError(
                {'statusCode': 10221}, 'empty userInfo payload',
            ),
            'u', q, s, claim='w:1',
        )
        self.assertEqual(reason, 'unavailable')
        self.assertEqual(
            q.record_unavailable.await_args.args,
            ('u', 'w:1', [86400.0, 604800.0]),
        )
        q.remove.assert_not_awaited()
        q.release.assert_not_awaited()

    async def test_restricted_account_keeps_its_normal_interval(
        self,
    ) -> None:
        q: MagicMock = self._queue()
        reason: str = await tool._handle_failure(
            tool.TikTokProfileResponseError(
                {'statusCode': 209002}, 'empty userInfo payload',
            ),
            'u', q, _settings(),
        )
        self.assertEqual(reason, 'restricted')
        q.release.assert_awaited_once_with('u')
        q.record_unavailable.assert_not_awaited()

    async def test_error_text_is_no_proof_of_a_missing_account(self) -> None:
        q: MagicMock = self._queue()
        s: MagicMock = _settings()
        reason: str = await tool._handle_failure(
            RuntimeError('user not found'), 'u', q, s,
        )
        self.assertEqual(reason, 'other')
        q.record_unavailable.assert_not_awaited()
        q.release.assert_awaited_once_with('u')

    async def test_other_releases_normally(self) -> None:
        q: MagicMock = self._queue()
        s: MagicMock = _settings()
        reason: str = await tool._handle_failure(
            RuntimeError('weird kaboom'), 'u', q, s,
        )
        self.assertEqual(reason, 'other')
        q.release.assert_awaited_once_with('u')
        self.assertNotIn(
            'retry_interval_seconds', q.release.call_args.kwargs,
        )


# ---------------------------------------------------------------
# _scrape_one
# ---------------------------------------------------------------

class TestScrapeOne(unittest.IsolatedAsyncioTestCase):

    def _page(
        self,
        detail: dict,
        videos: list[dict] | None = None,
        reposts: list[dict] | None = None,
        playlists: list[dict] | None = None,
    ) -> tuple[dict, dict[str, list[dict]]]:
        captured: dict[str, list[dict]] = {
            'videos': [{'itemList': videos or []}],
            'reposts': [{'itemList': reposts or []}],
            'playlists': [{'collectionList': playlists or []}],
        }
        return detail, captured

    async def test_unknown_user_status_is_transient(self) -> None:
        detail: dict = {
            'statusCode': 10201,
            'statusMsg': 'user is offline',
        }
        with patch.object(
            tool, '_load_profile_page',
            AsyncMock(return_value=self._page(detail)),
        ), self.assertRaises(
            tool.TikTokProfileResponseError,
        ) as ctx:
            await tool._scrape_one(MagicMock(), 'therock', _settings())

        self.assertIn('status=10201', str(ctx.exception))
        self.assertEqual(
            tool.classify_tiktok_error(ctx.exception),
            'transient',
        )

    async def test_banned_account_status_is_unavailable(self) -> None:
        detail: dict = {'statusCode': 10221, 'statusMsg': ''}
        with patch.object(
            tool, '_load_profile_page',
            AsyncMock(return_value=self._page(detail)),
        ), self.assertRaises(
            tool.TikTokProfileResponseError,
        ) as ctx:
            await tool._scrape_one(MagicMock(), 'banned', _settings())

        self.assertEqual(
            tool.classify_tiktok_error(ctx.exception),
            'unavailable',
        )

    async def test_unusable_follower_count_is_transient(self) -> None:
        '''Retried, not read as 0 and parked as low_subs.'''
        value: object
        for value in (None, '', 'n/a', -1, True):
            detail: dict = _raw_user('someone')
            detail['userInfo']['stats']['followerCount'] = value
            with self.subTest(value=value), patch.object(
                tool, '_load_profile_page',
                AsyncMock(return_value=self._page(detail)),
            ), self.assertRaises(
                tool.TikTokProfileResponseError,
            ) as ctx:
                await tool._scrape_one(
                    MagicMock(), 'someone', _settings(),
                )
            self.assertEqual(
                tool.classify_tiktok_error(ctx.exception), 'transient',
            )
        detail = _raw_user('someone')
        del detail['userInfo']['stats']['followerCount']
        with self.assertRaises(tool.TikTokProfileResponseError):
            tool._creator_from_detail(detail, 'someone')

    def test_zero_followers_is_a_valid_count(self) -> None:
        self.assertEqual(
            tool._creator_from_detail(
                _raw_user('someone', followers=0), 'someone',
            ).follower_count,
            0,
        )

    async def test_empty_user_info_is_rate_limit(self) -> None:
        detail: dict = {
            'userInfo': {'user': {}, 'stats': {}, 'shareMeta': {}},
        }
        with patch.object(
            tool, '_load_profile_page',
            AsyncMock(return_value=self._page(detail)),
        ), self.assertRaises(
            tool.TikTokProfileResponseError,
        ) as ctx:
            await tool._scrape_one(MagicMock(), 'mrbeast', _settings())

        self.assertIn('empty userInfo payload', str(ctx.exception))
        self.assertEqual(
            tool.classify_tiktok_error(ctx.exception),
            'rate_limit',
        )

    async def test_mismatched_creator_identity_is_transient(
        self,
    ) -> None:
        with patch.object(
            tool, '_load_profile_page',
            AsyncMock(return_value=self._page(_raw_user('finneas'))),
        ), self.assertRaises(
            tool.TikTokProfileIdentityError,
        ) as ctx:
            await tool._scrape_one(
                MagicMock(), 'fifaworldcup', _settings(),
            )

        self.assertIn("requested='fifaworldcup'", str(ctx.exception))
        self.assertIn("returned='finneas'", str(ctx.exception))
        self.assertEqual(
            tool.classify_tiktok_error(ctx.exception),
            'transient',
        )

    async def test_missing_reported_videos_is_transient(self) -> None:
        with patch.object(
            tool, '_load_profile_page',
            AsyncMock(
                return_value=self._page(
                    _raw_user('finneas', video_count=348),
                ),
            ),
        ), self.assertRaises(
            tool.TikTokVideoListResponseError,
        ) as ctx:
            await tool._scrape_one(
                MagicMock(), 'finneas', _settings(),
            )

        self.assertIn('profile_video_count=348', str(ctx.exception))
        self.assertEqual(
            tool.classify_tiktok_error(ctx.exception),
            'transient',
        )

    async def test_collects_video_repost_and_playlist_refs(self) -> None:
        page = self._page(
            _raw_user('charli', followers=42, sec_uid='SEC9'),
            videos=[
                {'id': '111', 'author': {'uniqueId': 'charli'}},
            ],
            reposts=[
                {'id': '222', 'author': {'uniqueId': 'reposter'}},
            ],
            playlists=[
                {
                    'collectionId': '444',
                    'name': 'Dance series',
                    'videoCount': 12,
                    'cover': {
                        'urlList': ['https://example.com/cover.jpg'],
                    },
                },
            ],
        )
        with patch.object(
            tool, '_load_profile_page', AsyncMock(return_value=page),
        ):
            creator = await tool._scrape_one(
                MagicMock(), 'charli', _settings(
                    creator_video_ref_count=5,
                    creator_playlist_ref_count=5,
                ),
            )
        self.assertEqual(
            creator.videos[0].url,
            'https://www.tiktok.com/@charli/video/111',
        )
        self.assertEqual(creator.videos[0].username, 'charli')
        self.assertEqual(creator.reposts[0].video_id, '222')
        self.assertEqual(creator.reposts[0].username, 'reposter')
        self.assertEqual(creator.playlists[0].playlist_id, '444')
        self.assertEqual(creator.playlists[0].name, 'Dance series')
        self.assertEqual(creator.playlists[0].video_count, 12)
        self.assertEqual(
            creator.playlists[0].cover_url,
            'https://example.com/cover.jpg',
        )

    async def test_zero_video_ref_count_means_unlimited(self) -> None:
        page: tuple[dict, dict[str, list[dict]]] = (
            _raw_user('charli', sec_uid='SEC9'),
            {
                'videos': [
                    {
                        'itemList': [
                            {'id': '111', 'author': {'uniqueId': 'charli'}},
                            {'id': '112', 'author': {'uniqueId': 'charli'}},
                        ],
                    },
                    {
                        'itemList': [
                            {'id': '113', 'author': {'uniqueId': 'charli'}},
                        ],
                    },
                ],
                'reposts': [
                    {
                        'itemList': [
                            {'id': '221', 'author': {'uniqueId': 'reposter'}},
                            {'id': '222', 'author': {'uniqueId': 'reposter'}},
                        ],
                    },
                ],
                'playlists': [],
            },
        )
        with patch.object(
            tool, '_load_profile_page', AsyncMock(return_value=page),
        ):
            creator = await tool._scrape_one(
                MagicMock(), 'charli', _settings(
                    creator_video_ref_count=0,
                    creator_playlist_ref_count=0,
                ),
            )
        self.assertEqual(
            [v.video_id for v in creator.videos],
            ['111', '112', '113'],
        )
        self.assertEqual(
            [v.video_id for v in creator.reposts],
            ['221', '222'],
        )

    async def test_duplicate_items_across_payloads_are_deduped(
        self,
    ) -> None:
        page: tuple[dict, dict[str, list[dict]]] = (
            _raw_user('charli', sec_uid='SEC9'),
            {
                'videos': [
                    {
                        'itemList': [
                            {'id': '111', 'author': {'uniqueId': 'charli'}},
                        ],
                    },
                    {
                        'itemList': [
                            {'id': '111', 'author': {'uniqueId': 'charli'}},
                            {'id': '112', 'author': {'uniqueId': 'charli'}},
                        ],
                    },
                ],
                'reposts': [],
                'playlists': [],
            },
        )
        with patch.object(
            tool, '_load_profile_page', AsyncMock(return_value=page),
        ):
            creator = await tool._scrape_one(
                MagicMock(), 'charli', _settings(
                    creator_video_ref_count=0,
                ),
            )
        self.assertEqual(
            [v.video_id for v in creator.videos],
            ['111', '112'],
        )

    async def test_private_account_skips_collections(self) -> None:
        detail: dict = _raw_user('private', sec_uid='SEC9')
        detail['userInfo']['user']['privateAccount'] = True
        page = self._page(
            detail,
            videos=[{'id': '111', 'author': {'uniqueId': 'private'}}],
        )
        with patch.object(
            tool, '_load_profile_page', AsyncMock(return_value=page),
        ):
            creator = await tool._scrape_one(
                MagicMock(), 'private',
                _settings(creator_video_ref_count=5),
            )
        self.assertTrue(creator.private_account)
        self.assertEqual(creator.videos, [])



# ---------------------------------------------------------------
# identity maps
# ---------------------------------------------------------------

class TestCreatorIdentityMaps(unittest.IsolatedAsyncioTestCase):

    async def test_persist_identity_writes_redis_maps(self) -> None:
        creator = tool.TikTokCreator.from_user_info(
            _raw_user(
                'charli',
                sec_uid='SEC9',
                user_id='12345',
            ),
        )
        maps = tool.CreatorIdentityMaps(
            user_id_to_username=MagicMock(),
            username_to_user_id=MagicMock(),
        )
        maps.user_id_to_username.put = AsyncMock()
        maps.username_to_user_id.put = AsyncMock()
        await tool._persist_creator_identity(creator, maps)
        maps.user_id_to_username.put.assert_awaited_once_with(
            '12345', 'charli',
        )
        maps.username_to_user_id.put.assert_awaited_once_with(
            'charli', '12345',
        )


class TestBuildCreatorIdentityMaps(unittest.TestCase):

    def test_redis_builds_two_maps(self) -> None:
        s: MagicMock = _settings(redis_dsn='redis://h:6379/0')
        creator_map: MagicMock = MagicMock()
        creator_map.redis_client = MagicMock()
        with patch.object(
            tool, 'RedisCreatorMap', return_value=creator_map,
        ) as cm, patch.object(
            tool, 'RedisHandleMap',
        ) as hm:
            maps = tool._build_creator_identity_maps(s)
        self.assertIsNotNone(maps)
        cm.assert_called_once_with(
            'redis://h:6379/0', platform='tiktok',
        )
        hm.assert_called_once_with(
            creator_map.redis_client, platform='tiktok',
        )


# ---------------------------------------------------------------
# _process_creator
# ---------------------------------------------------------------

class TestProcessCreator(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.fm: AssetFileManagement = AssetFileManagement(
            self._tmp.name,
            prefix_rankings=tool.PREFIX_RANKINGS,
            username_prefixes=tool.USERNAME_PREFIXES,
        )

    async def asyncTearDown(self) -> None:
        self._tmp.cleanup()

    def _queue(self) -> MagicMock:
        q: MagicMock = MagicMock()
        q.release = AsyncMock()
        q.remove = AsyncMock()
        q.forget_unavailable = AsyncMock()
        q.record_unavailable = AsyncMock(return_value=MissResult(
            availability='soft_unavailable', count=1,
            delay_seconds=86400.0,
        ))
        q.park_low_subs = AsyncMock()
        q.update_tier = AsyncMock()
        return q

    def _identity_maps(self) -> MagicMock:
        maps: MagicMock = MagicMock()
        maps.user_id_to_username.put = AsyncMock()
        maps.username_to_user_id.put = AsyncMock()
        return maps

    def _video_queue(self) -> MagicMock:
        q: MagicMock = MagicMock()
        q.enqueue_many = AsyncMock(return_value=0)
        return q

    def _page_patch(
        self,
        detail: dict,
        videos: list[dict] | None = None,
        reposts: list[dict] | None = None,
    ):
        '''Patch the profile-page load with a fixed payload.'''
        captured: dict[str, list[dict]] = {
            'videos': [{'itemList': videos or []}],
            'reposts': [{'itemList': reposts or []}],
            'playlists': [],
        }
        return patch.object(
            tool, '_load_profile_page',
            AsyncMock(return_value=(detail, captured)),
        )

    async def test_success_writes_record_maps_and_retiers(
        self,
    ) -> None:
        api: MagicMock = MagicMock()
        pool: MagicMock = MagicMock()
        pool.session_for = MagicMock(
            return_value=_FakeSessionCtx(api),
        )
        q: MagicMock = self._queue()
        video_q: MagicMock = self._video_queue()
        maps: MagicMock = self._identity_maps()
        s: MagicMock = _settings()
        with self._page_patch(
            _raw_user('charli', followers=42, sec_uid='S9'),
        ):
            await tool._process_creator(
                'charli', 'http://p:8080',
                tool.BrowserCreatorFetcher(pool), q, video_q, self.fm, s,
                '0', 'p', maps,
            )
        # record on disk
        written: dict = await self.fm.read_file(
            'tiktok-creatorid-S9.json.br',
        )
        self.assertEqual(written['username'], 'charli')
        self.assertEqual(written['follower_count'], 42)
        maps.user_id_to_username.put.assert_awaited_once_with(
            '123', 'charli',
        )
        maps.username_to_user_id.put.assert_awaited_once_with(
            'charli', '123',
        )
        # re-tier by measured followers, then release
        q.update_tier.assert_awaited_once_with('charli', 42)
        q.release.assert_awaited_once_with('charli')
        video_q.enqueue_many.assert_not_awaited()

    async def test_success_enqueues_discovered_video_ids(
        self,
    ) -> None:
        api: MagicMock = MagicMock()
        pool: MagicMock = MagicMock()
        pool.session_for = MagicMock(
            return_value=_FakeSessionCtx(api),
        )
        q: MagicMock = self._queue()
        video_q: MagicMock = self._video_queue()
        s: MagicMock = _settings(creator_video_ref_count=10)

        with self._page_patch(
            _raw_user('charli', followers=42, sec_uid='S9'),
            videos=[
                {'id': 'v1', 'author': {'uniqueId': 'charli'}},
                {'id': 'v2', 'author': {'uniqueId': 'charli'}},
            ],
            reposts=[
                {'id': 'v3', 'author': {'uniqueId': 'charli'}},
                {'id': 'v4', 'author': {'uniqueId': 'charli'}},
            ],
        ):
            await tool._process_creator(
                'charli', 'http://p:8080',
                tool.BrowserCreatorFetcher(pool), q, video_q, self.fm, s,
                '0', 'p', self._identity_maps(),
            )

        # Bare ids only, in one batch: the queue never stores URLs.
        video_q.enqueue_many.assert_awaited_once_with(
            ['v1', 'v2', 'v3', 'v4'], source='tiktok_creator',
        )
        q.update_tier.assert_awaited_once_with('charli', 42)
        q.release.assert_awaited_once_with('charli')

    async def test_video_enqueue_failure_does_not_fail_creator(
        self,
    ) -> None:
        api: MagicMock = MagicMock()
        pool: MagicMock = MagicMock()
        pool.session_for = MagicMock(
            return_value=_FakeSessionCtx(api),
        )
        q: MagicMock = self._queue()
        video_q: MagicMock = self._video_queue()
        video_q.enqueue_many = AsyncMock(
            side_effect=RuntimeError('redis'),
        )
        s: MagicMock = _settings(creator_video_ref_count=10)

        with self._page_patch(
            _raw_user('charli', followers=42, sec_uid='S9'),
            videos=[{'id': 'v1', 'author': {'uniqueId': 'charli'}}],
        ):
            await tool._process_creator(
                'charli', 'http://p:8080',
                tool.BrowserCreatorFetcher(pool), q, video_q, self.fm, s,
                '0', 'p', self._identity_maps(),
            )

        video_q.enqueue_many.assert_awaited_once_with(
            ['v1'], source='tiktok_creator',
        )
        q.update_tier.assert_awaited_once_with('charli', 42)
        q.release.assert_awaited_once_with('charli')

    async def test_failure_routes_to_handle_failure(self) -> None:
        api: MagicMock = MagicMock()
        pool: MagicMock = MagicMock()
        pool.session_for = MagicMock(
            return_value=_FakeSessionCtx(api),
        )
        q: MagicMock = self._queue()
        video_q: MagicMock = self._video_queue()
        s: MagicMock = _settings()
        with patch.object(
            tool, '_load_profile_page',
            AsyncMock(return_value=({'statusCode': 10202}, {})),
        ):
            await tool._process_creator(
                'ghost', 'http://p:8080',
                tool.BrowserCreatorFetcher(pool), q, video_q, self.fm, s,
                '0', 'p', self._identity_maps(),
            )
        q.record_unavailable.assert_awaited_once()
        q.remove.assert_not_awaited()
        q.update_tier.assert_not_awaited()

    async def test_below_min_subs_is_parked_and_not_persisted(
        self,
    ) -> None:
        api: MagicMock = MagicMock()
        pool: MagicMock = MagicMock()
        pool.session_for = MagicMock(
            return_value=_FakeSessionCtx(api),
        )
        q: MagicMock = self._queue()
        video_q: MagicMock = self._video_queue()
        maps: MagicMock = self._identity_maps()
        s: MagicMock = _settings(min_subs=100, creator_video_ref_count=10)
        with self._page_patch(
            _raw_user('tiny', followers=42, sec_uid='S9'),
            videos=[{'id': 'v1', 'author': {'uniqueId': 'tiny'}}],
        ):
            outcome: str | None = await tool._process_creator(
                'tiny', 'http://p:8080',
                tool.BrowserCreatorFetcher(pool), q, video_q, self.fm, s,
                '0', 'p', maps,
            )
        self.assertIsNone(outcome)
        # Nothing reaches disk, Redis identity maps, or the video queue.
        self.assertEqual(
            list(Path(self._tmp.name).rglob('*.json.br')), [],
        )
        maps.user_id_to_username.put.assert_not_awaited()
        maps.username_to_user_id.put.assert_not_awaited()
        video_q.enqueue_many.assert_not_awaited()
        # Parked as a terminal state instead of being released.
        q.park_low_subs.assert_awaited_once_with(
            'tiny', 42, worker_id='0', proxy_ip='p',
        )
        q.update_tier.assert_not_awaited()
        q.release.assert_not_awaited()

    async def _scrape(self, detail: dict) -> None:
        pool: MagicMock = MagicMock()
        pool.session_for = MagicMock(
            return_value=_FakeSessionCtx(MagicMock()),
        )
        with self._page_patch(detail):
            self.assertIsNone(await tool._process_creator(
                'charli', 'http://p:8080',
                tool.BrowserCreatorFetcher(pool), self._queue(),
                self._video_queue(), self.fm, _settings(), '0', 'p',
                self._identity_maps(),
            ))

    async def test_reassigned_username_keeps_both_files(self) -> None:
        old: Path = self.fm.uploaded_dir / 'tiktok-creator-charli.json.br'
        old.parent.mkdir(exist_ok=True)
        old.write_bytes(b'old')
        os.utime(old, (1, 1))
        await self._scrape(_raw_user('charli', sec_uid='S1'))
        await self._scrape(_raw_user('charli', sec_uid='S2'))
        self.assertEqual(
            sorted(p.name for p in self.fm.base_dir.glob('*.json.br')),
            ['tiktok-creatorid-S1.json.br', 'tiktok-creatorid-S2.json.br'],
        )
        self.assertTrue(old.exists())

    async def test_scrape_time_is_published(self) -> None:
        redis: Any = fake_freshness(self)
        await self._scrape(_raw_user('charli', sec_uid='S1'))
        record: dict = await self.fm.read_file(
            'tiktok-creatorid-S1.json.br',
        )
        self.assertEqual(await published(redis), {
            'fresh:1:tiktok:creator:S1': version_of(record),
        })

    async def test_unsafe_id_is_saved_under_username(self) -> None:
        await self._scrape(_raw_user('charli', sec_uid='../S1'))
        self.assertEqual(
            [p.name for p in Path(self._tmp.name).rglob('*.json.br')],
            ['tiktok-creatorname-charli.json.br'],
        )

    async def test_follower_count_at_min_subs_is_persisted(
        self,
    ) -> None:
        api: MagicMock = MagicMock()
        pool: MagicMock = MagicMock()
        pool.session_for = MagicMock(
            return_value=_FakeSessionCtx(api),
        )
        q: MagicMock = self._queue()
        s: MagicMock = _settings(min_subs=42)
        with self._page_patch(_raw_user('charli', followers=42)):
            await tool._process_creator(
                'charli', 'http://p:8080',
                tool.BrowserCreatorFetcher(pool), q, self._video_queue(),
                self.fm, s, '0', 'p', self._identity_maps(),
            )
        written: dict = await self.fm.read_file(
            'tiktok-creatorid-SEC.json.br',
        )
        self.assertEqual(written['follower_count'], 42)
        q.park_low_subs.assert_not_awaited()
        q.release.assert_awaited_once_with('charli')

    async def test_min_subs_zero_keeps_tiny_creators(self) -> None:
        api: MagicMock = MagicMock()
        pool: MagicMock = MagicMock()
        pool.session_for = MagicMock(
            return_value=_FakeSessionCtx(api),
        )
        q: MagicMock = self._queue()
        s: MagicMock = _settings(min_subs=0)
        with self._page_patch(_raw_user('tiny', followers=0)):
            await tool._process_creator(
                'tiny', 'http://p:8080',
                tool.BrowserCreatorFetcher(pool), q, self._video_queue(),
                self.fm, s, '0', 'p', self._identity_maps(),
            )
        written: dict = await self.fm.read_file(
            'tiktok-creatorid-SEC.json.br',
        )
        self.assertEqual(written['username'], 'tiny')
        q.park_low_subs.assert_not_awaited()


# ---------------------------------------------------------------
# _proxy_worker
# ---------------------------------------------------------------

class TestProxyWorker(unittest.IsolatedAsyncioTestCase):

    async def test_short_url_resolution_is_rate_limited(self) -> None:
        short_url = 'https://vm.tiktok.com/ZM123/'
        q = MagicMock()
        q.claim_batch = AsyncMock(return_value=[
            (short_url, short_url, 0.0),
        ])
        fetcher = MagicMock()
        fetcher.gate = AsyncMock()
        shutdown = asyncio.Event()

        async def _resolve(*_args: object) -> None:
            shutdown.set()

        with patch.object(tool, 'Watchdog'), patch.object(
            tool, '_resolve_and_enqueue_short_url', _resolve,
        ):
            await tool._proxy_worker(
                'http://p:8080', fetcher, q, MagicMock(),
                MagicMock(), _settings(), shutdown, '0', MagicMock(),
            )

        fetcher.gate.assert_awaited_once_with(
            'http://p:8080',
        )

    async def test_rebuilds_after_consecutive_bot_responses(self) -> None:
        q: MagicMock = MagicMock()
        q.claim_batch = AsyncMock(side_effect=[
            [('a', 'a', 0.0)],
            [('b', 'b', 0.0)],
            [('c', 'c', 0.0)],
        ])
        pool = MagicMock()
        pool.quarantine = AsyncMock()
        pool.rebuild = AsyncMock(return_value=True)
        s = _settings(
            creator_bot_failure_threshold=3,
            creator_bot_cooldown_seconds=60,
        )
        shutdown = asyncio.Event()

        async def _fake_process(*_args: object) -> str:
            return 'rate_limit'

        async def _sleep(seconds: float) -> None:
            self.assertEqual(seconds, 60)
            shutdown.set()

        with patch.object(tool, 'Watchdog'), patch.object(
            tool, '_process_creator', _fake_process,
        ), patch.object(tool.asyncio, 'sleep', _sleep):
            await tool._proxy_worker(
                'http://p:8080', pool, q, MagicMock(),
                MagicMock(), s, shutdown, '0', MagicMock(),
            )

        pool.quarantine.assert_awaited_once_with('http://p:8080')
        pool.rebuild.assert_awaited_once_with('http://p:8080')

    async def test_unavailable_never_opens_circuit(self) -> None:
        shutdown = asyncio.Event()
        claims = iter([
            [('a', 'a', 0.0)], [('b', 'b', 0.0)], [('c', 'c', 0.0)],
        ])

        async def _claim(*_args: object, **_kwargs: object) -> list:
            try:
                return next(claims)
            except StopIteration:
                shutdown.set()
                return []

        q: MagicMock = MagicMock()
        q.claim_batch = AsyncMock(side_effect=_claim)
        q.next_due_time = AsyncMock(return_value=None)
        pool = MagicMock()
        pool.quarantine = AsyncMock()
        pool.rebuild = AsyncMock(return_value=True)

        async def _fake_process(*_args: object) -> str:
            return 'unavailable'

        async def _sleep(_seconds: float) -> None:
            shutdown.set()

        with patch.object(tool, 'Watchdog'), patch.object(
            tool, '_process_creator', _fake_process,
        ), patch.object(tool.asyncio, 'sleep', _sleep):
            await tool._proxy_worker(
                'http://p:8080', pool, q, MagicMock(),
                MagicMock(), _settings(creator_bot_failure_threshold=1),
                shutdown, '0', MagicMock(),
            )

        self.assertGreaterEqual(q.claim_batch.await_count, 3)
        pool.quarantine.assert_not_awaited()
        pool.rebuild.assert_not_awaited()

    async def test_success_resets_bot_failure_count(self) -> None:
        q: MagicMock = MagicMock()
        q.claim_batch = AsyncMock(side_effect=[
            [('a', 'a', 0.0)], [('ok', 'ok', 0.0)],
            [('b', 'b', 0.0)], [('c', 'c', 0.0)],
            [('d', 'd', 0.0)],
        ])
        pool = MagicMock()
        pool.quarantine = AsyncMock()
        pool.rebuild = AsyncMock(return_value=True)
        s = _settings(
            creator_bot_failure_threshold=3,
            creator_bot_cooldown_seconds=60,
        )
        shutdown = asyncio.Event()
        outcomes = iter([
            'rate_limit', None, 'rate_limit', 'rate_limit', 'rate_limit',
        ])

        async def _fake_process(*_args: object) -> str | None:
            return next(outcomes)

        async def _sleep(_seconds: float) -> None:
            shutdown.set()

        with patch.object(tool, 'Watchdog'), patch.object(
            tool, '_process_creator', _fake_process,
        ), patch.object(tool.asyncio, 'sleep', _sleep):
            await tool._proxy_worker(
                'http://p:8080', pool, q, MagicMock(),
                MagicMock(), s, shutdown, '0', MagicMock(),
            )

        self.assertEqual(q.claim_batch.await_count, 5)
        pool.quarantine.assert_awaited_once()
        pool.rebuild.assert_awaited_once()

    async def test_bot_cooldown_backs_off_after_repeated_circuits(
        self,
    ) -> None:
        q: MagicMock = MagicMock()
        q.claim_batch = AsyncMock(side_effect=[
            [('a', 'a', 0.0)],
            [('b', 'b', 0.0)],
        ])
        pool = MagicMock()
        pool.quarantine = AsyncMock()
        pool.rebuild = AsyncMock(return_value=True)
        s = _settings(
            creator_bot_failure_threshold=1,
            creator_bot_cooldown_seconds=60,
            creator_bot_cooldown_max_seconds=120,
        )
        shutdown = asyncio.Event()
        sleeps: list[float] = []

        async def _fake_process(*_args: object) -> str:
            return 'rate_limit'

        async def _sleep(seconds: float) -> None:
            sleeps.append(seconds)
            if len(sleeps) == 2:
                shutdown.set()

        with patch.object(tool, 'Watchdog'), patch.object(
            tool, '_process_creator', _fake_process,
        ), patch.object(tool.asyncio, 'sleep', _sleep):
            await tool._proxy_worker(
                'http://p:8080', pool, q, MagicMock(),
                MagicMock(), s, shutdown, '0', MagicMock(),
            )

        self.assertEqual(sleeps, [60, 120])
        self.assertEqual(pool.quarantine.await_count, 2)
        self.assertEqual(pool.rebuild.await_count, 2)

    async def test_idle_sleeps_and_touches_watchdog(self) -> None:
        q: MagicMock = MagicMock()
        q.claim_batch = AsyncMock(return_value=[])
        q.next_due_time = AsyncMock(return_value=None)
        s: MagicMock = _settings()
        shutdown: asyncio.Event = asyncio.Event()

        async def _stop(_seconds: float) -> None:
            shutdown.set()

        with patch.object(tool, 'Watchdog') as wd, patch.object(
            tool.asyncio, 'sleep', _stop,
        ):
            await tool._proxy_worker(
                'http://p:8080', MagicMock(), q, MagicMock(),
                MagicMock(), s, shutdown, '0', MagicMock(),
            )
        q.claim_batch.assert_awaited()
        wd.get.return_value.touch_work.assert_called()

    async def test_claims_and_processes_one(self) -> None:
        q: MagicMock = MagicMock()
        q.claim_batch = AsyncMock(
            return_value=[('alice', 'alice', 0.0)],
        )
        s: MagicMock = _settings()
        shutdown: asyncio.Event = asyncio.Event()
        seen: list[str] = []

        async def _fake_process(username: str, *a: object) -> None:
            seen.append(username)
            shutdown.set()

        with patch.object(tool, 'Watchdog'), patch.object(
            tool, '_process_creator', _fake_process,
        ):
            await tool._proxy_worker(
                'http://p:8080', MagicMock(), q, MagicMock(),
                MagicMock(), s, shutdown, '0', MagicMock(),
            )
        self.assertEqual(seen, ['alice'])


# ---------------------------------------------------------------
# _build_queue
# ---------------------------------------------------------------

class TestBuildQueue(unittest.TestCase):

    def test_builds_redis_backend(self) -> None:
        s: MagicMock = _settings(redis_dsn='redis://h:6379/0')
        tiers: list[tool.TierConfig] = [
            tool.TierConfig(
                tier=1, min_subscribers=0, interval_hours=24,
            ),
        ]
        queue: MagicMock = MagicMock()
        queue._build_queue_keys.return_value = ['q1']
        with patch.object(
            tool, 'RedisCreatorQueue', return_value=queue,
        ) as rq:
            result = tool._build_queue(s, 'w1', tiers)
        rq.assert_called_once_with(
            'redis://h:6379/0', 'w1', 'tiktok',
            key_namespace='scrape',
        )
        self.assertIs(result, queue)
        self.assertEqual(queue._tiers, tiers)
        self.assertEqual(queue._key_queues, ['q1'])


# ---------------------------------------------------------------
# _run_worker topology
# ---------------------------------------------------------------

class TestRunWorkerTopology(unittest.IsolatedAsyncioTestCase):

    async def test_one_worker_per_ready_proxy(self) -> None:
        proxies: list[str] = [
            'http://p1:8080', 'http://p2:8080',
        ]
        pool: MagicMock = MagicMock()
        pool.bootstrap = AsyncMock()
        pool.shutdown = AsyncMock()
        pool.run_refresh_loop = AsyncMock()
        pool.ready_proxies = MagicMock(return_value=proxies)

        ctx: MagicMock = MagicMock()
        ctx.settings = _settings(creator_concurrency=len(proxies))
        ctx.settings.ms_token_ttl_seconds = 14400
        ctx.settings.ms_token_refresh_fraction = 0.75
        ctx.settings.ms_token_refresh_interval_seconds = 300
        ctx.settings.session_bootstrap_timeout_ms = 120000
        ctx.settings.creator_priority_queues = (
            '6:1000000,24:100000,72:10000,168:0'
        )
        ctx.proxies = proxies
        ctx.rate_limiter = MagicMock()

        worker_calls: list[str] = []

        async def _fake_worker(proxy: str, *a: object) -> None:
            worker_calls.append(proxy)

        async def _noop_loop(*a: object) -> None:
            await asyncio.sleep(0)

        with patch.object(
            tool, 'TikTokSessionPool', return_value=pool,
        ) as pool_cls, patch.object(
            tool, '_build_queue', return_value=MagicMock(),
        ), patch.object(
            tool, '_build_creator_identity_maps',
            return_value=MagicMock(),
        ), patch.object(
            tool, '_proxy_worker', _fake_worker,
        ), patch.object(
            tool, '_maintenance_loop', _noop_loop,
        ), patch.object(
            tool, 'AssetFileManagement',
        ):
            await tool._run_worker(ctx)

        self.assertEqual(worker_calls, proxies)
        self.assertEqual(
            pool_cls.call_args.kwargs['bootstrap_timeout_ms'],
            120000,
        )
        pool.bootstrap.assert_awaited_once()
        pool.shutdown.assert_awaited_once()

    async def test_creator_concurrency_caps_ready_proxy_workers(
        self,
    ) -> None:
        proxies: list[str] = [
            'http://p1:8080', 'http://p2:8080', 'http://p3:8080',
        ]
        pool: MagicMock = MagicMock()
        pool.bootstrap = AsyncMock()
        pool.shutdown = AsyncMock()
        pool.run_refresh_loop = AsyncMock()
        pool.ready_proxies = MagicMock(return_value=proxies)

        ctx: MagicMock = MagicMock()
        ctx.settings = _settings(creator_concurrency=2)
        ctx.settings.ms_token_ttl_seconds = 14400
        ctx.settings.ms_token_refresh_fraction = 0.75
        ctx.settings.ms_token_refresh_interval_seconds = 300
        ctx.settings.session_bootstrap_timeout_ms = 120000
        ctx.proxies = proxies
        ctx.rate_limiter = MagicMock()

        worker_calls: list[str] = []

        async def _fake_worker(proxy: str, *a: object) -> None:
            worker_calls.append(proxy)

        async def _noop_loop(*a: object) -> None:
            await asyncio.sleep(0)

        with patch.object(
            tool, 'TikTokSessionPool', return_value=pool,
        ) as pool_cls, patch.object(
            tool, '_build_queue', return_value=MagicMock(),
        ), patch.object(
            tool, '_build_creator_identity_maps',
            return_value=MagicMock(),
        ), patch.object(
            tool, '_proxy_worker', _fake_worker,
        ), patch.object(
            tool, '_maintenance_loop', _noop_loop,
        ), patch.object(
            tool, 'AssetFileManagement',
        ), patch.object(tool._LOGGER, 'info') as log_info:
            await tool._run_worker(ctx)

        self.assertEqual(worker_calls, proxies[:2])
        self.assertEqual(
            pool_cls.call_args.kwargs['proxies'],
            proxies[:2],
        )
        selection_log = next(
            call for call in log_info.call_args_list
            if call.args[0]
            == 'TikTok creator active proxy selection complete'
        )
        self.assertEqual(
            selection_log.kwargs['extra']['active_proxy_endpoints'],
            ['p1:8080', 'p2:8080'],
        )
        self.assertEqual(
            selection_log.kwargs['extra']['idle_ready_proxy_count'],
            1,
        )
        self.assertEqual(
            selection_log.kwargs['extra']['configured_concurrency'],
            2,
        )


# ---------------------------------------------------------------
# _maintenance_loop
# ---------------------------------------------------------------

class TestCreatorSessionProbe(unittest.IsolatedAsyncioTestCase):
    '''The creator probe reuses the profile-page navigation.'''

    async def test_probe_uses_profile_page_navigation(self) -> None:
        settings: MagicMock = MagicMock()
        settings.session_probe_enabled = True
        settings.creator_session_probe_usernames = ['probe_user_a']
        detail: dict[str, Any] = {
            'statusCode': 0,
            'userInfo': {'user': {'uniqueId': 'probe_user_a'}},
        }
        loader: AsyncMock = AsyncMock(return_value=(detail, {}))
        api: MagicMock = MagicMock()
        api.last_http_status = 200
        with patch.object(tool, '_load_profile_page', loader):
            probe = tool._session_probe(settings)
        self.assertIsNotNone(probe)
        self.assertEqual(await probe(api), 'ok')
        loader.assert_awaited_once_with(api, 'probe_user_a')

    def test_probe_off_by_default(self) -> None:
        settings: MagicMock = MagicMock()
        settings.session_probe_enabled = False
        settings.creator_session_probe_usernames = ['probe_user_a']
        self.assertIsNone(tool._session_probe(settings))

    async def test_pool_gets_probe_and_timeout(self) -> None:
        pool: MagicMock = MagicMock()
        pool.bootstrap = AsyncMock()
        pool.ready_proxies = MagicMock(return_value=[])
        settings: MagicMock = _settings()
        settings.session_probe_enabled = True
        settings.session_probe_timeout_seconds = 12.5
        settings.creator_session_probe_usernames = ['probe_user_a']
        ctx: MagicMock = MagicMock()
        ctx.proxies = ['http://p1:8080']
        with patch.object(
            tool, 'TikTokSessionPool', return_value=pool,
        ) as pool_cls:
            await tool._start_browser_fetcher(ctx, settings, '0')
        kwargs: dict[str, Any] = pool_cls.call_args.kwargs
        self.assertTrue(callable(kwargs['probe']))
        self.assertEqual(kwargs['probe_timeout_seconds'], 12.5)


class TestMaintenanceLoop(unittest.IsolatedAsyncioTestCase):

    async def test_recovers_claims_and_publishes_sizes(
        self,
    ) -> None:
        q: MagicMock = MagicMock()
        q.cleanup_stale_claims = AsyncMock(return_value=0)
        q.scan_and_recover_orphans_with_fleet_lock = AsyncMock(
            return_value={
                1: {
                    'queued': 2, 'claimed': 0,
                    'no_feeds': 0, 'orphan': 1,
                },
                2: {
                    'queued': 3, 'claimed': 0,
                    'no_feeds': 0, 'orphan': 0,
                },
            },
        )
        q.queue_sizes_by_tier = AsyncMock(
            return_value={1: 2, 2: 3},
        )
        s: MagicMock = _settings()
        shutdown: asyncio.Event = asyncio.Event()

        async def _stop(_seconds: float) -> None:
            shutdown.set()

        with patch.object(tool, 'Watchdog') as wd, patch.object(
            tool.asyncio, 'sleep', _stop,
        ):
            await tool._maintenance_loop(q, s, '0', shutdown)

        wd.get.return_value.touch_work.assert_called()
        q.scan_and_recover_orphans_with_fleet_lock.assert_awaited_once_with(
            recover=True,
        )
        q.cleanup_stale_claims.assert_not_awaited()
        self.assertEqual(
            tool.METRIC_SCRAPE_QUEUE_SIZE.labels(
                platform='tiktok', scraper='tiktok_creator',
                entity='creator', state='queued', worker_id='0',
            )._value.get(),
            5,
        )


# ---------------------------------------------------------------
# _raise_fd_limit
# ---------------------------------------------------------------

class TestRaiseFdLimit(unittest.TestCase):

    def test_raises_soft_to_hard(self) -> None:
        with patch.object(tool, 'resource') as res:
            res.RLIM_INFINITY = -1
            res.RLIMIT_NOFILE = 7
            res.getrlimit.return_value = (1024, 4096)
            tool._raise_fd_limit()
        res.setrlimit.assert_called_once_with(7, (4096, 4096))

    def test_unbounded_hard_uses_target(self) -> None:
        with patch.object(tool, 'resource') as res:
            res.RLIM_INFINITY = -1
            res.RLIMIT_NOFILE = 7
            res.getrlimit.return_value = (1024, -1)
            tool._raise_fd_limit()
        res.setrlimit.assert_called_once_with(
            7, (tool._FD_TARGET, -1),
        )


# ---------------------------------------------------------------
# metrics
# ---------------------------------------------------------------

class TestMetrics(unittest.TestCase):

    def test_generic_lifecycle_metrics_exist(self) -> None:
        from scrape_exchange.scraper_metrics import (
            METRIC_SCRAPE_QUEUE_ENQUEUES,
            METRIC_SCRAPE_QUEUE_SIZE,
            METRIC_SCRAPE_RECORDS_WRITTEN,
            METRIC_SCRAPE_RETRIES,
        )
        METRIC_SCRAPE_QUEUE_SIZE.labels(
            platform='tiktok', scraper='tiktok_creator',
            entity='creator', state='queued', worker_id='0',
        ).set(3)
        METRIC_SCRAPE_QUEUE_ENQUEUES.labels(
            platform='tiktok', scraper='tiktok_creator',
            entity='video', source='tiktok_creator',
        ).inc()
        METRIC_SCRAPE_RETRIES.labels(
            platform='tiktok', scraper='tiktok_creator',
            entity='creator', api='tiktokapi', reason='transient',
        ).inc()
        METRIC_SCRAPE_RECORDS_WRITTEN.labels(
            platform='tiktok', scraper='tiktok_creator',
            entity='creator',
        ).inc()


from scrape_exchange.tiktok.short_url import (
    ShortUrlOutcome,
    ShortUrlResolution,
)


class TestResolveAndEnqueueShortUrl(
    unittest.IsolatedAsyncioTestCase,
):

    def _queue(self) -> MagicMock:
        q: MagicMock = MagicMock()
        q.schedule_if_absent = AsyncMock(return_value=True)
        q.discard_member = AsyncMock()
        q.reschedule_in = AsyncMock()
        return q

    async def test_resolved_schedules_and_discards(self) -> None:
        q = self._queue()
        s = _settings()
        with patch.object(
            tool, 'resolve_creator_short_url',
            AsyncMock(return_value=ShortUrlResolution(
                ShortUrlOutcome.RESOLVED, 'alice',
            )),
        ):
            await tool._resolve_and_enqueue_short_url(
                'https://vm.tiktok.com/ZG', 'http://127.0.0.1:8080',
                q, s, 'w1', '127.0.0.1',
            )
        q.schedule_if_absent.assert_awaited_once()
        self.assertEqual(
            q.schedule_if_absent.await_args.args[0], 'alice',
        )
        q.discard_member.assert_awaited_once_with(
            'https://vm.tiktok.com/ZG',
        )
        q.reschedule_in.assert_not_awaited()

    async def test_transient_reschedules(self) -> None:
        q = self._queue()
        s = _settings()
        with patch.object(
            tool, 'resolve_creator_short_url',
            AsyncMock(return_value=ShortUrlResolution(
                ShortUrlOutcome.TRANSIENT,
            )),
        ):
            await tool._resolve_and_enqueue_short_url(
                'https://vm.tiktok.com/ZG', 'http://127.0.0.1:8080',
                q, s, 'w1', '127.0.0.1',
            )
        q.reschedule_in.assert_awaited_once_with(
            'https://vm.tiktok.com/ZG', 300,
        )
        q.discard_member.assert_not_awaited()
        q.schedule_if_absent.assert_not_awaited()

    async def test_unavailable_discards(self) -> None:
        q = self._queue()
        s = _settings()
        with patch.object(
            tool, 'resolve_creator_short_url',
            AsyncMock(return_value=ShortUrlResolution(
                ShortUrlOutcome.UNAVAILABLE,
            )),
        ):
            await tool._resolve_and_enqueue_short_url(
                'https://vm.tiktok.com/ZG', 'http://127.0.0.1:8080',
                q, s, 'w1', '127.0.0.1',
            )
        q.discard_member.assert_awaited_once_with(
            'https://vm.tiktok.com/ZG',
        )
        q.schedule_if_absent.assert_not_awaited()
        q.reschedule_in.assert_not_awaited()


class TestCreatorShortUrlSettings(unittest.TestCase):

    def test_short_url_settings_defaults(self) -> None:
        s = tool.CreatorSettings(
            proxies='http://127.0.0.1:8080',
            redis_dsn='redis://h:6379/0',
            _cli_parse_args=[],
        )
        self.assertEqual(
            s.creator_short_url_resolve_timeout_seconds, 10,
        )
        self.assertEqual(
            s.creator_short_url_retry_interval_seconds, 300,
        )
        self.assertIn('Mobile', s.creator_short_url_user_agent)




# ---------------------------------------------------------------
# _load_profile_page / _install_page_capture instrumentation
# ---------------------------------------------------------------

_SCRAPER: str = 'tiktok_creator'
_PLATFORM: str = 'tiktok'


def _api_call_value(endpoint: str, outcome: str) -> float:
    '''Current value of one tiktok_api_call_total child.'''
    return API_CALL_TOTAL.labels(
        platform=_PLATFORM,
        scraper=_SCRAPER,
        endpoint=endpoint,
        outcome=outcome,
        worker_id='0',
    )._value.get()


def _latency_count(endpoint: str) -> float:
    '''Current sample count of one call-latency histogram child.'''
    child: Any = API_CALL_DURATION_SECONDS.labels(
        platform=_PLATFORM,
        scraper=_SCRAPER,
        endpoint=endpoint,
        worker_id='0',
    )
    for metric in child.collect():
        for sample in metric.samples:
            if sample.name.endswith('_count'):
                return float(sample.value)
    raise AssertionError('histogram count sample not found')


def _profile_page_html() -> str:
    '''A profile page whose rehydration state holds a user.'''
    state: dict = {
        '__DEFAULT_SCOPE__': {
            'webapp.user-detail': _raw_user('someone'),
        },
    }
    return (
        '<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__" '
        f'type="application/json">{json.dumps(state)}</script>'
    )


class _FakeResponse:
    '''Playwright response double with optional resource timings.'''

    def __init__(
        self,
        url: str,
        body: str,
        timing: dict | None = None,
    ) -> None:
        self.url: str = url
        self._body: str = body
        self.text = AsyncMock(return_value=body)
        self.request: MagicMock = MagicMock()
        self.request.timing = timing


class _FakePage:
    '''Playwright page double that can replay real responses.'''

    def __init__(self) -> None:
        self.handlers: list[Any] = []
        self.content = AsyncMock(return_value='<html></html>')
        self.goto = AsyncMock()
        self.removed: list[Any] = []

    def on(self, event: str, handler: Any) -> None:
        self.handlers.append(handler)

    def remove_listener(self, event: str, handler: Any) -> None:
        self.removed.append(handler)

    def emit(self, response: Any) -> None:
        for handler in list(self.handlers):
            handler(response)


class _FakeProfileApi:
    '''Minimal API double exposing only what _load_profile_page uses.'''

    def __init__(self, page: _FakePage) -> None:
        self._page: _FakePage = page
        self._scraper_label: str = _SCRAPER
        self._worker_id: str = '0'

    def _get_session(self) -> tuple:
        session: MagicMock = MagicMock()
        session.page = self._page
        return None, session


class TestProfilePageMetrics(unittest.IsolatedAsyncioTestCase):
    '''The page-harvest path is the only TikTok API path left, so it
    must feed tiktok_api_call_total / _duration_seconds.'''

    def _api(self, page: _FakePage) -> _FakeProfileApi:
        return _FakeProfileApi(page)

    async def test_item_list_and_playlist_responses_are_counted(
        self,
    ) -> None:
        page: _FakePage = _FakePage()
        api: _FakeProfileApi = self._api(page)
        videos_before: float = _api_call_value('user_videos', 'success')
        playlists_before: float = _api_call_value(
            'user_playlists', 'success',
        )
        videos_latency_before: float = _latency_count('user_videos')

        def on_goto(*args: Any, **kwargs: Any) -> None:
            page.emit(_FakeResponse(
                'https://www.tiktok.com/api/post/item_list/?x=1',
                '{"itemList": [{"id": "1"}]}',
                {'requestStart': 100.0, 'responseEnd': 350.0},
            ))
            page.emit(_FakeResponse(
                'https://www.tiktok.com/api/user/playlist/?x=1',
                '{"playlistList": []}',
                {'requestStart': 10.0, 'responseEnd': 40.0},
            ))

        page.goto.side_effect = on_goto
        with (
            patch.object(tool, '_PROFILE_SETTLE_SECONDS', 0.0),
            patch.object(tool, '_PROFILE_POLL_SECONDS', 0.0),
        ):
            _, captured = await tool._load_profile_page(api, 'someone')
        await asyncio.sleep(0.01)

        self.assertEqual(captured['videos'], [{'itemList': [{'id': '1'}]}])
        self.assertEqual(
            _api_call_value('user_videos', 'success') - videos_before,
            1,
        )
        self.assertEqual(
            _api_call_value('user_playlists', 'success')
            - playlists_before,
            1,
        )
        self.assertEqual(
            _latency_count('user_videos') - videos_latency_before,
            1,
        )

    async def test_non_json_body_is_counted_as_transient(self) -> None:
        page: _FakePage = _FakePage()
        api: _FakeProfileApi = self._api(page)
        before: float = _api_call_value('repost_videos', 'transient')

        def on_goto(*args: Any, **kwargs: Any) -> None:
            page.emit(_FakeResponse(
                'https://www.tiktok.com/api/repost/item_list/',
                '<html>blocked</html>',
            ))

        page.goto.side_effect = on_goto
        with (
            patch.object(tool, '_PROFILE_SETTLE_SECONDS', 0.0),
            patch.object(tool, '_PROFILE_POLL_SECONDS', 0.0),
        ):
            await tool._load_profile_page(api, 'someone')
        await asyncio.sleep(0.01)

        self.assertEqual(
            _api_call_value('repost_videos', 'transient') - before,
            1,
        )

    async def test_successful_navigation_counts_user_info(self) -> None:
        page: _FakePage = _FakePage()
        api: _FakeProfileApi = self._api(page)
        page.content = AsyncMock(return_value=_profile_page_html())
        before: float = _api_call_value('user_info', 'success')
        latency_before: float = _latency_count('user_info')

        with (
            patch.object(tool, '_PROFILE_SETTLE_SECONDS', 0.0),
            patch.object(tool, '_PROFILE_POLL_SECONDS', 0.0),
        ):
            await tool._load_profile_page(api, 'someone')

        self.assertEqual(_api_call_value('user_info', 'success') - before, 1)
        self.assertEqual(_latency_count('user_info') - latency_before, 1)

    async def test_failed_navigation_counts_classified_outcome(
        self,
    ) -> None:
        page: _FakePage = _FakePage()
        page.goto.side_effect = RuntimeError('HTTP 429 Too Many Requests')
        api: _FakeProfileApi = self._api(page)
        before: float = _api_call_value('user_info', 'rate_limit')

        with (
            patch.object(tool, '_PROFILE_SETTLE_SECONDS', 0.0),
            patch.object(tool, '_PROFILE_POLL_SECONDS', 0.0),
            self.assertRaises(RuntimeError),
        ):
            await tool._load_profile_page(api, 'someone')

        self.assertEqual(
            _api_call_value('user_info', 'rate_limit') - before,
            1,
        )
        self.assertEqual(page.removed, [page.handlers[0]])

    def test_request_latency_uses_resource_timing(self) -> None:
        response: _FakeResponse = _FakeResponse(
            'https://www.tiktok.com/api/post/item_list/',
            '{}',
            {'requestStart': 250.0, 'responseEnd': 1750.0},
        )
        self.assertEqual(
            tool._request_latency_seconds(response), 1.5,
        )

    def test_request_latency_falls_back_when_absent(self) -> None:
        response: _FakeResponse = _FakeResponse(
            'https://www.tiktok.com/api/post/item_list/', '{}',
        )
        response.request.timing = None
        self.assertIsNone(tool._request_latency_seconds(response))


if __name__ == '__main__':
    unittest.main()
