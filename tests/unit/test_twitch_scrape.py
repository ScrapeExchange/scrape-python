'''Daemon processing with real queue state and compressed files.'''

import asyncio
import logging
import os
import tempfile
import unittest
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis

from scrape_exchange.creator_queue import RedisCreatorQueue
from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.twitch.settings import TwitchScraperSettings
from scrape_exchange.twitch.twitch_creator import TwitchCreator
from scrape_exchange.twitch.twitch_error_classification import (
    ProfileIdentityError,
    ProfileRateLimitError,
    ProfileUnavailableError,
)
from tests.unit._fake_freshness import (
    fake_freshness,
    published,
    version_of,
)
from tools.tw_creator_scrape import (
    PREFIX_RANKINGS,
    USERNAME_PREFIXES,
    _maintenance,
    build_queue,
    process_creator,
    save_creator,
)


class TestTwitchScrape(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.directory: tempfile.TemporaryDirectory = (
            tempfile.TemporaryDirectory()
        )
        self.settings: TwitchScraperSettings = TwitchScraperSettings(
            _env_file=None, _cli_parse_args=[],
            redis_dsn='redis://localhost',
            creator_data_directory=self.directory.name,
        )
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        with patch('scrape_exchange.creator_queue.redis_from_url',
                   return_value=self.redis):
            self.queue: RedisCreatorQueue = build_queue(self.settings, 'test')
        self.fm: AssetFileManagement = AssetFileManagement(
            self.directory.name,
            prefix_rankings=PREFIX_RANKINGS,
            username_prefixes=USERNAME_PREFIXES,
        )
        self.creator: TwitchCreator = TwitchCreator(
            username='example', user_id='123', url='https://localhost/example',
            scraped_timestamp=datetime.now(UTC), follower_count=0,
        )
        self.pool: MagicMock = MagicMock()

        @asynccontextmanager
        async def session(proxy: str) -> AsyncIterator[MagicMock]:
            yield MagicMock()

        self.pool.session_for = session
        self.pool.limiter = MagicMock()
        await self.queue.add_member('example', 'example', 0)
        await self.queue.reschedule('example')
        await self.queue.claim_batch(1, 'test')

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()
        self.directory.cleanup()

    async def process(self) -> str | None:
        return await process_creator(
            'example', 'direct', self.pool, self.queue, self.fm,
            self.settings, 'test', 'test',
        )

    def saved(self) -> list[str]:
        return sorted(
            path.name for path in self.fm.base_dir.glob('*.json.br')
        )

    async def test_twitch_rejects_changed_id_from_queue(self) -> None:
        with self.assertRaises(ProfileIdentityError):
            await save_creator(self.creator, self.fm, '456')
        self.assertEqual(self.saved(), [])

    async def test_missing_id_keeps_existing_files(self) -> None:
        names: list[str] = [
            'twitch-creator-example.json.br', 'twitch-creatorid-123.json.br',
        ]
        name: str
        for name in names:
            (self.fm.base_dir / name).write_bytes(b'old')
            os.utime(self.fm.base_dir / name, (1, 1))
        self.creator.user_id = None
        with patch(
            'tools.tw_creator_scrape.METRIC_FILES_WITHOUT_STABLE_ID',
        ) as metric:
            await save_creator(self.creator, self.fm)
        self.assertEqual(self.saved(), sorted(
            [*names, 'twitch-creatorname-example.json.br'],
        ))
        for name in names:
            self.assertEqual((self.fm.base_dir / name).read_bytes(), b'old')
        metric.labels.assert_called_once_with(
            platform='twitch', scraper='twitch_creator', entity='creator',
        )
        metric.labels.return_value.inc.assert_called_once_with()

    async def test_success_writes_record_and_reschedules(self) -> None:
        with patch('tools.tw_creator_scrape.fetch_profile',
                   AsyncMock(return_value=self.creator)):
            self.assertIsNone(await self.process())
        record: dict = await self.fm.read_file('twitch-creatorid-123.json.br')
        self.assertEqual(record['user_id'], '123')
        self.assertEqual(record['follower_count'], 0)
        state: dict = await self.queue.show_member('example')
        self.assertEqual(state['state'], 'queued')
        self.assertEqual(state['scrape_status'], 'scraped')

    async def test_scrape_time_is_published(self) -> None:
        index_redis: Any = fake_freshness(self)
        with patch('tools.tw_creator_scrape.fetch_profile',
                   AsyncMock(return_value=self.creator)):
            self.assertIsNone(await self.process())
        self.assertEqual(await published(index_redis), {
            'fresh:1:twitch:creator:123': version_of(
                self.creator.to_dict(),
            ),
        })

    async def test_missing_count_keeps_refresh_tier(self) -> None:
        previous_tier: int = await self.queue.get_tier('example')
        self.creator.follower_count = None
        with patch('tools.tw_creator_scrape.fetch_profile',
                   AsyncMock(return_value=self.creator)):
            self.assertIsNone(await self.process())
        self.assertEqual(await self.queue.get_tier('example'), previous_tier)
        state: dict = await self.queue.get_scrape_state('example')
        self.assertFalse(state['follower_count_known'])
        self.assertNotIn('last_follower_count', state)

    async def test_maintenance_recovers_expired_claim(self) -> None:
        await self.redis.hdel(self.queue._key_claims, 'example')
        with patch('tools.tw_creator_scrape.asyncio.sleep',
                   AsyncMock(side_effect=asyncio.CancelledError)), (
            self.assertRaises(asyncio.CancelledError)
        ):
            await _maintenance(self.queue, self.settings, 'test')
        self.assertEqual(
            (await self.queue.show_member('example'))['state'], 'queued',
        )
        self.assertLessEqual(
            await self.redis.ttl(self.queue._orphan_recovery_lock_key()),
            self.settings.creator_orphan_recovery_interval_seconds,
        )

    async def test_identity_conflict_preserves_file_and_parks_creator(
        self,
    ) -> None:
        await self.fm.write_file(
            'twitch-creatorid-123.json.br', self.creator.to_dict(),
        )
        await self.queue.record_scrape_success(
            'example', follower_count=0, evidence={'user_id': '123'},
        )
        self.creator.user_id = '456'
        with patch('tools.tw_creator_scrape.fetch_profile',
                   AsyncMock(return_value=self.creator)):
            self.assertEqual(await self.process(), 'identity_conflict')
        self.assertEqual(self.saved(), ['twitch-creatorid-123.json.br'])
        record: dict = await self.fm.read_file('twitch-creatorid-123.json.br')
        self.assertEqual(record['user_id'], '123')
        self.assertEqual(
            (await self.queue.show_member('example'))['state'], 'removed',
        )

    async def test_write_failure_does_not_mark_success(self) -> None:
        with patch('tools.tw_creator_scrape.fetch_profile',
                   AsyncMock(return_value=self.creator)), patch.object(
            self.fm, 'write_scrape',
            AsyncMock(side_effect=OSError('disk full')),
        ):
            self.assertEqual(await self.process(), 'storage')
        state: dict = await self.queue.get_scrape_state('example')
        self.assertNotIn('last_success_at', state)
        self.assertEqual(state['scrape_status'], 'storage')

    async def test_removed_claim_is_not_written_or_rescheduled(self) -> None:
        await self.queue.exclude('example')
        with patch('tools.tw_creator_scrape.fetch_profile',
                   AsyncMock(return_value=self.creator)):
            self.assertEqual(await self.process(), 'claim_lost')
        self.assertEqual(self.saved(), [])
        self.assertEqual(
            (await self.queue.show_member('example'))['state'], 'removed',
        )

    async def test_connectivity_failure_logs_at_debug(self) -> None:
        for error, level in (
            (TimeoutError(), logging.DEBUG),
            (ProfileRateLimitError(), logging.WARNING),
        ):
            with self.subTest(error=type(error).__name__):
                await self.queue.reschedule('example')
                await self.queue.claim_batch(1, 'test')
                with (
                    patch('tools.tw_creator_scrape.fetch_profile',
                          AsyncMock(side_effect=error)),
                    self.assertLogs('tools.tw_creator_scrape', 'DEBUG') as logs,
                ):
                    await self.process()
                self.assertEqual(
                    [record.levelno for record in logs.records], [level],
                )

    async def test_profile_fetch_is_not_cancelled_by_the_tool(self) -> None:
        '''fetch_profile bounds its own Playwright calls; an outer
        asyncio timeout would cancel a navigation mid-flight and orphan
        Playwright's reply future.'''
        cancelled: list[bool] = []

        async def slow_fetch(*args: object, **kwargs: object) -> None:
            try:
                await asyncio.sleep(0.1)
            except asyncio.CancelledError:
                cancelled.append(True)
                raise
            raise TimeoutError('Playwright navigation timeout')

        self.settings = self.settings.model_copy(
            update={'creator_profile_timeout_seconds': 0.05},
        )
        with patch('tools.tw_creator_scrape.fetch_profile',
                   AsyncMock(side_effect=slow_fetch)):
            await self.process()
        self.assertEqual(cancelled, [])

    async def test_third_miss_is_hard_and_keeps_user_id(self) -> None:
        await self.queue.record_scrape_success(
            'example', follower_count=0, evidence={'user_id': '123'},
        )
        state: str
        for state in ('queued', 'queued', 'hard_unavailable'):
            await self.queue.reschedule('example')
            await self.queue.claim_batch(1, 'test')
            with patch('tools.tw_creator_scrape.fetch_profile',
                       AsyncMock(side_effect=ProfileUnavailableError())):
                self.assertEqual(await self.process(), 'unavailable')
            self.assertEqual(
                (await self.queue.show_member('example'))['state'], state,
            )
        self.assertEqual(
            (await self.queue.get_scrape_state('example'))['user_id'], '123',
        )

    async def test_one_failure_keeps_creator_queued(self) -> None:
        for error, reason, expected_state in (
            (ProfileRateLimitError(), 'rate_limit', 'queued'),
            (ProfileUnavailableError(), 'unavailable', 'queued'),
        ):
            with self.subTest(reason=reason):
                await self.queue.reschedule('example')
                await self.queue.claim_batch(1, 'test')
                with patch('tools.tw_creator_scrape.fetch_profile',
                           AsyncMock(side_effect=error)):
                    self.assertEqual(await self.process(), reason)
                self.assertEqual(
                    (await self.queue.show_member('example'))['state'],
                    expected_state,
                )
