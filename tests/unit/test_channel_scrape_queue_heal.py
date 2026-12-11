'''Unit tests for the worker heal in ``get_scrape_progress``.

A member popped from a scheduled tier should always have channel
metadata. When an older enqueue path left it stateless, the worker
heals the record so the scrape commit can succeed.
'''

import time
import unittest

import fakeredis.aioredis

from scrape_exchange.channel_scrape_queue import (
    CHANNEL_META_STATE_HEALED,
    ChannelScrapeProgress,
    ChannelScrapeQueueSettings,
    RedisChannelScrapeQueue,
)

_LOGGER_NAME: str = 'scrape_exchange.channel_scrape_queue'
_TIER_ZSET: str = 'youtube:channel:queue:scheduled:0'


class TestGetScrapeProgressHeal(
    unittest.IsolatedAsyncioTestCase,
):
    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(
                decode_responses=True,
            )
        )
        self.settings: ChannelScrapeQueueSettings = (
            ChannelScrapeQueueSettings(channel_reschedule_jitter=0.0)
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis, self.settings,
            )
        )
        self.channel_id: str = 'UCstateless00000000000000'
        self.member: str = f'i:{self.channel_id}'
        self.meta_key: str = (
            f'youtube:channel:meta:{self.member}'
        )

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()

    async def _pop_stateless(self) -> None:
        await self.redis.zadd(
            _TIER_ZSET, {self.member: 0.0},
        )
        popped: list[str] = await self.queue.pop_scheduled(
            1, now=time.time(),
        )
        self.assertEqual(popped, [self.channel_id])
        self.assertEqual(
            await self.redis.exists(self.meta_key), 0,
        )

    def _healed_count(self) -> float:
        return CHANNEL_META_STATE_HEALED._value.get()

    async def test_stateless_member_gets_scheduled_state(
        self,
    ) -> None:
        await self._pop_stateless()
        before: float = self._healed_count()
        with self.assertLogs(
            _LOGGER_NAME, level='WARNING',
        ) as logs:
            progress: ChannelScrapeProgress = (
                await self.queue.get_scrape_progress(
                    self.channel_id, existing=False,
                )
            )
        self.assertEqual(progress.successful_scrapes, 0)
        self.assertEqual(progress.next_full_scrape, 1)
        meta: dict[str, str] = await self.redis.hgetall(
            self.meta_key,
        )
        self.assertEqual(
            meta.get('state'), 'scheduled',
        )
        self.assertEqual(
            meta.get('channel_id'), self.channel_id,
        )
        created_at: str | None = meta.get('created_at')
        self.assertIsNotNone(created_at)
        self.assertRegex(created_at, r'^[0-9]+$')
        self.assertEqual(
            self._healed_count(), before + 1,
        )
        self.assertEqual(len(logs.output), 1)
        self.assertIn(self.channel_id, logs.output[0])

    async def test_existing_state_untouched(self) -> None:
        await self._pop_stateless()
        await self.redis.hset(
            self.meta_key,
            mapping={
                'state': 'scheduled',
                'created_at': '5',
            },
        )
        before: float = self._healed_count()
        with self.assertNoLogs(
            _LOGGER_NAME, level='WARNING',
        ):
            await self.queue.get_scrape_progress(
                self.channel_id, existing=False,
            )
        meta: dict[str, str] = await self.redis.hgetall(
            self.meta_key,
        )
        self.assertEqual(meta.get('created_at'), '5')
        self.assertEqual(
            self._healed_count(), before,
        )

    async def test_heal_lets_update_tier_commit(
        self,
    ) -> None:
        await self._pop_stateless()
        progress: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(
                self.channel_id, existing=False,
            )
        )
        committed: bool | None = await self.queue.update_tier(
            self.channel_id,
            sub_count=10,
            now=1234.0,
            progress=progress,
            full_scrape=True,
            topic=False,
        )
        self.assertTrue(committed)
        tier_count: int = len(
            self.settings.channel_priority_queues.split(','),
        )
        scores: list[float | None] = [
            await self.redis.zscore(
                f'youtube:channel:queue:scheduled:{tier}',
                self.member,
            )
            for tier in range(tier_count)
        ]
        scheduled: list[float] = [
            score for score in scores if score is not None
        ]
        self.assertEqual(len(scheduled), 1)
