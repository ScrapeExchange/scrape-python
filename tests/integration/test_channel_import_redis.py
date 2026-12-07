'''Integration tests for channel import queue fixes.

Requires a live Redis at redis://localhost:6379/1. Clears the
``youtube:channel:*`` namespace before and after each test.
'''

import asyncio
import time
import unittest
from typing import Any

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeProgress,
    ChannelScrapeQueueSettings,
    ChannelState,
    RedisChannelScrapeQueue,
)

REDIS_DSN: str = 'redis://localhost:6379/1'


def _cid(n: int) -> str:
    return f'UC{n:022d}'


def _handle(n: int) -> str:
    return f'chan{n}'


class TestChannelImportRedisIntegration(
    unittest.IsolatedAsyncioTestCase,
):

    async def asyncSetUp(self) -> None:
        self.redis: aioredis.Redis = aioredis.from_url(
            REDIS_DSN, decode_responses=True,
        )
        await self._clear()
        self.settings: ChannelScrapeQueueSettings = (
            ChannelScrapeQueueSettings(channel_reschedule_jitter=0.0)
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(self.redis, self.settings)
        )

    async def asyncTearDown(self) -> None:
        await self._clear()
        await self.redis.aclose()

    async def _clear(self) -> None:
        async for key in self.redis.scan_iter(
            match='youtube:channel:*',
        ):
            await self.redis.delete(key)

    async def test_heal_after_partial_admission(self) -> None:
        channel_id: str = 'UCintegheal0000000000000'
        member: str = f'i:{channel_id}'
        # A partial admission left the member scheduled but stateless.
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:0', {member: 0.0},
        )
        popped: list[str] = await self.queue.pop_scheduled(
            1, now=time.time(),
        )
        self.assertEqual(popped, [channel_id])
        meta_key: str = f'youtube:channel:meta:{member}'
        self.assertEqual(await self.redis.exists(meta_key), 0)
        progress: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(
                channel_id, existing=False,
            )
        )
        meta: dict[str, str] = await self.redis.hgetall(meta_key)
        self.assertEqual(meta.get('state'), 'scheduled')
        self.assertEqual(meta.get('channel_id'), channel_id)
        self.assertRegex(
            meta.get('created_at', ''), r'^[0-9]+$',
        )
        committed: bool | None = await self.queue.update_tier(
            channel_id,
            sub_count=10,
            now=1234.0,
            progress=progress,
            full_scrape=True,
            topic=False,
        )
        self.assertTrue(committed)
        scores: list[float | None] = [
            await self.redis.zscore(
                f'youtube:channel:queue:scheduled:{tier}',
                member,
            )
            for tier in range(
                len(self.settings.channel_priority_queues.split(',')),
            )
        ]
        scheduled: list[float] = [
            score for score in scores if score is not None
        ]
        self.assertEqual(len(scheduled), 1)

    async def test_promote_does_not_revive_terminal(self) -> None:
        channel_id: str = 'UCintegpromote0000000000'
        member: str = f'i:{channel_id}'
        handle_meta: str = 'youtube:channel:meta:h:foo'
        await self.redis.hset(
            f'youtube:channel:meta:{member}',
            mapping={'state': 'removed'},
        )
        await self.redis.hset(
            'youtube:channel:removed', member, '1',
        )
        await self.queue.enqueue_unresolved('foo', source='cli')
        outcome: str = await self.queue.promote_to_scheduled(
            'foo', channel_id,
        )
        self.assertEqual(outcome, 'existing')
        meta: dict[str, str] = await self.redis.hgetall(
            f'youtube:channel:meta:{member}',
        )
        self.assertEqual(meta.get('state'), 'removed')
        scores: list[float | None] = [
            await self.redis.zscore(
                f'youtube:channel:queue:scheduled:{tier}',
                member,
            )
            for tier in range(5)
        ]
        self.assertEqual(scores, [None] * 5)
        self.assertEqual(await self.redis.exists(handle_meta), 0)

    async def test_concurrent_admission_schedules_once(self) -> None:
        ids: list[str] = [_cid(n) for n in range(500)]
        other_redis: aioredis.Redis = aioredis.from_url(
            REDIS_DSN, decode_responses=True,
        )
        other_queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(other_redis, self.settings)
        )
        try:
            results: tuple[dict[str, str], dict[str, str]] = (
                await asyncio.gather(
                    self.queue.enqueue_new_many(
                        ids, source='cli', priority=False,
                    ),
                    other_queue.enqueue_new_many(
                        ids, source='cli', priority=False,
                    ),
                )
            )
        finally:
            await other_redis.aclose()
        new_count: int = sum(
            1
            for outcomes in results
            for outcome in outcomes.values()
            if outcome == 'new'
        )
        self.assertEqual(new_count, 500)
        for channel_id in ids:
            member: str = f'i:{channel_id}'
            memberships: int = 0
            for tier in range(5):
                score: float | None = await self.redis.zscore(
                    f'youtube:channel:queue:scheduled:{tier}',
                    member,
                )
                if score is not None:
                    memberships += 1
            self.assertEqual(memberships, 1)

    async def test_admission_interleaved_with_mark_and_promote(
        self,
    ) -> None:
        coros: list[Any] = []
        for n in range(50):
            channel_id: str = _cid(n)
            handle: str = _handle(n)
            await self.queue.enqueue_unresolved(
                handle, source='cli',
            )
            coros.append(
                self.queue.enqueue_new_many(
                    [channel_id], source='cli', priority=False,
                ),
            )
            coros.append(
                self.queue.mark(
                    f'i:{channel_id}', state=ChannelState.REMOVED,
                ),
            )
            coros.append(
                self.queue.promote_to_scheduled(handle, channel_id),
            )
        await asyncio.gather(*coros)
        for n in range(50):
            channel_id = _cid(n)
            member = f'i:{channel_id}'
            tier_count: int = 0
            for tier in range(5):
                score: float | None = await self.redis.zscore(
                    f'youtube:channel:queue:scheduled:{tier}',
                    member,
                )
                if score is not None:
                    tier_count += 1
            self.assertLessEqual(tier_count, 1)
            meta: dict[str, str] = await self.redis.hgetall(
                f'youtube:channel:meta:i:{channel_id}',
            )
            if meta.get('state') == 'removed':
                self.assertEqual(tier_count, 0)

    async def test_cold_script_cache_at_call(self) -> None:
        await self.redis.execute_command('SCRIPT', 'FLUSH')
        channel_id: str = _cid(0)
        outcomes: dict[str, str] = await self.queue.enqueue_new_many(
            [channel_id], source='cli', priority=False,
        )
        self.assertEqual(outcomes, {channel_id: 'new'})
        score: float | None = await self.redis.zscore(
            'youtube:channel:queue:scheduled:0',
            f'i:{channel_id}',
        )
        self.assertIsNotNone(score)

    async def test_wrong_type_meta_live(self) -> None:
        channel_id: str = _cid(1)
        await self.redis.set(
            f'youtube:channel:meta:i:{channel_id}', 'oops',
        )
        with self.assertRaises(ResponseError):
            await self.queue.enqueue_new_many(
                [channel_id], source='cli', priority=False,
            )
        score: float | None = await self.redis.zscore(
            'youtube:channel:queue:scheduled:0',
            f'i:{channel_id}',
        )
        self.assertIsNone(score)
