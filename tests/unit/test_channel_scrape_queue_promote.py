'''Unit tests for the ``promote_to_scheduled`` return contract.

Resolution moves an unresolved handle onto an existing channel
record. The promotion must never resurrect a terminal channel,
must not re-score an already-scheduled one, and must not queue a
popped-but-stateful channel. It reports the outcome as
``'promoted'`` (new channel scheduled) or ``'existing'`` (channel
ID already known in any form).
'''

import unittest

import fakeredis.aioredis

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueueSettings,
    RedisChannelScrapeQueue,
)

_CHANNEL_ID: str = 'UCfoo00000000000000000000'
_MEMBER: str = f'i:{_CHANNEL_ID}'
_META_ID: str = f'youtube:channel:meta:i:{_CHANNEL_ID}'
_META_HANDLE: str = 'youtube:channel:meta:h:foo'
_UNRESOLVED: str = 'youtube:channel:queue:unresolved'
_TIERS: str = 'youtube:channel:tiers'
_REMOVED: str = 'youtube:channel:removed'
_TIER_COUNT: int = 5


def _scheduled_key(tier: int) -> str:
    return f'youtube:channel:queue:scheduled:{tier}'


class TestPromoteToScheduled(
    unittest.IsolatedAsyncioTestCase,
):
    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(
                decode_responses=True,
            )
        )
        self.settings: ChannelScrapeQueueSettings = (
            ChannelScrapeQueueSettings(
                channel_reschedule_jitter=0.0,
            )
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis, self.settings,
            )
        )

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()

    async def _seed_handle(
        self,
        source: str = 'cli',
    ) -> None:
        await self.queue.enqueue_unresolved(
            'foo', source=source,
        )
        await self.redis.hset(_META_HANDLE, 'note', 'x')

    async def _tier_scores(self) -> list[float | None]:
        scores: list[float | None] = [
            await self.redis.zscore(
                _scheduled_key(tier), _MEMBER,
            )
            for tier in range(_TIER_COUNT)
        ]
        return scores

    async def test_promote_terminal_target_keeps_terminal(
        self,
    ) -> None:
        await self.redis.hset(
            _META_ID, mapping={'state': 'removed'},
        )
        await self.redis.hset(_REMOVED, _MEMBER, '1')
        await self._seed_handle()
        result: str = await self.queue.promote_to_scheduled(
            'foo', _CHANNEL_ID,
        )
        self.assertEqual(result, 'existing')
        state: str | None = await self.redis.hget(
            _META_ID, 'state',
        )
        self.assertEqual(state, 'removed')
        scores: list[float | None] = (
            await self._tier_scores()
        )
        self.assertEqual(scores, [None] * _TIER_COUNT)
        unresolved_score: float | None = (
            await self.redis.zscore(_UNRESOLVED, 'h:foo')
        )
        self.assertIsNone(unresolved_score)
        self.assertEqual(
            await self.redis.exists(_META_HANDLE), 0,
        )
        handle: str | None = await self.redis.hget(
            _META_ID, 'handle',
        )
        self.assertEqual(handle, 'foo')

    async def test_promote_scheduled_target_keeps_score(
        self,
    ) -> None:
        await self.redis.hset(_TIERS, _CHANNEL_ID, '2')
        await self.redis.zadd(
            _scheduled_key(2), {_MEMBER: 123.0},
        )
        await self.redis.hset(
            _META_ID, mapping={'state': 'scheduled'},
        )
        await self._seed_handle()
        result: str = await self.queue.promote_to_scheduled(
            'foo', _CHANNEL_ID,
        )
        self.assertEqual(result, 'existing')
        score2: float | None = await self.redis.zscore(
            _scheduled_key(2), _MEMBER,
        )
        self.assertEqual(score2, 123.0)
        others: list[float | None] = [
            await self.redis.zscore(
                _scheduled_key(tier), _MEMBER,
            )
            for tier in (0, 1, 3, 4)
        ]
        self.assertEqual(others, [None] * 4)

    async def test_promote_stateful_unqueued_target_untouched(
        self,
    ) -> None:
        await self.redis.hset(
            _META_ID, mapping={'state': 'scheduled'},
        )
        await self._seed_handle()
        result: str = await self.queue.promote_to_scheduled(
            'foo', _CHANNEL_ID,
        )
        self.assertEqual(result, 'existing')
        scores: list[float | None] = (
            await self._tier_scores()
        )
        self.assertEqual(scores, [None] * _TIER_COUNT)

    async def test_promote_new_target_unchanged_behaviour(
        self,
    ) -> None:
        await self._seed_handle(source='importer')
        result: str = await self.queue.promote_to_scheduled(
            'foo', _CHANNEL_ID,
        )
        self.assertEqual(result, 'promoted')
        score0: float | None = await self.redis.zscore(
            _scheduled_key(0), _MEMBER,
        )
        self.assertEqual(score0, 0.0)
        others: list[float | None] = [
            await self.redis.zscore(
                _scheduled_key(tier), _MEMBER,
            )
            for tier in (1, 2, 3, 4)
        ]
        self.assertEqual(others, [None] * 4)
        meta: dict[str, str] = await self.redis.hgetall(
            _META_ID,
        )
        self.assertEqual(meta.get('state'), 'scheduled')
        self.assertEqual(
            meta.get('channel_id'), _CHANNEL_ID,
        )
        self.assertEqual(meta.get('handle'), 'foo')
        self.assertEqual(meta.get('source'), 'importer')
        self.assertEqual(meta.get('note'), 'x')
        self.assertEqual(
            await self.redis.exists(_META_HANDLE), 0,
        )
        unresolved_score: float | None = (
            await self.redis.zscore(_UNRESOLVED, 'h:foo')
        )
        self.assertIsNone(unresolved_score)
