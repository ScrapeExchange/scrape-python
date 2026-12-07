'''Interface tests for the extended ChannelScrapeQueue.

The Redis backend keeps today's behaviour; these tests pin the async
iterator form of ``iter_parked``, the ``top_parked`` selection order,
and the new no-ops the channel-state server will need.
'''

import json
import unittest
from typing import Any

import fakeredis.aioredis

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueue,
    ChannelScrapeQueueSettings,
    ChannelState,
    RedisChannelScrapeQueue,
)

NOW: float = 1_000_000.0


class _QueueInterfaceTestBase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.settings: ChannelScrapeQueueSettings = (
            ChannelScrapeQueueSettings(channel_reschedule_jitter=0.0)
        )
        self.queue: RedisChannelScrapeQueue = RedisChannelScrapeQueue(
            self.redis, self.settings,
        )

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()


class TestIterParked(_QueueInterfaceTestBase):

    async def test_iter_parked_yields_all(self) -> None:
        member: str
        for index in range(30):
            member = f'i:UC{index:03d}'
            await self.redis.hset(
                self.queue._k_state(ChannelState.LOW_SUBS),
                member,
                json.dumps({'subscriber_count': str(index)}),
            )
        await self.redis.hset(
            self.queue._k_state(ChannelState.LOW_SUBS),
            'i:UCbad',
            'not json',
        )
        pairs: list[tuple[str, dict[str, Any]]] = [
            (member, record)
            async for member, record in self.queue.iter_parked(
                ChannelState.LOW_SUBS,
            )
        ]
        found: dict[str, dict[str, Any]] = dict(pairs)
        self.assertEqual(len(found), 31)
        self.assertEqual(found['i:UC000']['subscriber_count'], '0')
        self.assertEqual(found['i:UC029']['subscriber_count'], '29')
        self.assertEqual(found['i:UCbad'], {})


class TestTopParked(_QueueInterfaceTestBase):

    async def _park(
        self, channel_id: str, record: dict[str, Any],
    ) -> None:
        await self.redis.hset(
            self.queue._k_state(ChannelState.LOW_SUBS),
            f'i:{channel_id}',
            json.dumps(record),
        )

    async def test_top_parked_orders_never_checked_then_largest(
        self,
    ) -> None:
        await self._park('UCchecked_old', {
            'subscriber_count': '100', 'checked_at': NOW - 100.0,
        })
        await self._park('UCchecked_recent', {
            'subscriber_count': '9000', 'checked_at': NOW + 100.0,
        })
        await self._park('UCnever_small', {
            'subscriber_count': '50',
        })
        await self._park('UCnever_large', {
            'subscriber_count': '200',
        })
        await self._park('UCnever_unknown', {})
        await self._park('UCchecked_unknown', {
            'checked_at': NOW - 100.0,
        })
        top: list[tuple[str, dict[str, Any]]] = (
            await self.queue.top_parked(
                ChannelState.LOW_SUBS, 5, checked_before=NOW,
            )
        )
        order: list[str] = [member for member, _ in top]
        self.assertEqual(order, [
            'i:UCnever_large',
            'i:UCnever_small',
            'i:UCnever_unknown',
            'i:UCchecked_old',
            'i:UCchecked_unknown',
        ])
        limited: list[tuple[str, dict[str, Any]]] = (
            await self.queue.top_parked(
                ChannelState.LOW_SUBS, 2, checked_before=NOW,
            )
        )
        self.assertEqual(
            [member for member, _ in limited],
            ['i:UCnever_large', 'i:UCnever_small'],
        )


class TestTouchAndRelease(_QueueInterfaceTestBase):

    async def test_touch_is_noop_true(self) -> None:
        before: dict[str, str] = await self.redis.hgetall(
            self.queue._k_state(ChannelState.LOW_SUBS),
        )
        self.assertTrue(await self.queue.touch('UCabcdefghijklmnopqrstuv'))
        after: dict[str, str] = await self.redis.hgetall(
            self.queue._k_state(ChannelState.LOW_SUBS),
        )
        self.assertEqual(before, after)

    async def test_mark_low_subs_released_adds_to_set(self) -> None:
        await self.queue.mark_low_subs_released('UCabcdefghijklmnopqrstuv')
        self.assertTrue(await self.redis.sismember(
            'youtube:channel:low_subs_released',
            'UCabcdefghijklmnopqrstuv',
        ))


class TestIterScheduled(_QueueInterfaceTestBase):

    async def test_iter_scheduled_yields_member_and_due(self) -> None:
        key: str = self.queue._k_scheduled(1)
        await self.redis.zadd(key, {
            'i:UCa': 100.5,
            'i:UCb': 200.0,
        })
        pairs: list[tuple[str, float]] = [
            (member, due)
            async for member, due in self.queue.iter_scheduled(1)
        ]
        self.assertEqual(sorted(pairs), [
            ('i:UCa', 100.5),
            ('i:UCb', 200.0),
        ])


class TestAbcDeclaresInterface(unittest.TestCase):

    def test_abc_declares_interface(self) -> None:
        names: tuple[str, ...] = (
            'touch',
            'get_scrape_progress',
            'count_listing',
            'mark_low_subs_released',
            'iter_parked',
            'top_parked',
            'iter_scheduled',
            'topic_tier',
        )
        name: str
        for name in names:
            method: Any = getattr(ChannelScrapeQueue, name)
            self.assertTrue(
                getattr(method, '__isabstractmethod__', False),
                f'{name} is not abstract',
            )
        self.assertEqual(RedisChannelScrapeQueue.backend, 'redis')


if __name__ == '__main__':
    unittest.main()
