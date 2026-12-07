'''Unit tests for tools/yt_rss_prune_low_subs.py.

Seeds a fakeredis instance with the RSS queue's tier sorted sets and
the channel queue meta hashes, then runs the prune pass against it.
'''

import json
import unittest
from typing import Any

try:
    import fakeredis.aioredis
    HAS_FAKEREDIS: bool = True
except ImportError:
    HAS_FAKEREDIS = False

from scrape_exchange.channel_state_reader import RedisChannelStateReader
from scrape_exchange.creator_queue import RedisCreatorQueue
from tools.yt_rss_prune_low_subs import prune_queue

RSS_QUEUE_KEY: str = 'rss:youtube:queue:1'
EXCLUDED_KEY: str = 'rss:youtube:excluded'
CREATOR_STATE_KEY: str = 'rss:youtube:creator_state'


def meta_key(channel_id: str) -> str:
    return f'youtube:channel:meta:i:{channel_id}'


@unittest.skipUnless(HAS_FAKEREDIS, 'fakeredis not installed')
class TestPruneLowSubs(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue: RedisCreatorQueue = RedisCreatorQueue(
            redis_dsn='redis://fake',
            worker_id='test',
            platform='youtube',
            key_namespace='rss',
        )
        self.queue._redis = self.redis
        self.addAsyncCleanup(self.redis.aclose)

    async def _seed(
        self, channel_id: str, tier: int = 1,
        subscriber_count: int | None = None,
        topic: bool = False,
    ) -> None:
        await self.redis.zadd(
            f'rss:youtube:queue:{tier}', {channel_id: 1.0},
        )
        fields: dict[str, str] = {}
        if subscriber_count is not None:
            fields['subscriber_count'] = str(subscriber_count)
        if topic:
            fields['topic'] = '1'
        if fields:
            await self.redis.hset(
                meta_key(channel_id), mapping=fields,
            )

    async def test_dry_run_counts_but_changes_nothing(self) -> None:
        await self._seed('UC_small', subscriber_count=3)
        report, parked = await prune_queue(
            self.redis, self.queue,
            reader=RedisChannelStateReader(self.redis),
            threshold=10, apply=False,
        )
        self.assertEqual(report.scanned, 1)
        self.assertEqual(report.below_threshold, 1)
        self.assertEqual(report.parked, 0)
        self.assertEqual(len(parked), 1)
        self.assertIsNotNone(
            await self.redis.zscore(RSS_QUEUE_KEY, 'UC_small'),
        )
        self.assertFalse(
            await self.redis.sismember(EXCLUDED_KEY, 'UC_small'),
        )

    async def test_apply_parks_below_threshold(self) -> None:
        await self._seed('UC_small', subscriber_count=3)
        report, _ = await prune_queue(
            self.redis, self.queue,
            reader=RedisChannelStateReader(self.redis),
            threshold=10, apply=True,
        )
        self.assertEqual(report.parked, 1)
        self.assertIsNone(
            await self.redis.zscore(RSS_QUEUE_KEY, 'UC_small'),
        )
        self.assertTrue(
            await self.redis.sismember(EXCLUDED_KEY, 'UC_small'),
        )
        raw: Any = await self.redis.hget(
            CREATOR_STATE_KEY, 'UC_small',
        )
        state: dict = json.loads(raw)
        self.assertEqual(state['scrape_status'], 'low_subs')
        self.assertEqual(state['last_follower_count'], 3)

    async def test_keeps_channel_at_or_above_threshold(self) -> None:
        await self._seed('UC_big', subscriber_count=10)
        await self._seed('UC_huge', subscriber_count=5_000_000)
        report, _ = await prune_queue(
            self.redis, self.queue,
            reader=RedisChannelStateReader(self.redis),
            threshold=10, apply=True,
        )
        self.assertEqual(report.parked, 0)
        self.assertEqual(report.kept, 2)
        self.assertIsNotNone(
            await self.redis.zscore(RSS_QUEUE_KEY, 'UC_big'),
        )
        self.assertIsNotNone(
            await self.redis.zscore(RSS_QUEUE_KEY, 'UC_huge'),
        )

    async def test_unknown_count_kept_by_default(self) -> None:
        await self._seed('UC_unknown')
        report, _ = await prune_queue(
            self.redis, self.queue,
            reader=RedisChannelStateReader(self.redis),
            threshold=10, apply=True,
        )
        self.assertEqual(report.unknown, 1)
        self.assertEqual(report.parked, 0)
        self.assertIsNotNone(
            await self.redis.zscore(RSS_QUEUE_KEY, 'UC_unknown'),
        )

    async def test_unknown_count_removed_when_requested(self) -> None:
        await self._seed('UC_unknown')
        report, _ = await prune_queue(
            self.redis, self.queue,
            reader=RedisChannelStateReader(self.redis),
            threshold=10, apply=True,
            include_unknown=True,
        )
        self.assertEqual(report.parked, 1)
        self.assertIsNone(
            await self.redis.zscore(RSS_QUEUE_KEY, 'UC_unknown'),
        )
        raw: Any = await self.redis.hget(
            CREATOR_STATE_KEY, 'UC_unknown',
        )
        self.assertEqual(json.loads(raw)['scrape_status'], 'low_subs')
        self.assertNotIn(
            'last_follower_count', json.loads(raw),
        )

    async def test_topic_channel_is_exempt(self) -> None:
        await self._seed(
            'UC_topic', subscriber_count=2, topic=True,
        )
        report, _ = await prune_queue(
            self.redis, self.queue,
            reader=RedisChannelStateReader(self.redis),
            threshold=10, apply=True,
        )
        self.assertEqual(report.topic_exempt, 1)
        self.assertEqual(report.parked, 0)
        self.assertIsNotNone(
            await self.redis.zscore(
                'rss:youtube:queue:1', 'UC_topic',
            ),
        )

    async def test_limit_stops_the_scan(self) -> None:
        for index in range(5):
            await self._seed(
                f'UC_{index}', subscriber_count=1,
            )
        report, parked = await prune_queue(
            self.redis, self.queue,
            reader=RedisChannelStateReader(self.redis),
            threshold=10, apply=False,
            limit=2,
        )
        self.assertEqual(report.scanned, 2)
        self.assertEqual(len(parked), 2)

    async def test_scans_every_discovered_tier(self) -> None:
        await self._seed('UC_a', tier=1, subscriber_count=1)
        await self._seed('UC_b', tier=7, subscriber_count=1)
        report, parked = await prune_queue(
            self.redis, self.queue,
            reader=RedisChannelStateReader(self.redis),
            threshold=10, apply=True,
        )
        self.assertEqual(report.scanned, 2)
        self.assertEqual(report.parked, 2)
        self.assertEqual(sorted(report.by_tier), [1, 7])
        self.assertEqual(
            {entry['tier'] for entry in parked}, {1, 7},
        )
        self.assertIsNone(
            await self.redis.zscore(
                'rss:youtube:queue:7', 'UC_b',
            ),
        )


if __name__ == '__main__':
    unittest.main()
