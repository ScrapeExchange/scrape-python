'''
Unit tests for a RedisCreatorQueue that reads names from another
hash (``names_key``) instead of keeping its own creators hash and
names set. The YouTube RSS queue works this way.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import unittest
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import fakeredis.aioredis

from scrape_exchange.creator_queue import (
    YOUTUBE_NAMES_KEY,
    RedisCreatorQueue,
    TierConfig,
    parse_priority_queues,
)

CREATORS: str = 'rss:youtube:creators'
NAMES: str = 'rss:youtube:names'
TIERS: str = 'rss:youtube:tiers'


class TestSharedNames(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.queue: RedisCreatorQueue = RedisCreatorQueue(
            redis_dsn='redis://fake', worker_id='w1',
            platform='youtube', names_key=YOUTUBE_NAMES_KEY,
        )
        self.queue._redis = self.redis
        self.tiers: list[TierConfig] = parse_priority_queues(
            '1:1000000,12:4000,168:0',
        )
        await self.queue.prepare(self.tiers)

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    async def _assert_no_copies(self) -> None:
        self.assertEqual(await self.redis.exists(CREATORS, NAMES), 0)

    async def test_add_creator_stores_no_copy_of_the_name(self) -> None:
        self.assertTrue(await self.queue.add_creator(
            'UCnew', 'newhandle', self.tiers, 5000,
        ))
        await self._assert_no_copies()
        self.assertEqual(await self.redis.hget(TIERS, 'UCnew'), '2')
        self.assertEqual(
            await self.redis.hget(YOUTUBE_NAMES_KEY, 'UCnew'), 'newhandle',
        )

    async def test_add_creator_keeps_the_name_in_the_map(self) -> None:
        await self.redis.hset(YOUTUBE_NAMES_KEY, 'UCnew', 'current')
        await self.queue.add_creator('UCnew', 'old', self.tiers, 5000)
        self.assertEqual(
            await self.redis.hget(YOUTUBE_NAMES_KEY, 'UCnew'), 'current',
        )

    async def test_an_id_is_not_stored_as_a_name(self) -> None:
        await self.queue.add_creator('UCnew', 'UCnew', self.tiers, 5000)
        self.assertFalse(
            await self.redis.hexists(YOUTUBE_NAMES_KEY, 'UCnew'),
        )

    async def test_known_creator_is_not_re_added(self) -> None:
        await self.redis.hset(TIERS, 'UCold', '2')
        self.assertFalse(await self.queue.add_creator(
            'UCold', 'renamed', self.tiers, 2_000_000,
        ))
        self.assertEqual(await self.redis.hget(TIERS, 'UCold'), '2')

    async def test_a_name_in_use_does_not_block_another_channel(
        self,
    ) -> None:
        await self.queue.add_creator('UCa', 'same', self.tiers, 10)
        self.assertTrue(await self.queue.add_creator(
            'UCb', 'Same', self.tiers, 10,
        ))

    async def test_claim_returns_the_name_from_the_map(self) -> None:
        await self.queue.add_creator('UCnew', 'first', self.tiers, 10)
        await self.redis.hset(YOUTUBE_NAMES_KEY, 'UCnew', 'renamed')
        batch: list[tuple[str, str, float]] = (
            await self.queue.claim_batch(1, 'w1')
        )
        self.assertEqual(batch[0][:2], ('UCnew', 'renamed'))

    async def test_prepare_does_not_rebuild_the_names_set(self) -> None:
        await self.redis.hset(CREATORS, 'UCold', 'old')
        self.queue._names_indexed = False
        await self.queue.prepare(self.tiers)
        self.assertEqual(await self.redis.exists(NAMES), 0)

    async def test_populate_skips_known_and_stores_no_copies(
        self,
    ) -> None:
        await self.redis.hset(TIERS, 'UCold', '1')
        await self.redis.zadd('rss:youtube:queue:1', {'UCold': 9e9})
        fm: Any = MagicMock()
        with patch('scrape_exchange.creator_queue.Watchdog'):
            added: int = await self.queue.populate(
                {'UCold': 'old', 'UCnew': 'new'}, fm, self.tiers,
                {'UCnew': 10},
            )
        self.assertEqual(added, 1)
        self.assertEqual(await self.redis.hget(TIERS, 'UCold'), '1')
        self.assertEqual(await self.redis.hget(TIERS, 'UCnew'), '3')
        await self._assert_no_copies()

    async def test_schedule_if_absent_and_add_member_store_no_copies(
        self,
    ) -> None:
        self.assertTrue(
            await self.queue.schedule_if_absent('UCa', 'a', 10),
        )
        self.assertTrue(await self.queue.add_member('UCb', 'b', 10))
        await self._assert_no_copies()
        self.assertEqual(
            await self.redis.hgetall(YOUTUBE_NAMES_KEY),
            {'UCa': 'a', 'UCb': 'b'},
        )

    async def test_discard_keeps_the_shared_name(self) -> None:
        await self.queue.add_creator('UCnew', 'new', self.tiers, 10)
        await self.queue.discard_member('UCnew')
        self.assertFalse(await self.redis.hexists(TIERS, 'UCnew'))
        self.assertEqual(
            await self.redis.hget(YOUTUBE_NAMES_KEY, 'UCnew'), 'new',
        )

    async def test_listings_cover_only_queue_members(self) -> None:
        await self.queue.add_creator('UCnew', 'new', self.tiers, 10)
        await self.redis.hset(YOUTUBE_NAMES_KEY, 'UCother', 'newer')
        self.assertEqual(await self.queue.known_creator_ids(), {'UCnew'})
        self.assertEqual(
            [row['name'] async for row in self.queue.iter_members()],
            ['new'],
        )
        found: list[dict] = await self.queue.search_members('NEW', 10)
        self.assertEqual([row['creator_id'] for row in found], ['UCnew'])


class TestYouTubeCallers(unittest.TestCase):

    def test_no_code_uses_the_old_keys(self) -> None:
        root: Path = Path(__file__).parents[2]
        found: list[str] = [
            str(path)
            for folder in ('tools', 'scrape_exchange')
            for path in (root / folder).rglob('*.py')
            if CREATORS in (text := path.read_text('utf-8'))
            or NAMES in text
        ]
        self.assertEqual(found, [])

    def test_every_youtube_rss_queue_uses_the_shared_names(self) -> None:
        root: Path = Path(__file__).parents[2]
        for tool in (
            'yt_rss_scrape', 'yt_channel_scrape', 'yt_rss_prune_low_subs',
        ):
            source: str = (root / 'tools' / f'{tool}.py').read_text('utf-8')
            call: str = source.split('= RedisCreatorQueue(', 1)[1]
            self.assertIn(
                'names_key=YOUTUBE_NAMES_KEY', call[:400], tool,
            )

    def test_channel_scraper_uses_the_shared_names(self) -> None:
        from tools import yt_channel_scrape as tool
        settings: Any = MagicMock(
            redis_dsn='redis://fake', rss_priority_queues='1:0',
        )
        with patch.object(tool, '_RSS_QUEUE', None), \
                patch.object(tool, '_RSS_TIERS', []):
            queue: Any = tool._rss_queue_for(settings)
        self.assertEqual(queue._key_creators, YOUTUBE_NAMES_KEY)


if __name__ == '__main__':
    unittest.main()
