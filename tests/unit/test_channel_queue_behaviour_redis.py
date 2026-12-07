'''Backend behaviour tests: Redis channel queue (fakeredis).'''

import unittest

import fakeredis.aioredis

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueue,
    RedisChannelScrapeQueue,
)
from tests.unit.channel_queue_behaviour import (
    ChannelQueueBehaviour,
    behaviour_settings,
)


class TestChannelQueueBehaviourRedis(ChannelQueueBehaviour):
    '''The reference behaviour, on fakeredis.'''

    redis: fakeredis.aioredis.FakeRedis

    async def make_queue(self) -> ChannelScrapeQueue:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        return RedisChannelScrapeQueue(
            self.redis, behaviour_settings(),
        )

    async def close_queue(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()


def load_tests(
    loader: unittest.TestLoader,
    tests: unittest.TestSuite,
    pattern: str | None,
) -> unittest.TestSuite:
    '''Load only this module's concrete class, not the imported mixin.'''
    return loader.loadTestsFromTestCase(TestChannelQueueBehaviourRedis)
