'''An in-memory server for the scrape freshness index.'''

import unittest

from typing import Any
from unittest.mock import patch

import fakeredis
import fakeredis.aioredis

from scrape_exchange.scrape_time import parse_scraped_at, to_version


def fake_freshness(case: unittest.TestCase) -> Any:
    '''Send every freshness call of *case* to an empty fake server, and
    return a client of that server.'''
    server: fakeredis.FakeServer = fakeredis.FakeServer()
    for name, value in (
        ('redis_from_url', lambda *args, **kwargs: (
            fakeredis.aioredis.FakeRedis(server=server)
        )),
        ('_BY_LOOP', {}),
    ):
        patched: Any = patch(f'scrape_exchange.freshness.{name}', value)
        patched.start()
        case.addCleanup(patched.stop)
    return fakeredis.aioredis.FakeRedis(server=server)


def use_freshness(settings: Any) -> Any:
    '''Give a mock *settings* the values the index needs.'''
    settings.redis_dsn = 'redis://localhost'
    settings.freshness_generation = 1
    settings.freshness_ttl_days = 60
    return settings


async def published(redis: Any) -> dict[str, int]:
    '''Every version in the index, by key.'''
    return {
        key.decode(): int(await redis.get(key))
        for key in await redis.keys('fresh:*')
    }


def version_of(record: dict[str, Any]) -> int:
    '''The version that belongs to a saved record.'''
    scraped_at: Any = parse_scraped_at(record['scraped_timestamp'])
    assert scraped_at is not None
    return to_version(scraped_at)
