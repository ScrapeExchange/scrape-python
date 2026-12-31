'''Regression: the channel scraper must build its identity maps with
the correct constructor arguments. RedisCreatorMap takes a DSN string
and builds its own client, while RedisHandleMap takes a client.
'''

import unittest
from unittest import mock


class TestBuildIdentityMaps(unittest.TestCase):
    def test_redis_backends_construct_without_error(self) -> None:
        from tools.yt_channel_scrape import _build_identity_maps
        from scrape_exchange.creator_map import RedisCreatorMap
        from scrape_exchange.handle_map import RedisHandleMap
        settings: mock.MagicMock = mock.MagicMock()
        settings.redis_dsn = 'redis://localhost:6379/0'
        creator, handle = _build_identity_maps(settings)
        self.assertIsInstance(creator, RedisCreatorMap)
        self.assertIsInstance(handle, RedisHandleMap)

    def test_file_backends_when_no_redis(self) -> None:
        from tools.yt_channel_scrape import _build_identity_maps
        from scrape_exchange.creator_map import FileCreatorMap
        from scrape_exchange.handle_map import NullHandleMap
        settings: mock.MagicMock = mock.MagicMock()
        settings.redis_dsn = ''
        settings.channel_map_file = '/tmp/does-not-matter.json'
        creator, handle = _build_identity_maps(settings)
        self.assertIsInstance(creator, FileCreatorMap)
        self.assertIsInstance(handle, NullHandleMap)


if __name__ == '__main__':
    unittest.main()
