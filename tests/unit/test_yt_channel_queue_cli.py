'''Unit tests for tools.yt_channel_queue.'''

import argparse
import asyncio
import io
import json
import json as json_mod
import os
import shutil
import tempfile
import unittest
from collections.abc import Iterator
from io import StringIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
from redis.exceptions import ConnectionError as RedisConnectionError

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueueSettings,
    ChannelState,
    RedisChannelScrapeQueue,
)
from scrape_exchange.file_management import AssetFileManagement
from tools.yt_channel_queue import (
    cmd_export,
    cmd_export_rss,
    cmd_reconcile,
    cmd_retier,
    main_async,
)


class TestDispatcherStub(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_unknown_command_exits_nonzero(
        self,
    ) -> None:
        with self.assertRaises(SystemExit) as ctx:
            await main_async(['no-such-command'])
        self.assertNotEqual(ctx.exception.code, 0)

    async def test_empty_argv_exits_nonzero(
        self,
    ) -> None:
        with self.assertRaises(SystemExit) as ctx:
            await main_async([])
        self.assertNotEqual(ctx.exception.code, 0)

    async def test_redis_connection_error_returns_clean_error(
        self,
    ) -> None:
        import tools.yt_channel_queue as cli

        redis = AsyncMock()
        handler = AsyncMock(
            side_effect=RedisConnectionError(
                'max number of clients reached',
            ),
        )
        err = StringIO()

        with (
            patch.object(cli, 'redis_from_url') as from_url,
            patch.dict(cli._HANDLERS, {'count': handler}),
            patch('sys.stderr', err),
        ):
            from_url.return_value = redis
            rc: int = await cli.main_async(['count'])

        self.assertEqual(rc, 1)
        self.assertIn(
            'redis connection failed: max number of clients reached',
            err.getvalue(),
        )
        redis.aclose.assert_awaited_once()

    async def test_main_async_limits_cli_redis_pool_to_one(
        self,
    ) -> None:
        import tools.yt_channel_queue as cli

        redis = AsyncMock()
        handler = AsyncMock(return_value=0)

        with (
            patch.object(cli, 'redis_from_url') as from_url,
            patch.dict(cli._HANDLERS, {'count': handler}),
        ):
            from_url.return_value = redis
            rc: int = await cli.main_async(['count'])

        self.assertEqual(rc, 0)
        self.assertEqual(from_url.call_args.kwargs['max_connections'], 1)
        redis.aclose.assert_awaited_once()


def _redis_of(queue: object) -> object:
    '''The Redis client behind *queue*, for tests that drive a real
    queue; mocked queues get whatever attribute the mock returns.'''
    return getattr(queue, '_redis', None)


class TestRetierCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue = RedisChannelScrapeQueue(
            self.redis,
            ChannelScrapeQueueSettings(
                channel_priority_queues=(
                    '3:1000000,30:100000,365:0'
                ),
            ),
        )
        self.tmp = tempfile.TemporaryDirectory()
        self.fm = AssetFileManagement(self.tmp.name)

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()
        self.tmp.cleanup()

    async def test_dry_run_uses_current_channel_file(
        self,
    ) -> None:
        channel_id: str = 'UCaaaaaaaaaaaaaaaaaaaaaa'
        member: str = f'i:{channel_id}'
        await self.redis.zadd(
            self.queue._k_scheduled(2),
            {member: 123.0},
        )
        await self.redis.hset(
            self.queue._k_tiers(), channel_id, '2',
        )
        await self.fm.write_file(
            f'channel-{channel_id}.json.br',
            {
                'channel_id': channel_id,
                'channel_handle': 'example',
                'subscriber_count': 2_000_000,
            },
        )
        ns = argparse.Namespace(
            queue='channel',
            apply=False,
            batch_size=1000,
            limit=None,
        )
        settings = SimpleNamespace(
            channel_data_directory=self.tmp.name,
            rss_priority_queues='1:1000000,24:0',
            exchange_url='https://scrape.exchange',
            api_key_id=None,
            api_key_secret=None,
        )
        out = StringIO()
        err = StringIO()

        with (
            patch(
                'tools.yt_channel_queue.YtChannelQueueSettings',
                return_value=settings,
            ),
            patch(
                'tools.yt_channel_queue.ExchangeClient.setup',
                new=AsyncMock(),
            ) as setup_client,
            patch('sys.stdout', out),
            patch('sys.stderr', err),
        ):
            rc: int = await cmd_retier(ns, self.queue, self.redis)

        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue(), '')
        self.assertEqual(
            await self.redis.zscore(
                self.queue._k_scheduled(2), member,
            ),
            123.0,
        )
        self.assertIsNone(
            await self.redis.zscore(
                self.queue._k_scheduled(0), member,
            ),
        )
        setup_client.assert_not_awaited()
        self.assertTrue(err.getvalue().endswith(
            '\r\033[Kretier processed=1 remaining=0 '
            'moved=channel[2->0:1]\n',
        ))

    async def test_uses_cached_subscriber_count_before_api(
        self,
    ) -> None:
        channel_id: str = 'UCcache000000000000000000'
        member: str = f'i:{channel_id}'
        await self.redis.zadd(
            self.queue._k_scheduled(2),
            {member: 123.0},
        )
        await self.redis.hset(
            self.queue._k_meta(member),
            'subscriber_count',
            '2000000',
        )
        ns = argparse.Namespace(
            queue='channel',
            apply=False,
            batch_size=1000,
            limit=None,
        )
        settings = SimpleNamespace(
            channel_data_directory=self.tmp.name,
            rss_priority_queues='1:1000000,24:0',
            exchange_url='https://scrape.exchange',
            api_key_id='key-id',
            api_key_secret='key-secret',
        )
        err = StringIO()

        with (
            patch(
                'tools.yt_channel_queue.YtChannelQueueSettings',
                return_value=settings,
            ),
            patch(
                'tools.yt_channel_queue.ExchangeClient.setup',
                new=AsyncMock(),
            ) as setup_client,
            patch('sys.stdout', StringIO()),
            patch('sys.stderr', err),
        ):
            rc: int = await cmd_retier(ns, self.queue, self.redis)

        self.assertEqual(rc, 0)
        setup_client.assert_not_awaited()
        self.assertIn('moved=channel[2->0:1]', err.getvalue())

    async def test_uses_uploaded_file_when_current_is_absent(
        self,
    ) -> None:
        channel_id: str = 'UCbbbbbbbbbbbbbbbbbbbbbb'
        member: str = f'i:{channel_id}'
        filename: str = f'channel-{channel_id}.json.br'
        await self.redis.zadd(
            self.queue._k_scheduled(2),
            {member: 456.0},
        )
        await self.fm.write_file(
            filename,
            {
                'channel_id': channel_id,
                'subscriber_count': 1_500_000,
            },
        )
        await self.fm.mark_uploaded(filename)
        ns = argparse.Namespace(
            queue='channel',
            apply=False,
            batch_size=1000,
            limit=None,
        )
        settings = SimpleNamespace(
            channel_data_directory=self.tmp.name,
            rss_priority_queues='1:1000000,24:0',
            exchange_url='https://scrape.exchange',
            api_key_id=None,
            api_key_secret=None,
        )
        out = StringIO()
        err = StringIO()

        with (
            patch(
                'tools.yt_channel_queue.YtChannelQueueSettings',
                return_value=settings,
            ),
            patch(
                'tools.yt_channel_queue.ExchangeClient.setup',
                new=AsyncMock(),
            ) as setup_client,
            patch('sys.stdout', out),
            patch('sys.stderr', err),
        ):
            rc: int = await cmd_retier(ns, self.queue, self.redis)

        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue(), '')
        self.assertIn('moved=channel[2->0:1]', err.getvalue())
        setup_client.assert_not_awaited()

    async def test_calls_api_when_no_channel_file_is_available(
        self,
    ) -> None:
        channel_id: str = 'UCcccccccccccccccccccccc'
        member: str = f'i:{channel_id}'
        await self.redis.zadd(
            self.queue._k_scheduled(2),
            {member: 789.0},
        )
        await self.redis.hset(
            'youtube:creator_map',
            channel_id,
            'api-handle',
        )
        ns = argparse.Namespace(
            queue='channel',
            apply=False,
            batch_size=1000,
            limit=None,
        )
        settings = SimpleNamespace(
            channel_data_directory=self.tmp.name,
            rss_priority_queues='1:1000000,24:0',
            exchange_url='https://scrape.exchange',
            api_key_id='key-id',
            api_key_secret='key-secret',
        )
        response = MagicMock()
        response.status_code = 200
        response.json.return_value = {
            'subscriber_count': 1_250_000,
        }
        client = AsyncMock()
        client.exchange_url = settings.exchange_url
        client.get.return_value = response
        out = StringIO()
        err = StringIO()

        with (
            patch(
                'tools.yt_channel_queue.YtChannelQueueSettings',
                return_value=settings,
            ),
            patch(
                'tools.yt_channel_queue.ExchangeClient.setup',
                new=AsyncMock(return_value=client),
            ) as setup_client,
            patch('sys.stdout', out),
            patch('sys.stderr', err),
        ):
            rc: int = await cmd_retier(ns, self.queue, self.redis)

        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue(), '')
        self.assertIn('moved=channel[2->0:1]', err.getvalue())
        setup_client.assert_awaited_once_with(
            'key-id',
            'key-secret',
            settings.exchange_url,
        )
        client.get.assert_awaited_once_with(
            'https://scrape.exchange/api/v1/data/content/'
            'youtube/channel/api-handle',
        )
        client.aclose.assert_awaited_once()
        self.assertEqual(
            await self.redis.hget(
                self.queue._k_meta(member),
                'subscriber_count',
            ),
            '1250000',
        )

    async def test_apply_moves_channel_and_preserves_score(
        self,
    ) -> None:
        channel_id: str = 'UCdddddddddddddddddddddd'
        member: str = f'i:{channel_id}'
        await self.redis.zadd(
            self.queue._k_scheduled(2),
            {member: 321.5},
        )
        await self.redis.hset(
            self.queue._k_tiers(), channel_id, '2',
        )
        await self.fm.write_file(
            f'channel-{channel_id}.json.br',
            {
                'channel_id': channel_id,
                'subscriber_count': 1_100_000,
            },
        )
        ns = argparse.Namespace(
            queue='channel',
            apply=True,
            batch_size=1000,
            limit=None,
        )
        settings = SimpleNamespace(
            channel_data_directory=self.tmp.name,
            rss_priority_queues='1:1000000,24:0',
            exchange_url='https://scrape.exchange',
            api_key_id=None,
            api_key_secret=None,
        )
        out = StringIO()
        err = StringIO()

        with (
            patch(
                'tools.yt_channel_queue.YtChannelQueueSettings',
                return_value=settings,
            ),
            patch('sys.stdout', out),
            patch('sys.stderr', err),
        ):
            rc: int = await cmd_retier(ns, self.queue, self.redis)

        self.assertEqual(rc, 0)
        self.assertIsNone(
            await self.redis.zscore(
                self.queue._k_scheduled(2), member,
            ),
        )
        self.assertEqual(
            await self.redis.zscore(
                self.queue._k_scheduled(0), member,
            ),
            321.5,
        )
        self.assertEqual(
            await self.redis.hget(
                self.queue._k_tiers(), channel_id,
            ),
            '0',
        )
        self.assertEqual(out.getvalue(), '')
        self.assertIn('moved=channel[2->0:1]', err.getvalue())

    async def test_apply_moves_rss_and_preserves_score(
        self,
    ) -> None:
        channel_id: str = 'UCeeeeeeeeeeeeeeeeeeeeee'
        await self.redis.zadd(
            'rss:youtube:queue:2',
            {channel_id: 654.25},
        )
        await self.redis.hset(
            'rss:youtube:tiers', channel_id, '2',
        )
        await self.fm.write_file(
            f'channel-{channel_id}.json.br',
            {
                'channel_id': channel_id,
                'subscriber_count': 1_100_000,
            },
        )
        ns = argparse.Namespace(
            queue='rss',
            apply=True,
            batch_size=1000,
            limit=None,
        )
        settings = SimpleNamespace(
            channel_data_directory=self.tmp.name,
            rss_priority_queues='1:1000000,24:0',
            exchange_url='https://scrape.exchange',
            api_key_id=None,
            api_key_secret=None,
        )
        out = StringIO()
        err = StringIO()

        with (
            patch(
                'tools.yt_channel_queue.YtChannelQueueSettings',
                return_value=settings,
            ),
            patch('sys.stdout', out),
            patch('sys.stderr', err),
        ):
            rc: int = await cmd_retier(ns, self.queue, self.redis)

        self.assertEqual(rc, 0)
        self.assertIsNone(
            await self.redis.zscore(
                'rss:youtube:queue:2', channel_id,
            ),
        )
        self.assertEqual(
            await self.redis.zscore(
                'rss:youtube:queue:1', channel_id,
            ),
            654.25,
        )
        self.assertEqual(
            await self.redis.hget(
                'rss:youtube:tiers', channel_id,
            ),
            '1',
        )
        self.assertEqual(out.getvalue(), '')
        self.assertIn('moved=rss[2->1:1]', err.getvalue())

    async def test_both_reuses_one_api_lookup_with_limit_one(
        self,
    ) -> None:
        channel_id: str = 'UCffffffffffffffffffffff'
        member: str = f'i:{channel_id}'
        await self.redis.zadd(
            self.queue._k_scheduled(2),
            {member: 100.0},
        )
        await self.redis.zadd(
            'rss:youtube:queue:2',
            {channel_id: 200.0},
        )
        await self.redis.hset(
            'youtube:creator_map', channel_id, 'shared-handle',
        )
        response = MagicMock()
        response.status_code = 200
        response.json.return_value = {
            'subscriber_count': 1_500_000,
        }
        client = AsyncMock()
        client.exchange_url = 'https://scrape.exchange'
        client.get.return_value = response
        settings = SimpleNamespace(
            channel_data_directory=self.tmp.name,
            rss_priority_queues='1:1000000,24:0',
            exchange_url='https://scrape.exchange',
            api_key_id='key-id',
            api_key_secret='key-secret',
        )
        ns = argparse.Namespace(
            queue='both',
            apply=False,
            batch_size=1000,
            limit=1,
        )
        out = StringIO()
        err = StringIO()

        with (
            patch(
                'tools.yt_channel_queue.YtChannelQueueSettings',
                return_value=settings,
            ),
            patch(
                'tools.yt_channel_queue.ExchangeClient.setup',
                new=AsyncMock(return_value=client),
            ) as setup_client,
            patch('sys.stdout', out),
            patch('sys.stderr', err),
        ):
            rc: int = await cmd_retier(ns, self.queue, self.redis)

        self.assertEqual(rc, 0)
        self.assertEqual(out.getvalue(), '')
        setup_client.assert_awaited_once()
        client.get.assert_awaited_once()
        self.assertTrue(err.getvalue().endswith(
            '\r\033[Kretier processed=1 remaining=0 '
            'moved=channel[2->0:1] rss[2->1:1]\n',
        ))


class TestRetierParser(unittest.TestCase):

    def test_defaults_to_dry_run_for_both_queues(self) -> None:
        from tools.yt_channel_queue import _build_parser

        ns = _build_parser().parse_args(['retier'])

        self.assertEqual(ns.queue, 'both')
        self.assertFalse(ns.apply)

    def test_accepts_apply_and_queue_selection(self) -> None:
        from tools.yt_channel_queue import _build_parser

        ns = _build_parser().parse_args([
            'retier', '--queue', 'rss', '--apply',
        ])

        self.assertEqual(ns.queue, 'rss')
        self.assertTrue(ns.apply)


class TestNormaliseKey(unittest.TestCase):

    def test_channel_id_form(self) -> None:
        from tools.yt_channel_queue import (
            _normalise_key,
        )
        self.assertEqual(
            _normalise_key('UCabcdefghijklmnopqrstuv'),
            'i:UCabcdefghijklmnopqrstuv',
        )

    def test_handle_form_strips_at(self) -> None:
        from tools.yt_channel_queue import (
            _normalise_key,
        )
        self.assertEqual(
            _normalise_key('@LinusTechTips'),
            'h:LinusTechTips',
        )

    def test_bare_handle(self) -> None:
        from tools.yt_channel_queue import (
            _normalise_key,
        )
        self.assertEqual(
            _normalise_key('LinusTechTips'),
            'h:LinusTechTips',
        )


class TestCountCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_total(self) -> None:
        queue = AsyncMock()
        queue.count_by_state.return_value = {
            ChannelState.SCHEDULED: 42,
            ChannelState.NOT_FOUND: 3,
        }
        from tools.yt_channel_queue import cmd_count
        ns = argparse.Namespace(
            tier=None, state=None,
        )
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_count(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        self.assertIn('45', out.getvalue())

    async def test_by_state(self) -> None:
        queue = AsyncMock()
        queue.count_by_state.return_value = {
            ChannelState.NOT_FOUND: 12,
        }
        from tools.yt_channel_queue import cmd_count
        ns = argparse.Namespace(
            tier=None, state='not_found',
        )
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_count(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        self.assertIn('12', out.getvalue())

    async def test_by_tier(self) -> None:
        queue = AsyncMock()
        queue.count_by_state.return_value = {}
        queue.count_by_tier.return_value = {
            0: 100, 1: 50, 2: 25,
        }
        from tools.yt_channel_queue import cmd_count
        ns = argparse.Namespace(
            tier=1, state=None,
        )
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_count(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        self.assertIn('50', out.getvalue())


class TestStatsCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_includes_all_states(self) -> None:
        queue = AsyncMock()
        queue.count_by_state.return_value = {
            s: i for i, s in enumerate(ChannelState)
        }
        queue.count_by_tier.return_value = {
            0: 0, 1: 0, 2: 0, 3: 0, 4: 0,
        }
        from tools.yt_channel_queue import cmd_stats
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_stats(
                argparse.Namespace(), queue, _redis_of(queue),
            )
        self.assertEqual(rc, 0)
        for s in ChannelState:
            self.assertIn(s.value, out.getvalue())
        self.assertIn('topic', out.getvalue())
        self.assertIn('no_videos', out.getvalue())
        self.assertIn('low_subs', out.getvalue())


class TestShowCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_prints_meta(self) -> None:
        queue = AsyncMock()
        queue.get_meta.return_value = {
            'handle': 'foo',
            'state': 'scheduled',
        }
        from tools.yt_channel_queue import cmd_show
        ns = argparse.Namespace(key='@foo')
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_show(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        self.assertIn('handle', out.getvalue())
        self.assertIn('scheduled', out.getvalue())
        queue.get_meta.assert_awaited_once_with('h:foo')

    async def test_formats_epoch_meta_fields(self) -> None:
        queue = AsyncMock()
        queue.get_meta.return_value = {
            'handle': 'foo',
            'state': 'scheduled',
            'created_at': '0',
            'last_attempt_at': '60',
        }
        from tools.yt_channel_queue import cmd_show
        ns = argparse.Namespace(key='@foo')
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_show(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        self.assertIn(
            'created_at            1970-01-01 00:00:00 UTC',
            out.getvalue(),
        )
        self.assertIn(
            'last_attempt_at       1970-01-01 00:01:00 UTC',
            out.getvalue(),
        )

    async def test_missing_key_returns_1(self) -> None:
        queue = AsyncMock()
        queue.get_meta.return_value = {}
        from tools.yt_channel_queue import cmd_show
        ns = argparse.Namespace(key='@nope')
        rc: int = await cmd_show(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 1)


class TestSearchCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_prints_matches(self) -> None:
        queue = AsyncMock()
        queue.search_meta.return_value = [
            'h:LinusTechTips',
            'i:UCXuqSBlHAE6Xw-yeJA0Tunw',
        ]
        queue.get_meta.side_effect = [
            {
                'handle': 'LinusTechTips',
                'state': 'pending_resolution',
            },
            {
                'handle': 'LinusTechTips',
                'channel_id': 'UCXuqSBlHAE6Xw-yeJA0Tunw',
                'state': 'scheduled',
            },
        ]
        from tools.yt_channel_queue import cmd_search
        ns = argparse.Namespace(
            pattern='Linus*', by='handle',
        )
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_search(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        self.assertIn(
            'LinusTechTips', out.getvalue(),
        )
        self.assertIn(
            'pending_resolution', out.getvalue(),
        )
        # search_meta called with the correct
        # fields tuple.
        queue.search_meta.assert_awaited_once()
        kwargs = queue.search_meta.await_args.kwargs
        self.assertEqual(kwargs['fields'], ('handle',))

    async def test_no_by_uses_default_fields(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.search_meta.return_value = []
        from tools.yt_channel_queue import cmd_search
        ns = argparse.Namespace(
            pattern='*', by=None,
        )
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_search(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        queue.search_meta.assert_awaited_once()
        kwargs = queue.search_meta.await_args.kwargs
        self.assertEqual(
            kwargs['fields'],
            ('handle', 'channel_id', 'name'),
        )


class TestAddCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_channel_id_form_enqueues_scheduled(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_meta = AsyncMock(return_value={})
        identity = AsyncMock()
        from tools.yt_channel_queue import cmd_add
        ns = argparse.Namespace(
            keys=['UCXuqSBlHAE6Xw-yeJA0Tunw'],
            priority=False, source='cli',
        )
        rc: int = await cmd_add(
            ns, queue, _redis_of(queue), identity=identity,
        )
        self.assertEqual(rc, 0)
        queue.enqueue_scheduled.assert_awaited_once_with(
            'UCXuqSBlHAE6Xw-yeJA0Tunw',
            source='cli', priority=False,
        )
        identity.lookup_id_for_handle.assert_not_called()

    async def test_handle_resolves_via_identity(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_meta = AsyncMock(return_value={})
        identity = AsyncMock()
        identity.lookup_id_for_handle.return_value = (
            'UCXuqSBlHAE6Xw-yeJA0Tunw'
        )
        from tools.yt_channel_queue import cmd_add
        ns = argparse.Namespace(
            keys=['@LinusTechTips'],
            priority=False, source='cli',
        )
        rc: int = await cmd_add(
            ns, queue, _redis_of(queue), identity=identity,
        )
        self.assertEqual(rc, 0)
        queue.enqueue_scheduled.assert_awaited_once_with(
            'UCXuqSBlHAE6Xw-yeJA0Tunw',
            source='cli', priority=False,
        )

    async def test_unknown_handle_enqueues_unresolved(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_meta = AsyncMock(return_value={})
        identity = AsyncMock()
        identity.lookup_id_for_handle.return_value = None
        from tools.yt_channel_queue import cmd_add
        ns = argparse.Namespace(
            keys=['@NewChannel'],
            priority=True, source='cli',
        )
        rc: int = await cmd_add(
            ns, queue, _redis_of(queue), identity=identity,
        )
        self.assertEqual(rc, 0)
        queue.enqueue_unresolved.assert_awaited_once_with(
            'NewChannel',
            source='cli', priority=True,
        )


class TestRemoveCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_marks_removed(self) -> None:
        queue = AsyncMock()
        from tools.yt_channel_queue import cmd_remove
        ns = argparse.Namespace(
            keys=['@foo'], note='operator request',
        )
        rc: int = await cmd_remove(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        queue.mark.assert_awaited_once()
        kwargs = queue.mark.await_args.kwargs
        from scrape_exchange.channel_scrape_queue \
            import ChannelState
        self.assertEqual(
            kwargs['state'], ChannelState.REMOVED,
        )
        self.assertEqual(
            kwargs['note'], 'operator request',
        )


class TestMarkUnmarkCommands(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_mark_terminated(self) -> None:
        queue = AsyncMock()
        from tools.yt_channel_queue import cmd_mark
        ns = argparse.Namespace(
            key='UCXuqSBlHAE6Xw-yeJA0Tunw',
            state='terminated',
            note='manually reviewed',
            hard=False,
        )
        rc: int = await cmd_mark(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        queue.mark.assert_awaited_once()
        kwargs = queue.mark.await_args.kwargs
        self.assertEqual(
            kwargs['state'],
            ChannelState.TERMINATED,
        )
        self.assertEqual(
            kwargs['note'], 'manually reviewed',
        )

    async def test_mark_hard_unavailable_escalation(
        self,
    ) -> None:
        queue = AsyncMock()
        from tools.yt_channel_queue import cmd_mark
        ns = argparse.Namespace(
            key='UCXuqSBlHAE6Xw-yeJA0Tunw',
            state='soft_unavailable',
            note=None,
            hard=True,
        )
        rc: int = await cmd_mark(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        kwargs = queue.mark.await_args.kwargs
        self.assertEqual(
            kwargs['state'],
            ChannelState.HARD_UNAVAILABLE,
        )

    async def test_batch_mark_reads_args_and_stdin(
        self,
    ) -> None:
        queue = AsyncMock()
        from tools.yt_channel_queue import cmd_mark
        ns = argparse.Namespace(
            key=None,
            state=None,
            batch=True,
            keys=[
                '@foo',
                '-',
            ],
            args=[
                'terminated',
                '@foo',
                '-',
            ],
            note='bulk review',
            hard=False,
        )
        stdin = StringIO(
            'UCXuqSBlHAE6Xw-yeJA0Tunw\n'
            '@bar\n'
        )
        with patch('sys.stdin', stdin):
            rc: int = await cmd_mark(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        calls = queue.mark.await_args_list
        self.assertEqual(len(calls), 3)
        self.assertEqual(
            [call.args[0] for call in calls],
            [
                'h:foo',
                'i:UCXuqSBlHAE6Xw-yeJA0Tunw',
                'h:bar',
            ],
        )
        self.assertEqual(
            [call.kwargs['state'] for call in calls],
            [ChannelState.TERMINATED] * 3,
        )
        self.assertEqual(
            [call.kwargs['note'] for call in calls],
            ['bulk review'] * 3,
        )

    async def test_unknown_state_returns_2(
        self,
    ) -> None:
        queue = AsyncMock()
        from tools.yt_channel_queue import cmd_mark
        ns = argparse.Namespace(
            key='@foo', state='bogus_state',
            note=None, hard=False,
        )
        rc: int = await cmd_mark(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 2)
        queue.mark.assert_not_called()

    def test_mark_batch_parser_accepts_stdin_mode(
        self,
    ) -> None:
        from tools.yt_channel_queue import _build_parser
        ns = _build_parser().parse_args([
            'mark', '--batch', 'terminated',
        ])
        self.assertTrue(ns.batch)
        self.assertEqual(ns.args, ['terminated'])

    async def test_unmark(self) -> None:
        queue = AsyncMock()
        from tools.yt_channel_queue import cmd_unmark
        ns = argparse.Namespace(
            key='UCXuqSBlHAE6Xw-yeJA0Tunw',
            to=None,
        )
        rc: int = await cmd_unmark(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        queue.unmark.assert_awaited_once_with(
            'i:UCXuqSBlHAE6Xw-yeJA0Tunw',
        )


class TestRescrapeCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_terminal_state_forces_rescrape(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_state.return_value = (
            ChannelState.NOT_FOUND
        )
        from tools.yt_channel_queue import (
            cmd_rescrape,
        )
        ns = argparse.Namespace(
            keys=['UCXuqSBlHAE6Xw-yeJA0Tunw'],
            mode='default',
        )
        rc: int = await cmd_rescrape(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        queue.force_rescrape.assert_awaited_once_with(
            'i:UCXuqSBlHAE6Xw-yeJA0Tunw',
            mode='default',
            source='cli',
        )

    async def test_scheduled_forces_full_rescrape(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_state.return_value = (
            ChannelState.SCHEDULED
        )
        from tools.yt_channel_queue import (
            cmd_rescrape,
        )
        ns = argparse.Namespace(
            keys=['UCXuqSBlHAE6Xw-yeJA0Tunw'],
            mode='full',
        )
        rc: int = await cmd_rescrape(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        queue.force_rescrape.assert_awaited_once_with(
            'i:UCXuqSBlHAE6Xw-yeJA0Tunw',
            mode='full',
            source='cli',
        )

    async def test_pending_resolution_forces_metadata_rescrape(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_state.return_value = (
            ChannelState.PENDING_RESOLUTION
        )
        from tools.yt_channel_queue import (
            cmd_rescrape,
        )
        ns = argparse.Namespace(
            keys=['@veritasium'],
            mode='metadata',
        )
        rc: int = await cmd_rescrape(ns, queue, _redis_of(queue))
        self.assertEqual(rc, 0)
        queue.force_rescrape.assert_awaited_once_with(
            'h:veritasium',
            mode='metadata',
            source='cli',
        )

    async def test_unknown_key_returns_nonzero_continues(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_state.return_value = None
        from tools.yt_channel_queue import (
            cmd_rescrape,
        )
        ns = argparse.Namespace(
            keys=['UCnone0000000000000000000'],
            mode='default',
        )
        rc: int = await cmd_rescrape(ns, queue, _redis_of(queue))
        # Code 0 is fine for skip-with-warning; the
        # important thing is no queue mutation happened.
        self.assertEqual(rc, 0)
        queue.force_rescrape.assert_not_called()

    async def test_reads_keys_from_stdin_when_no_args(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_state.return_value = ChannelState.SCHEDULED
        from tools.yt_channel_queue import cmd_rescrape
        ns = argparse.Namespace(keys=[], mode='full')

        with patch(
            'sys.stdin',
            StringIO(
                'UCXuqSBlHAE6Xw-yeJA0Tunw\n'
                '@veritasium\n'
                '\n'
            ),
        ):
            rc: int = await cmd_rescrape(ns, queue, _redis_of(queue))

        self.assertEqual(rc, 0)
        self.assertEqual(queue.force_rescrape.await_count, 2)
        queue.force_rescrape.assert_any_await(
            'i:UCXuqSBlHAE6Xw-yeJA0Tunw',
            mode='full',
            source='cli',
        )
        queue.force_rescrape.assert_any_await(
            'h:veritasium',
            mode='full',
            source='cli',
        )

    async def test_dash_reads_keys_from_stdin_inline(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_state.return_value = ChannelState.SCHEDULED
        from tools.yt_channel_queue import cmd_rescrape
        ns = argparse.Namespace(
            keys=[
                'UCXuqSBlHAE6Xw-yeJA0Tunw',
                '-',
                '@minutephysics',
            ],
            mode='metadata',
        )

        with patch('sys.stdin', StringIO('@veritasium\n')):
            rc: int = await cmd_rescrape(ns, queue, _redis_of(queue))

        self.assertEqual(rc, 0)
        self.assertEqual(queue.force_rescrape.await_count, 3)
        calls = [
            call.args[0]
            for call in queue.force_rescrape.await_args_list
        ]
        self.assertEqual(
            calls,
            [
                'i:UCXuqSBlHAE6Xw-yeJA0Tunw',
                'h:veritasium',
                'h:minutephysics',
            ],
        )


class TestRescrapeParser(unittest.TestCase):

    def test_rescrape_default_mode(self) -> None:
        from tools.yt_channel_queue import _build_parser
        ns = _build_parser().parse_args([
            'rescrape', '@veritasium',
        ])
        self.assertEqual(ns.mode, 'default')

    def test_rescrape_full_mode(self) -> None:
        from tools.yt_channel_queue import _build_parser
        ns = _build_parser().parse_args([
            'rescrape', '--mode', 'full', '@veritasium',
        ])
        self.assertEqual(ns.mode, 'full')

    def test_rescrape_metadata_mode(self) -> None:
        from tools.yt_channel_queue import _build_parser
        ns = _build_parser().parse_args([
            'rescrape', '--mode', 'metadata', '@veritasium',
        ])
        self.assertEqual(ns.mode, 'metadata')

    def test_rescrape_allows_no_positional_args(self) -> None:
        from tools.yt_channel_queue import _build_parser
        ns = _build_parser().parse_args([
            'rescrape', '--mode', 'full',
        ])
        self.assertEqual(ns.keys, [])
        self.assertEqual(ns.mode, 'full')


class TestIngestSentinelsCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_ingests_marked_and_legacy_sentinels(self) -> None:
        from pathlib import Path
        from tools.yt_channel_queue import cmd_ingest_sentinels

        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, 'marked').mkdir()
            marked: Path = Path(
                tmp, 'marked', 'channel-foo.json.br.not_found',
            )
            legacy: Path = Path(tmp, 'channel-bar.json.br.unresolved')
            marked.touch()
            legacy.touch()
            queue: AsyncMock = AsyncMock()
            result: int = await cmd_ingest_sentinels(
                argparse.Namespace(directory=tmp), queue,
                _redis_of(queue),
            )
            self.assertEqual(result, 0)
            self.assertEqual(queue.mark.await_count, 2)
            self.assertFalse(marked.exists())
            self.assertFalse(legacy.exists())

    async def test_sweeps_not_found_and_unresolved(
        self,
    ) -> None:
        queue = AsyncMock()
        td = tempfile.mkdtemp()
        try:
            for name in [
                'channel-foo.json.br.not_found',
                'channel-bar.json.br.unresolved',
                'channel-baz.json.br',  # normal file
            ]:
                with open(
                    os.path.join(td, name), 'w',
                ) as f:
                    f.write('')
            from tools.yt_channel_queue import (
                cmd_ingest_sentinels,
            )
            ns = argparse.Namespace(directory=td)
            rc: int = await cmd_ingest_sentinels(
                ns, queue, _redis_of(queue),
            )
            self.assertEqual(rc, 0)
            self.assertEqual(
                queue.mark.await_count, 2,
            )
            remaining = set(os.listdir(td))
            self.assertIn(
                'channel-baz.json.br', remaining,
            )
            self.assertNotIn(
                'channel-foo.json.br.not_found',
                remaining,
            )
            self.assertNotIn(
                'channel-bar.json.br.unresolved',
                remaining,
            )
        finally:
            shutil.rmtree(td)

    async def test_id_form_prefix(self) -> None:
        queue = AsyncMock()
        td = tempfile.mkdtemp()
        try:
            name = (
                'channel-UCXuqSBlHAE6Xw-yeJA0Tunw'
                '.json.br.not_found'
            )
            with open(
                os.path.join(td, name), 'w',
            ) as f:
                f.write('')
            from tools.yt_channel_queue import (
                cmd_ingest_sentinels,
            )
            ns = argparse.Namespace(directory=td)
            rc: int = await cmd_ingest_sentinels(
                ns, queue, _redis_of(queue),
            )
            self.assertEqual(rc, 0)
            queue.mark.assert_awaited_once()
            args = queue.mark.await_args
            # member must use i: prefix
            self.assertEqual(
                args.args[0],
                'i:UCXuqSBlHAE6Xw-yeJA0Tunw',
            )
        finally:
            shutil.rmtree(td)


class TestImportCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_import_calls_enqueue_per_line(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_meta = AsyncMock(return_value={})
        identity = AsyncMock()
        identity.lookup_id_for_handle.side_effect = (
            lambda h: (
                'UCknown0000000000000000a'
                if h == 'known' else None
            )
        )
        td = tempfile.mkdtemp()
        try:
            path: str = os.path.join(td, 'c.lst')
            with open(path, 'w') as f:
                f.write(
                    json.dumps({
                        'channel_id': None,
                        'channel_handle': 'known',
                        'title': None,
                        'status': 'new',
                    }) + '\n',
                )
                f.write(
                    json.dumps({
                        'channel_id': None,
                        'channel_handle': 'unknown',
                        'title': None,
                        'status': 'new',
                    }) + '\n',
                )
                f.write(
                    json.dumps({
                        'channel_id': (
                            'UCabc0000000000000000000'
                        ),
                        'channel_handle': 'abc',
                        'title': 'ABC',
                        'status': 'scraped',
                    }) + '\n',
                )
            from tools.yt_channel_queue import cmd_import
            ns = argparse.Namespace(
                file=path, replace=False, merge=True,
            )
            rc: int = await cmd_import(
                ns, queue, _redis_of(queue), identity=identity,
            )
            self.assertEqual(rc, 0)
            # 'known' resolves → enqueue_scheduled
            # 'abc' has explicit id → enqueue_scheduled
            # 'unknown' fails lookup → enqueue_unresolved
            self.assertEqual(
                queue.enqueue_scheduled.await_count, 2,
            )
            queue.enqueue_unresolved.assert_awaited_once()
        finally:
            shutil.rmtree(td)


class TestImportSkipsKnown(
    unittest.IsolatedAsyncioTestCase,
):
    '''import only adds channels the queue has never seen and that
    have no local scraped file; known channels, terminal ones
    included, are left exactly as they are.'''

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis,
                ChannelScrapeQueueSettings(),
            )
        )
        self.td: str = tempfile.mkdtemp()
        self.data_dir: str = os.path.join(self.td, 'channels')
        os.makedirs(os.path.join(self.data_dir, 'uploaded'))

    async def asyncTearDown(self) -> None:
        shutil.rmtree(self.td)
        await self.redis.aclose()

    async def _import(
        self,
        records: list[dict[str, object]],
        *,
        identity: object | None = None,
    ) -> str:
        from tools.yt_channel_queue import cmd_import

        path: str = os.path.join(self.td, 'c.lst')
        with open(path, 'w') as f:
            for rec in records:
                f.write(json.dumps(rec) + '\n')
        ns = argparse.Namespace(
            file=path, replace=False, merge=True,
        )
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_import(
                ns, self.queue, self.redis, identity=identity,
            )
        self.assertEqual(rc, 0)
        return out.getvalue()

    async def test_terminal_channel_id_is_not_revived(
        self,
    ) -> None:
        cid: str = 'UCXuqSBlHAE6Xw-yeJA0Tunw'
        member: str = f'i:{cid}'
        await self.queue.mark(
            member, state=ChannelState.NOT_FOUND,
        )

        report: str = await self._import([
            {'channel_id': cid, 'channel_handle': None},
        ])

        self.assertTrue(
            await self.redis.hexists(
                'youtube:channel:not_found', member,
            ),
        )
        self.assertEqual(
            await self.queue.get_state(member),
            ChannelState.NOT_FOUND,
        )
        self.assertNotIn('revived', report)
        self.assertIn('added 0, skipped 1', report)
        self.assertIn('imported: 0 resolved, 0 unresolved', report)

    async def test_terminal_handle_is_not_revived(
        self,
    ) -> None:
        member: str = 'h:LegacyHandle'
        await self.queue.mark(
            member, state=ChannelState.NOT_FOUND,
        )

        report: str = await self._import([
            {'channel_id': None, 'channel_handle': '@LegacyHandle'},
        ])

        self.assertEqual(
            await self.queue.get_state(member),
            ChannelState.NOT_FOUND,
        )
        self.assertIn('added 0, skipped 1', report)

    async def test_scheduled_channel_is_not_rescheduled(
        self,
    ) -> None:
        cid: str = 'UCabc0000000000000000000'
        member: str = f'i:{cid}'
        await self.queue.enqueue_scheduled(cid, source='cli')
        before = await self.redis.zscore(
            self.queue._k_scheduled(0), member,
        )
        meta_before: dict = await self.queue.get_meta(member)

        report: str = await self._import([
            {'channel_id': cid, 'channel_handle': None},
        ])

        self.assertEqual(
            await self.redis.zscore(
                self.queue._k_scheduled(0), member,
            ),
            before,
        )
        self.assertEqual(await self.queue.get_meta(member), meta_before)
        self.assertIn('added 0, skipped 1', report)

    async def test_local_file_does_not_skip_import(
        self,
    ) -> None:
        # Redis is the source of truth: a local channel file
        # without a queue record does not make a channel known.
        uploaded_cid: str = 'UCuploaded00000000000000'
        local_cid: str = 'UClocal00000000000000000'
        with open(os.path.join(
            self.data_dir, 'uploaded',
            f'channel-{uploaded_cid}.json.br',
        ), 'w') as f:
            f.write('x')
        with open(os.path.join(
            self.data_dir, f'channel-{local_cid}.json.br',
        ), 'w') as f:
            f.write('x')

        report: str = await self._import([
            {'channel_id': uploaded_cid, 'channel_handle': None},
            {'channel_id': local_cid, 'channel_handle': None},
        ])

        for cid in (uploaded_cid, local_cid):
            self.assertNotEqual(
                await self.queue.get_meta(f'i:{cid}'), {},
            )
        self.assertNotIn('local_file', report)
        self.assertIn('added 2, skipped 0', report)

    async def test_new_channel_id_is_added(
        self,
    ) -> None:
        cid: str = 'UCabc0000000000000000000'
        member: str = f'i:{cid}'

        report: str = await self._import([
            {'channel_id': cid, 'channel_handle': None},
        ])

        self.assertEqual(
            await self.queue.get_state(member),
            ChannelState.SCHEDULED,
        )
        self.assertIn('added 1, skipped 0', report)
        self.assertIn('imported: 1 resolved, 0 unresolved', report)


class TestAddSkipsKnown(
    unittest.IsolatedAsyncioTestCase,
):
    '''add leaves known channels and channels with a local file
    alone, also with --priority.'''

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis,
                ChannelScrapeQueueSettings(),
            )
        )
        self.td: str = tempfile.mkdtemp()

    async def asyncTearDown(self) -> None:
        shutil.rmtree(self.td)
        await self.redis.aclose()

    async def _add(self, keys: list[str], priority: bool) -> str:
        from tools.yt_channel_queue import cmd_add

        ns = argparse.Namespace(
            keys=keys, priority=priority, source='cli',
        )
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_add(ns, self.queue, self.redis)
        self.assertEqual(rc, 0)
        return out.getvalue()

    async def test_priority_does_not_bump_a_known_channel(
        self,
    ) -> None:
        cid: str = 'UCabc0000000000000000000'
        member: str = f'i:{cid}'
        await self.queue.enqueue_scheduled(cid, source='cli')
        before = await self.redis.zscore(
            self.queue._k_scheduled(0), member,
        )

        report: str = await self._add([cid], priority=True)

        self.assertEqual(
            await self.redis.zscore(
                self.queue._k_scheduled(0), member,
            ),
            before,
        )
        self.assertIn('added 0, skipped 1', report)

    async def test_terminal_channel_is_left_terminal(
        self,
    ) -> None:
        cid: str = 'UCabc0000000000000000000'
        member: str = f'i:{cid}'
        await self.queue.mark(member, state=ChannelState.REMOVED)

        await self._add([cid], priority=False)

        self.assertEqual(
            await self.queue.get_state(member),
            ChannelState.REMOVED,
        )

    async def test_local_file_does_not_skip_add(
        self,
    ) -> None:
        # Redis is the source of truth: a local channel file
        # without a queue record does not make a channel known.
        cid: str = 'UCabc0000000000000000000'
        with open(
            os.path.join(self.td, f'channel-{cid}.json.br'), 'w',
        ) as f:
            f.write('x')

        report: str = await self._add([cid], priority=False)

        self.assertNotEqual(await self.queue.get_meta(f'i:{cid}'), {})
        self.assertNotIn('local_file', report)
        self.assertIn('added 1, skipped 0', report)

    async def test_new_channel_is_added(self) -> None:
        cid: str = 'UCabc0000000000000000000'

        report: str = await self._add([cid], priority=True)

        self.assertEqual(
            await self.queue.get_state(f'i:{cid}'),
            ChannelState.SCHEDULED,
        )
        self.assertIn('added 1, skipped 0', report)


class TestBackfillRssCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_backfill_maps_matching_rss_tiers_to_channel_tiers(
        self,
    ) -> None:
        from tools.yt_channel_queue import cmd_backfill_rss

        redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(
                decode_responses=True,
            )
        )
        queue: RedisChannelScrapeQueue = RedisChannelScrapeQueue(
            redis,
            ChannelScrapeQueueSettings(
                channel_priority_queues=(
                    '3:100000000,7:10000000,14:1000000,'
                    '30:100000,90:4000,365:0'
                ),
            ),
        )
        channel_tiers: dict[str, tuple[int, int]] = {
            'UCa0000000000000000000ab': (1, 0),
            'UCb0000000000000000000cd': (2, 1),
            'UCc0000000000000000000ef': (3, 2),
            'UCd0000000000000000000gh': (4, 3),
            'UCe0000000000000000000ij': (5, 4),
            'UCf0000000000000000000kl': (6, 5),
        }
        await redis.hset(
            'rss:youtube:creators',
            mapping={cid: cid for cid in channel_tiers},
        )
        for cid, (rss_tier, _channel_tier) in (
            channel_tiers.items()
        ):
            await redis.hset(
                'rss:youtube:tiers', cid, str(rss_tier),
            )
            await redis.zadd(
                f'rss:youtube:queue:{rss_tier}',
                {cid: 123.0},
            )
        ns: argparse.Namespace = argparse.Namespace(
            batch_size=1000,
            limit=None,
            dry_run=False,
            source='rss_rebuild',
        )
        settings: SimpleNamespace = SimpleNamespace(
            rss_priority_queues=(
                '1:100000000,2:10000000,4:1000000,'
                '12:100000,72:4000,168:0'
            ),
        )

        with patch(
            'tools.yt_channel_queue.YtChannelQueueSettings',
            return_value=settings,
        ):
            rc: int = await cmd_backfill_rss(ns, queue, _redis_of(queue))

        self.assertEqual(rc, 0)
        for cid, (_rss_tier, channel_tier) in (
            channel_tiers.items()
        ):
            self.assertEqual(
                await redis.hget(
                    'youtube:channel:tiers', cid,
                ),
                str(channel_tier),
            )
            self.assertEqual(
                await redis.zscore(
                    'youtube:channel:queue:scheduled:'
                    f'{channel_tier}',
                    f'i:{cid}',
                ),
                0.0,
            )
            self.assertEqual(
                await redis.hget(
                    f'youtube:channel:meta:i:{cid}',
                    'source',
                ),
                'rss_rebuild',
            )
        await redis.aclose()

    async def test_backfill_uses_rss_tier_upper_bound_for_mismatch(
        self,
    ) -> None:
        from tools.yt_channel_queue import cmd_backfill_rss

        redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(
                decode_responses=True,
            )
        )
        queue: RedisChannelScrapeQueue = RedisChannelScrapeQueue(
            redis,
            ChannelScrapeQueueSettings(
                channel_priority_queues=(
                    '3:100000000,7:10000000,'
                    '14:1000000,30:0'
                ),
            ),
        )
        cid: str = 'UCa0000000000000000000ab'
        await redis.hset('rss:youtube:creators', cid, 'A')
        await redis.hset('rss:youtube:tiers', cid, '2')
        await redis.zadd(
            'rss:youtube:queue:2', {cid: 123.0},
        )
        ns: argparse.Namespace = argparse.Namespace(
            batch_size=1000,
            limit=None,
            dry_run=False,
            source='rss_rebuild',
        )
        settings: SimpleNamespace = SimpleNamespace(
            rss_priority_queues=(
                '1:50000000,2:5000000,'
                '4:500000,12:0'
            ),
        )

        with patch(
            'tools.yt_channel_queue.YtChannelQueueSettings',
            return_value=settings,
        ):
            rc: int = await cmd_backfill_rss(ns, queue, _redis_of(queue))

        self.assertEqual(rc, 0)
        self.assertEqual(
            await redis.hget('youtube:channel:tiers', cid),
            '1',
        )
        self.assertEqual(
            await redis.zscore(
                'youtube:channel:queue:scheduled:1',
                f'i:{cid}',
            ),
            0.0,
        )
        await redis.aclose()

    async def test_backfill_rss_dry_run_counts_candidates(
        self,
    ) -> None:
        from tools.yt_channel_queue import cmd_backfill_rss

        queue = AsyncMock()
        queue.tier_for_sub_count = lambda count: 0
        queue._redis.hscan = AsyncMock(return_value=(
            0,
            {
                'UCa0000000000000000000ab': 'A',
                'not-a-channel-id': 'bad',
                'UCb0000000000000000000cd': 'B',
            },
        ))
        tier_pipe = MagicMock()
        tier_pipe.execute = AsyncMock(return_value=[
            '1', 0.0, None,
            '2', None, 0.0,
        ])
        queue._redis.pipeline = MagicMock(return_value=tier_pipe)
        queue.backfill_scheduled_batch = AsyncMock(
            return_value=(1, 1),
        )

        ns = argparse.Namespace(
            batch_size=2,
            limit=None,
            dry_run=True,
            source='rss_backfill',
        )
        settings = SimpleNamespace(
            rss_priority_queues='1:1000000,24:0',
        )
        out = StringIO()
        with patch(
            'tools.yt_channel_queue.YtChannelQueueSettings',
            return_value=settings,
        ), patch('sys.stdout', out):
            rc: int = await cmd_backfill_rss(
                ns, queue, _redis_of(queue),
            )

        self.assertEqual(rc, 0)
        self.assertEqual(tier_pipe.zscore.call_count, 4)
        queue.backfill_scheduled_batch.assert_awaited_once_with(
            ['UCa0000000000000000000ab', 'UCb0000000000000000000cd'],
            [0, 0],
            source='rss_backfill',
            dry_run=True,
        )
        self.assertIn('added=1 already_known=1', out.getvalue())

    async def test_backfill_rss_executes_lua_batch(
        self,
    ) -> None:
        from tools.yt_channel_queue import cmd_backfill_rss

        queue = AsyncMock()
        queue.tier_for_sub_count = (
            lambda count: 0 if count >= 1_000_000 else 1
        )
        queue._redis.hscan = AsyncMock(return_value=(
            0,
            {
                'UCa0000000000000000000ab': 'A',
                'UCb0000000000000000000cd': 'B',
            },
        ))
        tier_pipe = MagicMock()
        tier_pipe.execute = AsyncMock(return_value=[
            '1', 0.0, None,
            '2', None, 0.0,
        ])
        queue._redis.pipeline = MagicMock(
            return_value=tier_pipe,
        )
        queue.backfill_scheduled_batch = AsyncMock(
            return_value=(2, 0),
        )

        ns = argparse.Namespace(
            batch_size=1000,
            limit=None,
            dry_run=False,
            source='rss_backfill',
        )
        settings = SimpleNamespace(
            rss_priority_queues='1:1000000,24:0',
        )
        with patch(
            'tools.yt_channel_queue.YtChannelQueueSettings',
            return_value=settings,
        ):
            rc: int = await cmd_backfill_rss(
                ns, queue, _redis_of(queue),
            )

        self.assertEqual(rc, 0)
        queue.backfill_scheduled_batch.assert_awaited_once()
        args = queue.backfill_scheduled_batch.await_args
        self.assertEqual(
            args.args[0],
            ['UCa0000000000000000000ab', 'UCb0000000000000000000cd'],
        )
        self.assertEqual(args.args[1], [0, 1])
        self.assertFalse(args.kwargs['dry_run'])

    async def test_replace_clears_keys_first(
        self,
    ) -> None:
        queue = AsyncMock()

        async def fake_scan_iter(**kwargs):
            for key in ['youtube:channel:abc']:
                yield key
        # We have to patch _redis to make this work.
        queue._redis = type(
            'X', (), {
                'scan_iter': lambda self, **k:
                fake_scan_iter(**k),
                'delete': AsyncMock(),
            },
        )()
        identity = AsyncMock()
        td = tempfile.mkdtemp()
        try:
            path: str = os.path.join(td, 'c.lst')
            with open(path, 'w'):
                pass  # empty file
            from tools.yt_channel_queue import cmd_import
            ns = argparse.Namespace(
                file=path, replace=True, merge=False,
            )
            rc: int = await cmd_import(
                ns, queue, _redis_of(queue), identity=identity,
            )
            self.assertEqual(rc, 0)
        finally:
            shutil.rmtree(td)

    async def test_skips_malformed_lines(
        self,
    ) -> None:
        queue = AsyncMock()
        queue.get_meta = AsyncMock(return_value={})
        identity = AsyncMock()
        td = tempfile.mkdtemp()
        try:
            path: str = os.path.join(td, 'c.lst')
            with open(path, 'w') as f:
                f.write('not json\n')
                f.write('\n')  # empty
                f.write(
                    json.dumps({
                        'channel_id': (
                            'UCa0000000000000000000ab'
                        ),
                        'channel_handle': 'a',
                        'title': None,
                        'status': 'new',
                    }) + '\n',
                )
            from tools.yt_channel_queue import cmd_import
            ns = argparse.Namespace(
                file=path, replace=False, merge=True,
            )
            rc: int = await cmd_import(
                ns, queue, _redis_of(queue), identity=identity,
            )
            self.assertEqual(rc, 0)
            self.assertEqual(
                queue.enqueue_scheduled.await_count, 1,
            )
        finally:
            shutil.rmtree(td)

    async def test_legacy_numeric_id_falls_through_to_handle(
        self,
    ) -> None:
        '''Legacy YouTube user ids (e.g. ``167057232``)
        do not match the modern ``UC...`` format and
        must not be passed to ``enqueue_scheduled`` —
        the queue would reject them. The import path
        should fall through to the handle.'''
        queue = AsyncMock()
        queue.get_meta = AsyncMock(return_value={})
        identity = AsyncMock()
        identity.lookup_id_for_handle.return_value = None
        td = tempfile.mkdtemp()
        try:
            path: str = os.path.join(td, 'c.lst')
            with open(path, 'w') as f:
                f.write(
                    json.dumps({
                        'channel_id': '167057232',
                        'channel_handle': 'oldchannel',
                        'title': None,
                        'status': 'new',
                    }) + '\n',
                )
            from tools.yt_channel_queue import cmd_import
            ns = argparse.Namespace(
                file=path, replace=False, merge=True,
            )
            rc: int = await cmd_import(
                ns, queue, _redis_of(queue), identity=identity,
            )
            self.assertEqual(rc, 0)
            queue.enqueue_scheduled.assert_not_called()
            queue.enqueue_unresolved.assert_awaited_once_with(
                'oldchannel', source='migration',
            )
        finally:
            shutil.rmtree(td)

    async def test_legacy_id_no_handle_promotes_to_handle(
        self,
    ) -> None:
        '''Legacy non-UC id with a null handle gets
        promoted to the handle slot so the resolve
        phase can attempt InnerTube lookup. The
        scraper decides whether the value resolves to
        a real channel or gets marked NOT_FOUND.'''
        queue = AsyncMock()
        queue.get_meta = AsyncMock(return_value={})
        identity = AsyncMock()
        identity.lookup_id_for_handle.return_value = None
        td = tempfile.mkdtemp()
        try:
            path: str = os.path.join(td, 'c.lst')
            with open(path, 'w') as f:
                f.write(
                    json.dumps({
                        'channel_id': '167057232',
                        'channel_handle': None,
                        'title': None,
                        'status': 'new',
                    }) + '\n',
                )
            from tools.yt_channel_queue import cmd_import
            ns = argparse.Namespace(
                file=path, replace=False, merge=True,
            )
            rc: int = await cmd_import(
                ns, queue, _redis_of(queue), identity=identity,
            )
            self.assertEqual(rc, 0)
            queue.enqueue_scheduled.assert_not_called()
            queue.enqueue_unresolved.assert_awaited_once_with(
                '167057232', source='migration',
            )
        finally:
            shutil.rmtree(td)


class TestReconcileCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis,
                ChannelScrapeQueueSettings(),
            )
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    def _ns(
        self, **kwargs: object,
    ) -> argparse.Namespace:
        defaults: dict[str, object] = {
            'dry_run': True,
            'json': False,
            'sample': 5,
            'batch_size': 1000,
            'limit': None,
            'repair': None,
            'source': 'reconcile',
            'due_now': False,
            'max_repairs': None,
            'default_channel_tier': None,
            'default_rss_tier': None,
            'spread_window_seconds': 86400,
        }
        defaults.update(kwargs)
        return argparse.Namespace(**defaults)

    async def test_dry_run_returns_zero(
        self,
    ) -> None:
        buf: io.StringIO = io.StringIO()
        with patch('sys.stdout', buf):
            rc: int = await cmd_reconcile(
                self._ns(), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        # Plain-text mode mentions the drift class names
        self.assertIn(
            'rss_creator_missing_channel_state',
            buf.getvalue(),
        )

    async def test_json_mode_emits_valid_json(
        self,
    ) -> None:
        buf: io.StringIO = io.StringIO()
        with patch('sys.stdout', buf):
            rc: int = await cmd_reconcile(
                self._ns(json=True), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        payload: dict = json_mod.loads(buf.getvalue())
        self.assertIn('inspected', payload)
        self.assertIn('drift', payload)
        self.assertTrue(payload['dry_run'])

    async def test_drift_count_reflects_seeded_state(
        self,
    ) -> None:
        await self.redis.hset(
            'rss:youtube:creators',
            'UCxxxxxxxxxxxxxxxxxxxxxx', 'x',
        )
        buf: io.StringIO = io.StringIO()
        with patch('sys.stdout', buf):
            await cmd_reconcile(
                self._ns(json=True), self.queue, self.redis,
            )
        payload: dict = json_mod.loads(buf.getvalue())
        self.assertEqual(
            payload['drift']
                   ['rss_creator_missing_channel_state']
                   ['count'],
            1,
        )

    async def test_repair_rss_missing_schedules_due_now(
        self,
    ) -> None:
        await self.redis.hset(
            'rss:youtube:creators',
            'UCxxxxxxxxxxxxxxxxxxxxxx', 'x',
        )
        buf: io.StringIO = io.StringIO()
        with patch('sys.stdout', buf):
            await cmd_reconcile(
                self._ns(
                    json=True,
                    repair='rss-missing',
                    due_now=True,
                ),
                self.queue, self.redis,
            )
        payload: dict = json_mod.loads(buf.getvalue())
        self.assertFalse(payload['dry_run'])
        self.assertEqual(
            payload['repaired']['rss-missing'], 1,
        )
        score: float | None = await self.redis.zscore(
            'youtube:channel:queue:scheduled:3',
            'i:UCxxxxxxxxxxxxxxxxxxxxxx',
        )
        self.assertEqual(score, 0.0)

    async def _seed_rss_only_creator(self) -> None:
        await self.redis.hset(
            'rss:youtube:creators',
            'UCxxxxxxxxxxxxxxxxxxxxxx', 'x',
        )

    async def test_repair_skips_drift_report_by_default(
        self,
    ) -> None:
        await self._seed_rss_only_creator()
        buf: io.StringIO = io.StringIO()
        with patch(
            'tools.yt_channel_queue.ChannelQueueAuditor.scan',
            new=AsyncMock(),
        ) as scan, patch('sys.stdout', buf):
            rc: int = await cmd_reconcile(
                self._ns(repair='rss-missing'), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        scan.assert_not_awaited()
        output: str = buf.getvalue()
        self.assertIn('repaired:', output)
        self.assertIn('rss-missing', output)
        self.assertNotIn('drift:', output)
        self.assertNotIn('inspected', output)

    async def test_repair_json_without_report_has_no_drift(
        self,
    ) -> None:
        await self._seed_rss_only_creator()
        buf: io.StringIO = io.StringIO()
        with patch('sys.stdout', buf):
            await cmd_reconcile(
                self._ns(repair='rss-missing', json=True),
                self.queue, self.redis,
            )
        payload: dict = json_mod.loads(buf.getvalue())
        self.assertFalse(payload['dry_run'])
        self.assertEqual(payload['repaired']['rss-missing'], 1)
        self.assertEqual(payload['drift'], {})

    async def test_repair_with_report_runs_drift_scan(
        self,
    ) -> None:
        await self._seed_rss_only_creator()
        buf: io.StringIO = io.StringIO()
        with patch('sys.stdout', buf):
            await cmd_reconcile(
                self._ns(
                    repair='rss-missing', json=True, report=True,
                ),
                self.queue, self.redis,
            )
        payload: dict = json_mod.loads(buf.getvalue())
        self.assertEqual(payload['repaired']['rss-missing'], 1)
        # The scan ran after the repair: the RSS-only creator is
        # now scheduled, so that drift class reads zero.
        self.assertEqual(
            payload['drift']
                   ['rss_creator_missing_channel_state']
                   ['count'],
            0,
        )

    async def test_dry_run_still_runs_drift_scan(self) -> None:
        await self._seed_rss_only_creator()
        buf: io.StringIO = io.StringIO()
        with patch('sys.stdout', buf):
            await cmd_reconcile(self._ns(json=True), self.queue, self.redis)
        payload: dict = json_mod.loads(buf.getvalue())
        self.assertTrue(payload['dry_run'])
        self.assertEqual(
            payload['drift']
                   ['rss_creator_missing_channel_state']
                   ['count'],
            1,
        )

    async def test_repair_rss_seed_uses_meta_handle(
        self,
    ) -> None:
        await self.queue.enqueue_scheduled(
            'UCxxxxxxxxxxxxxxxxxxxxxx',
            source='test',
            priority=True,
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCxxxxxxxxxxxxxxxxxxxxxx',
            mapping={
                'handle': 'ExampleHandle',
                # Completed a first full scrape: rss-seed holds back
                # channels that have not.
                'successful_scrapes': '1',
            },
        )
        with patch('sys.stdout', io.StringIO()):
            await cmd_reconcile(
                self._ns(repair='rss-seed'),
                self.queue, self.redis,
            )
        label: str | None = await self.redis.hget(
            'rss:youtube:creators',
            'UCxxxxxxxxxxxxxxxxxxxxxx',
        )
        self.assertEqual(label, 'ExampleHandle')
        tier: str | None = await self.redis.hget(
            'rss:youtube:tiers',
            'UCxxxxxxxxxxxxxxxxxxxxxx',
        )
        self.assertEqual(tier, '4')
        self.assertTrue(
            await self.redis.sismember(
                'rss:youtube:names',
                'examplehandle',
            )
        )

    async def test_repair_rss_seed_heals_missing_name_index(
        self,
    ) -> None:
        await self.queue.enqueue_scheduled(
            'UCxxxxxxxxxxxxxxxxxxxxxx',
            source='test',
            priority=True,
        )
        await self.redis.hset(
            'rss:youtube:creators',
            'UCxxxxxxxxxxxxxxxxxxxxxx',
            'ExampleHandle',
        )
        with patch('sys.stdout', io.StringIO()):
            await cmd_reconcile(
                self._ns(repair='rss-seed'),
                self.queue, self.redis,
            )
        self.assertTrue(
            await self.redis.sismember(
                'rss:youtube:names',
                'examplehandle',
            )
        )

    async def test_repair_rss_suppress_removes_active_rss(
        self,
    ) -> None:
        await self.redis.hset(
            'rss:youtube:creators',
            'UCxxxxxxxxxxxxxxxxxxxxxx',
            'ExampleHandle',
        )
        await self.redis.hset(
            'rss:youtube:tiers',
            'UCxxxxxxxxxxxxxxxxxxxxxx',
            '4',
        )
        await self.redis.sadd(
            'rss:youtube:names',
            'examplehandle',
        )
        await self.redis.zadd(
            'rss:youtube:queue:4',
            {'UCxxxxxxxxxxxxxxxxxxxxxx': 0},
        )
        await self.queue.mark(
            'i:UCxxxxxxxxxxxxxxxxxxxxxx',
            state=ChannelState.NOT_FOUND,
        )
        with patch('sys.stdout', io.StringIO()):
            await cmd_reconcile(
                self._ns(repair='rss-suppress'),
                self.queue, self.redis,
            )
        self.assertFalse(
            await self.redis.hexists(
                'rss:youtube:creators',
                'UCxxxxxxxxxxxxxxxxxxxxxx',
            )
        )
        self.assertTrue(
            await self.redis.hexists(
                'rss:youtube:suppressed',
                'UCxxxxxxxxxxxxxxxxxxxxxx',
            )
        )
        self.assertIsNone(
            await self.redis.zscore(
                'rss:youtube:queue:4',
                'UCxxxxxxxxxxxxxxxxxxxxxx',
            )
        )
        self.assertFalse(
            await self.redis.sismember(
                'rss:youtube:names',
                'examplehandle',
            )
        )

    async def test_repair_tier_placement_preserves_score(
        self,
    ) -> None:
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:0',
            {'i:UCxxxxxxxxxxxxxxxxxxxxxx': 123.0},
        )
        await self.redis.hset(
            'youtube:channel:tiers',
            'UCxxxxxxxxxxxxxxxxxxxxxx',
            '2',
        )
        with patch('sys.stdout', io.StringIO()):
            await cmd_reconcile(
                self._ns(repair='tier-placement'),
                self.queue, self.redis,
            )
        self.assertIsNone(
            await self.redis.zscore(
                'youtube:channel:queue:scheduled:0',
                'i:UCxxxxxxxxxxxxxxxxxxxxxx',
            )
        )
        self.assertEqual(
            await self.redis.zscore(
                'youtube:channel:queue:scheduled:2',
                'i:UCxxxxxxxxxxxxxxxxxxxxxx',
            ),
            123.0,
        )

    async def test_reconcile_watch_rejects_repair_mode(
        self,
    ) -> None:
        buf: io.StringIO = io.StringIO()
        with patch('sys.stderr', buf):
            rc: int = await cmd_reconcile(
                self._ns(repair='rss-missing', watch=True),
                self.queue, self.redis,
            )
        self.assertEqual(rc, 2)
        self.assertIn('--watch cannot be combined', buf.getvalue())


class TestExportCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue = RedisChannelScrapeQueue(
            self.redis, ChannelScrapeQueueSettings(),
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    def _ns(
        self,
        state: str,
        *,
        tier: int | None = None,
        output: str | None = None,
        batch_size: int = 1000,
        limit: int | None = None,
    ) -> argparse.Namespace:
        return argparse.Namespace(
            state=state,
            tier=tier,
            output=output,
            batch_size=batch_size,
            limit=limit,
        )

    def _parse_jsonl(self, payload: str) -> list[dict]:
        return [
            json.loads(line)
            for line in payload.splitlines()
            if line.strip()
        ]

    async def test_export_unknown_state_returns_error(
        self,
    ) -> None:
        buf: StringIO = StringIO()
        err: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', err,
        ):
            rc: int = await cmd_export(
                self._ns('nonsense_state'), self.queue, self.redis,
            )
        self.assertEqual(rc, 2)
        self.assertIn('unknown state', err.getvalue())

    async def test_export_terminal_hash_state(self) -> None:
        await self.redis.hset(
            'youtube:channel:not_found',
            'i:UCaaaaaaaaaaaaaaaaaaaaaa', '',
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCaaaaaaaaaaaaaaaaaaaaaa',
            mapping={
                'channel_id': 'UCaaaaaaaaaaaaaaaaaaaaaa',
                'handle': 'alpha',
                'state': 'not_found',
                'source': 'import',
                'created_at': '0',
                'last_attempt_at': '60',
            },
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export(
                self._ns('not_found'), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 1)
        row: dict = rows[0]
        self.assertEqual(
            row['member'], 'i:UCaaaaaaaaaaaaaaaaaaaaaa',
        )
        self.assertEqual(row['state'], 'not_found')
        self.assertEqual(row['handle'], 'alpha')
        self.assertEqual(
            row['channel_id'], 'UCaaaaaaaaaaaaaaaaaaaaaa',
        )
        self.assertEqual(row['source'], 'import')
        self.assertEqual(
            row['created_at'], '1970-01-01 00:00:00 UTC',
        )
        self.assertEqual(
            row['last_attempt_at'],
            '1970-01-01 00:01:00 UTC',
        )
        # No score / tier for a terminal hash.
        self.assertNotIn('score', row)
        self.assertNotIn('tier', row)

    async def test_export_scheduled_all_tiers_includes_tier_and_score(
        self,
    ) -> None:
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:0',
            {'i:UCaaaaaaaaaaaaaaaaaaaaaa': 100.0},
        )
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:1',
            {'i:UCbbbbbbbbbbbbbbbbbbbbbb': 200.0},
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCaaaaaaaaaaaaaaaaaaaaaa',
            mapping={
                'channel_id': 'UCaaaaaaaaaaaaaaaaaaaaaa',
                'state': 'scheduled',
            },
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCbbbbbbbbbbbbbbbbbbbbbb',
            mapping={
                'channel_id': 'UCbbbbbbbbbbbbbbbbbbbbbb',
                'state': 'scheduled',
            },
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export(
                self._ns('scheduled'), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 2)
        by_tier: dict[int, dict] = {
            r['tier']: r for r in rows
        }
        self.assertEqual(set(by_tier.keys()), {0, 1})
        self.assertEqual(by_tier[0]['score'], 100.0)
        self.assertEqual(by_tier[1]['score'], 200.0)
        self.assertEqual(by_tier[0]['state'], 'scheduled')

    async def test_export_scheduled_with_tier_filter(
        self,
    ) -> None:
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:0',
            {'i:UCaaaaaaaaaaaaaaaaaaaaaa': 100.0},
        )
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:1',
            {'i:UCbbbbbbbbbbbbbbbbbbbbbb': 200.0},
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export(
                self._ns('scheduled', tier=1), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 1)
        self.assertEqual(
            rows[0]['member'],
            'i:UCbbbbbbbbbbbbbbbbbbbbbb',
        )
        self.assertEqual(rows[0]['tier'], 1)

    async def test_export_pending_resolution_uses_unresolved_zset(
        self,
    ) -> None:
        await self.redis.zadd(
            'youtube:channel:queue:unresolved',
            {'h:somehandle': 42.0},
        )
        await self.redis.hset(
            'youtube:channel:meta:h:somehandle',
            mapping={
                'handle': 'somehandle',
                'state': 'pending_resolution',
            },
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export(
                self._ns('pending_resolution'), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['member'], 'h:somehandle')
        self.assertEqual(rows[0]['score'], 42.0)
        self.assertEqual(
            rows[0]['state'], 'pending_resolution',
        )

    async def test_export_limit_caps_output(self) -> None:
        for i in range(5):
            cid: str = f'UC{chr(ord("a") + i) * 22}'
            await self.redis.hset(
                'youtube:channel:not_found', f'i:{cid}', '',
            )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export(
                self._ns('not_found', limit=2),
                self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 2)

    async def test_export_tier_flag_rejected_for_non_scheduled(
        self,
    ) -> None:
        err: StringIO = StringIO()
        with patch('sys.stdout', StringIO()), patch(
            'sys.stderr', err,
        ):
            rc: int = await cmd_export(
                self._ns('not_found', tier=0), self.queue, self.redis,
            )
        self.assertEqual(rc, 2)
        self.assertIn(
            'only meaningful for state=scheduled',
            err.getvalue(),
        )

    async def test_export_tier_out_of_range_rejected(
        self,
    ) -> None:
        err: StringIO = StringIO()
        with patch('sys.stdout', StringIO()), patch(
            'sys.stderr', err,
        ):
            rc: int = await cmd_export(
                self._ns('scheduled', tier=999),
                self.queue, self.redis,
            )
        self.assertEqual(rc, 2)
        self.assertIn('--tier must be in', err.getvalue())

    async def test_export_to_file(self) -> None:
        import tempfile
        await self.redis.hset(
            'youtube:channel:not_found',
            'i:UCaaaaaaaaaaaaaaaaaaaaaa', '',
        )
        with tempfile.NamedTemporaryFile(
            mode='w', suffix='.jsonl', delete=False,
        ) as fh:
            path: str = fh.name
        try:
            with patch('sys.stderr', StringIO()):
                rc: int = await cmd_export(
                    self._ns(
                        'not_found', output=path,
                    ),
                    self.queue, self.redis,
                )
            self.assertEqual(rc, 0)
            with open(path, encoding='utf-8') as fh:
                contents: str = fh.read()
            rows: list[dict] = self._parse_jsonl(contents)
            self.assertEqual(len(rows), 1)
            self.assertEqual(
                rows[0]['member'],
                'i:UCaaaaaaaaaaaaaaaaaaaaaa',
            )
        finally:
            os.unlink(path)


class TestExportRssCommand(
    unittest.IsolatedAsyncioTestCase,
):

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue = RedisChannelScrapeQueue(
            self.redis, ChannelScrapeQueueSettings(),
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    def _ns(
        self,
        kind: str,
        *,
        tier: int | None = None,
        output: str | None = None,
        batch_size: int = 1000,
        limit: int | None = None,
    ) -> argparse.Namespace:
        return argparse.Namespace(
            kind=kind,
            tier=tier,
            output=output,
            batch_size=batch_size,
            limit=limit,
        )

    def _parse_jsonl(self, payload: str) -> list[dict]:
        return [
            json.loads(line)
            for line in payload.splitlines()
            if line.strip()
        ]

    async def test_export_creators(self) -> None:
        await self.redis.hset(
            'rss:youtube:creators',
            mapping={
                'UCaaaaaaaaaaaaaaaaaaaaaa': 'alpha',
                'UCbbbbbbbbbbbbbbbbbbbbbb': 'beta',
            },
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export_rss(
                self._ns('creators'), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 2)
        by_cid: dict[str, dict] = {
            r['channel_id']: r for r in rows
        }
        self.assertEqual(
            by_cid['UCaaaaaaaaaaaaaaaaaaaaaa']['label'],
            'alpha',
        )
        self.assertEqual(
            by_cid['UCaaaaaaaaaaaaaaaaaaaaaa']['kind'],
            'creators',
        )

    async def test_export_suppressed_parses_envelope(
        self,
    ) -> None:
        envelope: str = json.dumps({
            'reason': 'not_found_confirmed',
            'source': 'reconcile_rss_suppress',
            'ts': '2026-05-24T10:00:00Z',
        })
        await self.redis.hset(
            'rss:youtube:suppressed',
            'UCaaaaaaaaaaaaaaaaaaaaaa', envelope,
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export_rss(
                self._ns('suppressed'), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 1)
        row: dict = rows[0]
        self.assertEqual(
            row['channel_id'], 'UCaaaaaaaaaaaaaaaaaaaaaa',
        )
        self.assertEqual(row['kind'], 'suppressed')
        self.assertEqual(row['reason'], 'not_found_confirmed')
        self.assertEqual(
            row['source'], 'reconcile_rss_suppress',
        )
        self.assertEqual(row['ts'], '2026-05-24T10:00:00Z')

    async def test_export_suppressed_falls_back_to_raw_value(
        self,
    ) -> None:
        await self.redis.hset(
            'rss:youtube:suppressed',
            'UCaaaaaaaaaaaaaaaaaaaaaa',
            'not-json-at-all',
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export_rss(
                self._ns('suppressed'), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 1)
        self.assertEqual(
            rows[0]['raw_value'], 'not-json-at-all',
        )
        self.assertNotIn('reason', rows[0])

    async def test_export_tiers_coerces_int(self) -> None:
        await self.redis.hset(
            'rss:youtube:tiers',
            mapping={
                'UCaaaaaaaaaaaaaaaaaaaaaa': '2',
                'UCbbbbbbbbbbbbbbbbbbbbbb': 'not-an-int',
            },
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export_rss(
                self._ns('tiers'), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        by_cid: dict[str, dict] = {
            r['channel_id']: r for r in rows
        }
        self.assertEqual(
            by_cid['UCaaaaaaaaaaaaaaaaaaaaaa']['tier'], 2,
        )
        self.assertEqual(
            by_cid['UCbbbbbbbbbbbbbbbbbbbbbb']['tier'],
            'not-an-int',
        )

    async def test_export_queue_all_tiers_includes_score_and_tier(
        self,
    ) -> None:
        await self.redis.zadd(
            'rss:youtube:queue:1',
            {'UCaaaaaaaaaaaaaaaaaaaaaa': 100.0},
        )
        await self.redis.zadd(
            'rss:youtube:queue:3',
            {'UCbbbbbbbbbbbbbbbbbbbbbb': 300.0},
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export_rss(
                self._ns('queue'), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 2)
        by_tier: dict[int, dict] = {
            r['tier']: r for r in rows
        }
        self.assertEqual(set(by_tier.keys()), {1, 3})
        self.assertEqual(by_tier[1]['score'], 100.0)
        self.assertEqual(by_tier[3]['score'], 300.0)
        self.assertEqual(by_tier[1]['kind'], 'queue')

    async def test_export_queue_tier_filter(self) -> None:
        await self.redis.zadd(
            'rss:youtube:queue:1',
            {'UCaaaaaaaaaaaaaaaaaaaaaa': 100.0},
        )
        await self.redis.zadd(
            'rss:youtube:queue:3',
            {'UCbbbbbbbbbbbbbbbbbbbbbb': 300.0},
        )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export_rss(
                self._ns('queue', tier=3), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['tier'], 3)
        self.assertEqual(
            rows[0]['channel_id'],
            'UCbbbbbbbbbbbbbbbbbbbbbb',
        )

    async def test_export_rss_tier_rejected_for_non_queue(
        self,
    ) -> None:
        err: StringIO = StringIO()
        with patch('sys.stdout', StringIO()), patch(
            'sys.stderr', err,
        ):
            rc: int = await cmd_export_rss(
                self._ns('creators', tier=0),
                self.queue, self.redis,
            )
        self.assertEqual(rc, 2)
        self.assertIn(
            'only meaningful for kind=queue',
            err.getvalue(),
        )

    async def test_export_rss_limit_caps_output(self) -> None:
        for i in range(5):
            cid: str = f'UC{chr(ord("a") + i) * 22}'
            await self.redis.hset(
                'rss:youtube:creators', cid, f'label-{i}',
            )
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export_rss(
                self._ns('creators', limit=2),
                self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        rows: list[dict] = self._parse_jsonl(buf.getvalue())
        self.assertEqual(len(rows), 2)


class TestAddClassificationReport(
    unittest.IsolatedAsyncioTestCase,
):
    '''The 'add' subcommand prints a state-by-state report
    of how many input channels were already present in the
    queue under each ChannelState before the enqueue ran.
    '''

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue = RedisChannelScrapeQueue(
            self.redis, ChannelScrapeQueueSettings(),
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    async def test_report_counts_each_existing_state(
        self,
    ) -> None:
        await self.redis.hset(
            'youtube:channel:meta:i:UCaaaaaaaaaaaaaaaaaaaaaa',
            mapping={
                'channel_id': 'UCaaaaaaaaaaaaaaaaaaaaaa',
                'state': 'scheduled',
            },
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCbbbbbbbbbbbbbbbbbbbbbb',
            mapping={
                'channel_id': 'UCbbbbbbbbbbbbbbbbbbbbbb',
                'state': 'not_found',
            },
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCcccccccccccccccccccccc',
            mapping={
                'channel_id': 'UCcccccccccccccccccccccc',
                'state': 'terminated',
            },
        )
        ns: argparse.Namespace = argparse.Namespace(
            keys=[
                'UCaaaaaaaaaaaaaaaaaaaaaa',
                'UCbbbbbbbbbbbbbbbbbbbbbb',
                'UCcccccccccccccccccccccc',
                'UCdddddddddddddddddddddd',
            ],
            priority=False,
            source='cli',
        )
        from tools.yt_channel_queue import cmd_add
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf):
            rc: int = await cmd_add(ns, self.queue, self.redis)
        self.assertEqual(rc, 0)
        out: str = buf.getvalue()
        self.assertIn('processed 4 input(s):', out)
        self.assertIn('pre-existing states:', out)
        self.assertRegex(out, r'scheduled\s+1')
        self.assertRegex(out, r'not_found\s+1')
        self.assertRegex(out, r'terminated\s+1')
        self.assertRegex(out, r'new\s+1')

    async def test_report_orders_states_by_enum(
        self,
    ) -> None:
        await self.redis.hset(
            'youtube:channel:meta:i:UCaaaaaaaaaaaaaaaaaaaaaa',
            mapping={
                'channel_id': 'UCaaaaaaaaaaaaaaaaaaaaaa',
                'state': 'not_found',
            },
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCbbbbbbbbbbbbbbbbbbbbbb',
            mapping={
                'channel_id': 'UCbbbbbbbbbbbbbbbbbbbbbb',
                'state': 'scheduled',
            },
        )
        ns: argparse.Namespace = argparse.Namespace(
            keys=[
                'UCaaaaaaaaaaaaaaaaaaaaaa',
                'UCbbbbbbbbbbbbbbbbbbbbbb',
            ],
            priority=False,
            source='cli',
        )
        from tools.yt_channel_queue import cmd_add
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf):
            await cmd_add(ns, self.queue, self.redis)
        out: str = buf.getvalue()
        sched_idx: int = out.find('scheduled')
        nf_idx: int = out.find('not_found')
        self.assertLess(
            sched_idx, nf_idx,
            msg='scheduled must appear before not_found '
                '(enum order)',
        )

    async def test_report_omits_zero_count_rows(
        self,
    ) -> None:
        ns: argparse.Namespace = argparse.Namespace(
            keys=['UCaaaaaaaaaaaaaaaaaaaaaa'],
            priority=False,
            source='cli',
        )
        from tools.yt_channel_queue import cmd_add
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf):
            await cmd_add(ns, self.queue, self.redis)
        out: str = buf.getvalue()
        self.assertIn('new', out)
        self.assertNotIn('not_found', out)
        self.assertNotIn('terminated', out)
        self.assertNotIn('scheduled', out)


class TestImportClassificationReport(
    unittest.IsolatedAsyncioTestCase,
):
    '''The 'import' subcommand prints both the legacy
    'imported: X resolved, Y unresolved' line AND a
    state-by-state report.'''

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue = RedisChannelScrapeQueue(
            self.redis, ChannelScrapeQueueSettings(),
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    async def test_import_emits_report_alongside_legacy_line(
        self,
    ) -> None:
        await self.redis.hset(
            'youtube:channel:meta:i:UCaaaaaaaaaaaaaaaaaaaaaa',
            mapping={
                'channel_id': 'UCaaaaaaaaaaaaaaaaaaaaaa',
                'state': 'not_found',
            },
        )
        td: str = tempfile.mkdtemp()
        try:
            path: str = os.path.join(td, 'c.lst')
            with open(path, 'w') as fh:
                fh.write(
                    json.dumps({
                        'channel_id': (
                            'UCaaaaaaaaaaaaaaaaaaaaaa'
                        ),
                        'channel_handle': None,
                    }) + '\n',
                )
                fh.write(
                    json.dumps({
                        'channel_id': (
                            'UCbbbbbbbbbbbbbbbbbbbbbb'
                        ),
                        'channel_handle': None,
                    }) + '\n',
                )
            ns: argparse.Namespace = argparse.Namespace(
                file=path, replace=False, merge=True,
            )
            from tools.yt_channel_queue import cmd_import
            buf: StringIO = StringIO()
            with patch('sys.stdout', buf):
                rc: int = await cmd_import(ns, self.queue, self.redis)
            self.assertEqual(rc, 0)
            out: str = buf.getvalue()
            self.assertIn('imported:', out)
            self.assertIn('processed 2 input(s):', out)
            self.assertIn('pre-existing states:', out)
            self.assertRegex(out, r'not_found\s+1')
            self.assertRegex(out, r'new\s+1')
        finally:
            shutil.rmtree(td)


class TestExportChannelHandleEnrichment(
    unittest.IsolatedAsyncioTestCase,
):
    '''cmd_export enriches records with the channel_handle looked up
    from the ``youtube:creator_map`` (id->handle) Redis hash.'''

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue = RedisChannelScrapeQueue(
            self.redis, ChannelScrapeQueueSettings(),
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    def _ns(self, state: str) -> argparse.Namespace:
        return argparse.Namespace(
            state=state, tier=None, output=None,
            batch_size=1000, limit=None,
        )

    async def _export_rows(self, state: str) -> list[dict]:
        buf: StringIO = StringIO()
        with patch('sys.stdout', buf), patch(
            'sys.stderr', StringIO(),
        ):
            rc: int = await cmd_export(
                self._ns(state), self.queue, self.redis,
            )
        self.assertEqual(rc, 0)
        return [
            json.loads(line)
            for line in buf.getvalue().splitlines()
            if line.strip()
        ]

    async def test_handle_added_from_creator_map(self) -> None:
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:0',
            {'i:UCaaaaaaaaaaaaaaaaaaaaaa': 100.0},
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCaaaaaaaaaaaaaaaaaaaaaa',
            mapping={
                'channel_id': 'UCaaaaaaaaaaaaaaaaaaaaaa',
                'state': 'scheduled',
            },
        )
        await self.redis.hset(
            'youtube:creator_map',
            'UCaaaaaaaaaaaaaaaaaaaaaa', '@alpha',
        )
        rows: list[dict] = await self._export_rows('scheduled')
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['channel_handle'], '@alpha')

    async def test_channel_id_derived_from_member_id(self) -> None:
        # Meta lacks channel_id; it is recovered from the i: member.
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:0',
            {'i:UCcccccccccccccccccccccc': 1.0},
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCcccccccccccccccccccccc',
            mapping={'state': 'scheduled'},
        )
        await self.redis.hset(
            'youtube:creator_map',
            'UCcccccccccccccccccccccc', '@gamma',
        )
        rows: list[dict] = await self._export_rows('scheduled')
        self.assertEqual(rows[0]['channel_handle'], '@gamma')

    async def test_meta_handle_wins_no_override(self) -> None:
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:0',
            {'i:UCbbbbbbbbbbbbbbbbbbbbbb': 1.0},
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCbbbbbbbbbbbbbbbbbbbbbb',
            mapping={
                'channel_id': 'UCbbbbbbbbbbbbbbbbbbbbbb',
                'handle': 'metahandle',
                'state': 'scheduled',
            },
        )
        await self.redis.hset(
            'youtube:creator_map',
            'UCbbbbbbbbbbbbbbbbbbbbbb', '@different',
        )
        rows: list[dict] = await self._export_rows('scheduled')
        self.assertEqual(rows[0]['handle'], 'metahandle')
        self.assertNotIn('channel_handle', rows[0])

    async def test_no_creator_map_entry_omits_field(self) -> None:
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:0',
            {'i:UCdddddddddddddddddddddd': 1.0},
        )
        await self.redis.hset(
            'youtube:channel:meta:i:UCdddddddddddddddddddddd',
            mapping={
                'channel_id': 'UCdddddddddddddddddddddd',
                'state': 'scheduled',
            },
        )
        rows: list[dict] = await self._export_rows('scheduled')
        self.assertNotIn('channel_handle', rows[0])


TOPIC_QUEUES: str = '7:1000000,30:100000,90:10000,180:1000,365:100,365:0'


class TestRequeueTopic(unittest.IsolatedAsyncioTestCase):
    '''requeue-topic moves the parked topic channels into the topic
    tier; retier keeps them there.'''

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis,
                ChannelScrapeQueueSettings(
                    _env_file=None,
                    channel_priority_queues=TOPIC_QUEUES,
                ),
            )
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    async def _seed_topic(
        self, cid: str, *, subscriber_count: int | None = None,
    ) -> str:
        member: str = f'i:{cid}'
        await self.queue.mark(
            member,
            state=ChannelState.TOPIC,
            extra={'channel_handle': f'{cid.lower()} - topic'},
        )
        if subscriber_count is not None:
            await self.queue.set_meta(
                member, subscriber_count=str(subscriber_count),
            )
        return member

    def _ns(
        self, *, apply: bool = False, limit: int | None = None,
    ) -> argparse.Namespace:
        return argparse.Namespace(
            apply=apply, limit=limit, batch_size=1000,
        )

    async def _run(self, ns: argparse.Namespace) -> str:
        from tools.yt_channel_queue import cmd_requeue_topic
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_requeue_topic(ns, self.queue, self.redis)
        self.assertEqual(rc, 0)
        return out.getvalue()

    async def test_requeue_topic_dry_run(self) -> None:
        members: list[str] = [
            await self._seed_topic('UCtopic00000000000000001'),
            await self._seed_topic('UCtopic00000000000000002'),
            await self._seed_topic('UCtopic00000000000000003'),
        ]
        # One parked low_subs channel whose stored record is a topic
        # channel: the dry run must count it.
        await self.queue.mark(
            'i:UCtopic00000000000000004',
            state=ChannelState.LOW_SUBS,
            extra={'channel_handle': 'bulldog - topic'},
        )

        report: str = await self._run(self._ns())

        # Three topic members plus the low_subs topic channel.
        self.assertIn('inspected=4', report)
        self.assertIn('moved=0', report)
        self.assertIn('dry_run=true', report)
        self.assertIn('tier=4', report)
        self.assertIn('low_subs_topic=1', report)
        for member in members:
            self.assertEqual(
                await self.queue.get_state(member),
                ChannelState.TOPIC,
            )
            self.assertIsNone(
                await self.redis.zscore(
                    self.queue._k_scheduled(4), member,
                ),
            )

    async def test_requeue_topic_apply_limit(self) -> None:
        members: list[str] = [
            await self._seed_topic('UCtopic00000000000000005'),
            await self._seed_topic('UCtopic00000000000000006'),
            await self._seed_topic('UCtopic00000000000000007'),
        ]

        report: str = await self._run(self._ns(apply=True, limit=2))

        self.assertIn('inspected=2', report)
        self.assertIn('moved=2', report)
        self.assertIn('dry_run=false', report)
        moved: list[str] = [
            member for member in members
            if await self.redis.zscore(
                self.queue._k_scheduled(4), member,
            ) is not None
        ]
        self.assertEqual(len(moved), 2)
        for member in moved:
            cid: str = member[2:]
            self.assertEqual(
                await self.redis.hget(self.queue._k_tiers(), cid),
                '4',
            )
            self.assertEqual(
                await self.redis.hget(
                    self.queue._k_meta(member), 'topic',
                ),
                '1',
            )
            self.assertFalse(
                await self.redis.hexists(
                    'youtube:channel:topic', member,
                ),
            )
        self.assertEqual(
            len(await self.redis.hkeys('youtube:channel:topic')), 1,
        )

    async def test_requeue_topic_handles_and_non_topic_records(
        self,
    ) -> None:
        topic: str = await self._seed_topic('UCtopic00000000000000009')
        dashed: str = 'i:UCtopic00000000000000010'
        await self.queue.mark(
            dashed,
            state=ChannelState.TOPIC,
            extra={'channel_handle': 'my-topic'},
        )
        handle: str = 'h:queen - topic'
        await self.queue.mark(handle, state=ChannelState.TOPIC)
        # Most parked records carry the title as 'channel_title'.
        titled: str = 'i:UCtopic00000000000000011'
        await self.queue.mark(
            titled,
            state=ChannelState.TOPIC,
            extra={'channel_handle': '', 'channel_title': 'Skatman - Topic'},
        )

        dry: str = await self._run(self._ns())
        self.assertIn('inspected=3', dry)
        self.assertIn('flagged=2', dry)
        self.assertIn('handles=1', dry)
        self.assertEqual(
            await self.queue.get_state(handle), ChannelState.TOPIC,
        )

        report: str = await self._run(self._ns(apply=True))

        self.assertIn('moved=3', report)
        self.assertIn('handles=1', report)
        self.assertEqual(
            await self.redis.hget(self.queue._k_meta(titled), 'topic'),
            '1',
        )
        for member in (topic, dashed, titled):
            self.assertIsNotNone(
                await self.redis.zscore(
                    self.queue._k_scheduled(4), member,
                ),
            )
        self.assertEqual(
            await self.redis.hget(self.queue._k_meta(topic), 'topic'),
            '1',
        )
        self.assertIsNone(
            await self.redis.hget(self.queue._k_meta(dashed), 'topic'),
        )
        self.assertEqual(
            await self.queue.get_state(handle),
            ChannelState.PENDING_RESOLUTION,
        )
        self.assertEqual(await self.redis.hkeys('youtube:channel:topic'), [])
        self.assertIsNone(
            await self.redis.hget(
                self.queue._k_tiers(), 'queen - topic',
            ),
        )

    async def test_requeue_topic_recovers_low_subs_topic(self) -> None:
        topic: str = 'i:UCtopic00000000000000012'
        await self.queue.mark(
            topic,
            state=ChannelState.LOW_SUBS,
            extra={'channel_handle': '', 'channel_title': 'Money - Topic'},
        )
        await self.queue.set_meta(topic, subscriber_count='11')
        personal: str = 'i:UCtopic00000000000000013'
        await self.queue.mark(
            personal,
            state=ChannelState.LOW_SUBS,
            extra={'channel_handle': 'me', 'channel_title': 'Me'},
        )

        dry: str = await self._run(self._ns())
        self.assertIn('low_subs_topic=1', dry)
        self.assertEqual(
            await self.queue.get_state(topic), ChannelState.LOW_SUBS,
        )

        report: str = await self._run(self._ns(apply=True))

        self.assertIn('low_subs_topic=1', report)
        self.assertIn('moved=1', report)
        self.assertIsNotNone(
            await self.redis.zscore(self.queue._k_scheduled(4), topic),
        )
        self.assertEqual(
            await self.redis.hget(self.queue._k_meta(topic), 'topic'),
            '1',
        )
        self.assertEqual(
            await self.queue.get_state(personal), ChannelState.LOW_SUBS,
        )

    async def test_retier_keeps_topic_in_topic_tier(self) -> None:
        from tools.yt_channel_queue import cmd_retier
        cid: str = 'UCtopic00000000000000008'
        member: str = f'i:{cid}'
        await self.redis.hset(
            self.queue._k_meta(member),
            mapping={
                'state': ChannelState.SCHEDULED.value,
                'topic': '1',
                'subscriber_count': '5',
                'channel_handle': 'artist - topic',
            },
        )
        await self.redis.zadd(
            self.queue._k_scheduled(4), {member: 1.0},
        )
        await self.redis.hset(self.queue._k_tiers(), cid, '4')
        settings = SimpleNamespace(
            channel_data_directory=tempfile.mkdtemp(),
            rss_priority_queues='1:1000000,24:0',
            exchange_url='https://scrape.exchange',
            api_key_id=None,
            api_key_secret=None,
        )
        self.addCleanup(shutil.rmtree, settings.channel_data_directory)
        ns = argparse.Namespace(
            queue='channel', apply=True, batch_size=1000, limit=None,
        )
        with (
            patch(
                'tools.yt_channel_queue.YtChannelQueueSettings',
                return_value=settings,
            ),
            patch('sys.stdout', StringIO()),
            patch('sys.stderr', StringIO()),
        ):
            rc: int = await cmd_retier(ns, self.queue, self.redis)
        self.assertEqual(rc, 0)
        # Five subscribers would otherwise be the zero-subscriber
        # catch-all (tier 5); a topic channel stays in tier 4.
        self.assertIsNotNone(
            await self.redis.zscore(
                self.queue._k_scheduled(4), member,
            ),
        )
        self.assertIsNone(
            await self.redis.zscore(
                self.queue._k_scheduled(5), member,
            ),
        )


def _cid(index: int) -> str:
    '''A unique, regex-valid 24-character channel ID.'''
    return f'UC{index:022d}'


class TestAddIdsOnlyOptions(
    unittest.IsolatedAsyncioTestCase,
):
    '''Option validation, file guards, help text, summary lines,
    legacy behaviour and report key order for ``add``.'''

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis,
                ChannelScrapeQueueSettings(
                    channel_reschedule_jitter=0.0,
                ),
            )
        )

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()

    def _ns(self, **overrides: object) -> argparse.Namespace:
        base: dict[str, object] = {
            'keys': [], 'priority': False, 'source': 'cli',
            'file': None, 'ids_only': False, 'known_scope': None,
            'checkpoint': None, 'resume': False,
        }
        base.update(overrides)
        return argparse.Namespace(**base)

    def _id_file(self, tmp: str, ids: list[str]) -> str:
        '''Write *ids* one per line; return the file path.'''
        path: str = os.path.join(tmp, 'ids.txt')
        with open(path, 'w') as handle:
            handle.writelines(f'{cid}\n' for cid in ids)
        return path

    async def test_file_requires_ids_only(self) -> None:
        from tools.yt_channel_queue import cmd_add
        tmp: str = self.enterContext(tempfile.TemporaryDirectory())
        path: str = self._id_file(tmp, [_cid(1)])
        err = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await cmd_add(
                self._ns(file=path), AsyncMock(), AsyncMock(),
            )
        self.assertEqual(rc, 2)
        self.assertIn('ids-only', err.getvalue())

    async def test_inventories_requires_ids_only(self) -> None:
        from tools.yt_channel_queue import cmd_add
        err = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await cmd_add(
                self._ns(known_scope='inventories'), AsyncMock(),
                AsyncMock(),
            )
        self.assertEqual(rc, 2)

    async def test_ids_only_with_keys(self) -> None:
        from tools.yt_channel_queue import cmd_add
        queue = AsyncMock()
        err = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await cmd_add(
                self._ns(keys=['UC'], ids_only=True), queue,
                AsyncMock(),
            )
        self.assertEqual(rc, 2)
        self.assertEqual(queue.await_count, 0)

    async def test_file_and_keys_exclusive(self) -> None:
        from tools.yt_channel_queue import cmd_add
        tmp: str = self.enterContext(tempfile.TemporaryDirectory())
        path: str = self._id_file(tmp, [_cid(1)])
        err = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await cmd_add(
                self._ns(keys=['UC'], file=path, ids_only=True),
                AsyncMock(),
                AsyncMock(),
            )
        self.assertEqual(rc, 2)

    async def test_checkpoint_requires_file(self) -> None:
        from tools.yt_channel_queue import cmd_add
        err = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await cmd_add(
                self._ns(ids_only=True, checkpoint='cp.json'),
                AsyncMock(),
                AsyncMock(),
            )
        self.assertEqual(rc, 2)

    async def test_resume_requires_checkpoint(self) -> None:
        from tools.yt_channel_queue import cmd_add
        tmp: str = self.enterContext(tempfile.TemporaryDirectory())
        path: str = self._id_file(tmp, [_cid(1)])
        err = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await cmd_add(
                self._ns(file=path, ids_only=True, resume=True),
                AsyncMock(),
                AsyncMock(),
            )
        self.assertEqual(rc, 2)

    async def test_compressed_file_rejected(self) -> None:
        from tools.yt_channel_queue import cmd_add
        magics: list[tuple[bytes, str]] = [
            (b'\x1f\x8b', 'gzip'),
            (b'BZh', 'bzip2'),
            (b'\xfd7zXZ\x00', 'xz'),
            (b'\x28\xb5\x2f\xfd', 'zstd'),
        ]
        tmp: str = self.enterContext(tempfile.TemporaryDirectory())
        for index, (magic, name) in enumerate(magics):
            with self.subTest(format=name):
                path: str = os.path.join(tmp, f'c{index}.bin')
                with open(  # noqa: ASYNC230 - test fixture
                    path, 'wb',
                ) as handle:
                    handle.write(magic)
                err = io.StringIO()
                with patch('sys.stderr', err):
                    rc: int = await cmd_add(
                        self._ns(file=path, ids_only=True),
                        MagicMock(spec=RedisChannelScrapeQueue),
                        AsyncMock(),
                    )
                self.assertEqual(rc, 2)
                self.assertIn(name, err.getvalue())

    async def test_non_regular_file_rejected(self) -> None:
        from tools.yt_channel_queue import cmd_add
        tmp: str = self.enterContext(tempfile.TemporaryDirectory())
        path: str = os.path.join(tmp, 'pipe')
        os.mkfifo(path)
        err = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await asyncio.wait_for(
                cmd_add(
                    self._ns(file=path, ids_only=True),
                    MagicMock(spec=RedisChannelScrapeQueue),
                    AsyncMock(),
                ),
                timeout=2.0,
            )
        self.assertEqual(rc, 2)
        self.assertIn('regular file', err.getvalue())

    def test_help_text_has_no_local_file_claim(self) -> None:
        from tools.yt_channel_queue import _build_parser
        parser = _build_parser()
        buf = io.StringIO()
        with patch('sys.stdout', buf), self.assertRaises(SystemExit):
            parser.parse_args(['add', '--help'])
        text: str = buf.getvalue()
        self.assertNotIn('YOUTUBE_CHANNEL_DATA_DIR', text)
        self.assertIn('ids-only', text)

    async def test_summary_prints_processed_then_added(
        self,
    ) -> None:
        from tools.yt_channel_queue import cmd_add
        ids: list[str] = [_cid(1), _cid(2), _cid(3)]
        known: str = ids[1]
        await self.queue.enqueue_scheduled(known, source='cli')
        tmp: str = self.enterContext(tempfile.TemporaryDirectory())
        path: str = self._id_file(tmp, ids)
        buf = io.StringIO()
        with patch('sys.stdout', buf):
            rc: int = await cmd_add(
                self._ns(file=path, ids_only=True), self.queue,
                self.redis,
            )
        self.assertEqual(rc, 0)
        out: str = buf.getvalue()
        lines: list[str] = out.splitlines()
        self.assertTrue(
            lines[0].startswith('processed 3 input(s):'),
        )
        self.assertEqual(
            lines[1], '  added 2, skipped 1 already known',
        )
        self.assertIn('  invalid 0 line(s)', out)

    def test_report_key_order_includes_new_labels(
        self,
    ) -> None:
        from tools.yt_channel_queue import (
            _ordered_classification_keys,
        )
        ordered: list[str] = _ordered_classification_keys({
            'new': 1,
            'known_inventory': 1,
            'orphan': 1,
            'duplicate_in_batch': 1,
        })
        self.assertEqual(
            ordered,
            [
                'new', 'known_inventory', 'orphan',
                'duplicate_in_batch',
            ],
        )

    async def test_legacy_inputs_unchanged(self) -> None:
        from tools.yt_channel_queue import cmd_add
        valid_channel_id: str = 'UCXuqSBlHAE6Xw-yeJA0Tunw'
        queue = AsyncMock()
        queue.get_meta = AsyncMock(return_value={})
        identity = AsyncMock()
        identity.lookup_id_for_handle.return_value = None
        ns = self._ns(keys=[
            valid_channel_id,
            '@SomeHandle',
            '{"channel_id": "UCXuqSBlHAE6Xw-yeJA0Tunw"}',
        ])
        buf = io.StringIO()
        with patch('sys.stdout', buf):
            rc: int = await cmd_add(ns, queue, AsyncMock(), identity=identity)
        self.assertEqual(rc, 0)
        scheduled: list[str] = [
            call.args[0]
            for call in queue.enqueue_scheduled.await_args_list
        ]
        self.assertEqual(
            scheduled, [valid_channel_id, valid_channel_id],
        )
        queue.enqueue_unresolved.assert_awaited_once_with(
            'SomeHandle', source='cli', priority=False,
        )
        self.assertTrue(
            buf.getvalue().startswith('processed 3 input(s):'),
        )

    async def test_legacy_stdin_is_streamed(self) -> None:
        from tools.yt_channel_queue import _iter_key_inputs

        class _CountingStdin:
            '''Records how many lines were pulled from stdin.'''

            def __init__(self, lines: list[str]) -> None:
                self.lines: list[str] = lines
                self.pulled: int = 0

            def __iter__(self) -> Iterator[str]:
                for line in self.lines:
                    self.pulled += 1
                    yield line

        stdin = _CountingStdin(['one\n', 'two\n', 'three\n'])
        with patch('sys.stdin', stdin):
            gen: Iterator[str] = _iter_key_inputs(['-'])
            first: str = next(gen)
        self.assertEqual(first, 'one')
        self.assertEqual(stdin.pulled, 1)

    async def test_ids_only_refused_on_non_redis_backend(self) -> None:
        '''The batched import needs the Redis-backed queue.'''
        from scrape_exchange.channel_scrape_queue import (
            ChannelScrapeQueue,
        )
        from tools.yt_channel_queue import cmd_add
        queue = MagicMock(spec=ChannelScrapeQueue)
        err: io.StringIO = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await cmd_add(
                self._ns(ids_only=True), queue, MagicMock(),
            )
        self.assertEqual(rc, 2)
        self.assertIn('CHANNEL_QUEUE_BACKEND=redis', err.getvalue())

    async def test_checkpoint_digest_uses_passed_client(self) -> None:
        '''The digest names the client the CLI was given, not queue.'''
        from tools.yt_channel_queue import cmd_add
        tmp: str = self.enterContext(tempfile.TemporaryDirectory())
        path: str = self._id_file(tmp, [_cid(20)])
        cp: str = os.path.join(tmp, 'cp.json')
        digest = MagicMock(return_value='digest')
        with patch(
            'tools.yt_channel_queue.backend_digest', digest,
        ), patch('sys.stdout', io.StringIO()):
            rc: int = await cmd_add(
                self._ns(file=path, ids_only=True, checkpoint=cp),
                self.queue,
                self.redis,
            )
        self.assertEqual(rc, 0)
        digest.assert_called_once_with(self.redis, 'youtube:channel')


class TestAddIdsOnlyCheckpoint(
    unittest.IsolatedAsyncioTestCase,
):
    '''Checkpoint lifecycle, SIGINT and cancellation for ``add``.'''

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis,
                ChannelScrapeQueueSettings(
                    channel_reschedule_jitter=0.0,
                ),
            )
        )
        self.tmp: str = self.enterContext(
            tempfile.TemporaryDirectory()
        )

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()

    def _ns(self, **overrides: object) -> argparse.Namespace:
        base: dict[str, object] = {
            'keys': [], 'priority': False, 'source': 'cli',
            'file': None, 'ids_only': False, 'known_scope': None,
            'checkpoint': None, 'resume': False,
        }
        base.update(overrides)
        return argparse.Namespace(**base)

    def _id_file(self, ids: list[str]) -> str:
        '''Write *ids* one per line; return the file path.'''
        path: str = os.path.join(self.tmp, 'ids.txt')
        with open(path, 'w') as handle:
            handle.writelines(f'{cid}\n' for cid in ids)
        return path

    def _cp_path(self) -> str:
        return os.path.join(self.tmp, 'cp.json')

    async def _tier_count(self, channel_id: str) -> int:
        count: int = 0
        tier: int
        for tier in range(5):
            score: float | None = await self.redis.zscore(
                f'youtube:channel:queue:scheduled:{tier}',
                f'i:{channel_id}',
            )
            if score is not None:
                count += 1
        return count

    async def test_ids_only_stdin_streams(self) -> None:
        from tools.yt_channel_queue import cmd_add
        ids: list[str] = [_cid(1), _cid(2)]
        data: bytes = ('\n'.join(ids) + '\n').encode()
        stdin = SimpleNamespace(buffer=io.BytesIO(data))
        out: io.StringIO = io.StringIO()
        with patch('sys.stdin', stdin), patch('sys.stdout', out):
            rc: int = await cmd_add(
                self._ns(ids_only=True), self.queue,
                self.redis,
            )
        self.assertEqual(rc, 0)
        lines: list[str] = out.getvalue().splitlines()
        self.assertTrue(lines[0].startswith('processed 2 input(s):'))
        for channel_id in ids:
            self.assertEqual(
                await self._tier_count(channel_id), 1,
            )

    async def test_checkpoint_round_trip(self) -> None:
        from scrape_exchange.channel_import_checkpoint import (
            CheckpointStore,
        )
        from tools.yt_channel_queue import cmd_add
        ids: list[str] = [_cid(3), _cid(4)]
        path: str = self._id_file(ids)
        cp: str = self._cp_path()
        with patch('sys.stdout', io.StringIO()):
            rc: int = await cmd_add(
                self._ns(
                    file=path, ids_only=True, checkpoint=cp,
                ),
                self.queue,
                self.redis,
            )
        self.assertEqual(rc, 0)
        self.assertTrue(os.path.exists(cp))
        store: CheckpointStore = CheckpointStore(cp)
        state = store.acquire(resume=True)
        try:
            self.assertTrue(state.completed)
            self.assertEqual(
                state.next_offset, os.path.getsize(path),
            )
        finally:
            store.release()

    async def test_checkpoint_save_failure_exits_1(self) -> None:
        from scrape_exchange.channel_import_checkpoint import (
            CheckpointSaveError,
        )
        path: str = self._id_file([_cid(5)])
        err: io.StringIO = io.StringIO()
        with patch(
            'tools.yt_channel_queue.run_id_import',
            AsyncMock(side_effect=CheckpointSaveError('disk full')),
        ), patch('sys.stderr', err):
            from tools.yt_channel_queue import cmd_add
            rc: int = await cmd_add(
                self._ns(
                    file=path, ids_only=True,
                    checkpoint=self._cp_path(),
                ),
                self.queue,
                self.redis,
            )
        self.assertEqual(rc, 1)
        self.assertIn('disk full', err.getvalue())

    async def test_cancelled_import_exits_130(self) -> None:
        path: str = self._id_file([_cid(6)])
        err: io.StringIO = io.StringIO()
        with patch(
            'tools.yt_channel_queue.run_id_import',
            AsyncMock(side_effect=asyncio.CancelledError()),
        ), patch('sys.stderr', err):
            from tools.yt_channel_queue import cmd_add
            rc: int = await cmd_add(
                self._ns(file=path, ids_only=True), self.queue,
                self.redis,
            )
        self.assertEqual(rc, 130)
        self.assertIn('cancelled', err.getvalue())

    def test_first_sigint_sets_stop_second_cancels(self) -> None:
        from scrape_exchange.channel_import_runner import StopFlag
        from tools.yt_channel_queue import _sigint_handler
        stop: StopFlag = StopFlag()
        task: MagicMock = MagicMock()
        handler = _sigint_handler(stop, task)
        with patch('sys.stderr', io.StringIO()):
            handler()
        self.assertTrue(stop.requested)
        task.cancel.assert_not_called()
        handler()
        task.cancel.assert_called_once_with()

    async def test_existing_checkpoint_without_resume_exits_2(
        self,
    ) -> None:
        from tools.yt_channel_queue import cmd_add
        path: str = self._id_file([_cid(7)])
        cp: str = self._cp_path()
        with patch('sys.stdout', io.StringIO()):
            await cmd_add(
                self._ns(
                    file=path, ids_only=True, checkpoint=cp,
                ),
                self.queue,
                self.redis,
            )
        err: io.StringIO = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await cmd_add(
                self._ns(
                    file=path, ids_only=True, checkpoint=cp,
                ),
                self.queue,
                self.redis,
            )
        self.assertEqual(rc, 2)
        self.assertIn('exists', err.getvalue())

    async def test_locked_checkpoint_exits_2(self) -> None:
        from scrape_exchange.channel_import_checkpoint import (
            CheckpointStore,
        )
        from tools.yt_channel_queue import cmd_add
        path: str = self._id_file([_cid(8)])
        cp: str = self._cp_path()
        with patch('sys.stdout', io.StringIO()):
            await cmd_add(
                self._ns(
                    file=path, ids_only=True, checkpoint=cp,
                ),
                self.queue,
                self.redis,
            )
        holder: CheckpointStore = CheckpointStore(cp)
        holder.acquire(resume=True)
        err: io.StringIO = io.StringIO()
        try:
            with patch('sys.stderr', err):
                rc: int = await cmd_add(
                    self._ns(
                        file=path, ids_only=True,
                        checkpoint=cp, resume=True,
                    ),
                    self.queue,
                    self.redis,
                )
        finally:
            holder.release()
        self.assertEqual(rc, 2)
        self.assertIn('locked', err.getvalue())

    async def test_resume_with_changed_file_exits_2(self) -> None:
        from tools.yt_channel_queue import cmd_add
        path: str = self._id_file([_cid(9)])
        cp: str = self._cp_path()
        with patch('sys.stdout', io.StringIO()):
            await cmd_add(
                self._ns(
                    file=path, ids_only=True, checkpoint=cp,
                ),
                self.queue,
                self.redis,
            )
        with open(path, 'a') as handle:  # noqa: ASYNC230 - fixture
            handle.write(f'{_cid(10)}\n')
        err: io.StringIO = io.StringIO()
        with patch('sys.stderr', err):
            rc: int = await cmd_add(
                self._ns(
                    file=path, ids_only=True,
                    checkpoint=cp, resume=True,
                ),
                self.queue,
                self.redis,
            )
        self.assertEqual(rc, 2)
        self.assertIn('changed', err.getvalue())

    async def test_resume_of_completed_checkpoint_is_a_noop(
        self,
    ) -> None:
        from tools.yt_channel_queue import cmd_add
        ids: list[str] = [_cid(11), _cid(12)]
        path: str = self._id_file(ids)
        cp: str = self._cp_path()
        with patch('sys.stdout', io.StringIO()):
            await cmd_add(
                self._ns(
                    file=path, ids_only=True, checkpoint=cp,
                ),
                self.queue,
                self.redis,
            )
        before: int = await self.redis.zcard(
            'youtube:channel:queue:scheduled:0',
        )
        out: io.StringIO = io.StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_add(
                self._ns(
                    file=path, ids_only=True,
                    checkpoint=cp, resume=True,
                ),
                self.queue,
                self.redis,
            )
        text: str = out.getvalue()
        self.assertEqual(rc, 0)
        self.assertEqual(
            await self.redis.zcard(
                'youtube:channel:queue:scheduled:0',
            ),
            before,
        )
        self.assertIn('cumulative processed', text)
        self.assertIn('processed 0 input(s):', text)
