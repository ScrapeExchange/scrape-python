'''ChannelStateReader: the Redis and channel-server read paths, and
the scrapers that fail closed on an outage.'''

import os
import tempfile
import unittest
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis

from scrape_exchange.channel_state_reader import (
    ChannelStateReader,
    ChannelStateUnavailable,
    RedisChannelStateReader,
    ServerChannelStateReader,
    is_valid_channel_id,
)
from scrape_exchange.youtube.privacy import (
    ChannelPrivacyRecord,
    lookup_channel_privacy,
)
from scrape_exchange.youtube.youtube_video import YouTubeVideo
from tools import yt_rss_scrape, yt_video_scrape


CHANNEL_ID: str = 'UCabc000000000000000000A'
OTHER_ID: str = 'UCdef000000000000000000A'
VIDEO_ID: str = 'dQw4w9WgXcQ'


def _valid_id(index: int) -> str:
    return f'UC{index:021d}A'


def _server_id(index: int) -> str:
    '''A valid channel ID whose 22nd payload character is fine.'''
    return _valid_id(index)


class FakeServerClient:
    '''Records ``execute_command`` calls and answers with canned
    replies, one list per call, or raises.'''

    def __init__(
        self,
        replies: list[Any] | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.replies: list[Any] = list(replies or [])
        self.error: BaseException | None = error

    async def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        if self.error is not None:
            raise self.error
        return self.replies.pop(0)


class FakeReader(ChannelStateReader):
    '''Returns canned rows or raises.'''

    def __init__(
        self,
        rows: dict[str, dict[str, str | None] | None],
        error: BaseException | None = None,
    ) -> None:
        self.rows: dict[str, dict[str, str | None] | None] = rows
        self.error: BaseException | None = error
        self.lookups: list[tuple[list[str], tuple[str, ...]]] = []

    async def lookup(
        self,
        channel_ids: list[str],
        fields: tuple[str, ...],
    ) -> dict[str, dict[str, str | None] | None]:
        self.lookups.append((list(channel_ids), fields))
        if self.error is not None:
            raise self.error
        return {channel_id: self.rows.get(channel_id)
                for channel_id in channel_ids}


class TestRedisReader(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.reader: RedisChannelStateReader = RedisChannelStateReader(
            self.redis,
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    async def test_redis_reader_none_vs_absent_fields(self) -> None:
        await self.redis.hset(
            f'youtube:channel:meta:i:{CHANNEL_ID}',
            mapping={'state': 'scheduled'},
        )
        fields: tuple[str, ...] = ('subscriber_count', 'topic')
        found: dict[str, Any] = await self.reader.lookup(
            [CHANNEL_ID, OTHER_ID], fields,
        )
        self.assertIsNone(found[OTHER_ID])
        self.assertEqual(
            found[CHANNEL_ID],
            {'subscriber_count': None, 'topic': None},
        )

    async def test_empty_list_does_no_io(self) -> None:
        self.assertEqual(await self.reader.lookup([], ('topic',)), {})

    async def test_duplicate_ids_looked_up_once(self) -> None:
        with patch.object(
            self.redis, 'pipeline', wraps=self.redis.pipeline,
        ) as pipeline:
            await self.reader.lookup(
                [CHANNEL_ID, CHANNEL_ID], ('topic',),
            )
        pipeline.assert_called_once()

    async def test_redis_reader_matches_lookup_channel_privacy(
        self,
    ) -> None:
        absent: str = 'UCabsent0000000000000000'
        empty: str = 'UCempty00000000000000000'
        counted: str = 'UCcounted000000000000000'
        topic: str = 'UCtopic000000000000000000'
        await self.redis.hset(
            f'youtube:channel:meta:i:{empty}',
            mapping={'state': 'scheduled'},
        )
        await self.redis.hset(
            f'youtube:channel:meta:i:{counted}',
            mapping={'subscriber_count': '12', 'view_count': '345'},
        )
        await self.redis.hset(
            f'youtube:channel:meta:i:{topic}',
            mapping={'topic': '1'},
        )
        ids: list[str] = [absent, empty, counted, topic]
        fields: tuple[str, ...] = (
            'subscriber_count', 'view_count', 'topic',
        )
        found: dict[str, Any] = await self.reader.lookup(ids, fields)
        self.assertIsNone(found[absent])
        self.assertEqual(
            found[empty],
            {'subscriber_count': None, 'view_count': None, 'topic': None},
        )
        self.assertEqual(
            found[counted],
            {'subscriber_count': '12', 'view_count': '345', 'topic': None},
        )
        self.assertEqual(
            found[topic],
            {'subscriber_count': None, 'view_count': None, 'topic': '1'},
        )
        self.assertIsNone(await lookup_channel_privacy(self.reader, absent))
        self.assertEqual(
            await lookup_channel_privacy(self.reader, empty),
            ChannelPrivacyRecord(None, None, False),
        )
        self.assertEqual(
            await lookup_channel_privacy(self.reader, counted),
            ChannelPrivacyRecord(12, 345, False),
        )
        self.assertEqual(
            await lookup_channel_privacy(self.reader, topic),
            ChannelPrivacyRecord(None, None, True),
        )


class TestServerReader(unittest.IsolatedAsyncioTestCase):

    async def test_server_reader_maps_nil_and_values(self) -> None:
        client: FakeServerClient = FakeServerClient(replies=[
            [None, [b'7', None], ['8', b'1']],
        ])
        reader: ServerChannelStateReader = ServerChannelStateReader(client)
        found: dict[str, Any] = await reader.lookup(
            [CHANNEL_ID, OTHER_ID, 'UCghi000000000000000000A'],
            ('subscriber_count', 'topic'),
        )
        self.assertIsNone(found[CHANNEL_ID])
        self.assertEqual(
            found[OTHER_ID],
            {'subscriber_count': '7', 'topic': None},
        )
        self.assertEqual(
            found['UCghi000000000000000000A'],
            {'subscriber_count': '8', 'topic': '1'},
        )
        self.assertEqual(
            client.calls[0],
            (
                'CHANNEL.MGETMETA', '2', 'subscriber_count', 'topic',
                CHANNEL_ID, OTHER_ID, 'UCghi000000000000000000A',
            ),
        )

    async def test_server_reader_raises_after_retries(self) -> None:
        client: FakeServerClient = FakeServerClient(
            error=ConnectionError('down'),
        )
        reader: ServerChannelStateReader = ServerChannelStateReader(client)
        with patch(
            'scrape_exchange.channel_state_reader.asyncio.sleep',
            new=AsyncMock(),
        ):
            with self.assertRaises(ChannelStateUnavailable) as raised:
                await reader.lookup([CHANNEL_ID], ('subscriber_count',))
        self.assertEqual(len(client.calls), 4)
        self.assertIsInstance(raised.exception.__cause__, ConnectionError)

    async def test_server_reader_wraps_resp_error(self) -> None:
        client: FakeServerClient = FakeServerClient(
            error=RuntimeError('-ERR bad field'),
        )
        reader: ServerChannelStateReader = ServerChannelStateReader(client)
        with patch(
            'scrape_exchange.channel_state_reader.asyncio.sleep',
            new=AsyncMock(),
        ):
            with self.assertRaises(ChannelStateUnavailable):
                await reader.lookup([CHANNEL_ID], ('subscriber_count',))
        self.assertEqual(len(client.calls), 4)

    async def test_server_reader_skips_invalid_ids(self) -> None:
        # Fails only the last-character rule: 24 characters, UC prefix
        # and 22 base64url payload characters.
        invalid: str = f'UC{"A" * 21}x'
        self.assertTrue(is_valid_channel_id(CHANNEL_ID))
        self.assertFalse(is_valid_channel_id(invalid))
        client: FakeServerClient = FakeServerClient(replies=[
            [[b'5']],
        ])
        reader: ServerChannelStateReader = ServerChannelStateReader(client)
        found: dict[str, Any] = await reader.lookup(
            [CHANNEL_ID, invalid], ('subscriber_count',),
        )
        self.assertIsNone(found[invalid])
        self.assertEqual(found[CHANNEL_ID], {'subscriber_count': '5'})
        self.assertEqual(len(client.calls), 1)
        sent: tuple[Any, ...] = client.calls[0]
        self.assertNotIn(invalid, sent)
        self.assertIn(CHANNEL_ID, sent)

    async def test_server_reader_splits_large_batches(self) -> None:
        ids: list[str] = [_server_id(index) for index in range(501)]
        client: FakeServerClient = FakeServerClient(replies=[
            [[str(index)] for index in range(500)],
            [['500']],
        ])
        reader: ServerChannelStateReader = ServerChannelStateReader(client)
        found: dict[str, Any] = await reader.lookup(
            ids, ('subscriber_count',),
        )
        self.assertEqual(len(found), 501)
        self.assertEqual(len(client.calls), 2)
        first: tuple[Any, ...] = client.calls[0]
        second: tuple[Any, ...] = client.calls[1]
        # command + n_fields + one field + ids
        self.assertEqual(len(first), 1 + 1 + 1 + 500)
        self.assertEqual(len(second), 1 + 1 + 1 + 1)
        self.assertEqual(found[ids[-1]], {'subscriber_count': '500'})


def _settings(tmp: str) -> MagicMock:
    settings: MagicMock = MagicMock()
    settings.video_data_directory = tmp
    settings.channel_data_directory = tmp
    settings.video_use_yt_dlp = False
    settings.log_level = 'INFO'
    settings.ytdlp_cache_dir = '/tmp/ytdlp-cache'
    settings.channel_min_subscribers = 10
    settings.channel_privacy_subscribers = 4000
    settings.channel_views_per_subscriber = 100
    settings.extra_allowed_domains = frozenset()
    settings.youtube_rescrape_min_subscribers = 0
    settings.youtube_rescrape_unknown_retry_seconds = 900
    settings.video_publish_cutoff = None
    return settings


def _video() -> YouTubeVideo:
    video: YouTubeVideo = YouTubeVideo(video_id=VIDEO_ID)
    video.channel_id = CHANNEL_ID
    video.channel_handle = 'handle'
    video.description = 'plain description'
    return video


class TestVideoFailsClosed(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self) -> None:
        self.tmp: tempfile.TemporaryDirectory = (
            tempfile.TemporaryDirectory()
        )
        self.addCleanup(self.tmp.cleanup)
        self.video: YouTubeVideo = _video()
        self.patchers: list[Any] = [
            patch.object(
                yt_video_scrape.YouTubeVideo, 'scrape',
                new=AsyncMock(return_value=self.video),
            ),
            patch.object(
                yt_video_scrape, 'enrich_video_channel_country',
                new=AsyncMock(),
            ),
            patch.object(
                yt_video_scrape, 'increment_channel_category_count',
                new=AsyncMock(),
            ),
        ]
        patcher: Any
        for patcher in self.patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

    async def _scrape(
        self, reader: ChannelStateReader,
    ) -> None:
        await yt_video_scrape._scrape_to_disk(
            VIDEO_ID,
            settings=_settings(self.tmp.name),
            proxy=None,
            download_client=None,
            redis=None,
            reader=reader,
        )

    async def test_terminal_channel_with_parked_count_not_tiny(
        self,
    ) -> None:
        client: FakeServerClient = FakeServerClient(replies=[
            [['50000', None]],
        ])
        reader: ServerChannelStateReader = ServerChannelStateReader(client)
        await self._scrape(reader)
        names: list[str] = os.listdir(self.tmp.name)
        self.assertTrue(any(
            name.endswith('.json.br') and '.low_subs' not in name
            and '.unknown_channel' not in name
            for name in names
        ))
        self.assertFalse(any(
            name.endswith('.low_subs') for name in names
        ))

    async def test_video_privacy_fails_closed(self) -> None:
        reader: FakeReader = FakeReader(
            {}, error=ChannelStateUnavailable('down'),
        )
        with self.assertRaises(ChannelStateUnavailable) as raised:
            await self._scrape(reader)
        self.assertEqual(
            yt_video_scrape._classify_scrape_error(
                raised.exception,
            ),
            'channel_state',
        )
        self.assertIn(
            'channel_state', yt_video_scrape._TRANSIENT_REASONS,
        )
        self.assertEqual(os.listdir(self.tmp.name), [])

    async def test_channel_state_failure_is_retried_not_failed(
        self,
    ) -> None:
        settings: MagicMock = _settings(self.tmp.name)
        settings.video_transient_max_attempts = 1
        settings.video_transient_backoff_seconds = 0
        queue: AsyncMock = AsyncMock()
        queue.consume_force = AsyncMock(return_value=False)
        queue.uploaded_many = AsyncMock(
            return_value={VIDEO_ID: False},
        )
        with patch.object(
            yt_video_scrape, '_scrape_to_disk',
            new=AsyncMock(
                side_effect=ChannelStateUnavailable('down'),
            ),
        ):
            await yt_video_scrape._scrape_one_queued(
                VIDEO_ID,
                queue=queue,
                settings=settings,
                proxies=[],
                creator_map_backend=MagicMock(),
                reader=FakeReader({}),
            )
        queue.bump_attempts.assert_awaited_once()
        queue.mark.assert_not_called()
        queue.return_to_queue.assert_awaited_once_with(VIDEO_ID)


class TestRssReader(unittest.IsolatedAsyncioTestCase):

    async def test_rss_tier_fallback_uses_reader_when_backend_server(
        self,
    ) -> None:
        metric: MagicMock = MagicMock()
        reader: FakeReader = FakeReader({
            CHANNEL_ID: {'subscriber_count': '1234', 'topic': None},
        })
        # Not a RedisCreatorQueue: only the reader makes this work.
        with patch.object(
            yt_rss_scrape, 'METRIC_RSS_TIER_COUNT_SOURCE', metric,
        ):
            count: int | None = await yt_rss_scrape._tier_subscriber_count(
                MagicMock(), CHANNEL_ID, None, reader,
            )
        self.assertEqual(count, 1234)
        self.assertEqual(
            metric.labels.call_args.kwargs['source'], 'last_known',
        )

    async def test_rss_keeps_tier_on_reader_failure(self) -> None:
        metric: MagicMock = MagicMock()
        reader: FakeReader = FakeReader(
            {}, error=ChannelStateUnavailable('down'),
        )
        with patch.object(
            yt_rss_scrape, 'METRIC_RSS_TIER_COUNT_SOURCE', metric,
        ):
            count: int | None = await yt_rss_scrape._tier_subscriber_count(
                MagicMock(), CHANNEL_ID, None, reader,
            )
        self.assertIsNone(count)
        self.assertEqual(
            metric.labels.call_args.kwargs['source'], 'unavailable',
        )


if __name__ == '__main__':
    unittest.main()
