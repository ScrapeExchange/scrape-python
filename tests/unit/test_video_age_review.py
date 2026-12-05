'''Regression cases from the publication-age policy review.'''

import json
import tempfile
import unittest
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis
from prometheus_client import Counter

from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.video_scrape_queue import (
    RedisVideoScrapeQueue,
    VideoScrapeQueueSettings,
    VideoState,
)
from scrape_exchange.youtube.video_age import (
    TooOldPersistenceError,
    is_too_old,
    mark_too_old,
)
from scrape_exchange.youtube.youtube_video import YouTubeVideo
from tools import scrape_upload as upload


class TestUploaderPolicyReview(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self) -> None:
        self.tmp: tempfile.TemporaryDirectory = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.redis: fakeredis.aioredis.FakeRedis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.fm: AssetFileManagement = AssetFileManagement(self.tmp.name)
        self.queue: RedisVideoScrapeQueue = RedisVideoScrapeQueue(
            self.redis, VideoScrapeQueueSettings(_env_file=None),
        )
        self.processor: upload.YouTubeVideoProcessor = (
            upload.YouTubeVideoProcessor()
        )
        self.settings: upload.ScrapeUploadSettings = (
            upload.ScrapeUploadSettings(
                _env_file=None, _cli_parse_args=[], redis_dsn='',
                video_publish_cutoff=date(2022, 1, 1),
            )
        )
        self.context: upload.AssetProcessingContext = (
            upload.AssetProcessingContext(
                settings=self.settings, client=MagicMock(), fm=self.fm,
                descriptor=upload.descriptor_for('youtube', 'video'),
                state=upload.YouTubeVideoProcessorState(
                    creator_map=MagicMock(), scrape_queue=self.queue,
                ),
            )
        )
        self.name: str = 'video-min-dQw4w9WgXcQ.json.br'
        await self.fm.write_file(self.name, {
            'video_id': 'dQw4w9WgXcQ',
            'published_timestamp': '2021-01-01T00:00:00Z',
        })

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    async def prepare(self) -> object:
        return await upload.prepare_asset_line(
            self.name, fm=self.fm, descriptor=self.context.descriptor,
            validator=MagicMock(), settings=self.settings,
            client=self.context.client, processor=self.processor,
            state=self.context.state,
        )

    async def test_uploaded_record_keeps_uploaded_status(self) -> None:
        with patch.object(self.processor, '_is_uploaded',
                          new=AsyncMock(return_value=True)):
            self.assertIsNone(await self.prepare())
        self.assertTrue((self.fm.uploaded_dir / self.name).exists())
        self.assertFalse(await self.redis.hexists('youtube:video:too_old',
                                                  'dQw4w9WgXcQ'))

    async def test_missing_redis_rejects_enabled_policy_at_setup(self) -> None:
        with (
            patch.object(upload, 'FileCreatorMap', return_value=MagicMock()),
            self.assertRaisesRegex(ValueError, 'REDIS_DSN'),
        ):
            await self.processor.setup(
                settings=self.settings, client=self.context.client,
                fm=self.fm, descriptor=self.context.descriptor,
            )

    async def test_default_cutoff_keeps_file_only_upload_configuration(
        self,
    ) -> None:
        self.settings.video_publish_cutoff = date(1970, 1, 1)
        with patch.object(upload, 'FileCreatorMap', return_value=MagicMock()):
            state: upload.YouTubeVideoProcessorState = (
                await self.processor.setup(
                    settings=self.settings, client=self.context.client,
                    fm=self.fm, descriptor=self.context.descriptor,
                )
            )
        self.assertIsNone(state.scrape_queue)

    async def test_no_queue_is_configuration_error_not_endless_deferral(
        self,
    ) -> None:
        context: upload.AssetProcessingContext = upload.AssetProcessingContext(
            settings=self.settings, client=self.context.client, fm=self.fm,
            descriptor=self.context.descriptor,
            state=upload.YouTubeVideoProcessorState(
                creator_map=MagicMock(), scrape_queue=None,
            ),
        )
        with self.assertRaisesRegex(ValueError, 'REDIS_DSN'):
            await upload.prepare_asset_line(
                self.name, fm=self.fm, descriptor=context.descriptor,
                validator=MagicMock(), settings=self.settings,
                processor=self.processor, state=context.state,
            )
        self.assertTrue(Path(self.tmp.name, self.name).exists())
        self.assertEqual(list(self.fm.marked_dir.iterdir()), [])

    async def test_delete_error_keeps_source_without_invalid_marker(
        self,
    ) -> None:
        counter: Counter = upload.METRIC_VIDEO_UPLOAD_AGE.labels(
            outcome='deferred',
        )
        before: float = counter._value.get()
        with patch.object(self.fm, 'delete', new=AsyncMock(
            side_effect=PermissionError('cannot delete'),
        )):
            self.assertIsNone(await self.prepare())
        self.assertTrue(Path(self.tmp.name, self.name).exists())
        self.assertEqual(list(self.fm.marked_dir.iterdir()), [])
        self.assertEqual(counter._value.get() - before, 1)

    async def test_uploader_passes_published_year(self) -> None:
        with patch.object(self.queue, 'mark', new=AsyncMock()) as mark:
            self.assertIsNone(await self.prepare())
        mark.assert_awaited_once_with(
            'dQw4w9WgXcQ', state=VideoState.TOO_OLD,
            last_error='too_old', published_year=2021,
        )

    async def test_discarded_old_files_have_a_counter(self) -> None:
        counter: Counter = upload.METRIC_VIDEO_UPLOAD_AGE.labels(
            outcome='discarded',
        )
        before: float = counter._value.get()
        self.assertIsNone(await self.prepare())
        self.assertFalse(Path(self.tmp.name, self.name).exists())
        self.assertEqual(counter._value.get() - before, 1)


class TestRssAndTombstoneReview(unittest.IsolatedAsyncioTestCase):

    def test_date_only_publication_values_use_the_cutoff_date(self) -> None:
        self.assertTrue(is_too_old(date(1969, 12, 31)))
        self.assertFalse(is_too_old(date(1970, 1, 1)))
        self.assertTrue(is_too_old(date(2021, 1, 1), date(2022, 1, 1)))

    async def test_rss_continues_after_one_failed_old_video(self) -> None:
        from tests.unit import test_rss_backlog_existence as rss

        def video(video_id: str) -> YouTubeVideo:
            result: YouTubeVideo = YouTubeVideo(video_id=video_id)
            if video_id != 'unknown-one':
                result.published_timestamp = datetime(2021, 1, 1, tzinfo=UTC)
            return result

        queue: MagicMock = rss._video_queue(knows_every_upload=True)
        client: MagicMock = MagicMock()
        with (
            patch.object(rss, '_video', side_effect=video),
            patch.object(rss.yt_rss_scrape, 'mark_too_old',
                         new_callable=AsyncMock) as mark,
            patch.object(rss.yt_rss_scrape, '_queue_video_for_scrape',
                         new=AsyncMock(return_value='unknown-one')) as enqueue,
        ):
            mark.side_effect = [TooOldPersistenceError('queue down'), None]
            self.assertFalse(await rss._process(queue, client))
        self.assertEqual(mark.await_count, 2)
        enqueue.assert_awaited_once()

    async def test_mark_too_old_passes_year(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        try:
            queue: RedisVideoScrapeQueue = RedisVideoScrapeQueue(
                redis, VideoScrapeQueueSettings(_env_file=None),
            )
            with patch.object(
                queue, 'mark', new=AsyncMock(wraps=queue.mark),
            ) as mark:
                await mark_too_old(
                    'redis-id', datetime(2021, 1, 1, tzinfo=UTC),
                    queue=queue, redis=redis,
                )
            mark.assert_awaited_once_with(
                'redis-id', state=VideoState.TOO_OLD,
                last_error='too_old', published_year=2021,
            )
            raw: str = await redis.hget('youtube:video:too_old', 'redis-id')
            self.assertEqual(set(json.loads(raw)), {'ts'})
        finally:
            await redis.aclose()

    async def test_mark_too_old_backlog_no_dragonfly_write(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        queue: AsyncMock = AsyncMock()
        try:
            await mark_too_old(
                'backlog-id', datetime(2021, 1, 1, tzinfo=UTC),
                queue=queue, redis=redis,
            )
            self.assertFalse(await redis.hexists(
                'youtube:video:too_old', 'backlog-id',
            ))
            queue.mark.assert_awaited_once_with(
                'backlog-id', state=VideoState.TOO_OLD,
                last_error='too_old', published_year=2021,
            )
        finally:
            await redis.aclose()

    async def test_rss_passes_published_year(self) -> None:
        from tests.unit import test_rss_backlog_existence as rss

        def video(video_id: str) -> YouTubeVideo:
            result: YouTubeVideo = YouTubeVideo(video_id=video_id)
            result.published_timestamp = datetime(2021, 1, 1, tzinfo=UTC)
            return result

        queue: MagicMock = rss._video_queue(knows_every_upload=True)
        queue.mark = AsyncMock()
        client: MagicMock = MagicMock()
        with patch.object(rss, '_video', side_effect=video):
            self.assertTrue(await rss._process(queue, client))
        years: list[int] = [
            call.kwargs['published_year']
            for call in queue.mark.await_args_list
        ]
        self.assertEqual(years, [2021, 2021, 2021])
