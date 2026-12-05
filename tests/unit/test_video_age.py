'''Publication cutoff: stop early and retain only a queue tombstone.'''

import tempfile
import unittest
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis

from scrape_exchange.youtube import youtube_video_innertube as parser
from scrape_exchange.youtube.video_age import (
    YouTubeVideoTooOldError,
    is_too_old,
    publication_year,
)
from scrape_exchange.youtube.youtube_video import YouTubeVideo
from tests.unit.test_innertube_concurrent_transcript import (
    _limiter,
    _patched,
    _player,
)


class TestEarlyPublishCutoff(unittest.IsolatedAsyncioTestCase):

    def test_publication_year_utc(self) -> None:
        aware: datetime = datetime(
            2010, 1, 1, 0, 30,
            tzinfo=timezone(timedelta(hours=5)),
        )
        self.assertEqual(publication_year(aware), 2009)
        self.assertEqual(publication_year(datetime(2010, 1, 1)), 2010)
        self.assertEqual(publication_year(date(2018, 6, 1)), 2018)

    def test_pydantic_cutoff_defaults_and_environment(self) -> None:
        from scrape_exchange.youtube.settings import YouTubeScraperSettings
        from tools.scrape_upload import ScrapeUploadSettings

        with patch.dict('os.environ', {
            'YOUTUBE_VIDEO_PUBLISH_CUTOFF': '2020-06-15',
        }):
            for model in (YouTubeScraperSettings, ScrapeUploadSettings):
                settings = model(_env_file=None, _cli_parse_args=[])
                self.assertEqual(settings.video_publish_cutoff,
                                 date(2020, 6, 15))
        self.assertEqual(
            YouTubeScraperSettings.model_fields[
                'video_publish_cutoff'
            ].default,
            date(1970, 1, 1),
        )

    def test_pydantic_cutoff_accepts_cli_and_rejects_invalid_date(self) -> None:
        from pydantic import ValidationError

        from scrape_exchange.youtube.settings import YouTubeScraperSettings
        from tools.scrape_upload import ScrapeUploadSettings

        for model in (YouTubeScraperSettings, ScrapeUploadSettings):
            settings = model(_env_file=None, _cli_parse_args=[
                '--video-publish-cutoff', '2020-06-15',
            ])
            self.assertEqual(settings.video_publish_cutoff, date(2020, 6, 15))
            with self.assertRaises(ValidationError):
                model(_env_file=None, _cli_parse_args=[],
                      video_publish_cutoff='not-a-date')

    async def test_video_tool_passes_configured_cutoff_to_scrape(self) -> None:
        from tools.yt_video_scrape import VideoSettings, _scrape_to_disk

        video: YouTubeVideo = YouTubeVideo(video_id='dQw4w9WgXcQ')
        video.published_timestamp = datetime(2021, 1, 1, tzinfo=UTC)
        with tempfile.TemporaryDirectory() as tmp:
            settings: VideoSettings = VideoSettings(
                _env_file=None, _cli_parse_args=[],
                video_publish_cutoff=date(2020, 1, 1),
                video_data_directory=tmp, video_use_yt_dlp=False,
            )
            with (
                patch.object(YouTubeVideo, 'scrape',
                             new=AsyncMock(return_value=video)) as scrape,
                patch.object(YouTubeVideo, 'to_file',
                             new_callable=AsyncMock) as write,
                patch('tools.yt_video_scrape.enrich_video_channel_country',
                      new_callable=AsyncMock),
            ):
                await _scrape_to_disk(
                    video.video_id, settings=settings, proxy=None,
                    download_client=None,
                )
            self.assertEqual(scrape.await_args.kwargs['video_publish_cutoff'],
                             date(2020, 1, 1))
            write.assert_awaited_once()

    async def test_configured_cutoff_reaches_player_gate(self) -> None:
        response: dict = _player(False)
        response['microformat'] = {'playerMicroformatRenderer': {
            'publishDate': '2021-06-01',
        }}
        call: AsyncMock = AsyncMock(side_effect=[response, {}])
        with _patched(call, _limiter()):
            await parser.InnerTubeVideoParser.scrape(
                YouTubeVideo(video_id='dQw4w9WgXcQ'), max_retries=1,
                video_publish_cutoff=date(2020, 1, 1),
            )
        self.assertEqual(call.await_count, 2)
        call = AsyncMock(side_effect=[response, {}])
        with (
            _patched(call, _limiter()),
            self.assertRaises(YouTubeVideoTooOldError),
        ):
            await parser.InnerTubeVideoParser.scrape(
                YouTubeVideo(video_id='dQw4w9WgXcQ'), max_retries=1,
                video_publish_cutoff=date(2022, 1, 1),
            )
        self.assertEqual(call.await_count, 1)

    async def test_old_rss_dates_are_rejected_before_existence_or_enqueue(
        self,
    ) -> None:
        from tests.unit import test_rss_backlog_existence as rss_fixture

        def old_video(video_id: str) -> YouTubeVideo:
            video: YouTubeVideo = YouTubeVideo(video_id=video_id)
            video.published_timestamp = datetime(2021, 1, 1, tzinfo=UTC)
            return video

        queue: MagicMock = rss_fixture._video_queue(knows_every_upload=False)
        client: MagicMock = MagicMock()
        client.get = AsyncMock()
        with (
            patch.object(rss_fixture, '_video', side_effect=old_video),
            patch.object(rss_fixture.yt_rss_scrape, 'mark_too_old',
                         new_callable=AsyncMock, create=True) as mark,
        ):
            self.assertTrue(await rss_fixture._process(queue, client))
        self.assertEqual(mark.await_count, 3)
        client.get.assert_not_awaited()
        queue.enqueue.assert_not_awaited()

    async def test_old_player_stops_before_next_or_transcript(self) -> None:
        response: dict = _player(True)
        response['microformat'] = {'playerMicroformatRenderer': {
            'publishDate': '2021-12-31T23:59:59Z',
            'uploadDate': '2022-01-02T00:00:00Z',
        }}
        call: AsyncMock = AsyncMock(side_effect=[response, {}])
        with (
            _patched(call, _limiter()),
            self.assertRaises(YouTubeVideoTooOldError),
        ):
            await parser.InnerTubeVideoParser.scrape(
                YouTubeVideo(video_id='dQw4w9WgXcQ'), max_retries=1,
                video_publish_cutoff=date(2022, 1, 1),
            )
        self.assertEqual(call.await_count, 1)

    def test_timezone_and_naive_dates_use_utc_boundary(self) -> None:
        self.assertTrue(is_too_old(datetime.fromisoformat(
            '1970-01-01T00:30:00+01:00',
        )))
        self.assertFalse(is_too_old(datetime.fromisoformat(
            '1969-12-31T23:30:00-01:00',
        )))
        self.assertFalse(is_too_old(datetime(1970, 1, 1)))
        self.assertTrue(is_too_old(datetime(1969, 12, 31)))

    async def test_old_video_skips_ytdlp_and_closes_created_client(
        self,
    ) -> None:
        async def old_player(video: YouTubeVideo, **_kwargs: object) -> None:
            video.published_timestamp = datetime(2021, 12, 31, tzinfo=UTC)

        downloader: MagicMock = MagicMock()
        with (
            patch.object(YouTubeVideo, '_setup_download_client',
                         return_value=downloader),
            patch.object(YouTubeVideo, 'from_innertube', old_player),
            patch.object(YouTubeVideo, '_scrape_video',
                         new_callable=AsyncMock) as ytdlp,
            patch.object(YouTubeVideo, 'to_file',
                         new_callable=AsyncMock) as write,
        ):
            with self.assertRaises(YouTubeVideoTooOldError):
                await YouTubeVideo.scrape(
                    'dQw4w9WgXcQ', None, None,
                    proxies=['http://localhost:8888'], save_dir='/unused',
                    video_publish_cutoff=date(2022, 1, 1),
                )
            ytdlp.assert_not_awaited()
            write.assert_not_awaited()
            downloader.close.assert_called_once()

    async def test_cutoff_day_and_missing_publish_date_are_allowed(
        self,
    ) -> None:
        date: str | None
        for date in ('1970-01-01T00:00:00Z', None):
            response: dict = _player(False)
            response['microformat'] = {'playerMicroformatRenderer': {
                'publishDate': date, 'uploadDate': '1960-01-01',
            }}
            call: AsyncMock = AsyncMock(side_effect=[response, {}])
            with _patched(call, _limiter()):
                await parser.InnerTubeVideoParser.scrape(
                    YouTubeVideo(video_id='dQw4w9WgXcQ'), max_retries=1,
                )
            self.assertEqual(call.await_count, 2)

    async def test_old_scrape_is_not_enriched_or_written(self) -> None:
        from tools.yt_video_scrape import _scrape_to_disk

        video: YouTubeVideo = YouTubeVideo(video_id='dQw4w9WgXcQ')
        video.published_timestamp = datetime(2021, 12, 31, tzinfo=UTC)
        with tempfile.TemporaryDirectory() as tmp:
            settings: MagicMock = MagicMock()
            settings.video_publish_cutoff = date(2022, 1, 1)
            settings.video_use_yt_dlp = False
            settings.video_data_directory = tmp
            with (
                patch.object(YouTubeVideo, 'scrape',
                             new=AsyncMock(return_value=video)),
                patch('tools.yt_video_scrape.enrich_video_channel_country',
                      new_callable=AsyncMock) as enrich,
            ):
                with self.assertRaisesRegex(Exception, 'too_old'):
                    await _scrape_to_disk(
                        video.video_id, settings=settings, proxy=None,
                        download_client=None,
                    )
                enrich.assert_not_awaited()
                self.assertEqual(list(Path(tmp).iterdir()), [])


class TestTooOldQueue(unittest.IsolatedAsyncioTestCase):

    async def test_worker_records_too_old_without_retry_or_completion(
        self,
    ) -> None:
        from scrape_exchange.video_scrape_queue import VideoState
        from scrape_exchange.youtube.video_age import YouTubeVideoTooOldError
        from tests.unit.test_yt_video_scrape_worker import (
            _creator_map,
            _mock_settings,
            _queue,
        )
        from tools.yt_video_scrape import _scrape_one_queued

        redis: fakeredis.aioredis.FakeRedis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        queue: AsyncMock = _queue()
        queue.consume_force.return_value = False
        try:
            with patch('tools.yt_video_scrape._scrape_to_disk',
                       new_callable=AsyncMock) as scrape:
                scrape.side_effect = YouTubeVideoTooOldError(
                    'dQw4w9WgXcQ', datetime(2021, 1, 1, tzinfo=UTC),
                )
                await _scrape_one_queued(
                    'dQw4w9WgXcQ', queue=queue, settings=_mock_settings(),
                    proxies=[], creator_map_backend=_creator_map(),
                    redis=redis,
                )
            queue.mark.assert_awaited_once_with(
                'dQw4w9WgXcQ', state=VideoState.TOO_OLD,
                last_error='too_old', published_year=2021,
            )
            queue.complete.assert_not_awaited()
            queue.bump_attempts.assert_not_awaited()
        finally:
            await redis.aclose()

    async def test_uploader_marks_and_removes_old_local_backlog(self) -> None:
        from scrape_exchange.file_management import AssetFileManagement
        from scrape_exchange.video_scrape_queue import (
            RedisVideoScrapeQueue,
            VideoScrapeQueueSettings,
            VideoState,
        )
        from tools.scrape_upload import (
            AssetProcessingContext,
            YouTubeVideoProcessor,
            YouTubeVideoProcessorState,
            descriptor_for,
            prepare_asset_line,
        )

        redis: fakeredis.aioredis.FakeRedis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                fm: AssetFileManagement = AssetFileManagement(tmp)
                name: str = 'video-min-dQw4w9WgXcQ.json.br'
                data: dict = {
                    'video_id': 'dQw4w9WgXcQ',
                    'published_timestamp': '2021-12-31T23:59:59Z',
                }
                await fm.write_file(name, data)
                queue: RedisVideoScrapeQueue = RedisVideoScrapeQueue(
                    redis, VideoScrapeQueueSettings(_env_file=None),
                )
                processor: YouTubeVideoProcessor = YouTubeVideoProcessor()
                context: AssetProcessingContext = AssetProcessingContext(
                    settings=MagicMock(
                        video_publish_cutoff=date(2022, 1, 1),
                    ), client=MagicMock(), fm=fm,
                    descriptor=descriptor_for('youtube', 'video'),
                    state=YouTubeVideoProcessorState(
                        creator_map=MagicMock(), scrape_queue=queue,
                    ),
                )
                # A queue outage must not turn a policy rejection into
                # a local .invalid file or delete the only retry source.
                with patch.object(queue, 'mark', new=AsyncMock(
                    side_effect=RuntimeError('queue down'),
                )):
                    self.assertIsNone(await prepare_asset_line(
                        name, fm=fm, descriptor=context.descriptor,
                        validator=MagicMock(), settings=context.settings,
                        client=context.client, processor=processor,
                        state=context.state,
                    ))
                self.assertTrue(Path(tmp, name).exists())
                self.assertEqual(list(fm.marked_dir.iterdir()), [])
                with patch.object(processor, '_resolve_handle',
                                  new_callable=AsyncMock) as resolve:
                    result: dict | None = await processor.prepare_record(
                        data, filename=name, content_id='dQw4w9WgXcQ',
                        context=context,
                    )
                self.assertIsNone(result)
                resolve.assert_not_awaited()
                self.assertFalse(Path(tmp, name).exists())
                self.assertEqual(list(fm.marked_dir.iterdir()), [])
                self.assertEqual(await queue.get_state('dQw4w9WgXcQ'),
                                 VideoState.TOO_OLD)
        finally:
            await redis.aclose()

    async def test_tombstone_survives_meta_expiry_and_blocks_enqueue(
        self,
    ) -> None:
        from scrape_exchange.video_scrape_queue import (
            RedisVideoScrapeQueue,
            VideoScrapeQueueSettings,
            VideoState,
        )

        redis: fakeredis.aioredis.FakeRedis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        try:
            queue: RedisVideoScrapeQueue = RedisVideoScrapeQueue(
                redis, VideoScrapeQueueSettings(_env_file=None),
            )
            await queue.enqueue('dQw4w9WgXcQ', source='test')
            await queue.mark('dQw4w9WgXcQ', state=VideoState.TOO_OLD)
            await redis.delete('youtube:video:meta:dQw4w9WgXcQ')
            self.assertEqual(await queue.get_state('dQw4w9WgXcQ'),
                             VideoState.TOO_OLD)
            self.assertFalse(await queue.enqueue('dQw4w9WgXcQ',
                                                 source='repeat'))
            await queue.force_enqueue('dQw4w9WgXcQ', source='operator')
            self.assertFalse(await redis.hexists('youtube:video:too_old',
                                                 'dQw4w9WgXcQ'))
            self.assertEqual(await queue.get_state('dQw4w9WgXcQ'),
                             VideoState.QUEUED)
        finally:
            await redis.aclose()
