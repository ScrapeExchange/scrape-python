'''Unit tests for the generic scrape upload tool.'''

from __future__ import annotations

import asyncio
import contextlib
import io
import json
import logging
import os
import signal
import sys
import tempfile
import threading
import unittest
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import brotli
import pydantic
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from scrape_exchange import bulk_upload
from scrape_exchange import upload as exchange_upload
from scrape_exchange.bulk_upload import (
    BulkBatchOutcome,
    BulkUploadState,
    bulk_state_is_stale,
    delete_bulk_state,
    list_bulk_states,
    write_bulk_state,
)
from scrape_exchange.asset_files import FileIdentity, install_asset
from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.freshness import (
    FreshnessIndex,
    freshness_index,
    save_scrape,
)
from scrape_exchange.schema_validator import SchemaValidator
from scrape_exchange.scrape_time import to_version
from scrape_exchange.youtube.youtube_channel import YouTubeChannel
from scrape_exchange.youtube.youtube_thumbnail import YouTubeThumbnail
from scrape_exchange.youtube.youtube_video import YouTubeVideo
from tests.unit._bulk_upload_fakes import FakeBulkExchange
from tests.unit._fake_freshness import fake_freshness, use_freshness
from tools import scrape_upload


def _descriptor() -> scrape_upload.AssetDescriptor:
    return scrape_upload.AssetDescriptor(
        platform='example',
        entity='thing',
        prefixes=('asset-',),
        schema_owner='owner',
        schema_version='1.0.0',
        filename_prefix='assets',
        load_record=lambda data: dict(data),
    )


def _other_descriptor() -> scrape_upload.AssetDescriptor:
    return scrape_upload.AssetDescriptor(
        platform='other',
        entity='item',
        prefixes=('other-',),
        schema_owner='owner',
        schema_version='1.0.0',
        filename_prefix='items',
        load_record=lambda data: dict(data),
    )


def _validator() -> SchemaValidator:
    return SchemaValidator({
        'type': 'object',
        'required': ['id', 'url'],
        'properties': {
            'id': {'type': 'string'},
            'url': {'type': 'string'},
        },
        'additionalProperties': True,
    })


def _settings(**overrides: object) -> SimpleNamespace:
    data: dict[str, object] = {
        'video_publish_cutoff': date(2022, 1, 1),
        'schema_owner': None,
        'schema_version': None,
        'exchange_url': 'https://scrape.exchange',
        'bulk_progress_timeout_seconds': 1.0,
        'bulk_batch_size': 1000,
        'bulk_max_batch_bytes': 1024 * 1024,
        'max_active_bulk_jobs': 2,
        # Send partial batches at once unless a test sets it.
        'partial_batch_interval_seconds': 0.0,
        'bulk_orphan_max_age_hours': 3.0,
        'scrape_upload_concurrency': 2,
        'memory_profile_interval_seconds': 0,
        'upload_mode': 'bulk',
        'rejected_retention_days': 3,
        'delete_after_upload': False,
        'background_drain_timeout_seconds': 1.0,
        'freshness_mode': 'off',
        'redis_dsn': None,
        'twitch_creator_data_directory': None,
        'onlyfans_creator_data_directory': None,
        'instagram_creator_priority_queues': (
            '72:10000000,168:1000000,336:100000,720:10000,4320:0'
        ),
    }
    data.update(overrides)
    return SimpleNamespace(**data)


class TestScrapeUploadHelpers(unittest.TestCase):

    def test_content_id_from_filename(self) -> None:
        descriptor: scrape_upload.AssetDescriptor = _descriptor()
        self.assertEqual(
            scrape_upload.content_id_from_filename(
                'asset-abc.json.br', descriptor,
            ),
            'abc',
        )

    def test_instagram_creator_uses_creator_entity(self) -> None:
        descriptor: scrape_upload.AssetDescriptor = (
            scrape_upload.descriptor_for('instagram', 'creator')
        )

        self.assertEqual(descriptor.entity, 'creator')
        self.assertEqual(
            descriptor.prefix_rankings,
            {'creator': ['instagram-creatorid-']},
        )

    def test_upload_file_filter_rejects_markers(self) -> None:
        descriptor: scrape_upload.AssetDescriptor = _descriptor()
        self.assertTrue(scrape_upload.is_upload_file(
            'asset-abc.json.br', descriptor,
        ))
        self.assertFalse(scrape_upload.is_upload_file(
            'asset-abc.json.br.invalid', descriptor,
        ))
        self.assertFalse(scrape_upload.is_upload_file(
            'asset-abc.json.br.tmp.123', descriptor,
        ))

    def test_configured_data_directories_define_targets(self) -> None:
        descriptor_a: scrape_upload.AssetDescriptor = _descriptor()
        descriptor_b: scrape_upload.AssetDescriptor = _other_descriptor()
        with patch.dict(
            scrape_upload.ASSET_DESCRIPTORS,
            {
                ('tiktok', 'creator'): descriptor_a,
                ('instagram', 'creator'): descriptor_b,
            },
        ):
            specs: list[scrape_upload.AssetTargetSpec] = (
                scrape_upload.configured_asset_target_specs(_settings(
                    youtube_video_data_directory=None,
                    youtube_channel_data_directory=None,
                    tiktok_video_data_directory=None,
                    tiktok_creator_data_directory='/data/a,/data/b',
                    tiktok_hashtag_data_directory=None,
                    ig_creator_data_directory='/data/c',
                ))
            )

        self.assertEqual(
            [
                (
                    spec.descriptor.platform,
                    spec.descriptor.entity,
                    spec.directory,
                )
                for spec in specs
            ],
            [
                ('example', 'thing', '/data/a'),
                ('example', 'thing', '/data/b'),
                ('other', 'item', '/data/c'),
            ],
        )

    def test_settings_load_standard_data_directory_env(self) -> None:
        with patch.dict(
            os.environ,
            {'YOUTUBE_VIDEO_DATA_DIR': '/data/videos'},
            clear=True,
        ):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        specs: list[scrape_upload.AssetTargetSpec] = (
            scrape_upload.configured_asset_target_specs(settings)
        )
        self.assertEqual(len(specs), 1)
        self.assertEqual(specs[0].descriptor.platform, 'youtube')
        self.assertEqual(specs[0].descriptor.entity, 'video')
        self.assertEqual(specs[0].directory, '/data/videos')

    def test_settings_ignore_command_line_data_directories(self) -> None:
        with (
            patch.dict(os.environ, {}, clear=True),
            patch.object(sys, 'argv', [
                'scrape_upload.py',
                '--youtube-video-data-directory',
                '/data/videos',
            ]),
        ):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertIsNone(settings.youtube_video_data_directory)

    def test_settings_delete_after_upload_defaults_off(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertFalse(settings.delete_after_upload)

    def test_settings_delete_after_upload_from_env(self) -> None:
        with patch.dict(
            os.environ,
            {'SCRAPE_UPLOAD_DELETE_AFTER_UPLOAD': 'true'},
            clear=True,
        ):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertTrue(settings.delete_after_upload)

    def test_build_file_manager_passes_delete_after_upload(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            default_fm = scrape_upload.build_file_manager(
                directory, _descriptor(),
            )
            deleting_fm = scrape_upload.build_file_manager(
                directory, _descriptor(), delete_after_upload=True,
            )

        self.assertFalse(default_fm.delete_after_upload)
        self.assertTrue(deleting_fm.delete_after_upload)

    def test_settings_default_log_file_is_regular_file(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertEqual(
            settings.scrape_upload_log_file,
            scrape_upload.SCRAPE_UPLOAD_DEFAULT_LOG_FILE,
        )

    def test_settings_do_not_inherit_shared_log_file(self) -> None:
        with patch.dict(
            os.environ,
            {'LOG_FILE': '/dev/stdout'},
            clear=True,
        ):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertEqual(
            settings.scrape_upload_log_file,
            scrape_upload.SCRAPE_UPLOAD_DEFAULT_LOG_FILE,
        )

    def test_settings_default_metrics_port(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertEqual(settings.metrics_port, 9800)

    def test_settings_watch_enabled_by_default(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertTrue(settings.scrape_upload_watch)

    def test_settings_load_scrape_upload_watch_env(self) -> None:
        with patch.dict(
            os.environ,
            {'SCRAPE_UPLOAD_WATCH': 'false'},
            clear=True,
        ):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertFalse(settings.scrape_upload_watch)

    def test_settings_poll_defaults(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertEqual(settings.scrape_upload_poll_seconds, 5.0)
        self.assertEqual(settings.scrape_upload_reconcile_seconds, 300.0)

    def test_settings_poll_aliases(self) -> None:
        for alias in (
            'SCRAPE_UPLOAD_POLL_SECONDS',
            'ASSET_UPLOAD_POLL_SECONDS',
        ):
            with self.subTest(alias=alias):
                with patch.dict(
                    os.environ,
                    {alias: '2.5'},
                    clear=True,
                ):
                    settings = scrape_upload.ScrapeUploadSettings(
                        _env_file=None,
                    )

                self.assertEqual(
                    settings.scrape_upload_poll_seconds, 2.5,
                )

        for alias in (
            'SCRAPE_UPLOAD_RECONCILE_SECONDS',
            'ASSET_UPLOAD_RECONCILE_SECONDS',
        ):
            with self.subTest(alias=alias):
                with patch.dict(
                    os.environ,
                    {alias: '120'},
                    clear=True,
                ):
                    settings = scrape_upload.ScrapeUploadSettings(
                        _env_file=None,
                    )

                self.assertEqual(
                    settings.scrape_upload_reconcile_seconds, 120.0,
                )

    def test_settings_reconcile_equal_poll_accepted(self) -> None:
        with patch.dict(
            os.environ,
            {
                'SCRAPE_UPLOAD_POLL_SECONDS': '10',
                'SCRAPE_UPLOAD_RECONCILE_SECONDS': '10',
            },
            clear=True,
        ):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertEqual(settings.scrape_upload_poll_seconds, 10.0)
        self.assertEqual(settings.scrape_upload_reconcile_seconds, 10.0)

    def test_settings_poll_rejects_invalid(self) -> None:
        invalid_environments: list[tuple[str, dict[str, str]]] = []
        for value in ('0', '-1', 'inf', 'nan'):
            invalid_environments.append((
                f'poll={value}',
                {'SCRAPE_UPLOAD_POLL_SECONDS': value},
            ))
        for value in ('0', '-1', 'inf', 'nan'):
            invalid_environments.append((
                f'reconcile={value}',
                {'SCRAPE_UPLOAD_RECONCILE_SECONDS': value},
            ))
        invalid_environments.append((
            'reconcile<poll',
            {
                'SCRAPE_UPLOAD_POLL_SECONDS': '10',
                'SCRAPE_UPLOAD_RECONCILE_SECONDS': '5',
            },
        ))

        for label, environment in invalid_environments:
            with self.subTest(label):
                with (
                    patch.dict(os.environ, environment, clear=True),
                    self.assertRaises(pydantic.ValidationError),
                ):
                    scrape_upload.ScrapeUploadSettings(_env_file=None)

    def test_settings_load_scrape_upload_metrics_port_env(self) -> None:
        with patch.dict(
            os.environ,
            {'SCRAPE_UPLOAD_METRICS_PORT': '9298'},
            clear=True,
        ):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertEqual(settings.metrics_port, 9298)

    def test_settings_load_asset_upload_metrics_port_env(self) -> None:
        with patch.dict(
            os.environ,
            {'ASSET_UPLOAD_METRICS_PORT': '9297'},
            clear=True,
        ):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertEqual(settings.metrics_port, 9297)

    def test_settings_reject_stdout_log_file(self) -> None:
        with (
            patch.dict(
                os.environ,
                {'SCRAPE_UPLOAD_LOG_FILE': '/dev/stdout'},
                clear=True,
            ),
            self.assertRaises(ValueError),
        ):
            scrape_upload.ScrapeUploadSettings(_env_file=None)

    def test_configure_logging_writes_to_configured_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log_file: Path = Path(tmp) / 'logs' / 'scrape_upload.log'
            settings = SimpleNamespace(
                scrape_upload_log_file=str(log_file),
                scrape_upload_log_level='INFO',
                log_format='text',
            )

            try:
                scrape_upload.configure_logging(settings)
                logging.info('scrape-upload-file-log-test')

                for handler in logging.getLogger().handlers:
                    handler.flush()

                self.assertTrue(log_file.exists())
                self.assertIn(
                    'scrape-upload-file-log-test',
                    log_file.read_text(),
                )
            finally:
                for handler in logging.getLogger().handlers:
                    handler.close()
                    logging.getLogger().removeHandler(handler)

    def test_main_logs_fatal_error_to_configured_file(self) -> None:
        async def fail_run(settings: SimpleNamespace) -> None:
            scrape_upload.configure_logging(settings)
            raise RuntimeError('fatal upload startup')

        with tempfile.TemporaryDirectory() as tmp:
            log_file: Path = Path(tmp) / 'logs' / 'scrape_upload.log'
            settings = SimpleNamespace(
                scrape_upload_log_file=str(log_file),
                scrape_upload_log_level='INFO',
                log_format='text',
            )
            stderr = io.StringIO()

            try:
                with (
                    patch.object(
                        scrape_upload,
                        'ScrapeUploadSettings',
                        return_value=settings,
                    ),
                    patch.object(scrape_upload, 'run', fail_run),
                    contextlib.redirect_stderr(stderr),
                    self.assertRaises(SystemExit) as cm,
                ):
                    scrape_upload.main()

                self.assertEqual(cm.exception.code, 1)
                self.assertEqual('', stderr.getvalue())
                self.assertIn(
                    'scrape_upload failed',
                    log_file.read_text(),
                )
                self.assertIn(
                    'fatal upload startup',
                    log_file.read_text(),
                )
            finally:
                for handler in logging.getLogger().handlers:
                    handler.close()
                    logging.getLogger().removeHandler(handler)

    def test_settings_max_active_bulk_jobs_defaults_to_three(
        self,
    ) -> None:
        with patch.dict(os.environ, {}, clear=True):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertEqual(settings.max_active_bulk_jobs, 3)

    def test_settings_read_bulk_max_active_jobs_env(self) -> None:
        with patch.dict(
            os.environ, {'BULK_MAX_ACTIVE_JOBS': '2'}, clear=True,
        ):
            settings = scrape_upload.ScrapeUploadSettings(
                _env_file=None,
            )

        self.assertEqual(settings.max_active_bulk_jobs, 2)

    def test_settings_pending_count_interval(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            default = scrape_upload.ScrapeUploadSettings(_env_file=None)
        with patch.dict(
            os.environ,
            {'SCRAPE_UPLOAD_PENDING_COUNT_INTERVAL': '60'},
            clear=True,
        ):
            custom = scrape_upload.ScrapeUploadSettings(_env_file=None)

        self.assertEqual(default.pending_count_interval_seconds, 600.0)
        self.assertEqual(custom.pending_count_interval_seconds, 60.0)


class TestPrepareAssetLine(unittest.IsolatedAsyncioTestCase):

    async def test_youtube_channel_processor_persists_identity_maps(
        self,
    ) -> None:
        descriptor: scrape_upload.AssetDescriptor = (
            scrape_upload.descriptor_for('youtube', 'channel')
        )
        creator_puts: list[tuple[str, str]] = []
        name_puts: list[tuple[str, str]] = []

        class FakeCreatorMap:
            async def put(self, channel_id: str, handle: str) -> None:
                creator_puts.append((channel_id, handle))

        class FakeNameMap:
            async def put(
                self, *, asset_title: str, asset_id: str,
            ) -> None:
                name_puts.append((asset_title, asset_id))

        state = scrape_upload.YouTubeChannelProcessorState(
            creator_map=FakeCreatorMap(),
            name_map=FakeNameMap(),
            scrape_queue=None,
            exchange_set=None,
        )
        context = scrape_upload.AssetProcessingContext(
            settings=_settings(),
            client=object(),
            fm=object(),
            descriptor=descriptor,
            state=state,
        )

        record = await scrape_upload.YouTubeChannelProcessor().prepare_record(
            {
                'channel_id': 'UCabc',
                'channel_handle': 'ExampleHandle',
                'title': 'Example Channel',
                'url': 'https://scrape.exchange/channel',
            },
            filename='channel-UCabc.json.br',
            content_id='UCabc',
            context=context,
        )

        self.assertIsNotNone(record)
        self.assertEqual(record['channel_handle'], 'ExampleHandle')
        self.assertEqual(creator_puts, [('UCabc', 'ExampleHandle')])
        self.assertEqual(name_puts, [('Example Channel', 'UCabc')])

    def _channel_context(
        self,
    ) -> tuple[
        scrape_upload.AssetProcessingContext,
        list[tuple[str, str]],
        list[tuple[str, str]],
    ]:
        creator_puts: list[tuple[str, str]] = []
        name_puts: list[tuple[str, str]] = []

        class FakeCreatorMap:
            async def put(self, channel_id: str, handle: str) -> None:
                creator_puts.append((channel_id, handle))

        class FakeNameMap:
            async def put(
                self, *, asset_title: str, asset_id: str,
            ) -> None:
                name_puts.append((asset_title, asset_id))

        context = scrape_upload.AssetProcessingContext(
            settings=_settings(),
            client=object(),
            fm=object(),
            descriptor=scrape_upload.descriptor_for('youtube', 'channel'),
            state=scrape_upload.YouTubeChannelProcessorState(
                creator_map=FakeCreatorMap(),
                name_map=FakeNameMap(),
                scrape_queue=None,
                exchange_set=None,
            ),
        )
        return context, creator_puts, name_puts

    async def test_rss_channel_record_is_uploaded_as_partial(
        self,
    ) -> None:
        '''yt-rss writes only the stats it read; the server merges an
        upload field by field, so filling the other fields with empty
        defaults would wipe the stored banners, thumbnails, links and
        joined_date.'''
        context, creator_puts, name_puts = self._channel_context()
        rss: dict[str, Any] = {
            'channel_id': 'UCabc',
            'channel_handle': 'ExampleHandle',
            'url': 'https://www.youtube.com/channel/UCabc',
            'title': 'Example Channel',
            'video_count': 12,
            'description': 'About the channel',
            'subscriber_count': 3400,
            'view_count': 98765,
        }

        record = await scrape_upload.YouTubeChannelProcessor().prepare_record(
            dict(rss),
            filename='channel-rss-UCabc.json.br',
            content_id='UCabc',
            context=context,
        )

        self.assertEqual(record, rss)
        self.assertEqual(creator_puts, [('UCabc', 'ExampleHandle')])
        self.assertEqual(name_puts, [('Example Channel', 'UCabc')])

    async def test_full_channel_record_is_still_complete(
        self,
    ) -> None:
        context, _, _ = self._channel_context()
        channel: YouTubeChannel = YouTubeChannel(
            'ExampleHandle', channel_id='UCabc',
            with_download_client=False,
        )
        channel.title = 'Example Channel'
        full: dict = channel.to_dict(with_video_ids=True)
        record = await scrape_upload.YouTubeChannelProcessor().prepare_record(
            dict(full),
            filename='channel-UCabc.json.br',
            content_id='UCabc',
            context=context,
        )
        self.assertEqual(set(record), set(full) - {'video_ids'})

    async def test_partial_channel_record_keeps_omitted_keys_out(
        self,
    ) -> None:
        # A partial scrape leaves out what it did not fetch; adding
        # those keys back as empty values would wipe the stored ones.
        context, _, _ = self._channel_context()
        partial: dict = {
            'channel_id': 'UCabc',
            'channel_handle': 'ExampleHandle',
            'url': 'https://www.youtube.com/channel/UCabc',
            'title': 'Example Channel',
            'posts': [],
            'video_ids': ['v1'],
        }
        record = await scrape_upload.YouTubeChannelProcessor().prepare_record(
            dict(partial),
            filename='channel-UCabc.json.br',
            content_id='UCabc',
            context=context,
        )
        self.assertEqual(
            set(record),
            {'channel_id', 'channel_handle', 'url', 'title', 'posts'},
        )
        self.assertEqual(
            set(scrape_upload._youtube_channel_record(dict(partial))),
            {'channel_id', 'channel_handle', 'url', 'title', 'posts'},
        )

    async def test_youtube_video_processor_records_successful_ids(
        self,
    ) -> None:
        marked: list[list[str]] = []

        class FakeQueue:
            async def mark_uploaded(self, ids: list[str]) -> None:
                marked.append(list(ids))

        state = scrape_upload.YouTubeVideoProcessorState(
            creator_map=object(),
            scrape_queue=FakeQueue(),
        )
        context = scrape_upload.AssetProcessingContext(
            settings=_settings(),
            client=object(),
            fm=object(),
            descriptor=scrape_upload.descriptor_for('youtube', 'video'),
            state=state,
        )

        await scrape_upload.YouTubeVideoProcessor().on_success_ids(
            ['video123'],
            context,
        )

        self.assertEqual(marked, [['video123']])

    async def test_youtube_video_without_thumbnails_logs_and_marks_invalid(
        self,
    ) -> None:
        fm: MagicMock = MagicMock()
        fm.mark_invalid = AsyncMock()
        context = scrape_upload.AssetProcessingContext(
            settings=_settings(),
            client=object(),
            fm=fm,
            descriptor=scrape_upload.descriptor_for('youtube', 'video'),
            state=object(),
        )
        processor: scrape_upload.YouTubeVideoProcessor = (
            scrape_upload.YouTubeVideoProcessor()
        )
        data: dict[str, Any] = {
            'video_id': 'vid123',
            'url': 'https://www.youtube.com/watch?v=vid123',
            'channel_id': 'UCchannel',
            'channel_handle': 'somechannel',
        }
        with (
            patch.object(
                processor, '_is_uploaded', new=AsyncMock(return_value=False),
            ),
            patch.object(
                processor,
                '_resolve_handle',
                new=AsyncMock(return_value='somechannel'),
            ),
            self.assertLogs(level='WARNING') as logs,
        ):
            record: dict[str, Any] | None = await processor.prepare_record(
                data,
                filename='video-min-vid123.json.br',
                content_id='vid123',
                context=context,
            )

        self.assertIsNone(record)
        fm.mark_invalid.assert_awaited_once_with(
            'video-min-vid123.json.br', expected=None,
        )
        self.assertIn('rejected before schema validation', logs.output[0])
        self.assertEqual(getattr(logs.records[0], 'reason'), 'no thumbnails')

    async def test_tiktok_creator_corrupt_file_requeues_and_deletes(
        self,
    ) -> None:
        scheduled: list[tuple[str, str, int]] = []

        class FakeQueue:
            async def schedule_if_absent(
                self,
                creator_id: str,
                creator_name: str,
                delay_seconds: int,
            ) -> None:
                scheduled.append((
                    creator_id,
                    creator_name,
                    delay_seconds,
                ))

        with tempfile.TemporaryDirectory() as tmp:
            descriptor = scrape_upload.descriptor_for(
                'tiktok',
                'creator',
            )
            fm: AssetFileManagement = AssetFileManagement(
                tmp,
                prefix_rankings=descriptor.prefix_rankings,
            )
            await fm.write_file(
                'tiktok-creator-example.json.br',
                {'id': 'example'},
            )
            state = scrape_upload.TikTokCreatorProcessorState(
                queue=FakeQueue(),
            )
            context = scrape_upload.AssetProcessingContext(
                settings=_settings(),
                client=object(),
                fm=fm,
                descriptor=descriptor,
                state=state,
            )

            handled = await scrape_upload.TikTokCreatorProcessor(
            ).handle_brotli_error(
                filename='tiktok-creator-example.json.br',
                content_id='example',
                context=context,
                exc=brotli.error(),
            )

            self.assertTrue(handled)
            self.assertEqual(scheduled, [('example', 'example', 0)])
            self.assertFalse(
                (Path(tmp) / 'tiktok-creator-example.json.br').exists(),
            )

    async def test_schema_invalid_marks_file_invalid(self) -> None:
        descriptor: scrape_upload.AssetDescriptor = _descriptor()
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(
                tmp,
                prefix_rankings=descriptor.prefix_rankings,
            )
            await fm.write_file('asset-bad.json.br', {'id': 'bad'})

            result = await scrape_upload.prepare_asset_line(
                'asset-bad.json.br',
                fm=fm,
                descriptor=descriptor,
                validator=_validator(),
            )

            self.assertIsNone(result)
            self.assertFalse((Path(tmp) / 'asset-bad.json.br').exists())
            self.assertTrue(
                Path(tmp, 'marked', 'asset-bad.json.br.invalid').exists(),
            )

    async def test_recoverable_corrupt_file_uploads_without_rewrite(
        self,
    ) -> None:
        descriptor: scrape_upload.AssetDescriptor = _descriptor()
        record: dict[str, str] = {
            'id': 'good',
            'url': 'https://scrape.exchange/good',
        }

        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(
                tmp,
                prefix_rankings=descriptor.prefix_rankings,
            )
            path: Path = Path(tmp) / 'asset-good.json.br'
            corrupt: bytes = (
                brotli.compress(json.dumps(record).encode()) + b'garbage'
            )
            path.write_bytes(corrupt)

            result = await scrape_upload.prepare_asset_line(
                'asset-good.json.br',
                fm=fm,
                descriptor=descriptor,
                validator=_validator(),
            )

            self.assertIsNotNone(result)
            assert result is not None
            self.assertEqual(result.content_id, 'good')
            self.assertEqual(result.record, record)
            self.assertEqual(path.read_bytes(), corrupt)

    async def test_tiktok_video_corrupt_file_requeues_and_deletes(
        self,
    ) -> None:
        forced: list[tuple[str, str]] = []

        class FakeQueue:
            async def force_enqueue(
                self,
                video_id: str,
                *,
                source: str,
                **kwargs,
            ) -> str:
                del kwargs
                forced.append((video_id, source))
                return 'revived'

        descriptor: scrape_upload.AssetDescriptor = (
            scrape_upload.descriptor_for('tiktok', 'video')
        )
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(
                tmp,
                prefix_rankings=descriptor.prefix_rankings,
            )
            path: Path = Path(tmp) / 'tiktok-video-12345.json.br'
            path.write_bytes(b'not brotli')
            state = scrape_upload.TikTokVideoProcessorState(
                scrape_queue=FakeQueue(),
            )

            result = await scrape_upload.prepare_asset_line(
                'tiktok-video-12345.json.br',
                fm=fm,
                descriptor=descriptor,
                validator=_validator(),
                settings=_settings(),
                client=object(),
                processor=scrape_upload.TikTokVideoProcessor(),
                state=state,
            )

            self.assertIsNone(result)
            self.assertEqual(
                forced,
                [('12345', 'scrape_upload_corrupt_video_file')],
            )
            self.assertFalse(path.exists())

    async def test_instagram_creator_corrupt_file_requeues_and_deletes(
        self,
    ) -> None:
        scheduled: list[tuple[str, str, int]] = []

        class FakeQueue:
            async def schedule_if_absent(
                self,
                creator_id: str,
                creator_name: str,
                delay_seconds: int,
            ) -> None:
                scheduled.append((
                    creator_id,
                    creator_name,
                    delay_seconds,
                ))

        descriptor: scrape_upload.AssetDescriptor = (
            scrape_upload.descriptor_for('instagram', 'creator')
        )
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(
                tmp,
                prefix_rankings=descriptor.prefix_rankings,
            )
            path: Path = Path(tmp) / 'instagram-creator-example.json.br'
            path.write_bytes(b'not brotli')
            state = scrape_upload.InstagramCreatorProcessorState(
                queue=FakeQueue(),
            )

            result = await scrape_upload.prepare_asset_line(
                'instagram-creator-example.json.br',
                fm=fm,
                descriptor=descriptor,
                validator=_validator(),
                settings=_settings(),
                client=object(),
                processor=scrape_upload.InstagramCreatorProcessor(),
                state=state,
            )

            self.assertIsNone(result)
            self.assertEqual(
                scheduled,
                [('example', 'example', 0)],
            )
            self.assertFalse(path.exists())

    async def test_build_targets_uses_descriptor_schema_identity(
        self,
    ) -> None:
        descriptor_a: scrape_upload.AssetDescriptor = _descriptor()
        descriptor_b: scrape_upload.AssetDescriptor = (
            scrape_upload.AssetDescriptor(
                platform='other',
                entity='item',
                prefixes=('other-',),
                schema_owner='drand',
                schema_version='2.0.0',
                filename_prefix='items',
                load_record=lambda data: dict(data),
            )
        )
        schema: dict = {
            'type': 'object',
            'additionalProperties': True,
        }

        with (
            tempfile.TemporaryDirectory() as dir_a,
            tempfile.TemporaryDirectory() as dir_b,
            patch(
                'tools.scrape_upload.configured_asset_target_specs',
                return_value=[
                    scrape_upload.AssetTargetSpec(
                        descriptor=descriptor_a,
                        directory=dir_a,
                    ),
                    scrape_upload.AssetTargetSpec(
                        descriptor=descriptor_b,
                        directory=dir_b,
                    ),
                ],
            ),
            patch(
                'tools.scrape_upload.fetch_schema_dict',
                new=AsyncMock(return_value=schema),
            ) as fetch_schema,
        ):
            await scrape_upload.build_upload_targets(
                _settings(
                    schema_owner='boinko',
                    schema_version='0.0.2',
                ),
                client=object(),
            )

        calls: list[tuple] = [
            call.args for call in fetch_schema.call_args_list
        ]
        self.assertEqual(
            [
                (args[2], args[3], args[4], args[5])
                for args in calls
            ],
            [
                ('owner', 'example', 'thing', '1.0.0'),
                ('drand', 'other', 'item', '2.0.0'),
            ],
        )


COLLATERAL: Path = Path(__file__).parent.parent / 'collateral'
TIMESTAMP: str = '2026-01-02T03:04:05+00:00'


def _schema_validator(name: str) -> SchemaValidator:
    return SchemaValidator(json.loads((COLLATERAL / name).read_text()))


def _instagram_record(**extra: Any) -> dict[str, Any]:
    return {
        'username': 'alex', 'user_id': '42', 'follower_count': 5,
        'verified': False, 'private_account': False,
        'url': 'https://www.instagram.com/alex/',
        'scraped_timestamp': TIMESTAMP, 'bio_links': [],
        'pronouns': [], 'account_badges': [],
    } | extra


def _youtube_record(entity: str) -> dict[str, Any]:
    if entity == 'channel':
        return {
            'channel_id': 'UCabc', 'channel_handle': 'handle',
            'url': 'https://www.youtube.com/channel/UCabc',
            'title': 'Title', 'scraped_timestamp': TIMESTAMP,
        }
    video: YouTubeVideo = YouTubeVideo(video_id='dQw4w9WgXcQ')
    video.channel_id = 'UCabc'
    video.channel_handle = 'handle'
    video.title = 'Title'
    video.url = 'https://www.youtube.com/watch?v=dQw4w9WgXcQ'
    video.thumbnails = {'default': YouTubeThumbnail({
        'url': 'https://i.ytimg.com/vi/dQw4w9WgXcQ/default.jpg',
        'width': 120, 'height': 90, 'id': '0', 'preference': 0,
    })}
    return video.to_dict() | {'scraped_timestamp': TIMESTAMP}


class PreparedAssetTestCase(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        tmp: tempfile.TemporaryDirectory = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root: Path = Path(tmp.name)
        self.settings: SimpleNamespace = _settings()

    def _target(
        self, platform: str, entity: str, state: Any = None,
        owner: str = 'drand',
    ) -> scrape_upload.AssetUploadTarget:
        descriptor: scrape_upload.AssetDescriptor = (
            scrape_upload.descriptor_for(platform, entity)
        )
        return scrape_upload.AssetUploadTarget(
            descriptor=descriptor,
            fm=scrape_upload.build_file_manager(
                str(self.root), descriptor,
            ),
            validator=_schema_validator(
                f'{owner}-{platform}-{entity}-schema.json',
            ),
            state=state,
        )

    def _youtube_target(
        self, entity: str, *, uploaded: bool = False,
        queue: Any = None,
    ) -> scrape_upload.AssetUploadTarget:
        creator_map: Any = SimpleNamespace(
            get=AsyncMock(return_value='handle'), put=AsyncMock(),
        )
        if uploaded or queue is not None:
            queue = queue or MagicMock()
            queue.uploaded_many = AsyncMock(
                side_effect=lambda ids: {i: uploaded for i in ids},
            )
        state: Any = (
            scrape_upload.YouTubeVideoProcessorState(
                creator_map=creator_map, scrape_queue=queue,
            )
            if entity == 'video' else
            scrape_upload.YouTubeChannelProcessorState(
                creator_map=creator_map,
                name_map=SimpleNamespace(put=AsyncMock()),
                scrape_queue=queue, exchange_set=None,
            )
        )
        return self._target('youtube', entity, state, owner='boinko')

    async def _prepare(
        self, target: scrape_upload.AssetUploadTarget, filename: str,
    ) -> scrape_upload.PreparedAsset | None:
        return await scrape_upload.prepare_asset_line(
            filename, fm=target.fm, descriptor=target.descriptor,
            validator=target.validator, settings=self.settings,
            client=object(), state=target.state,
        )


class TestPreparedAsset(PreparedAssetTestCase):

    def test_all_creator_name_forms_are_listed(self) -> None:
        platform: str
        kind: str
        for platform in ('tiktok', 'instagram', 'twitch', 'onlyfans'):
            for kind in ('creator', 'creatorid', 'creatorname'):
                with self.subTest(platform=platform, kind=kind):
                    descriptor: scrape_upload.AssetDescriptor = (
                        scrape_upload.descriptor_for(platform, 'creator')
                    )
                    name: str = f'{platform}-{kind}-42.json.br'
                    self.assertTrue(
                        scrape_upload.is_upload_file(name, descriptor),
                    )
                    self.assertEqual(
                        scrape_upload.content_id_from_filename(
                            name, descriptor,
                        ), '42',
                    )
                    self.assertEqual(
                        scrape_upload.is_username_file(name, descriptor),
                        kind != 'creatorid',
                    )

    async def test_numeric_username_not_retired_by_other_account(
        self,
    ) -> None:
        target = self._target('instagram', 'creator')
        name: str = 'instagram-creator-123.json.br'
        await target.fm.write_file(name, _instagram_record())
        other: Path = (
            self.root / 'uploaded' / 'instagram-creatorid-123.json.br'
        )
        other.write_bytes(b'x')
        os.utime(other, (2**32, 2**32))
        self.assertIsNotNone(await self._prepare(target, name))

    async def test_username_file_not_retired_by_same_name(self) -> None:
        target = self._target('instagram', 'creator')
        name: str = 'instagram-creator-alex.json.br'
        await target.fm.write_file(name, _instagram_record())
        other: Path = self.root / 'uploaded' / name
        other.write_bytes(b'x')
        os.utime(other, (2**32, 2**32))
        prepared = await self._prepare(target, name)
        self.assertIsNotNone(prepared)
        self.assertEqual(prepared.content_id, '42')
        self.assertEqual(
            prepared.identity, (await target.fm.probe(name))[0],
        )

    async def test_record_without_id_has_empty_content_id(self) -> None:
        target = self._target('instagram', 'creator')
        name: str
        for name in (
            'instagram-creator-alex.json.br',
            'instagram-creatorid-123.json.br',
        ):
            with self.subTest(name=name):
                await target.fm.write_file(
                    name, _instagram_record(user_id=None),
                )
                prepared = await self._prepare(target, name)
                self.assertIsNotNone(prepared)
                self.assertEqual(prepared.content_id, '')

    async def test_youtube_timestamp_removed_before_validation(
        self,
    ) -> None:
        prefix: str
        for prefix in (
            'channel-', 'channel-partial-', 'channel-rss-',
            'video-min-', 'video-dlp-',
        ):
            with self.subTest(prefix=prefix):
                entity: str = prefix.split('-')[0]
                target = self._youtube_target(entity)
                data: dict[str, Any] = _youtube_record(entity)
                content_id: str = data[f'{entity}_id']
                name: str = f'{prefix}{content_id}.json.br'
                await target.fm.write_file(name, data)
                prepared = await self._prepare(target, name)
                self.assertEqual(os.listdir(self.root / 'marked'), [])
                self.assertIsNotNone(prepared)
                self.assertNotIn('scraped_timestamp', prepared.record)
                self.assertNotIn(b'scraped_timestamp', prepared.line)
                self.assertEqual(prepared.content_id, content_id)
                self.assertEqual(
                    prepared.scraped_at, datetime.fromisoformat(TIMESTAMP),
                )

    async def test_unusable_timestamp_is_none(self) -> None:
        value: Any
        for value in ('2026-01-02T03:04:05', 'yesterday', 12, None):
            with self.subTest(value=value):
                target = self._youtube_target('channel')
                name: str = 'channel-UCabc.json.br'
                await target.fm.write_file(
                    name,
                    _youtube_record('channel') | {
                        'scraped_timestamp': value,
                    },
                )
                prepared = await self._prepare(target, name)
                self.assertIsNotNone(prepared)
                self.assertIsNone(prepared.scraped_at)
                self.assertNotIn('scraped_timestamp', prepared.record)

    async def test_background_payload_has_no_youtube_timestamp(
        self,
    ) -> None:
        target = self._youtube_target('channel')
        await target.fm.write_file(
            'channel-rss-UCabc.json.br', _youtube_record('channel'),
        )
        client: MagicMock = MagicMock()
        await scrape_upload.drain_background_target_once(
            settings=_settings(upload_mode='background'),
            target=target, client=client,
        )
        client.enqueue_upload.assert_called_once()
        payload: dict = client.enqueue_upload.call_args.kwargs['json']
        self.assertEqual(payload['data']['channel_id'], 'UCabc')
        self.assertNotIn('scraped_timestamp', payload['data'])

    async def test_creator_timestamp_is_kept(self) -> None:
        target = self._target('tiktok', 'creator')
        name: str = 'tiktok-creator-alex.json.br'
        await target.fm.write_file(name, {
            'username': 'alex', 'sec_uid': 'MS4wabc', 'user_id': '42',
            'url': 'https://www.tiktok.com/@alex',
            'scraped_timestamp': TIMESTAMP,
        })
        prepared = await self._prepare(target, name)
        self.assertIsNotNone(prepared)
        self.assertIn('scraped_timestamp', prepared.record)
        self.assertEqual(
            prepared.scraped_at, datetime.fromisoformat(TIMESTAMP),
        )

    async def test_corrupt_creatorid_file_is_kept(self) -> None:
        platform: str
        for platform in ('tiktok', 'instagram'):
            with self.subTest(platform=platform):
                queue: MagicMock = MagicMock()
                target = self._target(
                    platform, 'creator', SimpleNamespace(queue=queue),
                )
                name: str = f'{platform}-creatorid-42.json.br'
                (self.root / name).write_bytes(b'not brotli')
                self.assertIsNone(await self._prepare(target, name))
                self.assertTrue(
                    (self.root / 'marked' / f'{name}.invalid').exists(),
                )
                queue.schedule_if_absent.assert_not_called()

    async def test_file_replaced_between_load_and_finish_is_kept(
        self,
    ) -> None:
        target = self._youtube_target('video')
        name: str = 'video-min-dQw4w9WgXcQ.json.br'
        path: Path = self.root / name
        processor: scrape_upload.AssetProcessor = (
            scrape_upload.YouTubeVideoProcessor()
        )
        await target.fm.write_file(
            name, _youtube_record('video') | {'thumbnails': {}},
        )
        context = scrape_upload.AssetProcessingContext(
            settings=self.settings, client=object(), fm=target.fm,
            descriptor=target.descriptor, state=target.state,
        )
        loaded = await scrape_upload._load_file(
            name, 'dQw4w9WgXcQ', context, processor,
        )
        self.assertIsNotNone(loaded)
        install_asset(path, {'new': 'version'})
        before: float = _conflicts('prepare')
        prepared = await scrape_upload._guard_file_changes(
            scrape_upload._finish_file(
                loaded, processor, target.validator,
            ),
            name, 'dQw4w9WgXcQ', target.descriptor,
        )
        self.assertIsNone(prepared)
        self.assertEqual(_conflicts('prepare') - before, 1)
        self.assertEqual(
            json.loads(brotli.decompress(path.read_bytes())),
            {'new': 'version'},
        )
        self.assertEqual(os.listdir(self.root / 'marked'), [])

    async def test_lookup_error_keeps_file(self) -> None:
        class FailingProcessor(scrape_upload.AssetProcessor):
            async def prepare_record(
                self, data: dict[str, Any], **kwargs: Any,
            ) -> dict[str, Any] | None:
                raise scrape_upload.AssetLookupError('no server')

        target = self._target('instagram', 'creator')
        name: str = 'instagram-creatorid-42.json.br'
        await target.fm.write_file(name, _instagram_record())
        with self.assertLogs(level='WARNING') as logs:
            prepared = await scrape_upload.prepare_asset_line(
                name, fm=target.fm, descriptor=target.descriptor,
                validator=target.validator, settings=self.settings,
                client=object(), processor=FailingProcessor(),
            )
        self.assertIsNone(prepared)
        self.assertEqual(len(logs.records), 1)
        self.assertTrue((self.root / name).exists())
        self.assertEqual(os.listdir(self.root / 'marked'), [])

    async def test_file_replaced_during_preparation_is_kept(self) -> None:
        name: str = 'video-min-dQw4w9WgXcQ.json.br'
        path: Path = self.root / name
        case: str
        for case in (
            'corrupt', 'invalid record', 'schema invalid', 'too old',
            'uploaded',
        ):
            with self.subTest(case=case):
                queue: MagicMock = MagicMock()
                target = self._youtube_target(
                    'video', uploaded=case == 'uploaded', queue=queue,
                )
                data: dict[str, Any] = _youtube_record('video')

                def replace_file(*args: Any, **kwargs: Any) -> None:
                    install_asset(path, {'new': case})

                async def replace_async(*args: Any, **kwargs: Any) -> None:
                    replace_file()

                def replace_and_fail(record: dict) -> str:
                    replace_file()
                    return 'invalid'

                async def uploaded_many(ids: list[str]) -> dict[str, bool]:
                    if case in ('uploaded', 'invalid record'):
                        replace_file()
                    return {i: case == 'uploaded' for i in ids}

                queue.uploaded_many = uploaded_many
                queue.force_enqueue = replace_async
                if case == 'too old':
                    data['published_timestamp'] = '2001-01-01T00:00:00Z'
                if case == 'invalid record':
                    data['thumbnails'] = {}
                await target.fm.write_file(name, data)
                if case == 'corrupt':
                    path.write_bytes(b'not brotli')
                before: float = _conflicts('prepare')
                with (
                    patch.object(
                        scrape_upload, 'mark_too_old', replace_async,
                    ),
                    patch.object(
                        target.validator, 'validate',
                        side_effect=(
                            replace_and_fail if case == 'schema invalid'
                            else target.validator.validate
                        ),
                    ),
                ):
                    self.assertIsNone(await self._prepare(target, name))
                self.assertEqual(
                    await target.fm.read_file(name), {'new': case},
                )
                directory: str
                for directory in ('marked', 'uploaded'):
                    self.assertEqual(
                        os.listdir(self.root / directory), [],
                    )
                self.assertEqual(_conflicts('prepare') - before, 1)

    async def test_file_gone_during_preparation_is_ignored(self) -> None:
        target = self._youtube_target('video')
        name: str = 'video-min-dQw4w9WgXcQ.json.br'
        await target.fm.write_file(name, _youtube_record('video'))

        def remove(record: dict) -> str:
            os.remove(self.root / name)
            return 'invalid'

        before: float = _conflicts('prepare')
        with patch.object(target.validator, 'validate', remove):
            self.assertIsNone(await self._prepare(target, name))
        self.assertEqual(os.listdir(self.root / 'marked'), [])
        self.assertEqual(_conflicts('prepare'), before)


    async def _build(
        self, target: scrape_upload.AssetUploadTarget,
        files: dict[str, dict[str, Any]],
    ) -> tuple[list[dict], list[tuple[str, str]], dict, dict]:
        batch: scrape_upload._BatchBuilder = scrape_upload._BatchBuilder()
        expected: dict[str, FileIdentity] = {}
        name: str
        data: dict[str, Any]
        for name, data in files.items():
            mtime: int | None = data.pop('mtime', None)
            await target.fm.write_file(name, data)
            if mtime is not None:
                os.utime(self.root / name, (mtime, mtime))
        for name in files:
            asset = await self._prepare(target, name)
            self.assertIsNotNone(asset)
            self.assertTrue(
                batch.fits(asset, max_records=10, max_bytes=10**6),
            )
            batch.add(asset)
            expected[name] = asset.identity
        buf, records, companions, identities = batch.build()
        self.assertEqual(identities, expected)
        self.assertEqual(batch.size, len(buf))
        lines: list[dict] = [json.loads(x) for x in buf.splitlines()]
        return lines, records, companions, identities

    async def test_records_without_id_are_not_merged(self) -> None:
        by_name: str = 'instagram-creator-123.json.br'
        by_id: str = 'instagram-creatorid-123.json.br'
        ids: tuple[str | None, str | None]
        for ids in ((None, '123'), ('123', None), (None, None)):
            with self.subTest(ids=ids):
                lines, records, companions, _ = await self._build(
                    self._target('instagram', 'creator'), {
                        by_name: _instagram_record(user_id=ids[0]),
                        by_id: _instagram_record(user_id=ids[1]),
                    },
                )
                self.assertEqual(records, [
                    (ids[0] or '', by_name), (ids[1] or '', by_id),
                ])
                self.assertEqual(len(lines), 2)
                self.assertEqual(companions, {})

    def test_filename_is_in_a_batch_only_once(self) -> None:
        # Listed twice, and replaced by another account in between.
        name: str = 'instagram-creator-alex.json.br'
        first: scrape_upload.PreparedAsset
        again: scrape_upload.PreparedAsset
        first, again = (
            scrape_upload.PreparedAsset(
                content_id=content_id, filename=name,
                line=b'{}\n', record={},
                identity=FileIdentity(1, inode, 3, inode),
                scraped_at=None,
            )
            for content_id, inode in (('1', 10), ('2', 20))
        )
        batch: scrape_upload._BatchBuilder = scrape_upload._BatchBuilder()
        batch.add(first)
        # It takes no room, so it does not end a full batch either.
        self.assertTrue(batch.fits(again, max_records=1, max_bytes=1))
        batch.add(again)
        self.assertEqual(batch.build(), (
            bytearray(b'{}\n'), [('1', name)], {},
            {name: first.identity},
        ))
        self.assertEqual(batch.size, 3)

    async def test_merge_prefers_newest_scrape_over_mtime(self) -> None:
        lines, records, companions, _ = await self._build(
            self._youtube_target('channel'), {
                'channel-UCabc.json.br': _youtube_record('channel') | {
                    'title': 'older',
                    'scraped_timestamp': '2026-01-01T00:00:00Z',
                    'mtime': 2000,
                },
                'channel-rss-UCabc.json.br': _youtube_record('channel') | {
                    'title': 'newer',
                    'scraped_timestamp': '2026-01-01T01:30:00+01:00',
                    'mtime': 1000,
                },
            },
        )
        self.assertEqual([line['title'] for line in lines], ['newer'])
        self.assertEqual(records, [('UCabc', 'channel-rss-UCabc.json.br')])
        self.assertEqual(companions, {
            'channel-rss-UCabc.json.br': ['channel-UCabc.json.br'],
        })

    async def test_merge_uses_mtime_if_a_timestamp_is_missing(
        self,
    ) -> None:
        lines, _, _, _ = await self._build(
            self._youtube_target('channel'), {
                'channel-UCabc.json.br': _youtube_record('channel') | {
                    'title': 'newer file', 'scraped_timestamp': None,
                    'mtime': 2000,
                },
                'channel-rss-UCabc.json.br': _youtube_record('channel') | {
                    'title': 'older file', 'mtime': 1000,
                },
            },
        )
        self.assertEqual([line['title'] for line in lines], ['newer file'])

    async def test_full_and_partial_channel_files_merge(self) -> None:
        full: str = 'channel-UCabc.json.br'
        partial: str = 'channel-partial-UCabc.json.br'
        lines, records, companions, _ = await self._build(
            self._youtube_target('channel'), {
                full: _youtube_record('channel') | {
                    'title': 'old', 'description': 'About',
                    'scraped_timestamp': '2026-01-01T00:00:00Z',
                },
                partial: _youtube_record('channel') | {'title': 'new'},
            },
        )
        self.assertEqual(len(lines), 1)
        self.assertEqual(lines[0]['title'], 'new')
        self.assertEqual(lines[0]['description'], 'About')
        self.assertEqual(records, [('UCabc', partial)])
        self.assertEqual(companions, {partial: [full]})

    async def test_batch_carries_identities(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        target = self._target('instagram', 'creator')
        name: str = 'instagram-creatorid-42.json.br'
        identity: FileIdentity = await target.fm.write_file(
            name, _instagram_record(),
        )
        finalize: AsyncMock = AsyncMock(side_effect=fake.finalize)
        with fake.patched(), patch.object(
            scrape_upload, 'finalize_prepared_bulk_batch', finalize,
        ):
            await scrape_upload.drain_targets_round_robin(
                settings=_settings(), targets=[target], client=object(),
                resume_bulk=False,
            )
        self.assertEqual(fake.post_identities, [{name: identity}])
        self.assertEqual(
            finalize.await_args.kwargs['identities'], {name: identity},
        )

    async def test_background_upload_carries_identity(self) -> None:
        target = self._target('instagram', 'creator')
        identity: FileIdentity = await target.fm.write_file(
            'instagram-creatorid-42.json.br', _instagram_record(),
        )
        client: MagicMock = MagicMock()
        await scrape_upload.drain_background_target_once(
            settings=_settings(upload_mode='background'),
            target=target, client=client,
        )
        self.assertEqual(
            client.enqueue_upload.call_args.kwargs['identity'], identity,
        )


def _hours_ago(hours: float) -> datetime:
    return datetime.now(UTC) - timedelta(hours=hours)


class TestFreshnessCheck(PreparedAssetTestCase):
    '''Files that another host has already scraped again.'''

    def setUp(self) -> None:
        super().setUp()
        self.redis: Any = fake_freshness(self)
        use_freshness(self.settings)
        self.settings.freshness_mode = 'delete'

    async def publish(self, key: str, scraped_at: datetime) -> None:
        await self.redis.set(
            f'fresh:1:{key}', str(to_version(scraped_at)),
        )

    def outcomes(
        self, target: scrape_upload.AssetUploadTarget,
    ) -> dict[str, float]:
        totals: dict[str, float] = {}
        metric: Any
        sample: Any
        for metric in scrape_upload.METRIC_FRESHNESS_CHECKS.collect():
            for sample in metric.samples:
                labels: dict[str, str] = sample.labels
                if (
                    sample.name.endswith('_total')
                    and labels['platform'] == target.descriptor.platform
                    and labels['entity'] == target.descriptor.entity
                ):
                    outcome: str = labels['outcome']
                    totals[outcome] = (
                        totals.get(outcome, 0) + sample.value
                    )
        return totals

    async def check(
        self, target: scrape_upload.AssetUploadTarget, name: str,
        outcome: str | None, *, uploaded: bool,
    ) -> None:
        '''Prepare *name* and expect one *outcome*. A file that is not
        uploaded is deleted, unless deleting it failed.'''
        before: dict[str, float] = self.outcomes(target)
        prepared: Any = await self._prepare(target, name)
        self.assertEqual(prepared is not None, uploaded)
        self.assertEqual(
            (self.root / name).exists(),
            uploaded or outcome == 'delete_failed',
        )
        self.assertEqual({
            key: value - before.get(key, 0)
            for key, value in self.outcomes(target).items()
            if value != before.get(key, 0)
        }, {outcome: 1} if outcome else {})

    async def channel(
        self, scraped_at: datetime, name: str = 'channel-UCabc.json.br',
    ) -> scrape_upload.AssetUploadTarget:
        target: scrape_upload.AssetUploadTarget = (
            self._youtube_target('channel')
        )
        await target.fm.write_file(name, _youtube_record('channel') | {
            'scraped_timestamp': scraped_at.isoformat(),
        })
        return target

    async def test_superseded_file_is_deleted(self) -> None:
        old: datetime = _hours_ago(2)
        platform: str
        name: str
        key: str
        for platform, name, key in (
            ('youtube', 'channel-UCabc', 'youtube:full:UCabc'),
            ('youtube', 'channel-rss-UCabc', 'youtube:rss:UCabc'),
            ('instagram', 'instagram-creatorid-42', 'instagram:creator:42'),
            ('instagram', 'instagram-creator-alex', 'instagram:creator:42'),
        ):
            name = f'{name}.json.br'
            await self.publish(key, old + timedelta(minutes=11))
            mode: str
            for mode in ('prepare', 'bulk', 'background'):
                with self.subTest(name=name, mode=mode):
                    target: scrape_upload.AssetUploadTarget
                    if platform == 'youtube':
                        target = await self.channel(old, name)
                    else:
                        target = self._target(platform, 'creator')
                        await target.fm.write_file(name, _instagram_record(
                            scraped_timestamp=old.isoformat(),
                        ))
                    if mode == 'prepare':
                        await self.check(
                            target, name, 'deleted', uploaded=False,
                        )
                        continue
                    self.settings.upload_mode = mode
                    client: MagicMock = MagicMock()
                    with patch.object(
                        scrape_upload, '_post_batch', AsyncMock(),
                    ) as post:
                        drain: Any = getattr(
                            scrape_upload, f'drain_{mode}_target_once',
                        )
                        await drain(
                            settings=self.settings, target=target,
                            client=client,
                        )
                    call: Any
                    for call in post.call_args_list:
                        self.assertEqual(call.kwargs['batch_records'], [])
                    client.enqueue_upload.assert_not_called()
                    self.assertFalse((self.root / name).exists())

    async def test_log_mode_uploads_superseded_file(self) -> None:
        self.settings.freshness_mode = 'log'
        old: datetime = _hours_ago(2)
        await self.publish(
            'youtube:full:UCabc', old + timedelta(minutes=11),
        )
        target = await self.channel(old)
        with self.assertLogs(level='INFO') as logs:
            await self.check(
                target, 'channel-UCabc.json.br', 'superseded',
                uploaded=True,
            )
        self.assertEqual(len(logs.records), 1)

    async def test_file_that_is_not_clearly_older_is_uploaded(
        self,
    ) -> None:
        old: datetime = _hours_ago(24 * 21)
        minutes: int
        # 0: the version of this very file.
        for minutes in (-60, 0, 10):
            with self.subTest(minutes=minutes):
                await self.publish(
                    'youtube:full:UCabc', old + timedelta(minutes=minutes),
                )
                await self.check(
                    await self.channel(old), 'channel-UCabc.json.br',
                    'current', uploaded=True,
                )

    async def test_recent_file_is_not_looked_up(self) -> None:
        with patch.object(
            FreshnessIndex, 'lookup', AsyncMock(),
        ) as lookup:
            await self.check(
                await self.channel(_hours_ago(59 / 60)),
                'channel-UCabc.json.br', 'recent', uploaded=True,
            )
        lookup.assert_not_called()

    async def test_unchecked_files_are_not_looked_up(self) -> None:
        old: str = _hours_ago(2).isoformat()
        name: str
        record: dict[str, Any]
        outcome: str | None
        target: scrape_upload.AssetUploadTarget
        for name, record, target, outcome in (
            (
                'channel-partial-UCabc',
                _youtube_record('channel') | {'scraped_timestamp': old},
                self._youtube_target('channel'), None,
            ),
            (
                'channel-UCabc',
                _youtube_record('channel') | {'scraped_timestamp': None},
                self._youtube_target('channel'), 'no_timestamp',
            ),
            (
                'video-min-dQw4w9WgXcQ',
                _youtube_record('video') | {'scraped_timestamp': old},
                self._youtube_target('video'), None,
            ),
            (
                'instagram-creatorname-alex',
                _instagram_record(user_id=None, scraped_timestamp=old),
                self._target('instagram', 'creator'), 'no_id',
            ),
        ):
            with self.subTest(name=name), patch.object(
                FreshnessIndex, 'lookup', AsyncMock(),
            ) as lookup:
                await target.fm.write_file(f'{name}.json.br', record)
                await self.check(
                    target, f'{name}.json.br', outcome, uploaded=True,
                )
                lookup.assert_not_called()

    async def test_disabled_check_is_silent(self) -> None:
        mode: str
        dsn: str | None
        for mode, dsn in (('off', 'redis://localhost'), ('delete', None)):
            with self.subTest(mode=mode, dsn=dsn), patch.object(
                FreshnessIndex, 'lookup', AsyncMock(),
            ) as lookup, self.assertNoLogs(level='INFO'):
                self.settings.freshness_mode = mode
                self.settings.redis_dsn = dsn
                await self.check(
                    await self.channel(_hours_ago(2)),
                    'channel-UCabc.json.br', None, uploaded=True,
                )
                lookup.assert_not_called()

    async def test_failed_lookup_uploads(self) -> None:
        await self.check(
            await self.channel(_hours_ago(2)), 'channel-UCabc.json.br',
            'unknown', uploaded=True,
        )

    async def test_replaced_during_lookup(self) -> None:
        name: str = 'channel-UCabc.json.br'
        target = await self.channel(_hours_ago(3))

        async def lookup(*args: Any) -> int:
            await self.channel(_hours_ago(2))
            return to_version(_hours_ago(1))

        conflicts: float = _conflicts('prepare', entity='channel')
        with patch.object(FreshnessIndex, 'lookup', lookup):
            self.assertIsNone(await self._prepare(target, name))
        self.assertTrue((self.root / name).exists())
        self.assertEqual(
            _conflicts('prepare', entity='channel'), conflicts + 1,
        )

    async def test_failed_deletion_keeps_file(self) -> None:
        old: datetime = _hours_ago(2)
        await self.publish(
            'youtube:full:UCabc', old + timedelta(minutes=11),
        )
        target = await self.channel(old)
        with patch(
            'scrape_exchange.file_management.os.remove',
            side_effect=PermissionError('denied'),
        ), self.assertLogs(level='WARNING'):
            await self.check(
                target, 'channel-UCabc.json.br', 'delete_failed',
                uploaded=False,
            )

    async def test_restored_older_copy_does_not_retire_newer_scrape(
        self,
    ) -> None:
        self.settings.freshness_mode = 'log'
        name: str = 'channel-rss-UCabc.json.br'
        target = await self.channel(_hours_ago(5), name)
        uploaded: Path = target.fm.uploaded_dir / name
        (self.root / name).rename(uploaded)
        ahead: float = datetime.now(UTC).timestamp() + 60
        os.utime(uploaded, (ahead, ahead))
        self.assertTrue(await target.fm.write_scrape(
            name, _youtube_record('channel') | {
                'scraped_timestamp': _hours_ago(0.5).isoformat(),
            },
        ))
        self.assertIsNotNone(await self._prepare(target, name))

    async def test_two_hosts(self) -> None:
        name: str = 'instagram-creatorid-42.json.br'
        hosts: list[scrape_upload.AssetUploadTarget] = []
        directory: Path = self.root
        host: str
        hours: int
        for host, hours in (('a', 4), ('b', 2)):
            self.root = directory / host
            self.root.mkdir()
            target = self._target('instagram', 'creator')
            hosts.append(target)
            self.assertTrue(await save_scrape(
                target.fm, name, _instagram_record(
                    scraped_timestamp=_hours_ago(hours).isoformat(),
                ),
                platform='instagram', entity='creator',
                index=freshness_index(self.settings, 'test'),
            ))
        self.root = directory / 'a'
        await self.check(hosts[0], name, 'deleted', uploaded=False)
        self.root = directory / 'b'
        await self.check(hosts[1], name, 'current', uploaded=True)


class TestFreshnessMode(unittest.TestCase):

    def test_mode_setting(self) -> None:
        value: str | None
        for value in (None, 'off', 'delete'):
            env: dict[str, str] = (
                {} if value is None
                else {'SCRAPE_UPLOAD_FRESHNESS_MODE': value}
            )
            with self.subTest(value=value), patch.dict(os.environ, env):
                settings: Any = scrape_upload.ScrapeUploadSettings(
                    _env_file=None, _cli_parse_args=[],
                )
                self.assertEqual(settings.freshness_mode, value or 'log')

    def test_main_closes_loop_bound_clients(self) -> None:
        closed: AsyncMock = AsyncMock()
        with (
            patch.object(scrape_upload, 'ScrapeUploadSettings'),
            patch.object(scrape_upload, 'run', AsyncMock()),
            patch(
                'scrape_exchange.async_scope.close_freshness_clients',
                closed,
            ),
        ):
            scrape_upload.main()
        closed.assert_awaited_once()


def _conflicts(
    stage: str, platform: str = 'youtube', entity: str = 'video',
) -> float:
    return REGISTRY.get_sample_value('asset_file_conflicts_total', {
        'platform': platform, 'entity': entity, 'stage': stage,
    }) or 0.0


class TestBuildTargetsDeleteAfterUpload(unittest.IsolatedAsyncioTestCase):

    async def test_targets_inherit_delete_after_upload(self) -> None:
        descriptor: scrape_upload.AssetDescriptor = _descriptor()
        schema: dict = {'type': 'object', 'additionalProperties': True}
        for enabled in (False, True):
            with (
                tempfile.TemporaryDirectory() as directory,
                patch(
                    'tools.scrape_upload.configured_asset_target_specs',
                    return_value=[scrape_upload.AssetTargetSpec(
                        descriptor=descriptor, directory=directory,
                    )],
                ),
                patch(
                    'tools.scrape_upload.fetch_schema_dict',
                    new=AsyncMock(return_value=schema),
                ),
            ):
                targets = await scrape_upload.build_upload_targets(
                    _settings(
                        schema_owner='boinko',
                        schema_version='0.0.2',
                        delete_after_upload=enabled,
                    ),
                    client=object(),
                )

            self.assertEqual(
                [target.fm.delete_after_upload for target in targets],
                [enabled],
            )


def _batch_count(outcome: str) -> float:
    return REGISTRY.get_sample_value('upload_batches_total', {
        'platform': 'example', 'scraper': scrape_upload.SCRAPER_LABEL,
        'entity': 'thing', 'mode': 'bulk',
        'worker_id': scrape_upload.get_worker_id(), 'outcome': outcome,
    }) or 0.0


class TestDrainDirectories(unittest.IsolatedAsyncioTestCase):

    async def test_bulk_upload_rotates_between_targets(self) -> None:
        descriptor_a: scrape_upload.AssetDescriptor = _descriptor()
        descriptor_b: scrape_upload.AssetDescriptor = _other_descriptor()

        fake: FakeBulkExchange = FakeBulkExchange()

        with (
            tempfile.TemporaryDirectory() as dir_a,
            tempfile.TemporaryDirectory() as dir_b,
            fake.patched(),
        ):
            fm_a: AssetFileManagement = AssetFileManagement(
                dir_a,
                prefix_rankings=descriptor_a.prefix_rankings,
            )
            fm_b: AssetFileManagement = AssetFileManagement(
                dir_b,
                prefix_rankings=descriptor_b.prefix_rankings,
            )
            await fm_a.write_file(
                'asset-a1.json.br',
                {'id': 'a1', 'url': 'https://scrape.exchange/a1'},
            )
            await fm_a.write_file(
                'asset-a2.json.br',
                {'id': 'a2', 'url': 'https://scrape.exchange/a2'},
            )
            await fm_b.write_file(
                'other-b1.json.br',
                {'id': 'b1', 'url': 'https://scrape.exchange/b1'},
            )

            await scrape_upload.drain_targets_round_robin(
                settings=_settings(bulk_batch_size=1),
                targets=[
                    scrape_upload.AssetUploadTarget(
                        descriptor=descriptor_a,
                        fm=fm_a,
                        validator=_validator(),
                    ),
                    scrape_upload.AssetUploadTarget(
                        descriptor=descriptor_b,
                        fm=fm_b,
                        validator=_validator(),
                    ),
                ],
                client=object(),
            )

        self.assertEqual(
            [
                (config.platform, config.entity)
                for config, _b, _r in fake.posts
            ],
            [
                ('example', 'thing'),
                ('other', 'item'),
                ('example', 'thing'),
            ],
        )

    async def test_bulk_upload_moves_each_directory_file(
        self,
    ) -> None:
        descriptor: scrape_upload.AssetDescriptor = _descriptor()

        fake: FakeBulkExchange = FakeBulkExchange()

        with (
            tempfile.TemporaryDirectory() as dir_a,
            tempfile.TemporaryDirectory() as dir_b,
            fake.patched(),
        ):
            fm_a: AssetFileManagement = AssetFileManagement(
                dir_a,
                prefix_rankings=descriptor.prefix_rankings,
            )
            fm_b: AssetFileManagement = AssetFileManagement(
                dir_b,
                prefix_rankings=descriptor.prefix_rankings,
            )
            await fm_a.write_file(
                'asset-a.json.br',
                {'id': 'a', 'url': 'https://scrape.exchange/a'},
            )
            await fm_b.write_file(
                'asset-b.json.br',
                {'id': 'b', 'url': 'https://scrape.exchange/b'},
            )

            await asyncio.gather(
                scrape_upload.drain_bulk_directory(
                    settings=_settings(),
                    descriptor=descriptor,
                    client=object(),
                    fm=fm_a,
                    validator=_validator(),
                ),
                scrape_upload.drain_bulk_directory(
                    settings=_settings(),
                    descriptor=descriptor,
                    client=object(),
                    fm=fm_b,
                    validator=_validator(),
                ),
            )

            self.assertTrue(
                (Path(dir_a) / 'uploaded' / 'asset-a.json.br').exists(),
            )
            self.assertTrue(
                (Path(dir_b) / 'uploaded' / 'asset-b.json.br').exists(),
            )

    async def test_background_enqueue_uses_source_file_manager(
        self,
    ) -> None:
        descriptor: scrape_upload.AssetDescriptor = _descriptor()
        calls: list[dict] = []

        class FakeClient:
            def enqueue_upload(self, *args, **kwargs) -> bool:
                del args
                calls.append(kwargs)
                return True

        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(
                tmp,
                prefix_rankings=descriptor.prefix_rankings,
            )
            await fm.write_file(
                'asset-a.json.br',
                {'id': 'a', 'url': 'https://scrape.exchange/a'},
            )

            await scrape_upload.drain_background_directory(
                settings=_settings(upload_mode='background'),
                descriptor=descriptor,
                client=FakeClient(),
                fm=fm,
                validator=_validator(),
            )

        self.assertEqual(len(calls), 1)
        self.assertIs(calls[0]['file_manager'], fm)
        self.assertEqual(calls[0]['filename'], 'asset-a.json.br')
        self.assertEqual(calls[0]['platform'], 'example')
        self.assertEqual(calls[0]['entity'], 'thing')
        self.assertEqual(calls[0]['json']['platform'], 'example')
        self.assertEqual(calls[0]['json']['entity'], 'thing')


class TestOverlappingBulkUpload(unittest.IsolatedAsyncioTestCase):

    async def _write(
        self, fm: AssetFileManagement, *ids: str,
    ) -> None:
        for asset_id in ids:
            await fm.write_file(
                f'asset-{asset_id}.json.br',
                {'id': asset_id, 'url': f'https://scrape.exchange/{asset_id}'},
            )

    def _target(
        self, fm: AssetFileManagement,
        descriptor: scrape_upload.AssetDescriptor | None = None,
    ) -> scrape_upload.AssetUploadTarget:
        return scrape_upload.AssetUploadTarget(
            descriptor=descriptor or _descriptor(), fm=fm,
            validator=_validator(),
        )

    async def test_posts_next_batch_before_first_finalizes(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b', 'c')
            drain = asyncio.create_task(
                scrape_upload.drain_targets_round_robin(
                    settings=_settings(
                        bulk_batch_size=1, max_active_bulk_jobs=2,
                    ),
                    targets=[self._target(fm)], client=object(),
                ),
            )
            for _ in range(50):
                await asyncio.sleep(0.01)
                if len(fake.posts) >= 2:
                    break
            self.assertEqual(len(fake.posts), 2)
            self.assertEqual(fake.finalized, [])
            fake.release.set()
            await asyncio.wait_for(drain, 5)

        self.assertEqual(len(fake.posts), 3)
        self.assertLessEqual(fake.max_in_finalize, 2)

    async def test_cap_does_not_block_other_target(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with (
            tempfile.TemporaryDirectory() as dir_a,
            tempfile.TemporaryDirectory() as dir_b,
            fake.patched(),
        ):
            fm_a = AssetFileManagement(
                dir_a, prefix_rankings=_descriptor().prefix_rankings,
            )
            fm_b = AssetFileManagement(
                dir_b, prefix_rankings=_other_descriptor().prefix_rankings,
            )
            await self._write(fm_a, 'a1', 'a2', 'a3')
            await fm_b.write_file(
                'other-b1.json.br',
                {'id': 'b1', 'url': 'https://scrape.exchange/b1'},
            )
            drain = asyncio.create_task(
                scrape_upload.drain_targets_round_robin(
                    settings=_settings(
                        bulk_batch_size=1, max_active_bulk_jobs=1,
                    ),
                    targets=[
                        self._target(fm_a),
                        self._target(fm_b, _other_descriptor()),
                    ],
                    client=object(),
                ),
            )
            for _ in range(50):
                await asyncio.sleep(0.01)
                if len(fake.posts) >= 2:
                    break
            entities: list[str] = [c.entity for c, _b, _r in fake.posts]
            self.assertEqual(sorted(entities), ['item', 'thing'])
            fake.release.set()
            await asyncio.wait_for(drain, 5)

    async def test_prefetch_gets_window_of_upcoming_names(self) -> None:
        calls: list[tuple[list[str], list[str]]] = []

        class SpyProcessor(scrape_upload.AssetProcessor):
            async def prefetch(
                self,
                filenames: list[str],
                upcoming: list[str],
                context: scrape_upload.AssetProcessingContext,
            ) -> None:
                calls.append((list(filenames), list(upcoming)))

        fake: FakeBulkExchange = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b', 'c', 'd')
            target = scrape_upload.AssetUploadTarget(
                descriptor=_descriptor(), fm=fm, validator=_validator(),
                processor=SpyProcessor(),
            )
            await scrape_upload.drain_bulk_target_once(
                settings=_settings(
                    bulk_batch_size=3, scrape_upload_concurrency=1,
                ),
                target=target, client=object(),
            )
            await asyncio.gather(*target.upload.in_flight_jobs)

        self.assertTrue(calls)
        first_names, first_upcoming = calls[0]
        self.assertEqual(len(first_names), 1)
        # The window covers the rest of the batch, not just this chunk.
        self.assertEqual(len(first_names) + len(first_upcoming), 3)

    async def test_in_flight_files_not_resent(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a')
            target = self._target(fm)
            settings = _settings(max_active_bulk_jobs=3)
            first: int = await scrape_upload.drain_bulk_target_once(
                settings=settings, target=target, client=object(),
            )
            # Same file rewritten while its batch is in flight.
            await self._write(fm, 'a')
            for _ in range(3):
                await scrape_upload.drain_bulk_target_once(
                    settings=settings, target=target, client=object(),
                )
            fake.release.set()
            await asyncio.gather(*target.upload.in_flight_jobs)

        self.assertEqual(first, 1)
        self.assertEqual(len(fake.posts), 1)

    async def test_finalize_error_counts_and_releases(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        fake.finalize_error = RuntimeError('boom')
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a')
            target = self._target(fm)
            before: float = _batch_count('finalize_error')
            with self.assertLogs(level='ERROR'):
                await scrape_upload.drain_bulk_target_once(
                    settings=_settings(), target=target, client=object(),
                )
                await asyncio.gather(
                    *target.upload.in_flight_jobs, return_exceptions=True,
                )
                await asyncio.sleep(0)

            self.assertEqual(_batch_count('finalize_error') - before, 1)
            self.assertEqual(target.upload.in_flight_jobs, set())
            self.assertEqual(target.upload.in_flight_files, set())
            fake.finalize_error = None
            await scrape_upload.drain_targets_round_robin(
                settings=_settings(), targets=[target], client=object(),
                resume_bulk=False,
            )

        self.assertEqual(len(fake.posts), 2)

    async def test_waits_for_finalize_instead_of_spinning(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b')
            target = self._target(fm)
            calls: int = 0
            real = scrape_upload.drain_bulk_target_once

            async def counting(**kwargs: object) -> int:
                nonlocal calls
                calls += 1
                return await real(**kwargs)

            with patch.object(
                scrape_upload, 'drain_bulk_target_once', counting,
            ):
                drain = asyncio.create_task(
                    scrape_upload.drain_targets_round_robin(
                        settings=_settings(
                            bulk_batch_size=1, max_active_bulk_jobs=1,
                        ),
                        targets=[target], client=object(),
                    ),
                )
                await asyncio.sleep(0.2)
                calls_while_blocked: int = calls
                fake.release.set()
                await asyncio.wait_for(drain, 5)

        self.assertLessEqual(calls_while_blocked, 3)

    async def test_batch_overflow_keeps_remaining_names(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b', 'c', 'd', 'e')
            await scrape_upload.drain_targets_round_robin(
                settings=_settings(
                    bulk_batch_size=2, scrape_upload_concurrency=4,
                ),
                targets=[self._target(fm)], client=object(),
            )

        sent: list[str] = sorted(
            cid for _c, _b, records in fake.posts for cid, _f in records
        )
        self.assertEqual(sent, ['a', 'b', 'c', 'd', 'e'])

    async def test_vanished_file_is_skipped_quietly(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b')
            target = self._target(fm)
            # Prime the listing, then remove one listed file.
            names: list[str] = await scrape_upload._next_upload_names(
                target, 10,
            )
            target.upload.pending.extendleft(reversed(names))
            os.remove(os.path.join(tmp, 'asset-a.json.br'))
            with self.assertNoLogs(level='WARNING'):
                await scrape_upload.drain_targets_round_robin(
                    settings=_settings(), targets=[target],
                    client=object(), resume_bulk=False,
                )

        sent: list[str] = [
            cid for _c, _b, records in fake.posts for cid, _f in records
        ]
        self.assertEqual(sent, ['b'])

    async def test_post_exception_leaves_nothing_in_flight(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        fake.post_error = RuntimeError('network')
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a')
            target = self._target(fm)
            with self.assertRaises(RuntimeError):
                await scrape_upload.drain_bulk_target_once(
                    settings=_settings(), target=target, client=object(),
                )

        self.assertEqual(target.upload.in_flight_jobs, set())
        self.assertEqual(target.upload.in_flight_files, set())

    async def test_cap_reached_without_blocking_or_resume(self) -> None:
        self.assertFalse(hasattr(scrape_upload, 'reserve_bulk_upload_slot'))
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b', 'c', 'd')
            real_post = fake.post

            async def post_with_state(
                batch_buf: bytes, batch_records: list[tuple[str, str]],
                config: object, client: object, fm: AssetFileManagement,
                companions: dict[str, list[str]] | None = None,
                identities: dict[str, FileIdentity] | None = None,
            ) -> tuple[str, str, BulkBatchOutcome | None]:
                result = await real_post(
                    batch_buf, batch_records, config, client, fm,
                    companions, identities,
                )
                await write_bulk_state(fm, BulkUploadState(
                    job_id=result[0], batch_id=result[1],
                    schema_owner='owner', schema_version='1.0.0',
                    platform='example', entity='thing',
                    upload_filename='x', batch_records=batch_records,
                ))
                return result

            resume: AsyncMock = AsyncMock()
            with (
                patch(
                    'tools.scrape_upload.post_prepared_bulk_batch',
                    side_effect=post_with_state,
                ),
                patch(
                    'tools.scrape_upload.resume_pending_bulk_uploads',
                    resume,
                ),
            ):
                drain = asyncio.create_task(
                    scrape_upload.drain_targets_round_robin(
                        settings=_settings(
                            bulk_batch_size=1, max_active_bulk_jobs=3,
                        ),
                        targets=[self._target(fm)], client=object(),
                        resume_bulk=False,
                    ),
                )
                for _ in range(50):
                    await asyncio.sleep(0.01)
                    if len(fake.posts) >= 3:
                        break
                self.assertEqual(len(fake.posts), 3)
                await asyncio.sleep(0.05)
                self.assertEqual(len(fake.posts), 3)
                resume.assert_not_called()
                fake.release.set()
                await asyncio.wait_for(drain, 5)

        self.assertEqual(len(fake.posts), 4)
        resume.assert_not_called()

    async def test_every_record_posted_exactly_once(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b', 'c', 'd', 'e')
            await asyncio.wait_for(
                scrape_upload.drain_targets_round_robin(
                    settings=_settings(
                        bulk_batch_size=50, scrape_upload_concurrency=2,
                    ),
                    targets=[self._target(fm)], client=object(),
                ),
                5,
            )

        sent: list[str] = sorted(
            cid for _c, _b, records in fake.posts for cid, _f in records
        )
        self.assertEqual(sent, ['a', 'b', 'c', 'd', 'e'])


    async def test_publish_pending_counts_sets_gauge(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b')
            Path(tmp, 'asset-c.json.br.invalid').write_text('x')
            with self.assertLogs(level='INFO') as logs:
                await scrape_upload.publish_pending_counts(
                    [self._target(fm)],
                )

        records: list[logging.LogRecord] = [
            record for record in logs.records
            if record.getMessage() == 'Files pending upload'
        ]
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].levelno, logging.INFO)
        self.assertEqual(records[0].platform, 'example')
        self.assertEqual(records[0].entity, 'thing')
        self.assertEqual(records[0].count, 2)

        value: float | None = REGISTRY.get_sample_value(
            'files_pending_upload', {
                'platform': 'example', 'scraper': scrape_upload.SCRAPER_LABEL,
                'entity': 'thing', 'worker_id': scrape_upload.get_worker_id(),
            },
        )
        self.assertEqual(value, 2.0)

    async def test_oldest_age_gauge(self) -> None:
        def age() -> float:
            return REGISTRY.get_sample_value(
                'oldest_pending_file_age_seconds', {
                    'platform': 'example', 'entity': 'thing',
                    'scraper': scrape_upload.SCRAPER_LABEL,
                    'worker_id': scrape_upload.get_worker_id(),
                },
            )

        with tempfile.TemporaryDirectory() as tmp:
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b')
            old: float = datetime.now(UTC).timestamp() - 7200
            os.utime(Path(tmp, 'asset-a.json.br'), (old, old))
            await scrape_upload.publish_pending_counts([self._target(fm)])
            self.assertAlmostEqual(age(), 7200, delta=10)
            Path(tmp, 'asset-a.json.br').unlink()
            Path(tmp, 'asset-b.json.br').unlink()
            await scrape_upload.publish_pending_counts([self._target(fm)])
            self.assertEqual(age(), 0)

    async def test_drain_in_flight_cancels_after_timeout(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a')
            target = self._target(fm)
            await scrape_upload.drain_bulk_target_once(
                settings=_settings(), target=target, client=object(),
            )
            tasks: set[asyncio.Task] = set(target.upload.in_flight_jobs)
            await scrape_upload.drain_in_flight([target], 0.05)

            self.assertTrue(all(task.done() for task in tasks))
            self.assertTrue(all(task.cancelled() for task in tasks))
            self.assertIsNone(target.upload.listing)
            # The file is still on disk for the resume / next run.
            self.assertTrue(Path(tmp, 'asset-a.json.br').exists())

    async def test_drain_in_flight_waits_for_quick_jobs(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a')
            target = self._target(fm)
            await scrape_upload.drain_bulk_target_once(
                settings=_settings(), target=target, client=object(),
            )
            await scrape_upload.drain_in_flight([target], 5.0)

        self.assertEqual(fake.finalized, ['job1'])

    async def test_orphaned_jobs_bounded_then_resumed(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        fake.write_state = True
        fake.finalize_status = 'progress_failed'
        posts_at_resume: list[int] = []

        async def resume(
            fm: AssetFileManagement, *args: object, **kwargs: object,
        ) -> None:
            posts_at_resume.append(len(fake.posts))
            for state in list_bulk_states(fm):
                await delete_bulk_state(fm, state.job_id)

        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b', 'c', 'd', 'e', 'f')
            target = self._target(fm)
            with (
                patch(
                    'tools.scrape_upload.resume_pending_bulk_uploads',
                    side_effect=resume,
                ),
                self.assertLogs(level='WARNING') as logs,
            ):
                await asyncio.wait_for(
                    scrape_upload.drain_targets_round_robin(
                        settings=_settings(
                            bulk_batch_size=1, max_active_bulk_jobs=2,
                        ),
                        targets=[target], client=object(),
                        resume_bulk=False,
                    ),
                    5,
                )
            orphans: int = len(list_bulk_states(fm))

        # Two POSTs fill the cap; their state files stay behind, so
        # one resume runs; after it two more POSTs fill the cap again
        # and the drain ends instead of re-posting forever.
        self.assertEqual(posts_at_resume, [2])
        self.assertIn(
            'Orphaned bulk jobs reached the cap; resuming them',
            [record.getMessage() for record in logs.records],
        )
        self.assertEqual(len(fake.posts), 4)
        self.assertEqual(orphans, 2)
        self.assertEqual(target.upload.in_flight_jobs, set())
        self.assertEqual(target.upload.in_flight_job_ids, {})

    async def test_later_orphans_recover_after_cooldown(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        fake.write_state = True
        fake.finalize_status = 'progress_failed'

        async def resume(
            fm: AssetFileManagement, *args: object, **kwargs: object,
        ) -> None:
            for state in list_bulk_states(fm):
                await delete_bulk_state(fm, state.job_id)

        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm: AssetFileManagement = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a', 'b', 'c', 'd')
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            settings: scrape_upload.ScrapeUploadSettings = _settings(
                bulk_batch_size=1, max_active_bulk_jobs=2,
            )
            with (
                patch(
                    'tools.scrape_upload.resume_pending_bulk_uploads',
                    side_effect=resume,
                ),
                patch(
                    'tools.scrape_upload.monotonic',
                    return_value=100.0, create=True,
                ) as clock,
            ):
                await asyncio.wait_for(
                    scrape_upload.drain_targets_round_robin(
                        settings=settings, targets=[target],
                        client=object(), resume_bulk=False,
                    ), 5,
                )
                self.assertEqual(len(list_bulk_states(fm)), 2)
                # The same drain's target must recover later disconnects.
                clock.return_value = 1000.0
                await scrape_upload.drain_bulk_target_once(
                    settings=settings, target=target, client=object(),
                )
                tasks: set[asyncio.Task] = set(
                    target.upload.in_flight_jobs,
                )
                if tasks:
                    await asyncio.gather(*tasks)
                self.assertEqual(list_bulk_states(fm), [])
                fake.finalize_status = 'completed'
                await scrape_upload.drain_bulk_target_once(
                    settings=settings, target=target, client=object(),
                )
                await asyncio.gather(*target.upload.in_flight_jobs)
                self.assertTrue(fake.finalized)
            await scrape_upload.drain_in_flight([target], 5)

    async def test_failed_recovery_retries_after_cooldown(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        fake.write_state = True
        fake.finalize_status = 'progress_failed'
        fail_recovery: bool = True

        async def resume(
            fm: AssetFileManagement, *args: object, **kwargs: object,
        ) -> None:
            if fail_recovery:
                raise OSError('Recovery temporarily unavailable')
            for state in list_bulk_states(fm):
                await delete_bulk_state(fm, state.job_id)

        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm: AssetFileManagement = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a')
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            settings: scrape_upload.ScrapeUploadSettings = _settings(
                bulk_batch_size=1, max_active_bulk_jobs=1,
            )
            with (
                patch(
                    'tools.scrape_upload.resume_pending_bulk_uploads',
                    side_effect=resume,
                ),
                patch(
                    'tools.scrape_upload.monotonic', return_value=100.0,
                ) as clock,
            ):
                with self.assertLogs(level='ERROR'):
                    await asyncio.wait_for(
                        scrape_upload.drain_targets_round_robin(
                            settings=settings, targets=[target],
                            client=object(), resume_bulk=False,
                        ), 5,
                    )
                self.assertEqual(len(list_bulk_states(fm)), 1)
                fail_recovery = False
                # A new drain must respect the previous attempt's cooldown.
                await scrape_upload.drain_targets_round_robin(
                    settings=settings, targets=[target], client=object(),
                    resume_bulk=False,
                )
                self.assertEqual(len(list_bulk_states(fm)), 1)
                clock.return_value = 1000.0
                await scrape_upload.drain_bulk_target_once(
                    settings=settings, target=target, client=object(),
                )
                await asyncio.gather(*target.upload.in_flight_jobs)
                self.assertEqual(list_bulk_states(fm), [])
            await scrape_upload.drain_in_flight([target], 5)

    async def test_idle_target_scans_once_per_call(self) -> None:
        calls: int = 0
        real = scrape_upload.StreamingListing.next_chunk

        async def counting(
            listing: scrape_upload.StreamingListing,
        ) -> tuple[list[str], bool]:
            nonlocal calls
            calls += 1
            return await real(listing)

        with tempfile.TemporaryDirectory() as tmp:
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            target = self._target(fm)
            with patch.object(
                scrape_upload.StreamingListing, 'next_chunk', counting,
            ):
                posted: int = await scrape_upload.drain_bulk_target_once(
                    settings=_settings(), target=target, client=object(),
                )
            target.upload.listing.close()

        self.assertEqual(posted, 0)
        self.assertEqual(calls, 1)

    async def test_round_robin_repolls_while_job_hangs(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a')
            calls: int = 0
            real = scrape_upload.drain_bulk_target_once

            async def counting(**kwargs: object) -> int:
                nonlocal calls
                calls += 1
                return await real(**kwargs)

            with (
                patch.object(
                    scrape_upload, 'drain_bulk_target_once', counting,
                ),
                patch.object(
                    scrape_upload, 'ROUND_ROBIN_POLL_SECONDS', 0.02,
                    create=True,
                ),
            ):
                drain = asyncio.create_task(
                    scrape_upload.drain_targets_round_robin(
                        settings=_settings(max_active_bulk_jobs=1),
                        targets=[self._target(fm)], client=object(),
                        resume_bulk=False,
                    ),
                )
                await asyncio.sleep(0.3)
                calls_while_hung: int = calls
                fake.release.set()
                await asyncio.wait_for(drain, 5)

        self.assertGreaterEqual(calls_while_hung, 4)

    async def test_post_error_outcome_is_not_progress(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        fake.post_outcome = BulkBatchOutcome(
            status='post_rejected', job_id=None,
            success=0, failed=0, missing=0,
        )
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a')
            target = self._target(fm)
            before: float = _batch_count('post_rejected')
            posted: int = await scrape_upload.drain_bulk_target_once(
                settings=_settings(), target=target, client=object(),
            )
            await asyncio.wait_for(
                scrape_upload.drain_targets_round_robin(
                    settings=_settings(), targets=[target],
                    client=object(), resume_bulk=False,
                ),
                2,
            )

        self.assertEqual(posted, 0)
        self.assertEqual(_batch_count('post_rejected') - before, 2)
        self.assertEqual(len(fake.posts), 2)

    async def test_drain_terminates_when_no_file_prepares(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            for asset_id in ('x', 'y', 'z'):
                # Schema-invalid: no 'url'.
                await fm.write_file(
                    f'asset-{asset_id}.json.br', {'id': asset_id},
                )
            with self.assertLogs(level='WARNING'):
                await asyncio.wait_for(
                    scrape_upload.drain_targets_round_robin(
                        settings=_settings(bulk_batch_size=1),
                        targets=[self._target(fm)], client=object(),
                    ),
                    5,
                )

        self.assertEqual(fake.posts, [])

    async def test_drain_in_flight_closes_all_listings_on_error(
        self,
    ) -> None:
        with (
            tempfile.TemporaryDirectory() as dir_a,
            tempfile.TemporaryDirectory() as dir_b,
        ):
            target_a = self._target(AssetFileManagement(dir_a))
            target_b = self._target(AssetFileManagement(dir_b))
            broken: MagicMock = MagicMock()
            broken.close.side_effect = OSError('close failed')
            healthy: MagicMock = MagicMock()
            target_a.upload.listing = broken
            target_b.upload.listing = healthy
            with self.assertLogs(level='WARNING'):
                await scrape_upload.drain_in_flight(
                    [target_a, target_b], 0.1,
                )

        healthy.close.assert_called_once()
        self.assertIsNone(target_a.upload.listing)
        self.assertIsNone(target_b.upload.listing)


class TestShutdown(unittest.IsolatedAsyncioTestCase):

    async def test_sigterm_cancels_run_and_drains_clamped(self) -> None:
        loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
        handlers: dict[int, object] = {}
        entered: asyncio.Event = asyncio.Event()

        async def block(**kwargs: object) -> None:
            entered.set()
            await asyncio.Event().wait()

        client: SimpleNamespace = SimpleNamespace(aclose=AsyncMock())
        drain: AsyncMock = AsyncMock()
        settings: SimpleNamespace = _settings(
            api_key_id='id', api_key_secret='secret', metrics_port=0,
            pending_count_interval_seconds=600.0,
            background_drain_timeout_seconds=300.0,
            scrape_upload_watch=False,
        )
        with (
            patch.object(
                loop, 'add_signal_handler',
                side_effect=lambda sig, cb: handlers.update({sig: cb}),
            ),
            patch.object(loop, 'remove_signal_handler'),
            patch.object(scrape_upload, 'configure_logging'),
            patch.object(scrape_upload, 'start_metrics_server'),
            patch.object(
                scrape_upload.ExchangeClient, 'setup',
                AsyncMock(return_value=client),
            ),
            patch.object(
                scrape_upload, 'build_upload_targets',
                AsyncMock(return_value=['t']),
            ),
            patch.object(scrape_upload, 'pending_count_loop', AsyncMock()),
            patch.object(
                scrape_upload, 'rejected_purge_loop', AsyncMock(),
            ),
            patch.object(scrape_upload, 'drain_targets_round_robin', block),
            patch.object(scrape_upload, 'take_poll_baseline', MagicMock(
                return_value=[],
            )),
            patch.object(scrape_upload, 'drain_in_flight', drain),
        ):
            task: asyncio.Task = asyncio.create_task(
                scrape_upload.run(settings),
            )
            await asyncio.wait_for(entered.wait(), 1)
            self.assertIn(signal.SIGINT, handlers)
            handlers[signal.SIGTERM]()
            with self.assertRaises(asyncio.CancelledError):
                await task

        drain.assert_awaited_once_with(
            ['t'], scrape_upload.BULK_SHUTDOWN_DRAIN_SECONDS,
        )
        self.assertEqual(scrape_upload.BULK_SHUTDOWN_DRAIN_SECONDS, 45.0)
        client.aclose.assert_awaited_once()

    def test_main_exits_cleanly_when_cancelled(self) -> None:
        async def cancelled(settings: object) -> None:
            raise asyncio.CancelledError()

        with (
            patch.object(scrape_upload, 'ScrapeUploadSettings'),
            patch.object(scrape_upload, 'run', cancelled),
            self.assertLogs(level='INFO') as logs,
        ):
            self.assertIsNone(scrape_upload.main())

        self.assertIn(
            'scrape_upload stopped by signal',
            [record.getMessage() for record in logs.records],
        )


class TestOrphanMaxAge(unittest.IsolatedAsyncioTestCase):

    async def _write_state(
        self, fm: AssetFileManagement, job_id: str, age: timedelta,
    ) -> None:
        created_at: datetime = datetime.now(UTC) - age
        await write_bulk_state(fm, BulkUploadState(
            job_id=job_id, batch_id=f'batch-{job_id}',
            schema_owner='owner', schema_version='1.0.0',
            platform='example', entity='thing',
            upload_filename=f'{job_id}.jsonl',
            created_at=created_at.isoformat(),
        ))

    def _target(
        self, fm: AssetFileManagement,
    ) -> scrape_upload.AssetUploadTarget:
        return scrape_upload.AssetUploadTarget(
            descriptor=_descriptor(), fm=fm, validator=_validator(),
        )

    async def test_expired_orphans_discarded_and_not_counted(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write_state(fm, 'old1', timedelta(hours=4))
            await self._write_state(fm, 'old2', timedelta(hours=26))
            await self._write_state(fm, 'young', timedelta(hours=2))
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            with self.assertLogs(level='WARNING') as logs:
                orphans: int = await scrape_upload._orphaned_job_count(
                    _settings(), target,
                )
            remaining: list[str] = [
                state.job_id for state in list_bulk_states(fm)
            ]
        self.assertEqual(orphans, 1)
        self.assertEqual(remaining, ['young'])
        self.assertEqual(
            sum('expired orphaned' in line for line in logs.output), 2,
        )

    async def test_max_age_follows_setting(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write_state(fm, 'job', timedelta(hours=2))
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            orphans: int = await scrape_upload._orphaned_job_count(
                _settings(bulk_orphan_max_age_hours=1.0), target,
            )
            remaining: list[BulkUploadState] = list_bulk_states(fm)
        self.assertEqual(orphans, 0)
        self.assertEqual(remaining, [])

    async def test_owned_job_never_discarded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write_state(fm, 'owned', timedelta(hours=5))
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            task: asyncio.Task = asyncio.create_task(asyncio.sleep(0))
            target.upload.in_flight_job_ids[task] = 'owned'
            orphans: int = await scrape_upload._orphaned_job_count(
                _settings(), target,
            )
            remaining: int = len(list_bulk_states(fm))
            await task
        self.assertEqual(orphans, 0)
        self.assertEqual(remaining, 1)

    async def test_state_files_are_read_off_the_event_loop(self) -> None:
        threads: list[int] = []

        def listing(_fm: AssetFileManagement) -> list[BulkUploadState]:
            threads.append(threading.get_ident())
            return []

        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            with (
                patch.object(scrape_upload, 'list_bulk_states', listing),
                patch.object(bulk_upload, 'list_bulk_states', listing),
            ):
                await scrape_upload._orphaned_job_count(
                    _settings(), self._target(fm),
                )
                await bulk_upload.resume_pending_bulk_uploads(
                    fm, MagicMock(), 'https://scrape.exchange',
                    max_age=timedelta(hours=1),
                )
        self.assertEqual(len(threads), 2)
        self.assertNotIn(threading.get_ident(), threads)

    async def test_job_finished_during_listing_is_not_an_orphan(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            await self._write_state(fm, 'done', timedelta(0))
            states: list[BulkUploadState] = list_bulk_states(fm)
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            task: asyncio.Task = asyncio.create_task(asyncio.sleep(0))
            target.upload.in_flight_job_ids[task] = 'done'

            def listing(_fm: AssetFileManagement) -> list[BulkUploadState]:
                if not target.upload.in_flight_job_ids:
                    return []
                target.upload.in_flight_job_ids.clear()
                return states

            with patch.object(scrape_upload, 'list_bulk_states', listing):
                self.assertEqual(await scrape_upload._orphaned_job_count(
                    _settings(), target,
                ), 0)
            await task

    async def test_expired_orphans_free_cap_for_new_batch(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm: AssetFileManagement = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await fm.write_file(
                'asset-a.json.br',
                {'id': 'a', 'url': 'https://scrape.exchange/a'},
            )
            await self._write_state(fm, 'old1', timedelta(hours=4))
            await self._write_state(fm, 'old2', timedelta(hours=4))
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            with self.assertLogs(level='WARNING'):
                posted: int = await scrape_upload.drain_bulk_target_once(
                    settings=_settings(max_active_bulk_jobs=2),
                    target=target, client=object(),
                )
            self.assertEqual(posted, 1)
            self.assertEqual(target.upload.resume_task, None)
            fake.release.set()
            await scrape_upload.drain_in_flight([target], 5)

    async def test_resume_passes_orphan_max_age(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            with patch(
                'tools.scrape_upload.resume_pending_bulk_uploads',
                new_callable=AsyncMock,
            ) as resume:
                await scrape_upload.resume_bulk_target(
                    settings=_settings(bulk_orphan_max_age_hours=3.0),
                    target=target, client=object(),
                )
        self.assertEqual(
            resume.await_args.kwargs['max_age'], timedelta(hours=3),
        )

    def test_bulk_state_is_stale_honours_max_age(self) -> None:
        now: datetime = datetime(2026, 10, 18, 12, 0, tzinfo=UTC)
        state: BulkUploadState = BulkUploadState(
            job_id='job', batch_id='batch', schema_owner='owner',
            schema_version='1.0.0', platform='example', entity='thing',
            upload_filename='job.jsonl',
            created_at=(now - timedelta(hours=4)).isoformat(),
        )
        self.assertTrue(bulk_state_is_stale(
            state, now=now, max_age=timedelta(hours=3),
        ))
        self.assertFalse(bulk_state_is_stale(
            state, now=now, max_age=timedelta(hours=5),
        ))
        state.created_at = ''
        self.assertFalse(bulk_state_is_stale(
            state, now=now, max_age=timedelta(seconds=1),
        ))


class RejectedPurgeTest(unittest.IsolatedAsyncioTestCase):
    '''rejected/ is purged after its retention period.'''

    def test_default_retention_is_three_days(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            settings = scrape_upload.ScrapeUploadSettings(_env_file=None)
        self.assertEqual(settings.rejected_retention_days, 3)

    def test_retention_is_configurable(self) -> None:
        with patch.dict(
            os.environ, {'REJECTED_RETENTION_DAYS': '5'}, clear=True,
        ):
            settings = scrape_upload.ScrapeUploadSettings(_env_file=None)
        self.assertEqual(settings.rejected_retention_days, 5)

    def _target(self, base: str) -> Any:
        fm: MagicMock = MagicMock()
        fm.base_dir = Path(base)
        return SimpleNamespace(fm=fm)

    async def test_one_iteration_purges_every_target(self) -> None:
        targets: list[Any] = [
            self._target('/data/a'), self._target('/data/b'),
        ]
        with patch.object(
            scrape_upload.time, 'time', return_value=1_000_000.0,
        ), patch.object(
            scrape_upload.asyncio, 'sleep',
            side_effect=asyncio.CancelledError,
        ):
            with self.assertRaises(asyncio.CancelledError):
                await scrape_upload.rejected_purge_loop(
                    targets, 3 * 86400,
                )

        target: Any
        for target in targets:
            target.fm.purge_rejected.assert_called_once_with(
                3 * 86400, 1_000_000.0)

    async def test_one_failing_target_does_not_stop_the_others(
        self,
    ) -> None:
        targets: list[Any] = [
            self._target('/data/a'), self._target('/data/b'),
        ]
        targets[0].fm.purge_rejected.side_effect = OSError('nope')
        with patch.object(
            scrape_upload.asyncio, 'sleep',
            side_effect=asyncio.CancelledError,
        ):
            with self.assertRaises(asyncio.CancelledError):
                await scrape_upload.rejected_purge_loop(targets, 86400)

        targets[1].fm.purge_rejected.assert_called_once()


class TestYouTubeUploadState(unittest.IsolatedAsyncioTestCase):
    '''The uploader records and checks upload state through the
    video scrape queue (design 5.2 and 5.5).'''

    def _state(self, queue: object) -> object:
        return scrape_upload.YouTubeVideoProcessorState(
            creator_map=object(),
            scrape_queue=queue,
        )

    def _context(self, state: object, fm: object) -> object:
        return scrape_upload.AssetProcessingContext(
            settings=_settings(),
            client=object(),
            fm=fm,
            descriptor=scrape_upload.descriptor_for('youtube', 'video'),
            state=state,
        )

    async def test_youtube_marks_success_ids_once_per_batch(self) -> None:
        marked: list[list[str]] = []

        class FakeQueue:
            async def mark_uploaded(self, ids: list[str]) -> None:
                marked.append(list(ids))

        context = self._context(self._state(FakeQueue()), object())
        await scrape_upload.YouTubeVideoProcessor().on_success_ids(
            ['b', 'a'], context,
        )
        self.assertEqual(marked, [['b', 'a']])

    async def test_no_mark_when_batch_not_successful(self) -> None:
        calls: list[list[str]] = []

        async def on_ids(ids: list[str]) -> None:
            calls.append(ids)

        outcome: bulk_upload.BulkBatchOutcome = (
            bulk_upload.BulkBatchOutcome(
                status='completed', job_id='j', success=0, failed=1,
                missing=0,
            )
        )
        await exchange_upload.emit_bulk_batch_metrics(
            outcome,
            platform='youtube',
            scraper='upload',
            entity='video',
            batches_counter=scrape_upload.METRIC_UPLOAD_BATCHES,
            uploaded_counter=scrape_upload.METRIC_BACKGROUND_UPLOADS,
            failed_counter=scrape_upload.METRIC_UPLOADS_FAILED,
            missing_result_counter=(
                scrape_upload.METRIC_UPLOADS_MISSING_RESULT
            ),
            on_success_ids=on_ids,
        )
        self.assertEqual(calls, [])

    async def test_prepare_record_skips_uploaded_video(self) -> None:
        class FakeQueue:
            async def uploaded_many(
                self, ids: list[str],
            ) -> dict[str, bool]:
                return {video_id: True for video_id in ids}

        with tempfile.TemporaryDirectory() as tmp:
            descriptor = scrape_upload.descriptor_for(
                'youtube', 'video',
            )
            fm: AssetFileManagement = AssetFileManagement(
                tmp, prefix_rankings=descriptor.prefix_rankings,
            )
            name: str = 'youtube-video-abc.json.br'
            await fm.write_file(name, {'id': 'abc'})
            context = self._context(self._state(FakeQueue()), fm)
            record = await scrape_upload.YouTubeVideoProcessor(
            ).prepare_record(
                {},
                filename=name,
                content_id='abc',
                context=context,
            )
            self.assertIsNone(record)
            self.assertFalse((Path(tmp) / name).exists())

    def _video_context(self, queue: object) -> object:
        return self._context(self._state(queue), object())

    async def test_prefetch_one_lookup_for_window(self) -> None:
        calls: list[list[str]] = []

        class FakeQueue:
            async def uploaded_many(
                self, ids: list[str],
            ) -> dict[str, bool]:
                calls.append(list(ids))
                return {video_id: video_id == 'bbb' for video_id in ids}

        context = self._video_context(FakeQueue())
        processor = scrape_upload.YouTubeVideoProcessor()
        await processor.prefetch(
            ['video-min-aaa.json.br'],
            ['video-min-bbb.json.br', 'video-min-ccc.json.br'],
            context,
        )
        state = context.state
        self.assertFalse(await processor._is_uploaded(state, 'aaa'))
        self.assertTrue(await processor._is_uploaded(state, 'bbb'))
        self.assertFalse(await processor._is_uploaded(state, 'ccc'))
        self.assertEqual(calls, [['aaa', 'bbb', 'ccc']])

    async def test_prefetch_skipped_when_names_cached(self) -> None:
        calls: list[list[str]] = []

        class FakeQueue:
            async def uploaded_many(
                self, ids: list[str],
            ) -> dict[str, bool]:
                calls.append(list(ids))
                return {video_id: False for video_id in ids}

        context = self._video_context(FakeQueue())
        processor = scrape_upload.YouTubeVideoProcessor()
        names: list[str] = [
            'video-min-aaa.json.br', 'video-min-bbb.json.br',
        ]
        await processor.prefetch(names[:1], names[1:], context)
        await processor.prefetch(names[1:], [], context)
        self.assertEqual(len(calls), 1)

    async def test_prefetch_failure_falls_back_per_file(self) -> None:
        calls: list[list[str]] = []

        class FakeQueue:
            async def uploaded_many(
                self, ids: list[str],
            ) -> dict[str, bool]:
                calls.append(list(ids))
                if len(calls) == 1:
                    raise ConnectionError('no server')
                return {video_id: True for video_id in ids}

        metric = scrape_upload.METRIC_BACKLOG_UPLOAD_STATE_ERRORS
        before: float = metric.labels(op='lookup')._value.get()
        context = self._video_context(FakeQueue())
        processor = scrape_upload.YouTubeVideoProcessor()
        await processor.prefetch(
            ['video-min-aaa.json.br'], [], context,
        )
        self.assertTrue(
            await processor._is_uploaded(context.state, 'aaa'),
        )
        self.assertEqual(calls, [['aaa'], ['aaa']])
        self.assertEqual(
            metric.labels(op='lookup')._value.get() - before, 1,
        )

    def _name_context(
        self, names: dict[str, str | None] | None = None,
    ) -> tuple[Any, Any]:
        '''A context and its creator map, whose get_many answers from
        *names*.'''
        creator_map: Any = SimpleNamespace(
            get=AsyncMock(return_value=None),
            get_many=AsyncMock(side_effect=lambda ids: {
                i: (names or {}).get(i) for i in ids
            }),
            put=AsyncMock(),
        )
        state = scrape_upload.YouTubeVideoProcessorState(
            creator_map=creator_map, scrape_queue=None,
        )
        return self._context(state, object()), creator_map

    @staticmethod
    def _video(channel_id: str, handle: str | None = None) -> YouTubeVideo:
        video: YouTubeVideo = YouTubeVideo(video_id='dQw4w9WgXcQ')
        video.channel_id = channel_id
        video.channel_handle = handle
        return video

    async def test_names_fetched_once_for_all_records(self) -> None:
        context, creator_map = self._name_context(
            {'UCa': 'alice', 'UCb': 'bob'},
        )
        processor = scrape_upload.YouTubeVideoProcessor()
        await processor.prefetch_records(
            [
                {'channel_id': 'UCa'}, {'channel_id': 'UCb'},
                {'channel_id': 'UCa'}, {'video_id': 'x'},
                {'channel_id': ''}, {'channel_id': 5}, ['UCc'],
            ],
            context,
        )
        creator_map.get_many.assert_awaited_once_with(['UCa', 'UCb'])
        self.assertEqual(
            [
                await processor._resolve_handle(
                    self._video(channel_id), context.state,
                )
                for channel_id in ('UCa', 'UCb')
            ],
            ['alice', 'bob'],
        )
        creator_map.get.assert_not_awaited()

    async def test_no_lookup_without_channel_ids(self) -> None:
        context, creator_map = self._name_context()
        await scrape_upload.YouTubeVideoProcessor().prefetch_records(
            [{'video_id': 'x'}, []], context,
        )
        creator_map.get_many.assert_not_awaited()

    async def test_missing_name_resolved_once(self) -> None:
        context, creator_map = self._name_context()
        processor = scrape_upload.YouTubeVideoProcessor()
        await processor.prefetch_records([{'channel_id': 'UCa'}], context)
        with patch.object(
            YouTubeChannel, 'resolve_channel_id',
            new=AsyncMock(return_value='handle'),
        ) as resolve:
            for _ in range(2):
                self.assertEqual(
                    await processor._resolve_handle(
                        self._video('UCa'), context.state,
                    ),
                    'handle',
                )
        resolve.assert_awaited_once()
        creator_map.put.assert_awaited_once_with('UCa', 'handle')
        creator_map.get.assert_not_awaited()

    async def test_resolved_name_beats_concurrent_fallback(self) -> None:
        order: tuple[str, str]
        for order in (('real', 'fallback'), ('fallback', 'real')):
            with self.subTest(order=order):
                context, creator_map = self._name_context()
                processor = scrape_upload.YouTubeVideoProcessor()
                await processor.prefetch_records(
                    [{'channel_id': 'UCa'}], context,
                )
                gates: dict[str, asyncio.Event] = {
                    'real': asyncio.Event(), 'fallback': asyncio.Event(),
                }
                started: list[str] = []

                async def resolve(
                    channel_id: str, started: list[str] = started,
                    gates: dict[str, asyncio.Event] = gates,
                ) -> str | None:
                    role: str = ('real', 'fallback')[len(started)]
                    started.append(role)
                    await gates[role].wait()
                    return 'handle' if role == 'real' else None

                with patch.object(
                    YouTubeChannel, 'resolve_channel_id', new=resolve,
                ):
                    tasks: dict[str, asyncio.Task] = {
                        role: asyncio.create_task(
                            processor._resolve_handle(
                                self._video('UCa', 'other'), context.state,
                            ),
                        )
                        for role in ('real', 'fallback')
                    }
                    await asyncio.sleep(0)
                    self.assertEqual(started, ['real', 'fallback'])
                    role: str
                    for role in order:
                        gates[role].set()
                        await tasks[role]
                self.assertEqual(tasks['real'].result(), 'handle')
                self.assertEqual(
                    tasks['fallback'].result(),
                    'handle' if order[0] == 'real' else 'other',
                )
                self.assertEqual(
                    context.state.handle_cache, {'UCa': 'handle'},
                )
                self.assertEqual(
                    creator_map.put.await_args.args, ('UCa', 'handle'),
                )

    async def test_cache_replaced_each_round(self) -> None:
        names: dict[str, str | None] = {'UCa': 'old', 'UCb': 'bob'}
        context, _creator_map = self._name_context(names)
        processor = scrape_upload.YouTubeVideoProcessor()
        await processor.prefetch_records(
            [{'channel_id': 'UCa'}, {'channel_id': 'UCb'}], context,
        )
        names['UCa'] = 'new'
        await processor.prefetch_records([{'channel_id': 'UCa'}], context)
        self.assertEqual(context.state.handle_cache, {'UCa': 'new'})
        await processor.prefetch_records([{}], context)
        self.assertEqual(context.state.handle_cache, {})

    async def test_failed_name_lookup_raises_lookup_error(self) -> None:
        context, creator_map = self._name_context({'UCa': 'alice'})
        processor = scrape_upload.YouTubeVideoProcessor()
        await processor.prefetch_records([{'channel_id': 'UCa'}], context)
        creator_map.get_many.side_effect = RedisConnectionError('down')
        creator_map.get.side_effect = RedisConnectionError('down')
        context.state.uploaded_cache['x'] = False
        with self.assertRaises(scrape_upload.AssetLookupError):
            await processor.prefetch_records(
                [{'channel_id': 'UCa'}], context,
            )
        self.assertEqual(context.state.uploaded_cache, {})
        self.assertEqual(context.state.handle_cache, {})
        with self.assertRaises(scrape_upload.AssetLookupError):
            await processor._resolve_handle(
                self._video('UCa'), context.state,
            )

    async def test_failed_name_write_still_returns_name(self) -> None:
        context, creator_map = self._name_context()
        creator_map.put.side_effect = RedisConnectionError('down')
        processor = scrape_upload.YouTubeVideoProcessor()
        await processor.prefetch_records([{'channel_id': 'UCa'}], context)
        with (
            patch.object(
                YouTubeChannel, 'resolve_channel_id',
                new=AsyncMock(return_value='handle'),
            ),
            self.assertLogs(level='WARNING'),
        ):
            self.assertEqual(
                await processor._resolve_handle(
                    self._video('UCa'), context.state,
                ),
                'handle',
            )

    async def test_lookup_error_uploads_and_counts(self) -> None:
        class FakeQueue:
            async def uploaded_many(
                self, ids: list[str],
            ) -> dict[str, bool]:
                raise ConnectionError('no server')

        metric = scrape_upload.METRIC_BACKLOG_UPLOAD_STATE_ERRORS
        before: float = metric.labels(op='lookup')._value.get()
        uploaded: bool = await scrape_upload.YouTubeVideoProcessor(
        )._is_uploaded(self._state(FakeQueue()), 'abc')
        self.assertFalse(uploaded)
        self.assertEqual(
            metric.labels(op='lookup')._value.get() - before, 1,
        )

    async def test_mark_error_still_moves_file_and_counts(self) -> None:
        class FakeQueue:
            async def mark_uploaded(self, ids: list[str]) -> None:
                raise ConnectionError('no server')

        metric = scrape_upload.METRIC_BACKLOG_UPLOAD_STATE_ERRORS
        before: float = metric.labels(op='mark')._value.get()
        context = self._context(self._state(FakeQueue()), object())
        await scrape_upload.YouTubeVideoProcessor().on_success_ids(
            ['abc'], context,
        )
        self.assertEqual(
            metric.labels(op='mark')._value.get() - before, 1,
        )

    async def test_duplicates_counter(self) -> None:
        metric = scrape_upload.METRIC_BULK_UPLOAD_DUPLICATES.labels(
            platform='youtube', entity='video',
        )
        before: float = metric._value.get()
        outcome: bulk_upload.BulkBatchOutcome = (
            bulk_upload.BulkBatchOutcome(
                status='completed', job_id='j', success=1, failed=0,
                missing=0, success_ids={'a'}, duplicate=3,
            )
        )
        await exchange_upload.emit_bulk_batch_metrics(
            outcome,
            platform='youtube',
            scraper='upload',
            entity='video',
            batches_counter=scrape_upload.METRIC_UPLOAD_BATCHES,
            uploaded_counter=scrape_upload.METRIC_BACKGROUND_UPLOADS,
            failed_counter=scrape_upload.METRIC_UPLOADS_FAILED,
            missing_result_counter=(
                scrape_upload.METRIC_UPLOADS_MISSING_RESULT
            ),
            on_success_ids=None,
            duplicates_counter=scrape_upload.METRIC_BULK_UPLOAD_DUPLICATES,
        )
        self.assertEqual(metric._value.get() - before, 3)

    async def test_background_mode_marks_one_id(self) -> None:
        class FakeQueue:
            def __init__(self) -> None:
                self.marked: list[str] = []

            async def mark_uploaded(self, ids: list[str]) -> None:
                self.marked.extend(ids)

        queue: Any = FakeQueue()
        context = self._context(self._state(queue), object())
        kwargs: dict[str, Any] = scrape_upload.YouTubeVideoProcessor(
        ).background_kwargs(context, 'abc')
        await kwargs['on_success']()
        self.assertEqual(queue.marked, ['abc'])


class TestCorruptChannelFile(unittest.IsolatedAsyncioTestCase):
    '''A corrupt channel file is scraped again, through the queue the
    channel scraper reads.'''

    CHANNEL_ID: str = 'UC' + 'a' * 21 + 'A'

    async def _handle(
        self, server: AsyncMock, content_id: str = CHANNEL_ID,
    ) -> tuple[bool, Path]:
        tmp: tempfile.TemporaryDirectory = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        fm: AssetFileManagement = AssetFileManagement(tmp.name)
        path: Path = Path(tmp.name) / f'channel-{content_id}.json.br'
        path.write_bytes(b'not brotli')
        processor: scrape_upload.YouTubeChannelProcessor = (
            scrape_upload.YouTubeChannelProcessor()
        )
        with (
            patch.dict(os.environ, {
                'CHANNEL_QUEUE_BACKEND': 'server',
                'CHANNEL_SERVER_DSN': 'redis://localhost:6391/0',
            }),
            patch(
                'scrape_exchange.channel_state_reader.redis_from_url',
                return_value=server,
            ),
            patch(
                'scrape_exchange.creator_map.redis_from_url',
                return_value=AsyncMock(),
            ),
            patch(
                'scrape_exchange.name_map.redis_from_url',
                return_value=AsyncMock(),
            ),
        ):
            state: Any = await processor.setup(
                settings=SimpleNamespace(redis_dsn='redis://localhost/0'),
                client=None, fm=fm, descriptor=None,
            )
        handled: bool = await processor.handle_brotli_error(
            filename=path.name,
            content_id=content_id,
            context=SimpleNamespace(state=state, fm=fm, identity=None),
            exc=brotli.error(),
        )
        return handled, path

    async def test_rescrape_goes_to_channel_server(self) -> None:
        server: AsyncMock = AsyncMock()
        handled: bool
        path: Path
        handled, path = await self._handle(server)
        self.assertTrue(handled)
        server.execute_command.assert_awaited_once_with(
            'CHANNEL.FORCE', self.CHANNEL_ID, 'full',
            'scrape_upload_corrupt_channel_file',
        )
        self.assertFalse(path.exists())

    async def test_file_is_kept_when_server_fails(self) -> None:
        # An exception would end the upload of the whole batch.
        error: Exception
        for error in (
            RedisConnectionError('down'),
            ResponseError('BUSY store full'),
        ):
            with (
                self.subTest(error=error),
                patch(
                    'scrape_exchange.backlog_channel_queue.RETRY_DELAYS',
                    (),
                ),
                self.assertLogs(level='WARNING'),
            ):
                server: AsyncMock = AsyncMock()
                server.execute_command.side_effect = error
                handled: bool
                path: Path
                handled, path = await self._handle(server)
                # Handled: not marked invalid, so it is tried again.
                self.assertTrue(handled)
                self.assertTrue(path.exists())

    async def test_file_named_after_handle_is_marked_invalid(self) -> None:
        server: AsyncMock = AsyncMock()
        handled: bool
        handled, _ = await self._handle(server, 'some-handle')
        self.assertFalse(handled)
        server.execute_command.assert_not_awaited()


if __name__ == '__main__':
    unittest.main()


class TestPartialBatchInterval(unittest.IsolatedAsyncioTestCase):
    '''Partial bulk batches wait partial_batch_interval_seconds after
    the previous POST of the same target; full batches do not.'''

    async def _write(
        self, fm: AssetFileManagement, *ids: str,
    ) -> None:
        for asset_id in ids:
            await fm.write_file(
                f'asset-{asset_id}.json.br',
                {'id': asset_id, 'url': f'https://scrape.exchange/{asset_id}'},
            )

    def _target(
        self, fm: AssetFileManagement,
    ) -> scrape_upload.AssetUploadTarget:
        return scrape_upload.AssetUploadTarget(
            descriptor=_descriptor(), fm=fm, validator=_validator(),
        )

    async def _drain(
        self, settings: SimpleNamespace,
        target: scrape_upload.AssetUploadTarget,
    ) -> int:
        posted: int = await scrape_upload.drain_bulk_target_once(
            settings=settings, target=target, client=object(),
        )
        await asyncio.gather(*target.upload.in_flight_jobs)
        return posted

    async def test_first_partial_batch_is_not_held(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            await self._write(fm, 'a')
            target = self._target(fm)
            settings = _settings(
                bulk_batch_size=3, partial_batch_interval_seconds=300.0,
            )
            self.assertEqual(await self._drain(settings, target), 1)
        self.assertEqual(len(fake.posts), 1)

    async def test_unchanged_partial_directory_is_not_rescanned(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            await self._write(fm, 'a', 'b')
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            settings: SimpleNamespace = _settings(
                bulk_batch_size=3, partial_batch_interval_seconds=300.0,
            )
            target.upload.last_post_at = scrape_upload.monotonic()
            with patch.object(
                scrape_upload.StreamingListing, '_read_chunk',
                autospec=True,
                side_effect=scrape_upload.StreamingListing._read_chunk,
            ) as read:
                for _ in range(5):
                    self.assertTrue(await scrape_upload._hold_partial_batch(
                        settings, target,
                    ))
                self.assertEqual(read.call_count, 1)
                self.assertEqual(set(target.upload.pending), {
                    'asset-a.json.br', 'asset-b.json.br',
                })
                await self._write(fm, 'c')
                self.assertFalse(await scrape_upload._hold_partial_batch(
                    settings, target,
                ))
                self.assertEqual(read.call_count, 2)

    async def test_candidate_timestamp_covers_whole_listing_pass(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            target.upload.listing = scrape_upload.StreamingListing(tmp)
            next_chunk: AsyncMock = AsyncMock(side_effect=[
                (['asset-a.json.br'], False),
                ([], True),
                (['asset-a.json.br', 'asset-b.json.br'], True),
            ])
            with patch.object(target.upload.listing, 'next_chunk',
                              next_chunk):
                self.assertEqual(
                    await scrape_upload._count_upload_candidates(target, 1),
                    1,
                )
                # This arrival is behind the iterator's cursor. A later
                # chunk must not overwrite the timestamp of the pass.
                await self._write(fm, 'b')
                self.assertEqual(
                    await scrape_upload._count_upload_candidates(target, 3),
                    1,
                )
                self.assertEqual(
                    await scrape_upload._count_upload_candidates(target, 3),
                    2,
                )
                self.assertEqual(next_chunk.await_count, 3)

    async def test_partial_batch_waits_for_interval(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        now: list[float] = [1000.0]
        with (
            tempfile.TemporaryDirectory() as tmp,
            fake.patched(),
            patch.object(scrape_upload, 'monotonic', lambda: now[0]),
        ):
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            target = self._target(fm)
            settings = _settings(
                bulk_batch_size=3, partial_batch_interval_seconds=300.0,
            )
            await self._write(fm, 'a')
            self.assertEqual(await self._drain(settings, target), 1)

            await self._write(fm, 'b', 'c')
            now[0] += 60
            self.assertEqual(await self._drain(settings, target), 0)
            self.assertTrue(target.upload.partial_deferred)
            self.assertFalse(
                scrape_upload.partial_batch_due(settings, [target]),
            )

            now[0] += 240
            self.assertTrue(
                scrape_upload.partial_batch_due(settings, [target]),
            )
            self.assertEqual(await self._drain(settings, target), 2)
            self.assertFalse(target.upload.partial_deferred)
        self.assertEqual(len(fake.posts), 2)

    async def test_full_batch_is_sent_right_away(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        now: list[float] = [1000.0]
        with (
            tempfile.TemporaryDirectory() as tmp,
            fake.patched(),
            patch.object(scrape_upload, 'monotonic', lambda: now[0]),
        ):
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            target = self._target(fm)
            settings = _settings(
                bulk_batch_size=2, partial_batch_interval_seconds=300.0,
            )
            await self._write(fm, 'a')
            self.assertEqual(await self._drain(settings, target), 1)
            # One file: held back.
            await self._write(fm, 'b')
            now[0] += 1
            self.assertEqual(await self._drain(settings, target), 0)
            # A second file makes a full batch: sent without waiting.
            await self._write(fm, 'c')
            now[0] += 1
            self.assertEqual(await self._drain(settings, target), 2)
        self.assertEqual(len(fake.posts), 2)

    async def test_held_files_are_not_queued_twice(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        now: list[float] = [1000.0]
        with (
            tempfile.TemporaryDirectory() as tmp,
            fake.patched(),
            patch.object(scrape_upload, 'monotonic', lambda: now[0]),
        ):
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            target = self._target(fm)
            settings = _settings(
                bulk_batch_size=10, partial_batch_interval_seconds=300.0,
            )
            await self._write(fm, 'a')
            await self._drain(settings, target)
            await self._write(fm, 'b', 'c')
            for _ in range(5):
                now[0] += 10
                self.assertEqual(await self._drain(settings, target), 0)
            now[0] += 300
            self.assertEqual(await self._drain(settings, target), 2)
        records: list[str] = [
            name for _c, _b, recs in fake.posts[1:] for _id, name in recs
        ]
        self.assertEqual(len(records), len(set(records)))

    async def test_zero_interval_sends_partial_batches(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            target = self._target(fm)
            settings = _settings(
                bulk_batch_size=10, partial_batch_interval_seconds=0.0,
            )
            await self._write(fm, 'a')
            self.assertEqual(await self._drain(settings, target), 1)
            await self._write(fm, 'b')
            self.assertEqual(await self._drain(settings, target), 1)
        self.assertEqual(len(fake.posts), 2)

    async def test_failed_post_also_starts_interval(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        fake.post_outcome = BulkBatchOutcome(
            status='post_rejected', job_id=None,
            success=0, failed=0, missing=0,
        )
        now: list[float] = [1000.0]
        with (
            tempfile.TemporaryDirectory() as tmp,
            fake.patched(),
            patch.object(scrape_upload, 'monotonic', lambda: now[0]),
        ):
            fm = AssetFileManagement(
                tmp, prefix_rankings=_descriptor().prefix_rankings,
            )
            target = self._target(fm)
            settings = _settings(
                bulk_batch_size=10, partial_batch_interval_seconds=300.0,
            )
            await self._write(fm, 'a')
            await self._drain(settings, target)
            self.assertEqual(target.upload.last_post_at, 1000.0)
            now[0] += 10
            self.assertEqual(await self._drain(settings, target), 0)
        self.assertEqual(len(fake.posts), 1)


class TestWholeBatchRounds(PreparedAssetTestCase):
    '''YouTube videos are prepared a whole batch at a time, with one
    channel-name lookup per round.'''

    def setUp(self) -> None:
        super().setUp()
        self.now: float = 1000.0
        self.fake: FakeBulkExchange = FakeBulkExchange()
        self.lookups: list[list[str]] = []
        self.failures: int = 0
        self.on_lookup: Any = None
        self.enterContext(self.fake.patched())
        self.enterContext(
            patch.object(scrape_upload, 'monotonic', lambda: self.now),
        )
        self.creator_map: Any = SimpleNamespace(
            get=AsyncMock(return_value='handle0'),
            get_many=self._get_many, put=AsyncMock(),
        )
        self.target: scrape_upload.AssetUploadTarget = self._target(
            'youtube', 'video',
            scrape_upload.YouTubeVideoProcessorState(
                creator_map=self.creator_map, scrape_queue=None,
            ),
            owner='boinko',
        )

    async def _get_many(self, ids: list[str]) -> dict[str, str | None]:
        self.lookups.append(list(ids))
        if self.on_lookup is not None:
            self.on_lookup()
        if self.failures:
            self.failures -= 1
            raise RedisConnectionError('down')
        return {i: f'handle{i[2:]}' for i in ids}

    @staticmethod
    def _name(number: int) -> str:
        return f'video-min-video-{number:05d}.json.br'

    @staticmethod
    def _record(number: int, **extra: Any) -> dict[str, Any]:
        return _youtube_record('video') | {
            'video_id': f'video-{number:05d}',
            'channel_id': f'UC{number}',
        } | extra

    async def _write(
        self, count: int, invalid: tuple[int, ...] = (),
    ) -> list[str]:
        '''Write *count* videos, those in *invalid* without thumbnails,
        and queue them in order.'''
        number: int
        for number in range(count):
            await self.target.fm.write_file(
                self._name(number),
                self._record(
                    number,
                    **({'thumbnails': {}} if number in invalid else {}),
                ),
            )
        names: list[str] = [self._name(n) for n in range(count)]
        self.target.upload.pending.extend(names)
        self.target.upload.pass_ended = True
        return names

    async def _drain(self, **settings: Any) -> int:
        posted: int = await scrape_upload.drain_bulk_target_once(
            settings=_settings(**settings), target=self.target,
            client=object(),
        )
        await asyncio.gather(*self.target.upload.in_flight_jobs)
        return posted

    def _posted(self) -> list[list[str]]:
        return [
            [name for _cid, name in records]
            for _config, _buf, records in self.fake.posts
        ]

    def _marked(self) -> list[str]:
        return os.listdir(self.root / 'marked')

    async def test_one_name_lookup_per_batch(self) -> None:
        queue: MagicMock = MagicMock()
        queue.uploaded_many = AsyncMock(
            side_effect=lambda ids: dict.fromkeys(ids, False),
        )
        queue.mark_uploaded = AsyncMock()
        self.target = self._target(
            'youtube', 'video',
            scrape_upload.YouTubeVideoProcessorState(
                creator_map=self.creator_map, scrape_queue=queue,
            ),
            owner='boinko',
        )
        names: list[str] = await self._write(5)
        self.assertEqual(await self._drain(bulk_batch_size=5), 5)
        self.assertEqual(
            self.lookups, [['UC0', 'UC1', 'UC2', 'UC3', 'UC4']],
        )
        self.creator_map.get.assert_not_awaited()
        queue.uploaded_many.assert_awaited_once()
        self.assertEqual(self._posted(), [names])
        records: list[dict[str, Any]] = [
            json.loads(line) for line in self.fake.posts[0][1].splitlines()
        ]
        self.assertEqual(
            [(r['video_id'], r['channel_handle']) for r in records],
            [(f'video-{n:05d}', f'handle{n}') for n in range(5)],
        )

    async def test_round_keeps_concurrency_limit(self) -> None:
        await self._write(6)
        active: dict[str, int] = {}
        most: dict[str, int] = {}

        def track(name: str) -> Any:
            real: Any = getattr(scrape_upload, name)

            async def wrapper(*args: Any, **kwargs: Any) -> Any:
                active[name] = active.get(name, 0) + 1
                most[name] = max(most.get(name, 0), active[name])
                await asyncio.sleep(0)
                try:
                    return await real(*args, **kwargs)
                finally:
                    active[name] -= 1

            return patch.object(scrape_upload, name, wrapper)

        with track('_load_file'), track('_finish_file'):
            self.assertEqual(
                await self._drain(
                    bulk_batch_size=6, scrape_upload_concurrency=2,
                ), 6,
            )
        self.assertEqual(most, {'_load_file': 2, '_finish_file': 2})

    async def test_second_round_fills_gap(self) -> None:
        names: list[str] = await self._write(3, invalid=(0,))
        self.assertEqual(await self._drain(bulk_batch_size=2), 2)
        self.assertEqual(self._posted(), [names[1:]])
        self.assertEqual(self.lookups, [['UC0', 'UC1'], ['UC2']])

    async def test_failed_lookup_ends_turn(self) -> None:
        names: list[str] = await self._write(5)
        self.failures = 1
        with self.assertLogs(level='WARNING') as logs:
            self.assertEqual(await self._drain(bulk_batch_size=2), 0)
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(len(self.lookups), 1)
        self.assertEqual(self.fake.posts, [])
        self.assertEqual(list(self.target.upload.pending), names)
        self.assertTrue(all((self.root / name).exists() for name in names))
        self.assertEqual(self._marked(), [])

    async def test_failed_lookup_sends_earlier_rounds(self) -> None:
        names: list[str] = await self._write(3, invalid=(0,))

        def fail_second() -> None:
            self.failures = int(len(self.lookups) == 2)

        self.on_lookup = fail_second
        self.assertEqual(await self._drain(bulk_batch_size=2), 1)
        self.assertEqual(self._posted(), [[names[1]]])
        self.assertEqual(list(self.target.upload.pending), [names[2]])
        self.assertTrue((self.root / names[2]).exists())

    async def test_failed_lookup_waits_while_others_upload(self) -> None:
        names: list[str] = await self._write(2)
        self.failures = 100
        other_dir: Path = self.root / 'other'
        other_dir.mkdir()
        other = scrape_upload.AssetUploadTarget(
            descriptor=_other_descriptor(),
            fm=scrape_upload.build_file_manager(
                str(other_dir), _other_descriptor(),
            ),
            validator=_validator(),
        )
        asset_id: str
        for asset_id in 'abc':
            await other.fm.write_file(
                f'other-{asset_id}.json.br',
                {'id': asset_id, 'url': 'https://scrape.exchange/x'},
            )
        await scrape_upload.drain_targets_round_robin(
            settings=_settings(bulk_batch_size=1, max_active_bulk_jobs=3),
            targets=[self.target, other], client=object(),
        )
        self.assertEqual(len(self.lookups), 1)
        self.assertEqual(
            sorted(self._posted()),
            [[f'other-{asset_id}.json.br'] for asset_id in 'abc'],
        )
        self.assertEqual(list(self.target.upload.pending), names)

    async def test_poll_retries_failed_lookup(self) -> None:
        names: list[str] = await self._write(3, invalid=(0,))

        def fail_second() -> None:
            self.failures = int(len(self.lookups) == 2)

        self.on_lookup = fail_second
        settings: SimpleNamespace = _settings(
            bulk_batch_size=2, partial_batch_interval_seconds=300.0,
            scrape_upload_poll_seconds=4.0,
            scrape_upload_reconcile_seconds=10000.0,
        )

        def stat(path: Path) -> Any:
            return SimpleNamespace(st_mtime_ns=1)

        baseline: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                [self.target], self.now, stat=stat,
            )
        )
        await self._drain(**vars(settings))
        self.assertEqual(self._posted(), [[names[1]]])
        posts: dict[float, int] = {}

        async def sleep(seconds: float) -> None:
            posts[self.now] = len(self.fake.posts)
            if self.now >= 1016:
                raise asyncio.CancelledError
            self.now += seconds

        with self.assertRaises(asyncio.CancelledError):
            await scrape_upload.poll_targets(
                settings=settings, targets=[self.target],
                client=object(), baseline=baseline, sleep=sleep,
                clock=lambda: self.now, stat=stat,
            )
        self.assertEqual(
            posts, {1000: 1, 1004: 1, 1008: 1, 1012: 2, 1016: 2},
        )
        self.assertEqual(self._posted()[1], [names[2]])
        self.assertIsNone(self.target.upload.lookup_retry_at)

    async def test_retry_keeps_job_cap(self) -> None:
        await self._write(2)
        self.failures = 1
        await self._drain(bulk_batch_size=2)
        self.now += scrape_upload.LOOKUP_RETRY_SECONDS
        blocker: asyncio.Task = asyncio.create_task(asyncio.sleep(0))
        self.target.upload.in_flight_jobs.add(blocker)
        posted: int = await scrape_upload.drain_bulk_target_once(
            settings=_settings(bulk_batch_size=2, max_active_bulk_jobs=1),
            target=self.target, client=object(),
        )
        self.assertEqual(posted, 0)
        self.assertTrue(
            scrape_upload.lookup_retry_due([self.target], self.now),
        )
        self.target.upload.in_flight_jobs.discard(blocker)
        await blocker
        self.assertEqual(await self._drain(bulk_batch_size=2), 2)

    async def test_forced_pass_finds_failed_names(self) -> None:
        names: list[str] = await self._write(3)
        self.failures = 1
        await self._drain(bulk_batch_size=3)
        self.target.upload.force_pass = True
        self.now += scrape_upload.LOOKUP_RETRY_SECONDS
        self.assertEqual(await self._drain(bulk_batch_size=3), 3)
        self.assertEqual(
            sorted(name for batch in self._posted() for name in batch),
            names,
        )

    async def test_replaced_during_lookup(self) -> None:
        names: list[str] = await self._write(2, invalid=(1,))
        old: FileIdentity = (await self.target.fm.probe(names[0]))[0]

        def replace_files() -> None:
            name: str
            for name in names:
                install_asset(self.root / name, {'new': name})

        self.on_lookup = replace_files
        self.fake.hold_finalize = True
        posted: int = await scrape_upload.drain_bulk_target_once(
            settings=_settings(bulk_batch_size=2), target=self.target,
            client=object(),
        )
        self.assertEqual(posted, 1)
        self.assertEqual(self._posted(), [[names[0]]])
        self.assertEqual(self.fake.post_identities, [{names[0]: old}])
        name: str
        for name in names:
            self.assertEqual(
                json.loads(
                    brotli.decompress((self.root / name).read_bytes()),
                ),
                {'new': name},
            )
        self.assertEqual(self._marked(), [])
        self.fake.release.set()
        await asyncio.gather(*self.target.upload.in_flight_jobs)

    async def test_removed_during_lookup(self) -> None:
        names: list[str] = await self._write(2, invalid=(0,))
        self.on_lookup = lambda: (self.root / names[0]).unlink(
            missing_ok=True,
        )
        with self.assertNoLogs(
            scrape_upload.__name__, level='WARNING',
        ):
            self.assertEqual(await self._drain(bulk_batch_size=2), 1)
        self.assertEqual(self._posted(), [[names[1]]])
        self.assertEqual(self._marked(), [])

    async def test_unusable_records_do_not_block_others(self) -> None:
        names: list[str] = await self._write(3)
        install_asset(self.root / names[0], ['not', 'an', 'object'])
        await self.target.fm.write_file(names[1], self._record(
            1, channel_id=None, channel_handle=None,
        ))
        self.assertEqual(await self._drain(bulk_batch_size=3), 1)
        self.assertEqual(self._posted(), [[names[2]]])
        self.assertEqual(self.lookups, [['UC2']])

    async def test_other_processors_keep_chunks(self) -> None:
        name: str = 'instagram-creatorid-42.json.br'
        self.target = self._target('instagram', 'creator')
        await self.target.fm.write_file(name, _instagram_record())
        with patch.object(
            scrape_upload, '_prepare_round', new=AsyncMock(),
        ) as prepare_round:
            self.assertEqual(await self._drain(), 1)
        prepare_round.assert_not_awaited()

    async def test_full_batch_requeues_rest(self) -> None:
        names: list[str] = await self._write(3)
        prepared = await self._prepare(self.target, names[0])
        self.assertIsNotNone(prepared)
        settings: dict[str, Any] = {
            'bulk_batch_size': 3,
            'bulk_max_batch_bytes': len(prepared.line) + 10,
        }
        self.assertEqual(await self._drain(**settings), 1)
        self.assertEqual(list(self.target.upload.pending), names[1:])
        await self._drain(**settings)
        await self._drain(**settings)
        self.assertEqual(self._posted(), [[name] for name in names])
