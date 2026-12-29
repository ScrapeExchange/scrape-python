#!/usr/bin/env python3

'''
Generic scrape upload tool.

Reads Brotli-compressed JSON files produced by scraping tools,
validates each asset against its configured JSON Schema, uploads via
either the bulk endpoint or the ExchangeClient background queue, and
moves successfully uploaded files into the ``uploaded/`` subdirectory
owned by the directory they were read from. With
``SCRAPE_UPLOAD_DELETE_AFTER_UPLOAD=true`` it deletes them instead, which
saves the disk space and the file churn of keeping uploaded copies.
'''

from __future__ import annotations

import asyncio
import itertools
import logging
import os
import signal
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from typing import Any, Literal

import brotli
import redis.asyncio as aioredis
from pydantic import AliasChoices, Field, field_validator, model_validator
from pydantic_settings import SettingsConfigDict

from scrape_exchange.asset_files import (
    AssetSnapshot,
    FileIdentity,
    FileReplacedError,
)
from scrape_exchange.asset_names import (
    CREATOR_ID_PREFIXES,
    CREATOR_NAME_PREFIXES,
)
from scrape_exchange.async_scope import run_async
from scrape_exchange.backlog_channel_queue import (
    ChannelServerUnavailable,
    ChannelStoreFull,
)
from scrape_exchange.bulk_upload import (
    BulkBatchOutcome,
    BulkUploadState,
    bulk_state_is_stale,
    delete_bulk_state,
    list_bulk_states,
    resume_pending_bulk_uploads,
)
from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueue,
    ChannelScrapeQueueSettings,
    channel_queue_from_settings,
)
from scrape_exchange.channel_state_reader import is_valid_channel_id
from scrape_exchange.creator_map import (
    CreatorMap,
    FileCreatorMap,
    RedisCreatorMap,
)
from scrape_exchange.creator_queue import (
    RedisCreatorQueue,
    parse_priority_queues,
)
from scrape_exchange.exchange_client import (
    METRIC_BACKGROUND_UPLOADS,
    ExchangeClient,
)
from scrape_exchange.file_management import (
    CHANNEL_FILE_PREFIX,
    CHANNEL_PARTIAL_FILE_PREFIX,
    CHANNEL_RSS_FILE_PREFIX,
    COMPRESSED_JSON_SUFFIX,
    VIDEO_MIN_FILE_PREFIX,
    VIDEO_YTDLP_FILE_PREFIX,
    AssetFileManagement,
)
from scrape_exchange.freshness import (
    FreshnessIndex,
    FreshnessTarget,
    freshness_index,
    freshness_target,
    freshness_variant,
)
from scrape_exchange.instagram import InstagramCreator
from scrape_exchange.logging import (
    configure_logging as configure_shared_logging,
)
from scrape_exchange.memory_profiler import run_memory_profiler
from scrape_exchange.metrics_server import start_metrics_server
from scrape_exchange.name_map import NameMap, NullNameMap, RedisNameMap
from scrape_exchange.onlyfans.onlyfans_creator import OnlyFansCreator
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.schema_validator import SchemaValidator, fetch_schema_dict
from scrape_exchange.scrape_time import (
    CLOCK_MARGIN,
    parse_scraped_at,
    to_version,
)
from scrape_exchange.scraper_metrics import (
    METRIC_ASSET_FILE_CONFLICTS,
    METRIC_BACKLOG_UPLOAD_STATE_ERRORS,
    METRIC_BULK_JOBS_IN_FLIGHT,
    METRIC_BULK_UPLOAD_DUPLICATES,
    METRIC_FILES_PENDING_UPLOAD,
    METRIC_FRESHNESS_CHECKS,
    METRIC_OLDEST_PENDING_FILE_AGE,
    METRIC_UPLOAD_BATCHES,
    METRIC_UPLOADS_FAILED,
    METRIC_UPLOADS_MISSING_RESULT,
    METRIC_VIDEO_UPLOAD_AGE,
)
from scrape_exchange.settings import ScraperSettings, normalize_log_level
from scrape_exchange.streaming_listing import (
    LISTING_CHUNK_SIZE,
    PendingFiles,
    StreamingListing,
    scan_matching_files,
)
from scrape_exchange.tiktok import (
    TikTokCreator,
    TikTokHashtag,
    TikTokVideo,
)
from scrape_exchange.twitch import TwitchCreator
from scrape_exchange.upload import (
    BulkUploadConfig,
    emit_bulk_batch_metrics,
    finalize_prepared_bulk_batch,
    ndjson_line,
    post_prepared_bulk_batch,
    validate_upload_record,
)
from scrape_exchange.video_queue_factory import make_video_scrape_queue
from scrape_exchange.video_scrape_queue import (
    VideoScrapeQueue,
    VideoScrapeQueueSettings,
)
from scrape_exchange.worker_id import get_worker_id
from scrape_exchange.youtube.exchange_channels_set import (
    RedisExchangeChannelsSet,
)
from scrape_exchange.youtube.video_age import (
    DEFAULT_VIDEO_PUBLISH_CUTOFF,
    TooOldPersistenceError,
    VideoAgeConfigurationError,
    YouTubeVideoAgeSettings,
    is_too_old,
    mark_too_old,
)
from scrape_exchange.youtube.youtube_channel import (
    YouTubeChannel,
    fallback_handle,
)
from scrape_exchange.youtube.youtube_video import YouTubeVideo

UploadMode = Literal['bulk', 'background']
RecordLoader = Callable[[dict[str, Any]], dict[str, Any]]

SCRAPER_LABEL: str = 'scrape_uploader'
_LOGGER: logging.Logger = logging.getLogger(__name__)
TIKTOK_VIDEO_PREFIX: str = 'tiktok-video-'
TIKTOK_CREATOR_PREFIX: str = 'tiktok-creator-'
TIKTOK_HASHTAG_PREFIX: str = 'tiktok-hashtag-'
INSTAGRAM_CREATOR_PREFIX: str = 'instagram-creator-'
TWITCH_CREATOR_PREFIX: str = 'twitch-creator-'
ONLYFANS_CREATOR_PREFIX: str = 'onlyfans-creator-'
# Longest wait in the round-robin before re-polling every target while
# bulk jobs are still running.
ROUND_ROBIN_POLL_SECONDS: float = 60.0
# How long a target reads no files after a lookup for a whole round of
# files failed.
LOOKUP_RETRY_SECONDS: float = 10.0
# Upper bound on the shutdown wait for in-flight bulk jobs; stays below
# the container stop grace period so the drain finishes before SIGKILL.
BULK_SHUTDOWN_DRAIN_SECONDS: float = 45.0
SHUTDOWN_SIGNALS: tuple[signal.Signals, ...] = (
    signal.SIGTERM, signal.SIGINT,
)
# Files are normally uploaded within the hour. Only an older scrape can
# have been overtaken by another host.
FRESHNESS_MIN_AGE: timedelta = timedelta(hours=1)
SCRAPE_UPLOAD_DEFAULT_LOG_FILE: str = (
    '/var/log/scrape/scrape_upload.log'
)


@dataclass(frozen=True)
class AssetDescriptor:
    platform: str
    entity: str
    prefixes: tuple[str, ...]
    schema_owner: str
    schema_version: str
    filename_prefix: str
    load_record: RecordLoader
    # Prefixes stripped to get the content id but kept out of
    # prefix_rankings: e.g. channel-rss- files carry the canonical
    # channel id after the prefix, but must not rank below (and be
    # cleaned up as superseded by) channel- files.
    id_prefixes: tuple[str, ...] = ()
    # Prefixes of files named after a username. Usernames can change
    # hands, so these files are uploaded but never superseded by name.
    username_prefixes: tuple[str, ...] = ()
    # Fields that the scrapers add for the uploader; the schema does not
    # know them, so they are removed before validation and upload.
    local_only_fields: tuple[str, ...] = ()

    @property
    def prefix_rankings(self) -> dict[str, list[str]]:
        return {
            self.entity: list(self.prefixes),
        }


@dataclass(frozen=True)
class AssetTargetSpec:
    descriptor: AssetDescriptor
    directory: str


@dataclass
class TargetUploadState:
    '''Mutable bulk-upload state of one target: its streaming listing
    and the jobs POSTed but not yet reconciled.

    ``in_flight_jobs`` holds every background task the round-robin
    waits on: the finalize task of each POSTed job (also keyed to its
    job id in ``in_flight_job_ids``) and, at most one at a time, the
    ``resume_task`` that reconciles orphaned jobs.'''
    listing: StreamingListing | None = None
    pending: deque[str] = field(default_factory=deque)
    pass_ended: bool = False
    in_flight_files: set[str] = field(default_factory=set)
    in_flight_jobs: set[asyncio.Task] = field(default_factory=set)
    in_flight_job_ids: dict[asyncio.Task, str] = field(
        default_factory=dict,
    )
    resume_task: asyncio.Task | None = None
    # Cool down after recovery instead of disabling it for the drain.
    resume_retry_at: float = 0.0
    # Set when a finalize released its files, so the next drain may
    # need a fresh listing pass to see them again.
    files_released: bool = False
    # Incremented whenever a finalize releases files; pollers watch it
    # for changes so each release wakes one drain.
    release_count: int = 0
    # monotonic() of the last bulk POST of this target; None before
    # the first one.
    last_post_at: float | None = None
    # Set while files wait because a partial batch is held back until
    # partial_batch_interval_seconds after the last POST.
    partial_deferred: bool = False
    # Directory metadata observed before the last candidate scan. Keep
    # partial names until files change instead of repeating a whole pass.
    candidate_mtime_ns: int | None = None
    # Set by the poller when this target's next drain turn must start a
    # fresh listing pass; consumed at the start of that drain turn.
    force_pass: bool = False
    # monotonic() from which this target may read files again after a
    # lookup for a whole round failed; None when no retry is waiting.
    lookup_retry_at: float | None = None


@dataclass(frozen=True)
class AssetUploadTarget:
    descriptor: AssetDescriptor
    fm: AssetFileManagement
    validator: SchemaValidator
    processor: AssetProcessor | None = None
    state: Any = None
    upload: TargetUploadState = field(
        default_factory=TargetUploadState, compare=False,
    )


def _youtube_video_record(data: dict[str, Any]) -> dict[str, Any]:
    return YouTubeVideo.from_dict(data).to_dict()


def _youtube_channel_record(data: dict[str, Any]) -> dict[str, Any]:
    # A partial scrape leaves out what it did not fetch: upload only
    # the keys the file holds, see YouTubeChannel.from_dict.
    return YouTubeChannel.from_dict(data).to_dict(
        with_video_ids=False, only_fetched=True,
    )


def _tiktok_video_record(data: dict[str, Any]) -> dict[str, Any]:
    return TikTokVideo.model_validate(data).to_dict()


def _tiktok_creator_record(data: dict[str, Any]) -> dict[str, Any]:
    record: dict[str, Any] = (
        TikTokCreator.model_validate(data).to_dict()
    )
    record['videos'] = []
    return record


def _tiktok_hashtag_record(data: dict[str, Any]) -> dict[str, Any]:
    return TikTokHashtag.model_validate(data).to_dict()


def _instagram_creator_record(data: dict[str, Any]) -> dict[str, Any]:
    return InstagramCreator.model_validate(data).to_dict()


def _twitch_creator_record(data: dict[str, Any]) -> dict[str, Any]:
    return TwitchCreator.model_validate(data).to_dict()


def _onlyfans_creator_record(data: dict[str, Any]) -> dict[str, Any]:
    return OnlyFansCreator.model_validate(data).to_dict()


ASSET_DESCRIPTORS: dict[tuple[str, str], AssetDescriptor] = {
    ('onlyfans', 'creator'): AssetDescriptor(
        platform='onlyfans',
        entity='creator',
        prefixes=(CREATOR_ID_PREFIXES['onlyfans'],),
        schema_owner='drand',
        schema_version='0.0.1',
        filename_prefix='onlyfans-creators',
        load_record=_onlyfans_creator_record,
        username_prefixes=(
            ONLYFANS_CREATOR_PREFIX, CREATOR_NAME_PREFIXES['onlyfans'],
        ),
    ),
    ('twitch', 'creator'): AssetDescriptor(
        platform='twitch',
        entity='creator',
        prefixes=(CREATOR_ID_PREFIXES['twitch'],),
        schema_owner='drand',
        schema_version='0.0.1',
        filename_prefix='twitch-creators',
        load_record=_twitch_creator_record,
        username_prefixes=(
            TWITCH_CREATOR_PREFIX, CREATOR_NAME_PREFIXES['twitch'],
        ),
    ),
    ('youtube', 'video'): AssetDescriptor(
        platform='youtube',
        entity='video',
        prefixes=(VIDEO_MIN_FILE_PREFIX, VIDEO_YTDLP_FILE_PREFIX),
        schema_owner='boinko',
        schema_version='0.0.2',
        filename_prefix='videos',
        load_record=_youtube_video_record,
        local_only_fields=('scraped_timestamp',),
    ),
    ('youtube', 'channel'): AssetDescriptor(
        platform='youtube',
        entity='channel',
        prefixes=(CHANNEL_FILE_PREFIX,),
        schema_owner='boinko',
        schema_version='0.0.2',
        filename_prefix='channels',
        load_record=_youtube_channel_record,
        id_prefixes=(
            CHANNEL_RSS_FILE_PREFIX, CHANNEL_PARTIAL_FILE_PREFIX,
        ),
        local_only_fields=('scraped_timestamp',),
    ),
    ('tiktok', 'video'): AssetDescriptor(
        platform='tiktok',
        entity='video',
        prefixes=(TIKTOK_VIDEO_PREFIX,),
        schema_owner='drand',
        schema_version='0.0.1',
        filename_prefix='tiktok-videos',
        load_record=_tiktok_video_record,
    ),
    ('tiktok', 'creator'): AssetDescriptor(
        platform='tiktok',
        entity='creator',
        prefixes=(CREATOR_ID_PREFIXES['tiktok'],),
        schema_owner='drand',
        schema_version='0.0.1',
        filename_prefix='tiktok-creators',
        load_record=_tiktok_creator_record,
        username_prefixes=(
            TIKTOK_CREATOR_PREFIX, CREATOR_NAME_PREFIXES['tiktok'],
        ),
    ),
    ('tiktok', 'hashtag'): AssetDescriptor(
        platform='tiktok',
        entity='hashtag',
        prefixes=(TIKTOK_HASHTAG_PREFIX,),
        schema_owner='drand',
        schema_version='0.0.1',
        filename_prefix='tiktok-hashtags',
        load_record=_tiktok_hashtag_record,
    ),
    ('instagram', 'creator'): AssetDescriptor(
        platform='instagram',
        entity='creator',
        prefixes=(CREATOR_ID_PREFIXES['instagram'],),
        schema_owner='drand',
        schema_version='0.0.1',
        filename_prefix='instagram-creators',
        load_record=_instagram_creator_record,
        username_prefixes=(
            INSTAGRAM_CREATOR_PREFIX, CREATOR_NAME_PREFIXES['instagram'],
        ),
    ),
}


class ScrapeUploadSettings(YouTubeVideoAgeSettings, ScraperSettings):
    model_config = SettingsConfigDict(
        env_file=ScraperSettings.model_config['env_file'],
        env_file_encoding='utf-8',
        cli_parse_args=False,
        populate_by_name=True,
        extra='ignore',
    )

    youtube_video_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'YOUTUBE_VIDEO_DATA_DIR',
            'youtube_video_data_directory',
        ),
        description='Directory containing scraped YouTube video data.',
    )
    youtube_channel_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'YOUTUBE_CHANNEL_DATA_DIR',
            'YOUTUBE_CHANNELS_DATA_DIR',
            'youtube_channel_data_directory',
        ),
        description='Directory containing scraped YouTube channel data.',
    )
    tiktok_video_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_DATA_DIR',
            'tiktok_video_data_directory',
        ),
        description='Directory containing scraped TikTok video data.',
    )
    tiktok_creator_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_DATA_DIR',
            'tiktok_creator_data_directory',
        ),
        description='Directory containing scraped TikTok creator data.',
    )
    tiktok_hashtag_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'TIKTOK_HASHTAG_DATA_DIR',
            'tiktok_hashtag_data_directory',
        ),
        description='Directory containing scraped TikTok hashtag data.',
    )
    ig_creator_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'IG_CREATOR_DATA_DIR',
            'ig_creator_data_directory',
        ),
        description='Directory containing scraped Instagram creator data.',
    )
    twitch_creator_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'TWITCH_CREATOR_DATA_DIR',
            'twitch_creator_data_directory',
        ),
        description='Directory containing scraped Twitch creator data.',
    )
    onlyfans_creator_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'ONLYFANS_CREATOR_DATA_DIR',
            'onlyfans_creator_data_directory',
        ),
        description='Directories containing scraped OnlyFans creator data.',
    )
    youtube_channel_map_file: str = Field(
        default='channel_map.csv',
        validation_alias=AliasChoices(
            'YOUTUBE_CHANNEL_MAP_FILE',
            'youtube_channel_map_file',
        ),
        description='Fallback file for YouTube channel ID to handle map.',
    )
    tiktok_creator_priority_queues: str = Field(
        default='4:1000000,12:100000,24:10000,48:0',
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_PRIORITY_QUEUES',
            'tiktok_creator_priority_queues',
        ),
        description='TikTok creator tier spec for corrupt-file requeue.',
    )
    instagram_creator_priority_queues: str = Field(
        default='72:10000000,168:1000000,336:100000,720:10000,4320:0',
        validation_alias=AliasChoices(
            'IG_CREATOR_PRIORITY_QUEUES',
            'INSTAGRAM_CREATOR_PRIORITY_QUEUES',
            'instagram_creator_priority_queues',
        ),
        description='Instagram creator tier spec for corrupt-file requeue.',
    )
    upload_mode: UploadMode = Field(
        default='bulk',
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_MODE',
            'ASSET_UPLOAD_MODE',
            'upload_mode',
        ),
        description='Upload mode: bulk or background.',
    )
    rejected_retention_days: float = Field(
        default=3,
        validation_alias=AliasChoices(
            'REJECTED_RETENTION_DAYS',
            'rejected_retention_days',
        ),
        description=(
            'Days a permanently rejected file is kept in rejected/ '
            'before it is purged. Counted from the rejection, not from '
            'when the record was scraped.'
        ),
    )
    scrape_upload_watch: bool = Field(
        default=True,
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_WATCH',
            'ASSET_UPLOAD_WATCH',
            'scrape_upload_watch',
        ),
        description=(
            'Keep polling the directories for new files after the '
            'initial drain.'
        ),
    )
    scrape_upload_poll_seconds: float = Field(
        default=5.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_POLL_SECONDS',
            'ASSET_UPLOAD_POLL_SECONDS',
            'scrape_upload_poll_seconds',
        ),
        description=(
            'Seconds between checks of the upload directories for new '
            'files after the initial drain.'
        ),
    )
    scrape_upload_reconcile_seconds: float = Field(
        default=300.0,
        gt=0,
        allow_inf_nan=False,
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_RECONCILE_SECONDS',
            'ASSET_UPLOAD_RECONCILE_SECONDS',
            'scrape_upload_reconcile_seconds',
        ),
        description=(
            'Seconds after which each upload directory is listed again '
            'from scratch even if nothing seems to have changed; bounds '
            'recovery from failed uploads and missed changes.'
        ),
    )
    delete_after_upload: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_DELETE_AFTER_UPLOAD',
            'ASSET_UPLOAD_DELETE_AFTER_UPLOAD',
            'delete_after_upload',
        ),
        description=(
            'Delete a file once it has been uploaded instead of moving '
            'it to the uploaded/ subdirectory. Applies to every target.'
        ),
    )
    scrape_upload_concurrency: int = Field(
        default=3,
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_CONCURRENCY',
            'ASSET_UPLOAD_CONCURRENCY',
            'scrape_upload_concurrency',
        ),
        description='Concurrent per-file preparation tasks per directory.',
    )
    metrics_port: int = Field(
        default=9800,
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_METRICS_PORT',
            'scrape_upload_metrics_port',
            'ASSET_UPLOAD_METRICS_PORT',
            'asset_upload_metrics_port',
            'metrics_port',
        ),
        description='Port for the Prometheus metrics HTTP server.',
    )
    memory_profile_interval_seconds: int = Field(
        default=0,
        ge=0,
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_MEMORY_PROFILE_SECONDS',
            'memory_profile_interval_seconds',
        ),
        description=(
            'Debugging aid: when above 0, trace allocations with '
            'tracemalloc and log the biggest growers since the first '
            'snapshot every this many seconds. Slows the process; '
            '0 disables it.'
        ),
    )
    scrape_upload_log_level: str = Field(
        default='INFO',
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_LOG_LEVEL',
            'ASSET_UPLOAD_LOG_LEVEL',
            'scrape_upload_log_level',
            'LOG_LEVEL',
            'log_level',
        ),
        description='Logging level.',
    )
    scrape_upload_log_file: str = Field(
        default=SCRAPE_UPLOAD_DEFAULT_LOG_FILE,
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_LOG_FILE',
            'ASSET_UPLOAD_LOG_FILE',
            'scrape_upload_log_file',
        ),
        description='File path for scrape-upload logs.',
    )
    bulk_batch_size: int = Field(
        default=1000,
        validation_alias=AliasChoices(
            'BULK_BATCH_SIZE', 'bulk_batch_size',
        ),
        description='Maximum records per bulk-upload batch.',
    )
    bulk_max_batch_bytes: int = Field(
        default=7 * 1024 ** 3,
        validation_alias=AliasChoices(
            'BULK_MAX_BATCH_BYTES', 'bulk_max_batch_bytes',
        ),
        description='Soft byte cap for one bulk-upload batch.',
    )
    bulk_progress_timeout_seconds: float = Field(
        default=1800.0,
        validation_alias=AliasChoices(
            'BULK_PROGRESS_TIMEOUT',
            'bulk_progress_timeout',
            'bulk_progress_timeout_seconds',
        ),
        description='Seconds to wait for bulk progress.',
    )
    max_active_bulk_jobs: int = Field(
        default=3,
        ge=1,
        validation_alias='BULK_MAX_ACTIVE_JOBS',
        description=(
            'Bulk jobs in flight per upload target: POSTed but not yet '
            'reconciled. The uploader prepares and POSTs the next batch '
            'while up to this many jobs run on the server.'
        ),
    )
    bulk_orphan_max_age_hours: float = Field(
        default=3.0,
        gt=0,
        validation_alias='BULK_ORPHAN_MAX_AGE_HOURS',
        description=(
            'Hours after submission after which an orphaned bulk job '
            '(one whose progress tracking was lost) is considered dead. '
            'Its state file is discarded and its source files are '
            'uploaded again in a later pass.'
        ),
    )
    partial_batch_interval_seconds: float = Field(
        default=300.0,
        ge=0,
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_PARTIAL_BATCH_INTERVAL',
            'partial_batch_interval_seconds',
        ),
        description=(
            'Minimum seconds between two bulk batches of one upload '
            'target when fewer than BULK_BATCH_SIZE files are waiting. '
            'Full batches are always sent right away; small batches '
            'cost almost as much CPU as full ones, so waiting lets more '
            'files collect. The first batch after startup is not held '
            'back. 0 sends partial batches immediately.'
        ),
    )
    pending_count_interval_seconds: float = Field(
        default=600.0,
        gt=0,
        validation_alias='SCRAPE_UPLOAD_PENDING_COUNT_INTERVAL',
        description=(
            'Seconds between scans of the files waiting to upload, '
            'which set the files_pending_upload and '
            'oldest_pending_file_age_seconds gauges.'
        ),
    )
    freshness_mode: Literal['off', 'log', 'delete'] = Field(
        default='log',
        validation_alias=AliasChoices(
            'SCRAPE_UPLOAD_FRESHNESS_MODE', 'freshness_mode',
        ),
        description=(
            'What to do with a channel or creator file of more than an '
            'hour old when another host has saved a newer scrape: '
            'upload it without checking (off), upload it but log and '
            'count it (log), or delete it (delete). Needs REDIS_DSN.'
        ),
    )
    background_drain_timeout_seconds: float = Field(
        default=300.0,
        validation_alias=AliasChoices(
            'BACKGROUND_DRAIN_TIMEOUT_SECONDS',
            'background_drain_timeout_seconds',
        ),
        description='Seconds to wait for background uploads on exit.',
    )

    @field_validator('scrape_upload_log_level', mode='before')
    @classmethod
    def _normalize_scrape_upload_log_level(cls, value: str) -> str:
        return normalize_log_level(value)

    @field_validator('scrape_upload_log_file', mode='before')
    @classmethod
    def _validate_scrape_upload_log_file(cls, value: str) -> str:
        if value in ('/dev/stdout', '/dev/stderr', '-'):
            raise ValueError(
                'SCRAPE_UPLOAD_LOG_FILE must be a regular log file path'
            )
        return value

    @model_validator(mode='after')
    def _validate_scrape_upload_reconcile_seconds(
        self,
    ) -> ScrapeUploadSettings:
        if (
            self.scrape_upload_reconcile_seconds
            < self.scrape_upload_poll_seconds
        ):
            raise ValueError(
                'SCRAPE_UPLOAD_RECONCILE_SECONDS must be >= '
                'SCRAPE_UPLOAD_POLL_SECONDS'
            )
        return self


@dataclass(frozen=True)
class AssetProcessingContext:
    settings: ScrapeUploadSettings
    client: ExchangeClient
    fm: AssetFileManagement
    descriptor: AssetDescriptor
    state: Any = None
    # The file being prepared. Pass it as ``expected`` when moving or
    # deleting that file.
    identity: FileIdentity | None = None


@dataclass(frozen=True)
class PreparedAsset:
    '''One file that is ready to upload.'''

    # The id the API reports results by; empty if the record of a
    # creator has none.
    content_id: str
    filename: str
    line: bytes
    record: dict[str, Any]
    identity: FileIdentity
    scraped_at: datetime | None


class AssetLookupError(RuntimeError):
    '''A lookup needed to prepare files failed; retry them later.'''


@dataclass(frozen=True)
class LoadedAsset:
    '''One file that has been read, but not yet checked or converted.'''

    filename: str
    content_id: str
    # The decoded JSON; an object in every valid file.
    data: Any
    # Holds the identity of the version that was read.
    context: AssetProcessingContext


class AssetProcessor:
    # Prepare all files a batch still needs in one round instead of
    # scrape_upload_concurrency files, so that one prefetch_records call
    # covers them.
    whole_batch_rounds: bool = False

    async def setup(
        self,
        *,
        settings: ScrapeUploadSettings,
        client: ExchangeClient,
        fm: AssetFileManagement,
        descriptor: AssetDescriptor,
    ) -> Any:
        del settings
        del client
        del fm
        del descriptor
        return None

    async def prepare_record(
        self,
        data: dict[str, Any],
        *,
        filename: str,
        content_id: str,
        context: AssetProcessingContext,
    ) -> dict[str, Any] | None:
        del filename
        del content_id
        return context.descriptor.load_record(data)

    async def prefetch(
        self,
        filenames: list[str],
        upcoming: list[str],
        context: AssetProcessingContext,
    ) -> None:
        '''Called before *filenames* are prepared, with *upcoming*:
        the names likely to be prepared next for the same batch. A
        processor that looks something up per file can fetch it for
        all of them in one call. The default does nothing.'''
        del filenames
        del upcoming
        del context

    async def prefetch_records(
        self,
        records: list[Any],
        context: AssetProcessingContext,
    ) -> None:
        '''Called with the decoded contents of a round of files before
        they are converted, if ``whole_batch_rounds`` is set. The default
        does nothing.

        :raises AssetLookupError: to retry the whole round later.
        '''
        del records
        del context

    async def handle_brotli_error(
        self,
        *,
        filename: str,
        content_id: str,
        context: AssetProcessingContext,
        exc: brotli.error,
    ) -> bool:
        del filename
        del content_id
        del context
        del exc
        return False

    def bulk_kwargs(
        self,
        context: AssetProcessingContext,
    ) -> dict[str, Any]:
        del context
        return {}

    def background_kwargs(
        self,
        context: AssetProcessingContext,
        content_id: str,
    ) -> dict[str, Any]:
        del context
        del content_id
        return {}

    async def on_success_id(
        self,
        content_id: str,
        context: AssetProcessingContext,
    ) -> None:
        del content_id
        del context

    async def on_success_ids(
        self,
        content_ids: list[str],
        context: AssetProcessingContext,
    ) -> None:
        '''Called once per finished batch with every accepted ID.

        The default keeps the per-ID hook, so a processor that does
        not care about batching is unchanged.
        '''
        content_id: str
        for content_id in content_ids:
            await self.on_success_id(content_id, context)


@dataclass(frozen=True)
class YouTubeChannelProcessorState:
    creator_map: CreatorMap
    name_map: NameMap
    scrape_queue: ChannelScrapeQueue | None
    exchange_set: RedisExchangeChannelsSet | None


class YouTubeChannelProcessor(AssetProcessor):
    async def setup(
        self,
        *,
        settings: ScrapeUploadSettings,
        client: ExchangeClient,
        fm: AssetFileManagement,
        descriptor: AssetDescriptor,
    ) -> YouTubeChannelProcessorState:
        del client
        del fm
        del descriptor
        creator_map: CreatorMap
        name_map: NameMap
        redis_client: aioredis.Redis | None = None
        if settings.redis_dsn:
            creator_map = RedisCreatorMap(
                settings.redis_dsn,
                platform='youtube',
            )
            name_map = RedisNameMap(
                settings.redis_dsn,
                platform='youtube',
            )
            redis_client = creator_map.redis_client
        else:
            creator_map = FileCreatorMap(
                settings.youtube_channel_map_file,
            )
            name_map = NullNameMap()
        return YouTubeChannelProcessorState(
            creator_map=creator_map,
            name_map=name_map,
            scrape_queue=(
                channel_queue_from_settings(
                    ChannelScrapeQueueSettings(), redis_client,
                )
                if redis_client is not None else None
            ),
            exchange_set=(
                RedisExchangeChannelsSet(redis_client)
                if redis_client is not None else None
            ),
        )

    async def prepare_record(
        self,
        data: dict[str, Any],
        *,
        filename: str,
        content_id: str,
        context: AssetProcessingContext,
    ) -> dict[str, Any] | None:
        del content_id
        state: YouTubeChannelProcessorState = context.state
        channel: YouTubeChannel = YouTubeChannel.from_dict(data)
        handle: str | None = channel.channel_handle
        if not channel.channel_id:
            logging.warning(
                'Channel has no channel_id, skipping upload',
                extra={
                    'filename': filename,
                    'channel_handle': handle,
                },
            )
            return None
        if handle is not None:
            await state.creator_map.put(channel.channel_id, handle)
            if channel.title:
                await state.name_map.put(
                    asset_title=channel.title,
                    asset_id=channel.channel_id,
                )
        if os.path.basename(filename).startswith(CHANNEL_RSS_FILE_PREFIX):
            # An RSS record carries only the stats the RSS scraper read.
            # The server merges uploads field by field, so send it as-is:
            # round-tripping it through YouTubeChannel would add every
            # other field as an empty default and wipe the stored banners,
            # thumbnails, links and joined_date.
            return data
        channel.channel_handle = handle
        return channel.to_dict(with_video_ids=False, only_fetched=True)

    async def handle_brotli_error(
        self,
        *,
        filename: str,
        content_id: str,
        context: AssetProcessingContext,
        exc: brotli.error,
    ) -> bool:
        del exc
        state: YouTubeChannelProcessorState = context.state
        if state.scrape_queue is None:
            logging.warning(
                'Cannot reschedule corrupt channel without Redis queue',
                extra={'filename': filename, 'channel_id': content_id},
            )
            return True
        if not is_valid_channel_id(content_id):
            # An old file named after a handle; the queue takes IDs.
            return False
        try:
            await state.scrape_queue.force_rescrape(
                f'i:{content_id}',
                mode='full',
                source='scrape_upload_corrupt_channel_file',
            )
        except (ChannelServerUnavailable, ChannelStoreFull) as exc:
            logging.warning(
                'Cannot reschedule corrupt channel, keeping the file',
                exc_info=exc,
                extra={
                    'asset_filename': filename, 'channel_id': content_id,
                },
            )
            return True
        await context.fm.delete(
            filename, fail_ok=False, expected=context.identity,
        )
        return True

    def bulk_kwargs(
        self,
        context: AssetProcessingContext,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = super().bulk_kwargs(context)
        state: YouTubeChannelProcessorState = context.state
        if state.exchange_set is not None:
            kwargs['exchange_set'] = state.exchange_set
        return kwargs


async def _mark_video_invalid(
    context: AssetProcessingContext,
    filename: str,
    content_id: str,
    reason: str,
) -> None:
    '''Log why a video file is rejected before schema validation,
    then mark it ``.invalid``.'''
    logging.warning(
        'Video record rejected before schema validation, '
        'marking invalid',
        extra={
            'filename': filename,
            'content_id': content_id,
            'reason': reason,
        },
    )
    await context.fm.mark_invalid(filename, expected=context.identity)


@dataclass(frozen=True)
class YouTubeVideoProcessorState:
    creator_map: CreatorMap
    scrape_queue: VideoScrapeQueue | None
    # Upload state of the next files to prepare, from one batched
    # lookup (see YouTubeVideoProcessor.prefetch); each answer is used
    # once. Replaced on every prefetch, so it never outgrows a window.
    uploaded_cache: dict[str, bool] = field(default_factory=dict)
    # Channel names of the round being prepared, by channel id; None for
    # a channel that is not in the creator map. Replaced every round
    # (see YouTubeVideoProcessor.prefetch_records).
    handle_cache: dict[str, str | None] = field(default_factory=dict)


class YouTubeVideoProcessor(AssetProcessor):
    whole_batch_rounds: bool = True

    async def setup(
        self,
        *,
        settings: ScrapeUploadSettings,
        client: ExchangeClient,
        fm: AssetFileManagement,
        descriptor: AssetDescriptor,
    ) -> YouTubeVideoProcessorState:
        del fm
        del descriptor
        creator_map: CreatorMap
        if (
            not settings.redis_dsn
            and settings.video_publish_cutoff != DEFAULT_VIDEO_PUBLISH_CUTOFF
        ):
            raise VideoAgeConfigurationError(
                'REDIS_DSN is required for YouTube video uploads with a '
                'non-default video_publish_cutoff',
            )
        if settings.redis_dsn:
            creator_map = RedisCreatorMap(
                settings.redis_dsn,
                platform='youtube',
            )
            redis_client: aioredis.Redis = creator_map.redis_client
            return YouTubeVideoProcessorState(
                creator_map=creator_map,
                scrape_queue=make_video_scrape_queue(
                    platform='youtube',
                    redis=redis_client,
                    settings=VideoScrapeQueueSettings(),
                    component='scrape-upload-youtube-video-queue',
                    exchange_client=client,
                    exchange_url=settings.exchange_url,
                ),
            )
        return YouTubeVideoProcessorState(
            creator_map=FileCreatorMap(settings.youtube_channel_map_file),
            scrape_queue=None,
        )

    async def _resolve_handle(
        self,
        video: YouTubeVideo,
        state: YouTubeVideoProcessorState,
    ) -> str | None:
        if not video.channel_id:
            if not video.channel_handle:
                return None
            try:
                return fallback_handle(video.channel_handle)
            except ValueError:
                return None
        cached: str | None
        if video.channel_id in state.handle_cache:
            cached = state.handle_cache[video.channel_id]
        else:
            try:
                cached = await state.creator_map.get(video.channel_id)
            except Exception as exc:
                raise AssetLookupError(
                    'Channel name lookup failed',
                ) from exc
        if cached:
            return cached
        try:
            resolved: str | None = await YouTubeChannel.resolve_channel_id(
                video.channel_id,
            )
        except Exception as exc:
            logging.warning(
                'Video upload handle resolution failed',
                extra={
                    'video_id': video.video_id,
                    'channel_id': video.channel_id,
                    'error': repr(exc),
                },
            )
            return None
        handle: str | None = resolved
        if handle is None:
            try:
                handle = fallback_handle(
                    video.channel_handle or video.channel_id,
                )
            except ValueError:
                return None
            # Another video of this channel may have got its real name
            # meanwhile; do not replace that with a fallback.
            cached = state.handle_cache.get(video.channel_id)
            if cached:
                return cached
        if video.channel_id in state.handle_cache:
            state.handle_cache[video.channel_id] = handle
        try:
            await state.creator_map.put(video.channel_id, handle)
        except Exception as exc:  # noqa: BLE001 - the name is known
            _LOGGER.warning(
                'Storing channel name failed; uploading anyway',
                extra={
                    'video_id': video.video_id,
                    'channel_id': video.channel_id,
                    'error': repr(exc),
                },
            )
        return handle

    async def prepare_record(
        self,
        data: dict[str, Any],
        *,
        filename: str,
        content_id: str,
        context: AssetProcessingContext,
    ) -> dict[str, Any] | None:
        state: YouTubeVideoProcessorState = context.state
        if await self._is_uploaded(state, content_id):
            await context.fm.mark_uploaded(
                filename, expected=context.identity,
            )
            return None
        video: YouTubeVideo = YouTubeVideo.from_dict(data)
        if is_too_old(
            video.published_timestamp, context.settings.video_publish_cutoff,
        ):
            if state.scrape_queue is None:
                METRIC_VIDEO_UPLOAD_AGE.labels(
                    outcome='configuration_error',
                ).inc()
                raise VideoAgeConfigurationError(
                    'REDIS_DSN is required to record too_old videos',
                )
            await mark_too_old(
                content_id, video.published_timestamp,
                queue=state.scrape_queue,
                redis=getattr(state.creator_map, 'redis_client', None),
            )
            try:
                await context.fm.delete(
                    filename, expected=context.identity,
                )
            except FileReplacedError:
                raise
            except FileNotFoundError:
                # Another uploader already removed this source.
                pass
            except OSError as exc:
                raise TooOldPersistenceError(
                    f'Could not delete old video source {filename}',
                ) from exc
            METRIC_VIDEO_UPLOAD_AGE.labels(outcome='discarded').inc()
            return None
        handle: str | None = await self._resolve_handle(video, state)
        if handle is None or any(char.isspace() for char in handle):
            await _mark_video_invalid(
                context, filename, content_id,
                'no usable channel handle',
            )
            return None
        video.channel_handle = handle
        if not video.channel_url:
            video.channel_url = YouTubeChannel.CHANNEL_URL_WITH_AT.format(
                channel_handle=handle,
            )
        if not video.video_id:
            return None
        thumbnails: dict = getattr(video, 'thumbnails', {})
        if not thumbnails:
            await _mark_video_invalid(
                context, filename, content_id, 'no thumbnails',
            )
            return None
        for thumbnail in thumbnails.values():
            thumbnail_url: str | None
            if isinstance(thumbnail, dict):
                thumbnail_url = thumbnail.get('url')
            else:
                thumbnail_url = getattr(thumbnail, 'url', None)
            if not thumbnail_url:
                await _mark_video_invalid(
                    context, filename, content_id,
                    'thumbnail without url',
                )
                return None
        return video.to_dict()

    async def handle_brotli_error(
        self,
        *,
        filename: str,
        content_id: str,
        context: AssetProcessingContext,
        exc: brotli.error,
    ) -> bool:
        del exc
        state: YouTubeVideoProcessorState = context.state
        if state.scrape_queue is None:
            logging.warning(
                'Cannot reschedule corrupt video without Redis queue',
                extra={'filename': filename, 'video_id': content_id},
            )
            return True
        await state.scrape_queue.force_enqueue(
            content_id,
            source='scrape_upload_corrupt_video_file',
        )
        await context.fm.delete(
            filename, fail_ok=False, expected=context.identity,
        )
        return True

    async def prefetch(
        self,
        filenames: list[str],
        upcoming: list[str],
        context: AssetProcessingContext,
    ) -> None:
        '''Look up the upload state of *filenames* and *upcoming* in
        one backlog call, unless every name in *filenames* already has
        a cached answer. A failed lookup caches nothing, so each file
        falls back to its own lookup.'''
        state: YouTubeVideoProcessorState = context.state
        if state.scrape_queue is None:
            return
        ids: list[str] = []
        name: str
        for name in [*filenames, *upcoming]:
            try:
                ids.append(content_id_from_filename(name, context.descriptor))
            except ValueError:
                continue
        head: set[str] = set(ids[:len(filenames)])
        if not ids or head <= state.uploaded_cache.keys():
            return
        try:
            answers: dict[str, bool] = await state.scrape_queue.uploaded_many(
                list(dict.fromkeys(ids)),
            )
        except Exception:  # noqa: BLE001 - fail open, see _is_uploaded
            METRIC_BACKLOG_UPLOAD_STATE_ERRORS.labels(op='lookup').inc()
            logging.warning(
                'Batched upload-state lookup failed; checking per file',
                extra={'videos': len(ids)},
            )
            state.uploaded_cache.clear()
            return
        state.uploaded_cache.clear()
        state.uploaded_cache.update(
            {video_id: bool(answers.get(video_id)) for video_id in ids},
        )

    async def prefetch_records(
        self,
        records: list[Any],
        context: AssetProcessingContext,
    ) -> None:
        '''Look up the channel names of all *records* in one call.'''
        state: YouTubeVideoProcessorState = context.state
        state.handle_cache.clear()
        channel_ids: dict[str, None] = {}
        record: Any
        for record in records:
            if not isinstance(record, dict):
                continue
            channel_id: Any = record.get('channel_id')
            if channel_id and isinstance(channel_id, str):
                channel_ids[channel_id] = None
        if not channel_ids:
            return
        try:
            state.handle_cache.update(
                await state.creator_map.get_many(list(channel_ids)),
            )
        except Exception as exc:
            # The files are prepared again later; their upload state may
            # have changed by then.
            state.uploaded_cache.clear()
            raise AssetLookupError('Channel name lookup failed') from exc

    async def _is_uploaded(
        self,
        state: YouTubeVideoProcessorState,
        content_id: str,
    ) -> bool:
        '''Whether *content_id* is already on scrape.exchange: the
        answer :meth:`prefetch` cached, else a lookup of its own.

        A failed lookup fails open: the file is uploaded anyway and
        counted, because the worst case is a duplicate upload, which
        the bulk API reports as a duplicate.
        '''
        if state.scrape_queue is None:
            return False
        cached: bool | None = state.uploaded_cache.pop(content_id, None)
        if cached is not None:
            return cached
        try:
            answers: dict[str, bool] = await state.scrape_queue.uploaded_many(
                [content_id],
            )
        except Exception:  # noqa: BLE001 - fail open, see above
            METRIC_BACKLOG_UPLOAD_STATE_ERRORS.labels(op='lookup').inc()
            logging.warning(
                'Upload-state lookup failed; uploading anyway',
                extra={'video_id': content_id},
            )
            return False
        return bool(answers.get(content_id))

    async def on_success_ids(
        self,
        content_ids: list[str],
        context: AssetProcessingContext,
    ) -> None:
        '''Record every ID the batch put on scrape.exchange.'''
        state: YouTubeVideoProcessorState = context.state
        if state.scrape_queue is None or not content_ids:
            return
        try:
            await state.scrape_queue.mark_uploaded(list(content_ids))
        except Exception:  # noqa: BLE001 - files are already moved
            METRIC_BACKLOG_UPLOAD_STATE_ERRORS.labels(op='mark').inc()
            logging.warning(
                'Recording uploaded IDs failed',
                extra={'ids': len(content_ids)},
            )

    def background_kwargs(
        self,
        context: AssetProcessingContext,
        content_id: str,
    ) -> dict[str, Any]:
        state: YouTubeVideoProcessorState = context.state
        if state.scrape_queue is None:
            return {}
        return {
            'on_success': lambda: state.scrape_queue.mark_uploaded(
                [content_id],
            ),
        }


@dataclass(frozen=True)
class TikTokCreatorProcessorState:
    queue: RedisCreatorQueue | None


class TikTokCreatorProcessor(AssetProcessor):
    async def setup(
        self,
        *,
        settings: ScrapeUploadSettings,
        client: ExchangeClient,
        fm: AssetFileManagement,
        descriptor: AssetDescriptor,
    ) -> TikTokCreatorProcessorState:
        del client
        del fm
        del descriptor
        if not settings.redis_dsn:
            return TikTokCreatorProcessorState(queue=None)
        queue = RedisCreatorQueue(
            settings.redis_dsn,
            settings.worker_id or 'scrape-upload',
            platform='tiktok',
            key_namespace='scrape',
        )
        tiers = parse_priority_queues(
            settings.tiktok_creator_priority_queues,
        )
        queue._tiers = tiers
        queue._key_queues = queue._build_queue_keys(tiers)
        return TikTokCreatorProcessorState(queue=queue)

    async def handle_brotli_error(
        self,
        *,
        filename: str,
        content_id: str,
        context: AssetProcessingContext,
        exc: brotli.error,
    ) -> bool:
        del exc
        if not is_username_file(filename, context.descriptor):
            # The queue finds creators by username; an account ID in
            # its place would be scraped as someone's username.
            return False
        state: TikTokCreatorProcessorState = context.state
        if state.queue is not None:
            await state.queue.schedule_if_absent(
                content_id,
                content_id,
                0,
            )
            await context.fm.delete(
                filename, fail_ok=False, expected=context.identity,
            )
        return True


@dataclass(frozen=True)
class InstagramCreatorProcessorState:
    queue: RedisCreatorQueue | None


class InstagramCreatorProcessor(AssetProcessor):
    async def setup(
        self,
        *,
        settings: ScrapeUploadSettings,
        client: ExchangeClient,
        fm: AssetFileManagement,
        descriptor: AssetDescriptor,
    ) -> InstagramCreatorProcessorState:
        del client
        del fm
        del descriptor
        if not settings.redis_dsn:
            return InstagramCreatorProcessorState(queue=None)
        queue = RedisCreatorQueue(
            settings.redis_dsn,
            settings.worker_id or 'scrape-upload',
            platform='instagram',
            key_namespace='scrape',
        )
        tiers = parse_priority_queues(
            settings.instagram_creator_priority_queues,
        )
        queue._tiers = tiers
        queue._key_queues = queue._build_queue_keys(tiers)
        return InstagramCreatorProcessorState(queue=queue)

    async def handle_brotli_error(
        self,
        *,
        filename: str,
        content_id: str,
        context: AssetProcessingContext,
        exc: brotli.error,
    ) -> bool:
        del exc
        if not is_username_file(filename, context.descriptor):
            # The queue finds creators by username; an account ID in
            # its place would be scraped as someone's username.
            return False
        state: InstagramCreatorProcessorState = context.state
        if state.queue is not None:
            await state.queue.schedule_if_absent(
                content_id,
                content_id,
                0,
            )
            await context.fm.delete(
                filename, fail_ok=False, expected=context.identity,
            )
        return True


@dataclass(frozen=True)
class TikTokVideoProcessorState:
    scrape_queue: VideoScrapeQueue | None


class TikTokVideoProcessor(AssetProcessor):
    async def setup(
        self,
        *,
        settings: ScrapeUploadSettings,
        client: ExchangeClient,
        fm: AssetFileManagement,
        descriptor: AssetDescriptor,
    ) -> TikTokVideoProcessorState:
        del client
        del fm
        del descriptor
        if not settings.redis_dsn:
            return TikTokVideoProcessorState(scrape_queue=None)
        redis: aioredis.Redis = redis_from_url(
            settings.redis_dsn,
            component='scrape-upload-tiktok-video-queue',
            decode_responses=True,
        )
        queue_settings: VideoScrapeQueueSettings = (
            VideoScrapeQueueSettings()
        )
        return TikTokVideoProcessorState(
            scrape_queue=make_video_scrape_queue(
                platform='tiktok',
                redis=redis,
                settings=queue_settings,
                component='scrape-upload-tiktok-video-queue',
            ),
        )

    async def handle_brotli_error(
        self,
        *,
        filename: str,
        content_id: str,
        context: AssetProcessingContext,
        exc: brotli.error,
    ) -> bool:
        del exc
        state: TikTokVideoProcessorState = context.state
        if state.scrape_queue is None:
            logging.warning(
                'Cannot reschedule corrupt TikTok video without Redis '
                'queue',
                extra={'filename': filename, 'video_id': content_id},
            )
            return True
        await state.scrape_queue.force_enqueue(
            content_id,
            source='scrape_upload_corrupt_video_file',
        )
        await context.fm.delete(
            filename, fail_ok=False, expected=context.identity,
        )
        return True


PROCESSORS: dict[tuple[str, str], AssetProcessor] = {
    ('youtube', 'channel'): YouTubeChannelProcessor(),
    ('youtube', 'video'): YouTubeVideoProcessor(),
    ('tiktok', 'creator'): TikTokCreatorProcessor(),
    ('tiktok', 'video'): TikTokVideoProcessor(),
    ('instagram', 'creator'): InstagramCreatorProcessor(),
}


def processor_for(descriptor: AssetDescriptor) -> AssetProcessor:
    return PROCESSORS.get(
        (descriptor.platform, descriptor.entity),
        AssetProcessor(),
    )


def descriptor_for(platform: str, entity: str) -> AssetDescriptor:
    key: tuple[str, str] = (platform.lower(), entity.lower())
    try:
        return ASSET_DESCRIPTORS[key]
    except KeyError as exc:
        supported: str = ', '.join(
            f'{p}/{e}' for p, e in sorted(ASSET_DESCRIPTORS)
        )
        raise ValueError(
            f'unsupported platform/entity {platform}/{entity}; '
            f'supported: {supported}'
        ) from exc


def _split_csv(value: str) -> list[str]:
    return [
        item.strip()
        for item in value.split(',')
        if item.strip()
    ]


def _append_target_specs(
    specs: list[AssetTargetSpec],
    *,
    platform: str,
    entity: str,
    directories: str | None,
) -> None:
    if directories is None:
        return
    descriptor: AssetDescriptor = descriptor_for(platform, entity)
    for directory in _split_csv(directories):
        specs.append(AssetTargetSpec(
            descriptor=descriptor,
            directory=directory,
        ))


def configured_asset_target_specs(
    settings: ScrapeUploadSettings,
) -> list[AssetTargetSpec]:
    specs: list[AssetTargetSpec] = []
    _append_target_specs(
        specs,
        platform='youtube',
        entity='video',
        directories=settings.youtube_video_data_directory,
    )
    _append_target_specs(
        specs,
        platform='youtube',
        entity='channel',
        directories=settings.youtube_channel_data_directory,
    )
    _append_target_specs(
        specs,
        platform='tiktok',
        entity='video',
        directories=settings.tiktok_video_data_directory,
    )
    _append_target_specs(
        specs,
        platform='tiktok',
        entity='creator',
        directories=settings.tiktok_creator_data_directory,
    )
    _append_target_specs(
        specs,
        platform='tiktok',
        entity='hashtag',
        directories=settings.tiktok_hashtag_data_directory,
    )
    _append_target_specs(
        specs,
        platform='instagram',
        entity='creator',
        directories=settings.ig_creator_data_directory,
    )
    _append_target_specs(
        specs,
        platform='twitch',
        entity='creator',
        directories=settings.twitch_creator_data_directory,
    )
    _append_target_specs(
        specs,
        platform='onlyfans',
        entity='creator',
        directories=settings.onlyfans_creator_data_directory,
    )
    if not specs:
        raise ValueError(
            'no scraper data directories configured for upload'
        )
    return specs


def is_upload_file(filename: str, descriptor: AssetDescriptor) -> bool:
    if not filename.endswith(COMPRESSED_JSON_SUFFIX):
        return False
    if '.tmp' in filename:
        return False
    if AssetFileManagement.is_marker(filename):
        return False
    return filename.startswith(
        descriptor.prefixes + descriptor.username_prefixes,
    )


def is_username_file(filename: str, descriptor: AssetDescriptor) -> bool:
    '''Whether *filename* names a creator by username, not by ID.'''
    return filename.startswith(descriptor.username_prefixes)


def content_id_from_filename(
    filename: str, descriptor: AssetDescriptor,
) -> str:
    candidates: tuple[str, ...] = (
        descriptor.prefixes + descriptor.id_prefixes
        + descriptor.username_prefixes
    )
    for prefix in sorted(candidates, key=len, reverse=True):
        if filename.startswith(prefix):
            return filename[
                len(prefix):-len(COMPRESSED_JSON_SUFFIX)
            ]
    raise ValueError(
        f'filename does not match {descriptor.platform}/'
        f'{descriptor.entity}: {filename}'
    )


def _is_target_upload_file(
    name: str, descriptor: AssetDescriptor,
) -> bool:
    return (
        name.endswith(COMPRESSED_JSON_SUFFIX)
        and is_upload_file(name, descriptor)
    )


def iter_asset_files(
    fm: AssetFileManagement,
    descriptor: AssetDescriptor,
) -> list[str]:
    return [
        name
        for name in fm.list_base(suffix=COMPRESSED_JSON_SUFFIX)
        if _is_target_upload_file(name, descriptor)
    ]


def bulk_config(
    settings: ScrapeUploadSettings,
    descriptor: AssetDescriptor,
) -> BulkUploadConfig:
    return BulkUploadConfig(
        schema_owner=descriptor.schema_owner,
        schema_version=descriptor.schema_version,
        platform=descriptor.platform,
        entity=descriptor.entity,
        exchange_url=settings.exchange_url,
        progress_timeout_seconds=(
            settings.bulk_progress_timeout_seconds
        ),
        filename_prefix=descriptor.filename_prefix,
    )


async def prepare_asset_line(
    filename: str,
    *,
    fm: AssetFileManagement,
    descriptor: AssetDescriptor,
    validator: SchemaValidator,
    settings: ScrapeUploadSettings | None = None,
    client: ExchangeClient | None = None,
    processor: AssetProcessor | None = None,
    state: Any = None,
) -> PreparedAsset | None:
    '''Read, convert and validate one pending file. Returns ``None`` if
    there is nothing to upload: the file was already uploaded, is not
    valid (then it is marked), or changed while it was being read (then
    a later pass picks it up).'''
    content_id: str = content_id_from_filename(filename, descriptor)
    active_processor: AssetProcessor = (
        processor if processor is not None else processor_for(descriptor)
    )
    context: AssetProcessingContext = AssetProcessingContext(
        settings=settings or ScrapeUploadSettings(_env_file=None),
        client=client,
        fm=fm,
        descriptor=descriptor,
        state=state,
    )

    async def prepare() -> PreparedAsset | None:
        loaded: LoadedAsset | None = await _load_file(
            filename, content_id, context, active_processor,
        )
        if loaded is None:
            return None
        return await _finish_file(loaded, active_processor, validator)

    return await _guard_file_changes(
        prepare(), filename, content_id, descriptor,
    )


async def _guard_file_changes[T](
    work: Awaitable[T], filename: str, content_id: str,
    descriptor: AssetDescriptor,
) -> T | None:
    '''The result of *work* on one file, or ``None`` if the file was
    replaced or removed meanwhile; a later pass picks up a new
    version.'''
    log_extra: dict[str, Any] = {
        'filename': filename, 'content_id': content_id,
    }
    try:
        return await work
    except FileReplacedError:
        METRIC_ASSET_FILE_CONFLICTS.labels(
            platform=descriptor.platform, entity=descriptor.entity,
            stage='prepare',
        ).inc()
        logging.debug(
            'Asset file was replaced while preparing it', extra=log_extra,
        )
    except FileNotFoundError:
        # Listed, then moved to uploaded/ or deleted.
        logging.debug(
            'Asset file vanished before upload', extra=log_extra,
        )
    return None


def _take_scraped_at(
    data: Any, descriptor: AssetDescriptor,
) -> datetime | None:
    '''Return the scrape time of *data*, or ``None`` if it has no usable
    one, and remove the descriptor's local-only fields from *data*.'''
    if not isinstance(data, dict):
        return None
    value: Any = data.get('scraped_timestamp')
    name: str
    for name in descriptor.local_only_fields:
        data.pop(name, None)
    return parse_scraped_at(value)


async def _superseding_version(
    filename: str, data: Any, scraped_at: datetime | None,
    context: AssetProcessingContext,
) -> int | None:
    '''The version of the scrape on another host that makes this file
    obsolete, or ``None`` if there is none or that is not certain.'''
    settings: ScrapeUploadSettings = context.settings
    platform: str = context.descriptor.platform
    entity: str = context.descriptor.entity
    variant: str | None = freshness_variant(platform, entity, filename)
    if (
        settings.freshness_mode == 'off' or variant is None
        or not isinstance(data, dict)
    ):
        return None
    index: FreshnessIndex | None = freshness_index(
        settings, SCRAPER_LABEL,
    )
    if index is None:
        return None

    target: FreshnessTarget | None = freshness_target(
        platform, entity, filename, data,
    )
    newest: int | None = None
    superseded: bool = False
    outcome: str
    if target is None:
        outcome = 'no_id'
    elif scraped_at is None:
        outcome = 'no_timestamp'
    elif datetime.now(UTC) - scraped_at <= FRESHNESS_MIN_AGE:
        outcome = 'recent'
    else:
        newest = await index.lookup(target)
        if newest is None:
            outcome = 'unknown'
        elif newest <= to_version(scraped_at + CLOCK_MARGIN):
            outcome = 'current'
        else:
            superseded = True
            outcome = 'superseded'
    if not superseded or settings.freshness_mode == 'log':
        # In delete mode, the result of the deletion is counted.
        _count_freshness(context, variant, outcome)
    return newest if superseded else None


def _count_freshness(
    context: AssetProcessingContext, variant: str, outcome: str,
) -> None:
    METRIC_FRESHNESS_CHECKS.labels(
        platform=context.descriptor.platform,
        entity=context.descriptor.entity,
        variant=variant, outcome=outcome,
    ).inc()


async def _skip_superseded(
    filename: str, data: Any, scraped_at: datetime | None,
    context: AssetProcessingContext, identity: FileIdentity,
) -> bool:
    '''Delete a file that another host has scraped again since. In log
    mode, only report it.

    :returns: whether to leave the file out of this upload pass.
    :raises FileReplacedError: if the file was replaced meanwhile.
    :raises FileNotFoundError: if the file is gone.
    '''
    newest: int | None = await _superseding_version(
        filename, data, scraped_at, context,
    )
    if newest is None:
        return False
    delete: bool = context.settings.freshness_mode == 'delete'
    _LOGGER.log(
        logging.DEBUG if delete else logging.INFO,
        'Another host has a newer scrape of this asset',
        extra={
            'asset_filename': filename,
            'scraped_at': str(scraped_at),
            'newest_scrape': str(
                datetime.fromtimestamp(newest / 1_000_000, UTC),
            ),
            'deleting': delete,
        },
    )
    if not delete:
        return False
    variant: str = freshness_variant(
        context.descriptor.platform, context.descriptor.entity, filename,
    ) or ''
    try:
        await context.fm.delete(filename, fail_ok=True, expected=identity)
    except (FileReplacedError, FileNotFoundError):
        raise
    except OSError as exc:
        _LOGGER.warning(
            'Could not delete a superseded file; not uploading it',
            extra={'asset_filename': filename, 'error': repr(exc)},
        )
        _count_freshness(context, variant, 'delete_failed')
        return True
    _count_freshness(context, variant, 'deleted')
    return True


def _payload_content_id(
    record: dict[str, Any], filename: str,
    descriptor: AssetDescriptor, validator: SchemaValidator,
) -> str:
    '''The id the API reports results by, see
    :attr:`PreparedAsset.content_id`.'''
    content_id: str | None = validator.content_id(record)
    if content_id:
        return content_id
    if descriptor.entity == 'creator':
        # The API does not derive an id from the filename, and a
        # username is not one.
        return ''
    return content_id_from_filename(filename, descriptor)


async def _load_file(
    filename: str,
    content_id: str,
    context: AssetProcessingContext,
    active_processor: AssetProcessor,
) -> LoadedAsset | None:
    '''Read and decode one file. Returns ``None`` if there is nothing to
    upload or the file cannot be read.

    :raises FileReplacedError: if the file was replaced meanwhile.
    :raises FileNotFoundError: if the file is gone.
    '''
    fm: AssetFileManagement = context.fm
    try:
        probed: FileIdentity
        superseded: bool
        probed, superseded = await fm.probe(filename)
        if superseded:
            logging.debug(
                'Asset file superseded, deleting',
                extra={'filename': filename, 'content_id': content_id},
            )
            await fm.delete(filename, fail_ok=False, expected=probed)
            return None
        snapshot: AssetSnapshot = await fm.snapshot(filename)
        context = replace(context, identity=snapshot.identity)
        data: dict[str, Any] = await asyncio.to_thread(snapshot.decode)
    except (FileReplacedError, FileNotFoundError):
        raise
    except brotli.error as exc:
        handled: bool = await active_processor.handle_brotli_error(
            filename=filename,
            content_id=content_id,
            context=context,
            exc=exc,
        )
        if handled:
            return None
        logging.warning(
            'Failed to decompress asset file; marking invalid',
            exc_info=exc,
            extra={'filename': filename, 'content_id': content_id},
        )
        await fm.mark_invalid(filename, expected=context.identity)
        return None
    except Exception as exc:
        logging.warning(
            'Failed to read asset file',
            extra={
                'filename': filename,
                'content_id': content_id,
                'error': repr(exc),
            },
        )
        return None
    return LoadedAsset(
        filename=filename, content_id=content_id, data=data,
        context=context,
    )


async def _finish_file(
    loaded: LoadedAsset,
    active_processor: AssetProcessor,
    validator: SchemaValidator,
) -> PreparedAsset | None:
    '''Check, convert and validate a file that :func:`_load_file` read.

    :raises FileReplacedError: if the file was replaced meanwhile.
    :raises FileNotFoundError: if the file is gone.
    '''
    filename: str = loaded.filename
    content_id: str = loaded.content_id
    data: Any = loaded.data
    context: AssetProcessingContext = loaded.context
    identity: FileIdentity = context.identity
    fm: AssetFileManagement = context.fm
    descriptor: AssetDescriptor = context.descriptor
    scraped_at: datetime | None = _take_scraped_at(data, descriptor)
    if await _skip_superseded(
        filename, data, scraped_at, context, identity,
    ):
        return None
    try:
        record: dict[str, Any] | None = (
            await active_processor.prepare_record(
                data,
                filename=filename,
                content_id=content_id,
                context=context,
            )
        )
    except (FileReplacedError, FileNotFoundError):
        raise
    except VideoAgeConfigurationError:
        # A configuration error must stop the uploader, not become a
        # local .invalid marker or an endlessly deferred record.
        raise
    except TooOldPersistenceError as exc:
        METRIC_VIDEO_UPLOAD_AGE.labels(outcome='deferred').inc()
        _LOGGER.warning(
            'Keeping old video for retry after age-policy failure',
            extra={'asset_filename': filename, 'error': repr(exc)},
        )
        return None
    except AssetLookupError as exc:
        _LOGGER.warning(
            'Keeping asset file for retry after a failed lookup',
            extra={'asset_filename': filename, 'error': repr(exc)},
        )
        return None
    except Exception as exc:
        logging.warning(
            'Failed to parse asset record; marking invalid',
            extra={
                'filename': filename,
                'content_id': content_id,
                'error': repr(exc),
            },
        )
        await fm.mark_invalid(filename, expected=context.identity)
        return None
    if record is None:
        return None

    if not await validate_upload_record(
        record,
        validator,
        fm,
        filename,
        invalid_log_message=(
            'Asset record failed schema validation, '
            'marking invalid and skipping upload'
        ),
        mark_invalid_warning='Failed to mark asset file invalid',
        log_extra={
            'platform': descriptor.platform,
            'entity': descriptor.entity,
            'content_id': content_id,
        },
        identity=identity,
    ):
        return None

    return PreparedAsset(
        content_id=_payload_content_id(
            record, filename, descriptor, validator,
        ),
        filename=filename,
        line=ndjson_line(record),
        record=record,
        identity=identity,
        scraped_at=scraped_at,
    )


async def resume_bulk_target(
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
) -> None:
    descriptor: AssetDescriptor = target.descriptor
    processor: AssetProcessor = (
        target.processor if target.processor is not None
        else processor_for(descriptor)
    )
    context: AssetProcessingContext = AssetProcessingContext(
        settings=settings,
        client=client,
        fm=target.fm,
        descriptor=descriptor,
        state=target.state,
    )
    await resume_pending_bulk_uploads(
        target.fm,
        client,
        settings.exchange_url,
        poll_timeout_seconds=(
            settings.bulk_progress_timeout_seconds
        ),
        max_age=_orphan_max_age(settings),
        **processor.bulk_kwargs(context),
    )


def _processing(
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
) -> tuple[AssetProcessor, AssetProcessingContext]:
    processor: AssetProcessor = (
        target.processor if target.processor is not None
        else processor_for(target.descriptor)
    )
    context: AssetProcessingContext = AssetProcessingContext(
        settings=settings,
        client=client,
        fm=target.fm,
        descriptor=target.descriptor,
        state=target.state,
    )
    return processor, context


def _set_in_flight_gauge(target: AssetUploadTarget) -> None:
    METRIC_BULK_JOBS_IN_FLIGHT.labels(
        platform=target.descriptor.platform,
        scraper=SCRAPER_LABEL,
        entity=target.descriptor.entity,
        worker_id=get_worker_id(),
    ).set(len(target.upload.in_flight_job_ids))


async def _emit_batch_outcome(
    outcome: BulkBatchOutcome,
    *,
    target: AssetUploadTarget,
    processor: AssetProcessor,
    context: AssetProcessingContext,
) -> None:
    async def _on_success_ids(content_ids: list[str]) -> None:
        await processor.on_success_ids(content_ids, context)

    await emit_bulk_batch_metrics(
        outcome,
        platform=target.descriptor.platform,
        scraper=SCRAPER_LABEL,
        entity=target.descriptor.entity,
        batches_counter=METRIC_UPLOAD_BATCHES,
        uploaded_counter=METRIC_BACKGROUND_UPLOADS,
        failed_counter=METRIC_UPLOADS_FAILED,
        missing_result_counter=METRIC_UPLOADS_MISSING_RESULT,
        on_success_ids=_on_success_ids,
        duplicates_counter=METRIC_BULK_UPLOAD_DUPLICATES,
    )


async def _next_upload_names(
    target: AssetUploadTarget, count: int,
) -> list[str]:
    '''Up to *count* upload-file names for *target* that are not in an
    in-flight batch. Returns ``[]`` once at the end of each listing
    pass; the next call starts a new pass.'''
    upload: TargetUploadState = target.upload
    if upload.listing is None:
        upload.listing = StreamingListing(
            target.fm.base_dir, chunk_size=LISTING_CHUNK_SIZE,
        )
    names: list[str] = []
    while len(names) < count:
        if not upload.pending:
            if upload.pass_ended:
                # Report the end of the pass on its own so the next
                # listing pass starts only after these names are in
                # flight or gone.
                if not names:
                    upload.pass_ended = False
                    upload.candidate_mtime_ns = None
                break
            chunk: list[str]
            ended: bool
            if upload.candidate_mtime_ns is None:
                upload.candidate_mtime_ns = (
                    target.fm.base_dir.stat().st_mtime_ns
                )
            chunk, ended = await upload.listing.next_chunk()
            upload.pending.extend(
                name for name in chunk
                if _is_target_upload_file(name, target.descriptor)
            )
            upload.pass_ended = ended
            continue
        name: str = upload.pending.popleft()
        if name not in upload.in_flight_files:
            names.append(name)
    return names


async def _finalize_in_background(
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
    job_id: str,
    batch_id: str,
    batch_records: list[tuple[str, str]],
    companions: dict[str, list[str]] | None = None,
    identities: dict[str, FileIdentity] | None = None,
) -> None:
    '''Wait for one POSTed job, apply its results and emit metrics.
    Always frees its files, even on error or cancellation.'''
    processor: AssetProcessor
    context: AssetProcessingContext
    processor, context = _processing(settings, target, client)
    files: set[str] = _batch_files(batch_records, companions)
    try:
        outcome: BulkBatchOutcome = await finalize_prepared_bulk_batch(
            job_id,
            batch_id,
            None,
            batch_records,
            bulk_config(settings, target.descriptor),
            client=client,
            fm=target.fm,
            companions=companions,
            identities=identities,
            **processor.bulk_kwargs(context),
        )
        await _emit_batch_outcome(
            outcome, target=target, processor=processor, context=context,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logging.error(
            'Bulk finalize failed',
            extra={
                'job_id': job_id,
                'batch_id': batch_id,
                'platform': target.descriptor.platform,
                'entity': target.descriptor.entity,
                'records': len(batch_records),
                'error': repr(exc),
            },
        )
        METRIC_UPLOAD_BATCHES.labels(
            platform=target.descriptor.platform,
            scraper=SCRAPER_LABEL,
            entity=target.descriptor.entity,
            mode='bulk',
            worker_id=get_worker_id(),
            outcome='finalize_error',
        ).inc()
    finally:
        target.upload.in_flight_files -= files
        target.upload.files_released = True
        target.upload.release_count += 1
        task: asyncio.Task | None = asyncio.current_task()
        if task is not None:
            target.upload.in_flight_jobs.discard(task)
            target.upload.in_flight_job_ids.pop(task, None)
        _set_in_flight_gauge(target)


def _batch_files(
    batch_records: list[tuple[str, str]],
    companions: dict[str, list[str]] | None,
) -> set[str]:
    '''Every file a batch covers: its records' files and the files
    merged into them.'''
    files: set[str] = {filename for _cid, filename in batch_records}
    for merged in (companions or {}).values():
        files.update(merged)
    return files


async def _post_batch(
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
    batch_buf: bytearray,
    batch_records: list[tuple[str, str]],
    companions: dict[str, list[str]] | None = None,
    identities: dict[str, FileIdentity] | None = None,
) -> int:
    '''POST one batch and hand its finalize to a background task.
    Returns the number of records POSTed; 0 for an empty batch or a
    failed POST, so the round-robin does not re-post the same files
    right away (they come back on a later pass).'''
    if not batch_records:
        return 0
    processor: AssetProcessor
    context: AssetProcessingContext
    processor, context = _processing(settings, target, client)
    job_id: str
    batch_id: str
    err: BulkBatchOutcome | None
    job_id, batch_id, err = await post_prepared_bulk_batch(
        bytes(batch_buf),
        batch_records,
        bulk_config(settings, target.descriptor),
        client=client,
        fm=target.fm,
        companions=companions,
        identities=identities,
    )
    # Also after a failed POST, so a failing API is not sent a small
    # batch on every drain.
    target.upload.last_post_at = monotonic()
    if err is not None:
        await _emit_batch_outcome(
            err, target=target, processor=processor, context=context,
        )
        return 0
    target.upload.in_flight_files.update(
        _batch_files(batch_records, companions)
    )
    task: asyncio.Task = asyncio.create_task(_finalize_in_background(
        settings=settings,
        target=target,
        client=client,
        job_id=job_id,
        batch_id=batch_id,
        batch_records=list(batch_records),
        companions=companions,
        identities=identities,
    ))
    target.upload.in_flight_jobs.add(task)
    target.upload.in_flight_job_ids[task] = job_id
    _set_in_flight_gauge(target)
    return len(batch_records)


def _orphan_max_age(settings: ScrapeUploadSettings) -> timedelta:
    return timedelta(hours=settings.bulk_orphan_max_age_hours)


async def _orphaned_job_count(
    settings: ScrapeUploadSettings, target: AssetUploadTarget,
) -> int:
    '''Number of ``.bulk`` state files of *target* that no in-flight
    finalize task owns: jobs whose finalize gave up (e.g. the progress
    WebSocket failed) and that only a resume can reconcile. Orphans
    submitted more than ``bulk_orphan_max_age_hours`` ago are dead:
    their state files are deleted and not counted, so they stop
    holding ``max_active_bulk_jobs`` slots.'''
    max_age: timedelta = _orphan_max_age(settings)
    count: int = 0
    owned: set[str]
    states: list[BulkUploadState]
    while True:
        owned = set(target.upload.in_flight_job_ids.values())
        states = await asyncio.to_thread(list_bulk_states, target.fm)
        if owned == set(target.upload.in_flight_job_ids.values()):
            break
        # A job ended meanwhile. Whether it left its state file behind
        # is not certain from this list, so read it again.
    state: BulkUploadState
    for state in states:
        if state.job_id in owned:
            continue
        if bulk_state_is_stale(state, max_age=max_age):
            logging.warning(
                'Discarding expired orphaned bulk job',
                extra={
                    'platform': target.descriptor.platform,
                    'entity': target.descriptor.entity,
                    'job_id': state.job_id,
                    'created_at': state.created_at,
                    'max_age_hours': settings.bulk_orphan_max_age_hours,
                },
            )
            await delete_bulk_state(target.fm, state.job_id)
            continue
        count += 1
    return count


async def _resume_in_background(
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
) -> None:
    '''Reconcile *target*'s orphaned bulk jobs via status polling.'''
    try:
        await resume_bulk_target(
            settings=settings, target=target, client=client,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        logging.error(
            'Resuming orphaned bulk jobs failed',
            extra={
                'platform': target.descriptor.platform,
                'entity': target.descriptor.entity,
                'error': repr(exc),
            },
        )
    finally:
        upload: TargetUploadState = target.upload
        task: asyncio.Task | None = asyncio.current_task()
        if task is not None:
            upload.in_flight_jobs.discard(task)
        upload.resume_task = None
        upload.resume_retry_at = monotonic() + ROUND_ROBIN_POLL_SECONDS


def _start_orphan_resume(
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
    orphans: int,
) -> None:
    '''Start one background resume of *target*'s orphaned jobs.
    Call only while the target has no in-flight finalize tasks: the
    resume reconciles every state file of the target.'''
    upload: TargetUploadState = target.upload
    logging.warning(
        'Orphaned bulk jobs reached the cap; resuming them',
        extra={
            'platform': target.descriptor.platform,
            'entity': target.descriptor.entity,
            'orphaned_jobs': orphans,
        },
    )
    task: asyncio.Task = asyncio.create_task(_resume_in_background(
        settings=settings, target=target, client=client,
    ))
    upload.resume_task = task
    upload.in_flight_jobs.add(task)


async def _count_upload_candidates(
    target: AssetUploadTarget, want: int,
) -> int:
    '''
    Count the names *target* could upload next, reading listing
    chunks into the pending queue until at least *want* are found or
    the listing pass ends. Only names are read, no file contents.

    Keep partial candidates after a pass ends. Only restart that pass
    when directory entries change or in-flight files become available.

    :param target: the upload target
    :param want: the number of names that makes a full batch
    :returns: the number of names found, capped near *want*
    :raises: OSError when the directory cannot be listed
    '''

    upload: TargetUploadState = target.upload
    if upload.listing is None:
        upload.listing = StreamingListing(
            target.fm.base_dir, chunk_size=LISTING_CHUNK_SIZE,
        )
    count: int = sum(
        1 for name in upload.pending if name not in upload.in_flight_files
    )
    if count >= want:
        return count
    # Capture before reading: a file arriving during the pass must
    # invalidate the cache on the next call, even if scandir missed it.
    mtime_ns: int = target.fm.base_dir.stat().st_mtime_ns
    if upload.pass_ended:
        if (
            upload.candidate_mtime_ns == mtime_ns
            and not upload.files_released
        ):
            return count
        upload.pending.clear()
        upload.pass_ended = False
        upload.files_released = False
        count = 0
        upload.candidate_mtime_ns = None
    if upload.candidate_mtime_ns is None:
        upload.candidate_mtime_ns = mtime_ns
    while count < want and not upload.pass_ended:
        chunk: list[str]
        ended: bool
        chunk, ended = await upload.listing.next_chunk()
        names: list[str] = [
            name for name in chunk
            if _is_target_upload_file(name, target.descriptor)
        ]
        upload.pending.extend(names)
        count += sum(
            1 for name in names if name not in upload.in_flight_files
        )
        upload.pass_ended = ended
    return count


async def _hold_partial_batch(
    settings: ScrapeUploadSettings, target: AssetUploadTarget,
) -> bool:
    '''
    True when *target* must not POST now: its last POST was less than
    ``partial_batch_interval_seconds`` ago and fewer than
    ``bulk_batch_size`` files are waiting. Sets
    ``upload.partial_deferred`` while files wait.

    :param settings: scrape-upload settings
    :param target: the upload target
    :returns: whether to skip this target for now
    :raises: OSError when the directory cannot be listed
    '''

    upload: TargetUploadState = target.upload
    interval: float = settings.partial_batch_interval_seconds
    if (
        interval <= 0
        or upload.last_post_at is None
        or monotonic() - upload.last_post_at >= interval
    ):
        upload.partial_deferred = False
        return False
    want: int = max(settings.bulk_batch_size, 1)
    waiting: int = await _count_upload_candidates(target, want)
    if waiting >= want:
        upload.partial_deferred = False
        return False
    upload.partial_deferred = waiting > 0
    return True


def partial_batch_due(
    settings: ScrapeUploadSettings, targets: list[AssetUploadTarget],
) -> bool:
    '''True when a target holds back a partial batch whose
    ``partial_batch_interval_seconds`` has passed, so a drain should
    run even though no file changed.'''

    now: float = monotonic()
    target: AssetUploadTarget
    for target in targets:
        upload: TargetUploadState = target.upload
        if (
            upload.partial_deferred
            and upload.last_post_at is not None
            and now - upload.last_post_at
            >= settings.partial_batch_interval_seconds
        ):
            return True
    return False


def lookup_retry_due(
    targets: list[AssetUploadTarget], now: float,
) -> bool:
    '''True when a target whose lookup failed may try again, so a drain
    should run even though no file changed.'''
    return any(
        target.upload.lookup_retry_at is not None
        and now >= target.upload.lookup_retry_at
        for target in targets
    )


@dataclass
class _BatchSlot:
    '''One record of a batch being built: every file for its content
    id, oldest first, and the NDJSON line of their merged record.'''
    content_id: str
    files: list[PreparedAsset]
    line: bytes

    @property
    def primary(self) -> str:
        '''The newest file: the one the batch records name.'''
        return self.files[-1].filename


def _oldest_first(files: list[PreparedAsset]) -> list[PreparedAsset]:
    '''Sort by scrape time if every file has one, else by mtime.'''
    if all(asset.scraped_at is not None for asset in files):
        return sorted(files, key=lambda a: (a.scraped_at, a.filename))
    return sorted(files, key=lambda a: (a.identity.mtime_ns, a.filename))


class _BatchBuilder:
    '''Builds one bulk batch with one record per content id.

    The API reports a failure by ``platform_content_id`` only, so two
    records with one id in a batch could not be told apart. Files with
    the same content id (e.g. ``channel-UCx`` and ``channel-rss-UCx``)
    are merged into one record instead: fields are taken from the
    oldest file first, so where files disagree the newest value wins.
    The newest file is the batch record; the others are its
    companions, marked uploaded with it.

    A file whose record has no content id gets a record of its own:
    nothing says that it belongs to the same account as another file.
    The API reports its failure by position.
    '''

    def __init__(self) -> None:
        # By content id, or by filename for a record without one.
        self.slots: dict[tuple[str, str], _BatchSlot] = {}
        # A file can be listed twice, and hold another account the
        # second time. The outcome of a job is applied by filename, so
        # only the first version is in the batch; the other stays
        # pending, because it is not the file that was submitted.
        self.filenames: set[str] = set()
        self.size: int = 0

    def _slot(self, asset: PreparedAsset) -> _BatchSlot | None:
        return self.slots.get(self._key(asset))

    @staticmethod
    def _key(asset: PreparedAsset) -> tuple[str, str]:
        if asset.content_id:
            return asset.content_id, ''
        return '', asset.filename

    @staticmethod
    def _merged(
        slot: _BatchSlot, asset: PreparedAsset,
    ) -> tuple[list[PreparedAsset], bytes]:
        files: list[PreparedAsset] = _oldest_first([*slot.files, asset])
        merged: dict[str, Any] = {}
        file: PreparedAsset
        for file in files:
            merged.update(file.record)
        return files, ndjson_line(merged)

    def fits(
        self, asset: PreparedAsset, *, max_records: int, max_bytes: int,
    ) -> bool:
        '''Whether adding this file keeps the batch within its caps.
        An empty batch always takes it.'''
        if not self.slots or asset.filename in self.filenames:
            return True
        slot: _BatchSlot | None = self._slot(asset)
        if slot is None:
            return (
                len(self.slots) < max_records
                and self.size + len(asset.line) <= max_bytes
            )
        _files, merged = self._merged(slot, asset)
        return self.size - len(slot.line) + len(merged) <= max_bytes

    def add(self, asset: PreparedAsset) -> None:
        if asset.filename in self.filenames:
            return
        self.filenames.add(asset.filename)
        slot: _BatchSlot | None = self._slot(asset)
        if slot is None:
            self.slots[self._key(asset)] = _BatchSlot(
                content_id=asset.content_id, files=[asset],
                line=asset.line,
            )
            self.size += len(asset.line)
            return
        files: list[PreparedAsset]
        merged: bytes
        files, merged = self._merged(slot, asset)
        logging.debug(
            'Merging asset files with the same content id',
            extra={
                'content_id': asset.content_id,
                'filenames': [file.filename for file in files],
            },
        )
        self.size += len(merged) - len(slot.line)
        slot.files = files
        slot.line = merged

    def build(self) -> tuple[
        bytearray, list[tuple[str, str]], dict[str, list[str]],
        dict[str, FileIdentity],
    ]:
        '''Return ``(batch_buf, batch_records, companions,
        identities)``.'''
        batch_buf: bytearray = bytearray()
        batch_records: list[tuple[str, str]] = []
        companions: dict[str, list[str]] = {}
        identities: dict[str, FileIdentity] = {}
        slot: _BatchSlot
        for slot in self.slots.values():
            batch_buf.extend(slot.line)
            batch_records.append((slot.content_id, slot.primary))
            if len(slot.files) > 1:
                companions[slot.primary] = [
                    file.filename for file in slot.files[:-1]
                ]
            identities.update(
                (file.filename, file.identity) for file in slot.files
            )
        return batch_buf, batch_records, companions, identities


def consume_force_pass(upload: TargetUploadState) -> bool:
    '''Consume *upload*'s forced fresh-pass flag.

    When set, closes any open listing, clears pending names and resets
    the pass markers so the next listing starts from scratch. Leaves
    ``in_flight_*``, ``files_released``, ``last_post_at`` and
    ``partial_deferred`` alone. Returns whether the flag was set.
    '''
    if not upload.force_pass:
        return False
    upload.force_pass = False
    if upload.listing is not None:
        upload.listing.close()
        upload.listing = None
    upload.pending.clear()
    upload.pass_ended = False
    upload.candidate_mtime_ns = None
    return True


async def _prepare_round(
    names: list[str],
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    processor: AssetProcessor,
    context: AssetProcessingContext,
) -> list[PreparedAsset | None]:
    '''Prepare *names* like :func:`prepare_asset_line`, but read them all
    before converting any, so the processor can look up what they need
    in one call. Handles at most ``scrape_upload_concurrency`` files at
    once.

    :returns: one entry per name, in the same order.
    :raises AssetLookupError: if that lookup failed.
    '''
    descriptor: AssetDescriptor = target.descriptor
    limit: asyncio.Semaphore = asyncio.Semaphore(
        max(settings.scrape_upload_concurrency, 1),
    )

    async def load(filename: str) -> LoadedAsset | None:
        content_id: str = content_id_from_filename(filename, descriptor)
        async with limit:
            return await _guard_file_changes(
                _load_file(filename, content_id, context, processor),
                filename, content_id, descriptor,
            )

    async def finish(asset: LoadedAsset | None) -> PreparedAsset | None:
        if asset is None:
            return None
        async with limit:
            return await _guard_file_changes(
                _finish_file(asset, processor, target.validator),
                asset.filename, asset.content_id, descriptor,
            )

    await processor.prefetch(names, [], context)
    loaded: list[LoadedAsset | None] = await asyncio.gather(
        *(load(name) for name in names),
    )
    await processor.prefetch_records(
        [asset.data for asset in loaded if asset is not None], context,
    )
    return await asyncio.gather(*(finish(asset) for asset in loaded))


async def drain_bulk_target_once(
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
) -> int:
    '''Prepare and POST at most one batch for *target* without waiting
    for the server to finish it. Returns the number of records POSTed;
    0 when in-flight plus orphaned jobs already reach
    ``max_active_bulk_jobs``, a partial batch is held back (see
    :func:`_hold_partial_batch`), the POST failed, the listing pass
    ended without eligible files, or a lookup for a round of files failed
    less than ``LOOKUP_RETRY_SECONDS`` ago. Orphaned jobs at the cap with
    nothing in flight start one background resume.'''
    consume_force_pass(target.upload)
    upload: TargetUploadState = target.upload
    if (
        upload.lookup_retry_at is not None
        and monotonic() < upload.lookup_retry_at
    ):
        return 0
    if upload.resume_task is not None:
        upload.partial_deferred = False
        return 0
    cap: int = max(settings.max_active_bulk_jobs, 1)
    orphans: int = await _orphaned_job_count(settings, target)
    if len(upload.in_flight_jobs) + orphans >= cap:
        if (
            not upload.in_flight_jobs
            and orphans >= cap
            and monotonic() >= upload.resume_retry_at
        ):
            _start_orphan_resume(
                settings=settings, target=target, client=client,
                orphans=orphans,
            )
        upload.partial_deferred = False
        return 0
    if upload.lookup_retry_at is not None:
        # Retry now, also with less than a full batch.
        upload.lookup_retry_at = None
        upload.partial_deferred = False
    elif await _hold_partial_batch(settings, target):
        return 0
    processor: AssetProcessor
    context: AssetProcessingContext
    processor, context = _processing(settings, target, client)
    concurrency: int = max(settings.scrape_upload_concurrency, 1)
    batch: _BatchBuilder = _BatchBuilder()
    # A pass can end right after earlier turns consumed its names, while
    # a finalize released files back to the directory (e.g. after it
    # failed). Then try one fresh pass before reporting "nothing to
    # do"; at most one per release, so files that never prepare cannot
    # loop forever and an idle target is scanned once per call.
    while True:
        count: int = concurrency
        if processor.whole_batch_rounds:
            count = max(settings.bulk_batch_size - len(batch.slots), 1)
        names: list[str] = await _next_upload_names(target, count)
        if not names:
            if batch.slots or not upload.files_released:
                break
            upload.files_released = False
            continue
        prepared: list[PreparedAsset | None]
        if processor.whole_batch_rounds:
            try:
                prepared = await _prepare_round(
                    names, settings=settings, target=target,
                    processor=processor, context=context,
                )
            except AssetLookupError as exc:
                _LOGGER.warning(
                    'Lookup for a batch failed; retrying its files later',
                    extra={
                        'platform': target.descriptor.platform,
                        'entity': target.descriptor.entity,
                        'files': len(names),
                        'error': repr(exc.__cause__ or exc),
                    },
                )
                upload.pending.extendleft(reversed(names))
                upload.lookup_retry_at = monotonic() + LOOKUP_RETRY_SECONDS
                break
        else:
            # Let the processor batch its per-file lookups over the rest
            # of this batch instead of making one call per file.
            want: int = max(
                settings.bulk_batch_size - len(batch.slots) - len(names), 0,
            )
            upcoming: list[str] = [
                name for name in itertools.islice(upload.pending, want)
                if name not in upload.in_flight_files
            ]
            await processor.prefetch(names, upcoming, context)
            prepared = await asyncio.gather(*(
                prepare_asset_line(
                    filename,
                    fm=target.fm,
                    descriptor=target.descriptor,
                    validator=target.validator,
                    settings=settings,
                    client=client,
                    processor=processor,
                    state=target.state,
                )
                for filename in names
            ))
        index: int
        for index, entry in enumerate(prepared):
            if entry is None:
                continue
            if len(entry.line) > settings.bulk_max_batch_bytes:
                logging.warning(
                    'Asset record exceeds bulk-batch byte cap',
                    extra={
                        'filename': entry.filename,
                        'content_id': entry.content_id,
                        'record_bytes': len(entry.line),
                        'max_bytes': settings.bulk_max_batch_bytes,
                    },
                )
                continue
            if batch.fits(
                entry,
                max_records=settings.bulk_batch_size,
                max_bytes=settings.bulk_max_batch_bytes,
            ):
                batch.add(entry)
                continue
            # Batch full: this name and the rest of the chunk go
            # back to the front of the queue for the next turn.
            upload.pending.extendleft(reversed(names[index:]))
            return await _post_built_batch(
                settings=settings, target=target, client=client,
                batch=batch,
            )
        if len(batch.slots) >= settings.bulk_batch_size:
            break
    return await _post_built_batch(
        settings=settings, target=target, client=client, batch=batch,
    )


async def _post_built_batch(
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
    batch: _BatchBuilder,
) -> int:
    batch_buf: bytearray
    batch_records: list[tuple[str, str]]
    companions: dict[str, list[str]]
    identities: dict[str, FileIdentity]
    batch_buf, batch_records, companions, identities = batch.build()
    return await _post_batch(
        settings=settings, target=target, client=client,
        batch_buf=batch_buf, batch_records=batch_records,
        companions=companions, identities=identities,
    )


def in_flight_tasks(
    targets: list[AssetUploadTarget],
) -> set[asyncio.Task]:
    '''Every background finalize task of *targets*.'''
    return {
        task for target in targets for task in target.upload.in_flight_jobs
    }


async def publish_pending_counts(
    targets: list[AssetUploadTarget],
) -> None:
    '''Count each target's upload files, find the oldest, set
    ``files_pending_upload`` and ``oldest_pending_file_age_seconds``,
    and log both.'''
    target: AssetUploadTarget
    for target in targets:
        descriptor: AssetDescriptor = target.descriptor
        pending: PendingFiles = await asyncio.to_thread(
            scan_matching_files,
            target.fm.base_dir,
            lambda name, d=descriptor: _is_target_upload_file(name, d),
        )
        labels: dict[str, str] = {
            'platform': descriptor.platform,
            'scraper': SCRAPER_LABEL,
            'entity': descriptor.entity,
            'worker_id': get_worker_id(),
        }
        METRIC_FILES_PENDING_UPLOAD.labels(**labels).set(pending.count)
        age: float = (
            0 if pending.oldest_mtime is None
            else max(0, time.time() - pending.oldest_mtime)
        )
        METRIC_OLDEST_PENDING_FILE_AGE.labels(**labels).set(age)
        logging.info(
            'Files pending upload',
            extra={
                'platform': descriptor.platform,
                'entity': descriptor.entity,
                'count': pending.count,
                'oldest_age_seconds': round(age),
            },
        )


async def pending_count_loop(
    targets: list[AssetUploadTarget], interval_seconds: float,
) -> None:
    '''Refresh ``files_pending_upload`` every *interval_seconds*.'''
    while True:
        try:
            await publish_pending_counts(targets)
        except Exception as exc:
            logging.warning(
                'Counting files pending upload failed',
                extra={'error': repr(exc)},
            )
        await asyncio.sleep(interval_seconds)


async def rejected_purge_loop(
    targets: list[AssetUploadTarget],
    retention_seconds: float,
    interval_seconds: float = 3600.0,
) -> None:
    '''Delete rejected files older than *retention_seconds*, hourly.

    One target failing (an unreadable directory, a full disk) must not
    stop the others, so each purge is guarded on its own.
    '''
    while True:
        for target in targets:
            try:
                removed: int = await asyncio.to_thread(
                    target.fm.purge_rejected, retention_seconds, time.time(),
                )
            except OSError as exc:
                logging.warning(
                    'Purging rejected asset files failed',
                    exc=exc,
                    extra={'base_dir': str(target.fm.base_dir)},
                )
                continue
            if removed:
                logging.info(
                    'Purged rejected asset files',
                    extra={
                        'base_dir': str(target.fm.base_dir),
                        'removed': removed,
                    },
                )
        await asyncio.sleep(interval_seconds)


async def drain_in_flight(
    targets: list[AssetUploadTarget], timeout_seconds: float,
) -> None:
    '''On shutdown: wait up to *timeout_seconds* for background
    finalize tasks, cancel the rest (their ``.bulk`` state files make
    the next start resume them) and close open listings.'''
    pending: set[asyncio.Task] = in_flight_tasks(targets)
    if pending:
        _done, still_running = await asyncio.wait(
            pending, timeout=timeout_seconds,
        )
        task: asyncio.Task
        for task in still_running:
            task.cancel()
        if still_running:
            await asyncio.gather(*still_running, return_exceptions=True)
    target: AssetUploadTarget
    for target in targets:
        listing: StreamingListing | None = target.upload.listing
        if listing is None:
            continue
        target.upload.listing = None
        try:
            listing.close()
        except OSError as exc:
            logging.warning(
                'Closing directory listing failed',
                extra={
                    'platform': target.descriptor.platform,
                    'entity': target.descriptor.entity,
                    'error': repr(exc),
                },
            )


async def drain_bulk_directory(
    *,
    settings: ScrapeUploadSettings,
    descriptor: AssetDescriptor,
    client: ExchangeClient,
    fm: AssetFileManagement,
    validator: SchemaValidator,
) -> None:
    target: AssetUploadTarget = AssetUploadTarget(
        descriptor=descriptor,
        fm=fm,
        validator=validator,
    )
    await drain_targets_round_robin(
        settings=settings,
        targets=[target],
        client=client,
    )


async def enqueue_background_asset(
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
    fm: AssetFileManagement,
    content_id: str,
    source_filename: str,
    record: dict[str, Any],
    identity: FileIdentity,
) -> bool:
    descriptor: AssetDescriptor = target.descriptor
    processor: AssetProcessor = (
        target.processor if target.processor is not None
        else processor_for(descriptor)
    )
    context: AssetProcessingContext = AssetProcessingContext(
        settings=settings,
        client=client,
        fm=fm,
        descriptor=descriptor,
        state=target.state,
    )
    accepted: bool = client.enqueue_upload(
        f'{settings.exchange_url}{ExchangeClient.POST_DATA_API}',
        json={
            'username': descriptor.schema_owner,
            'platform': descriptor.platform,
            'entity': descriptor.entity,
            'version': descriptor.schema_version,
            'source_url': record.get('url'),
            'data': record,
        },
        file_manager=fm,
        filename=source_filename,
        identity=identity,
        platform=descriptor.platform,
        entity=descriptor.entity,
        log_extra={
            'platform': descriptor.platform,
            'entity': descriptor.entity,
            'content_id': content_id,
            'filename': source_filename,
        },
        **processor.background_kwargs(context, content_id),
    )
    if not accepted:
        logging.warning(
            'Background upload queue rejected asset',
            extra={
                'filename': source_filename,
                'content_id': content_id,
            },
        )
    return accepted


async def drain_background_target_once(
    *,
    settings: ScrapeUploadSettings,
    target: AssetUploadTarget,
    client: ExchangeClient,
    queued_files: set[tuple[str, str]] | None = None,
) -> int:
    consume_force_pass(target.upload)
    descriptor: AssetDescriptor = target.descriptor
    fm: AssetFileManagement = target.fm
    processor: AssetProcessor = (
        target.processor if target.processor is not None
        else processor_for(descriptor)
    )
    files: list[str] = await asyncio.to_thread(
        iter_asset_files, fm, descriptor,
    )
    if queued_files is not None:
        base_dir: str = str(fm.base_dir)
        files = [
            filename for filename in files
            if (base_dir, filename) not in queued_files
        ]
    logging.info(
        'Found asset files for background upload',
        extra={
            'base_dir': str(fm.base_dir),
            'platform': descriptor.platform,
            'entity': descriptor.entity,
            'files_length': len(files),
        },
    )
    accepted_count: int = 0
    concurrency: int = max(settings.scrape_upload_concurrency, 1)
    for start in range(0, len(files), concurrency):
        chunk: list[str] = files[start:start + concurrency]
        prepared = await asyncio.gather(*(
            prepare_asset_line(
                filename,
                fm=fm,
                descriptor=descriptor,
                validator=target.validator,
                settings=settings,
                client=client,
                processor=processor,
                state=target.state,
            )
            for filename in chunk
        ))
        for entry in prepared:
            if entry is None:
                continue
            if await enqueue_background_asset(
                settings=settings,
                target=target,
                client=client,
                fm=fm,
                content_id=entry.content_id,
                source_filename=entry.filename,
                record=entry.record,
                identity=entry.identity,
            ):
                accepted_count += 1
                if queued_files is not None:
                    queued_files.add((str(fm.base_dir), entry.filename))
        if accepted_count:
            return accepted_count
    return accepted_count


async def drain_background_directory(
    *,
    settings: ScrapeUploadSettings,
    descriptor: AssetDescriptor,
    client: ExchangeClient,
    fm: AssetFileManagement,
    validator: SchemaValidator,
) -> None:
    target: AssetUploadTarget = AssetUploadTarget(
        descriptor=descriptor,
        fm=fm,
        validator=validator,
    )
    await drain_background_target_once(
        settings=settings,
        target=target,
        client=client,
    )


async def drain_targets_round_robin(
    *,
    settings: ScrapeUploadSettings,
    targets: list[AssetUploadTarget],
    client: ExchangeClient,
    resume_bulk: bool = True,
) -> None:
    if not targets:
        raise ValueError('at least one scrape upload target is required')
    target: AssetUploadTarget
    if settings.upload_mode == 'bulk' and resume_bulk:
        await asyncio.gather(*(
            resume_bulk_target(
                settings=settings,
                target=target,
                client=client,
            )
            for target in targets
        ))

    queued_files: set[tuple[str, str]] = set()
    while True:
        progress_count: int = 0
        for target in targets:
            if settings.upload_mode == 'bulk':
                progress_count += await drain_bulk_target_once(
                    settings=settings,
                    target=target,
                    client=client,
                )
                continue
            progress_count += await drain_background_target_once(
                settings=settings,
                target=target,
                client=client,
                queued_files=queued_files,
            )
        if progress_count:
            continue
        pending: set[asyncio.Task] = in_flight_tasks(targets)
        if not pending:
            return
        # Re-poll every target at least every ROUND_ROBIN_POLL_SECONDS
        # so one hanging job does not stall the others.
        await asyncio.wait(
            pending,
            timeout=ROUND_ROBIN_POLL_SECONDS,
            return_when=asyncio.FIRST_COMPLETED,
        )


@dataclass
class TargetPollState:
    '''Polling baseline of one upload target, keyed by its index in
    ``targets`` rather than by its directory path.'''
    mtime_ns: int | None
    seen_release_count: int
    last_forced_at: float


def _resolve_stat(
    stat: Callable[[Path], os.stat_result] | None,
) -> Callable[[Path], os.stat_result]:
    if stat is not None:
        return stat
    return lambda path: Path(path).stat()


def take_poll_baseline(
    targets: list[AssetUploadTarget],
    now: float,
    previous: list[TargetPollState] | None = None,
    stat: Callable[[Path], os.stat_result] | None = None,
) -> list[TargetPollState]:
    '''Current mtime and release-count baseline for every target.

    ``last_forced_at`` comes from ``previous[index]`` when given, else
    *now*. An ``OSError`` from stat gives ``mtime_ns=None`` and logs a
    warning.
    '''
    stat_fn: Callable[[Path], os.stat_result] = _resolve_stat(stat)
    states: list[TargetPollState] = []
    target: AssetUploadTarget
    for index, target in enumerate(targets):
        base_dir: Path = target.fm.base_dir
        mtime_ns: int | None
        try:
            mtime_ns = stat_fn(base_dir).st_mtime_ns
        except OSError as exc:
            logging.warning(
                'Polling upload directory failed',
                extra={
                    'base_dir': str(base_dir),
                    'error': repr(exc),
                },
            )
            mtime_ns = None
        last_forced_at: float = now
        if previous is not None and index < len(previous):
            last_forced_at = previous[index].last_forced_at
        states.append(TargetPollState(
            mtime_ns=mtime_ns,
            seen_release_count=target.upload.release_count,
            last_forced_at=last_forced_at,
        ))
    return states


def due_targets(
    settings: ScrapeUploadSettings,
    targets: list[AssetUploadTarget],
    states: list[TargetPollState],
    now: float,
    stat: Callable[[Path], os.stat_result] | None = None,
) -> tuple[bool, list[int]]:
    '''Whether a drain is due and which target indices were forced.

    A changed mtime or a due reconcile sets ``force_pass`` on that
    target; only a reconcile updates its ``last_forced_at``. An
    ``OSError`` from stat skips every rule for that target and leaves
    its ``last_forced_at`` alone.
    '''
    stat_fn: Callable[[Path], os.stat_result] = _resolve_stat(stat)
    drain_needed: bool = False
    indices_to_force: list[int] = []
    target: AssetUploadTarget
    for index, target in enumerate(targets):
        state: TargetPollState = states[index]
        base_dir: Path = target.fm.base_dir
        mtime_ns: int
        try:
            mtime_ns = stat_fn(base_dir).st_mtime_ns
        except OSError as exc:
            logging.warning(
                'Polling upload directory failed',
                extra={
                    'base_dir': str(base_dir),
                    'error': repr(exc),
                },
            )
            continue
        target_due: bool = False
        force: bool = False
        if mtime_ns != state.mtime_ns:
            target_due = True
            force = True
        if target.upload.release_count != state.seen_release_count:
            target_due = True
        if (
            now - state.last_forced_at
            >= settings.scrape_upload_reconcile_seconds
        ):
            target_due = True
            force = True
            state.last_forced_at = now
        if force:
            target.upload.force_pass = True
            indices_to_force.append(index)
        if target_due:
            drain_needed = True
    if not drain_needed and (
        partial_batch_due(settings, targets)
        or lookup_retry_due(targets, now)
    ):
        drain_needed = True
    return drain_needed, indices_to_force


async def poll_targets(
    *,
    settings: ScrapeUploadSettings,
    targets: list[AssetUploadTarget],
    client: ExchangeClient,
    baseline: list[TargetPollState],
    sleep: Callable[[float], Awaitable[None]] | None = None,
    clock: Callable[[], float] | None = None,
    stat: Callable[[Path], os.stat_result] | None = None,
) -> None:
    '''Poll every target directory until cancelled, draining when any
    target's mtime or release count changes, a partial batch or the
    retry of a failed lookup is due, or a target's reconcile interval
    passes.'''
    states: list[TargetPollState] = list(baseline)
    while True:
        sleep_fn: Callable[[float], Awaitable[None]] = (
            sleep if sleep is not None else asyncio.sleep
        )
        clock_fn: Callable[[], float] = (
            clock if clock is not None else monotonic
        )
        await sleep_fn(settings.scrape_upload_poll_seconds)
        now: float = clock_fn()
        drain_needed, _forced = due_targets(
            settings, targets, states, now, stat=stat,
        )
        if not drain_needed:
            continue
        states = take_poll_baseline(
            targets, now, previous=states, stat=stat,
        )
        await drain_targets_round_robin(
            settings=settings,
            targets=targets,
            client=client,
            resume_bulk=False,
        )


def build_file_manager(
    directory: str,
    descriptor: AssetDescriptor,
    delete_after_upload: bool = False,
) -> AssetFileManagement:
    if not os.path.isdir(directory):
        logging.info(
            'Creating asset data directory',
            extra={'directory': directory},
        )
        os.makedirs(directory, exist_ok=True)
    return AssetFileManagement(
        directory,
        prefix_rankings=descriptor.prefix_rankings,
        delete_after_upload=delete_after_upload,
        username_prefixes=descriptor.username_prefixes,
    )


async def build_upload_targets(
    settings: ScrapeUploadSettings,
    client: ExchangeClient,
) -> list[AssetUploadTarget]:
    specs: list[AssetTargetSpec] = configured_asset_target_specs(
        settings,
    )
    validators: dict[tuple[str, str, str, str], SchemaValidator] = {}
    targets: list[AssetUploadTarget] = []
    for spec in specs:
        descriptor: AssetDescriptor = spec.descriptor
        schema_owner: str = descriptor.schema_owner
        schema_version: str = descriptor.schema_version
        schema_key: tuple[str, str, str, str] = (
            schema_owner,
            descriptor.platform,
            descriptor.entity,
            schema_version,
        )
        if schema_key not in validators:
            schema_dict: dict = await fetch_schema_dict(
                client,
                settings.exchange_url,
                schema_owner,
                descriptor.platform,
                descriptor.entity,
                schema_version,
            )
            validators[schema_key] = SchemaValidator(schema_dict)
        fm: AssetFileManagement = build_file_manager(
            spec.directory,
            descriptor,
            delete_after_upload=settings.delete_after_upload,
        )
        processor: AssetProcessor = processor_for(descriptor)
        state: Any = await processor.setup(
            settings=settings,
            client=client,
            fm=fm,
            descriptor=descriptor,
        )
        targets.append(AssetUploadTarget(
            descriptor=descriptor,
            fm=fm,
            validator=validators[schema_key],
            processor=processor,
            state=state,
        ))
    if not targets:
        raise ValueError('at least one scrape upload target is required')
    return targets


def configure_logging(settings: ScrapeUploadSettings) -> None:
    log_path: Path = Path(settings.scrape_upload_log_file)
    if log_path.parent != Path('.'):
        log_path.parent.mkdir(parents=True, exist_ok=True)
    configure_shared_logging(
        level=settings.scrape_upload_log_level,
        filename=str(log_path),
        log_format=settings.log_format,
    )


def install_shutdown_handlers(
    loop: asyncio.AbstractEventLoop, task: asyncio.Task,
) -> list[signal.Signals]:
    '''Cancel *task* on SIGTERM / SIGINT so its ``finally`` blocks
    drain in-flight bulk jobs before exit (under ``docker stop`` the
    process is PID 1, which ignores SIGTERM without a handler).
    Returns the signals handled, for :func:`remove_shutdown_handlers`.
    '''
    installed: list[signal.Signals] = []
    sig: signal.Signals
    for sig in SHUTDOWN_SIGNALS:
        try:
            loop.add_signal_handler(sig, task.cancel)
        except (NotImplementedError, RuntimeError, ValueError) as exc:
            # No signal support here (e.g. not the main thread).
            logging.warning(
                'Cannot install shutdown signal handler',
                extra={'signal': sig.name, 'error': repr(exc)},
            )
            continue
        installed.append(sig)
    return installed


def remove_shutdown_handlers(
    loop: asyncio.AbstractEventLoop, signals: list[signal.Signals],
) -> None:
    sig: signal.Signals
    for sig in signals:
        loop.remove_signal_handler(sig)


async def run(settings: ScrapeUploadSettings) -> None:
    configure_logging(settings)
    start_metrics_server(settings.metrics_port)
    if not settings.api_key_id or not settings.api_key_secret:
        raise RuntimeError(
            'API_KEY_ID/API_KEY_SECRET must be configured'
        )
    loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
    main_task: asyncio.Task | None = asyncio.current_task()
    handled: list[signal.Signals] = (
        install_shutdown_handlers(loop, main_task)
        if main_task is not None else []
    )
    profiler: asyncio.Task | None = (
        asyncio.create_task(
            run_memory_profiler(settings.memory_profile_interval_seconds),
            name='memory-profiler',
        )
        if settings.memory_profile_interval_seconds > 0 else None
    )
    try:
        await _run_with_client(settings)
    finally:
        if profiler is not None:
            profiler.cancel()
        remove_shutdown_handlers(loop, handled)


async def _run_with_client(settings: ScrapeUploadSettings) -> None:
    client: ExchangeClient = await ExchangeClient.setup(
        settings.api_key_id,
        settings.api_key_secret,
        settings.exchange_url,
    )
    try:
        targets: list[AssetUploadTarget] = await build_upload_targets(
            settings,
            client,
        )
        count_task: asyncio.Task | None = None
        purge_task: asyncio.Task | None = None
        if settings.upload_mode == 'bulk':
            count_task = asyncio.create_task(pending_count_loop(
                targets, settings.pending_count_interval_seconds,
            ))
            purge_task = asyncio.create_task(rejected_purge_loop(
                targets,
                settings.rejected_retention_days * 86400,
            ))
        try:
            baseline: list[TargetPollState] = take_poll_baseline(
                targets, monotonic(),
            )
            await drain_targets_round_robin(
                settings=settings,
                targets=targets,
                client=client,
            )
            if settings.upload_mode == 'background':
                await client.drain_uploads(
                    timeout=settings.background_drain_timeout_seconds,
                )
            if settings.scrape_upload_watch:
                await poll_targets(
                    settings=settings,
                    targets=targets,
                    client=client,
                    baseline=baseline,
                )
        finally:
            for task in (count_task, purge_task):
                if task is None:
                    continue
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            await drain_in_flight(
                targets,
                min(
                    settings.background_drain_timeout_seconds,
                    BULK_SHUTDOWN_DRAIN_SECONDS,
                ),
            )
    finally:
        await client.aclose()


def main() -> None:
    settings: ScrapeUploadSettings = ScrapeUploadSettings()
    try:
        run_async(run(settings))
    except asyncio.CancelledError:
        # SIGTERM / SIGINT: run() already drained in-flight jobs.
        logging.info('scrape_upload stopped by signal')
    except KeyboardInterrupt:
        raise
    except Exception:
        logging.exception('scrape_upload failed')
        raise SystemExit(1)


if __name__ == '__main__':
    main()
