#!/usr/bin/env python3

'''
YouTube Channel Scrape Tool. Reads YouTube channel names from a .lst file,
scrapes channels that are not already present on disk, and writes channel
records into the channel data directory for tools/scrape_upload.py.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import itertools
import json
import logging
import os
import random
import re
import resource
import shutil
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from random import shuffle
from typing import Any

import aiofiles
import httpx2 as httpx  # exchange API traffic runs on httpx2 (HTTP/2)
import redis.asyncio as aioredis
from prometheus_client import Counter, Gauge
from pydantic import AliasChoices, Field, field_validator

from scrape_exchange.backlog_channel_queue import (
    ChannelServerUnavailable,
    ChannelStoreFull,
)
from scrape_exchange.channel_list_parsing import (
    dedupe_preserving_case,
    parse_channel_handle,
)
from scrape_exchange.channel_scrape_queue import (
    LISTING_RESUME_FIELD,
    LISTING_STATUSES,
    VIDEO_IDS_ENUMERATED_FIELD,
    ChannelScrapeProgress,
    ChannelScrapeQueue,
    ChannelScrapeQueueSettings,
    ChannelState,
    DelayedReleaseUnsupported,
    RedisChannelScrapeQueue,
    channel_queue_from_settings,
    parse_channel_priority_queues,
    parse_channel_priority_weights,
)
from scrape_exchange.connectivity import log_failure
from scrape_exchange.exchange_client import ExchangeClient
from scrape_exchange.creator_map import (
    CreatorMap,
    FileCreatorMap,
    RedisCreatorMap,
)
from scrape_exchange.creator_queue import (
    YOUTUBE_NAMES_KEY,
    RedisCreatorQueue,
    TierConfig,
    parse_priority_queues,
)
from scrape_exchange.file_management import (
    CHANNEL_FILE_PREFIX,
    LOW_SUBS_SUFFIX,
    AssetFileManagement,
    atomic_write_bytes,
)
from scrape_exchange.freshness import (
    FreshnessIndex,
    freshness_index,
    save_scrape,
)
from scrape_exchange.handle_map import NullHandleMap, RedisHandleMap
from scrape_exchange.name_map import (
    NameMap,
    NullNameMap,
    RedisNameMap,
)
from scrape_exchange.proxy_loader import proxy_file_label
from scrape_exchange.redis_claim import RedisClaim
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.scraper_metrics import (
    METRIC_SCRAPE_FAILURES,
    METRIC_WORKER_SLEEP_SECONDS,
    observe_scrape,
)
from scrape_exchange.scraper_metrics import (
    METRIC_SCRAPES_COMPLETED as METRIC_CHANNELS_SCRAPED,
)
from scrape_exchange.scraper_runner import (
    ScraperRunContext,
    ScraperRunner,
)
from scrape_exchange.scraper_supervisor import (
    split_child_concurrency,
)
from scrape_exchange.settings import normalize_log_level
from scrape_exchange.util import (
    extract_proxy_ip,
    extract_proxy_port,
    proxy_network_for,
)
from scrape_exchange.wait_tracking import ScrapeTimer
from scrape_exchange.watchdog import Watchdog
from scrape_exchange.worker_id import get_worker_id
from scrape_exchange.youtube.channel_identity import (
    ChannelIdentityStore,
    ChannelNotFoundError,
    ChannelRedirectedError,
    ChannelTerminatedError,
    InconsistentIdentityError,
    is_valid_channel_handle,
    resolve_channel_handle,
    resolve_channel_id,
)
from scrape_exchange.youtube.channel_record import (
    LocalChannelRecord,
    is_complete_channel_scrape,
    iter_local_channel_records,
    merge_partial_channel,
    partial_channel_filename,
)
from scrape_exchange.youtube.channel_video_refresh import (
    FilterQueryError,
    FullScrapeSummary,
    KnownVideoIds,
    below_min_subscribers,
    fetch_exchange_video_ids,
    queue_channel_videos,
    queue_video_ids,
)
from scrape_exchange.youtube.derived_metadata import (
    enrich_channel_category,
    set_channel_country,
)
from scrape_exchange.youtube.exchange_channels_set import (
    RedisExchangeChannelsSet,
)
from scrape_exchange.youtube.low_subs_recheck import (
    BrowseResult,
    RecheckSummary,
    recheck_low_subs_channels,
)
from scrape_exchange.youtube.privacy import (
    ChannelSize,
    allowed_domains,
    classify_channel_size,
    classify_for_settings,
    is_topic_channel_title,
    mask_channel,
    parse_count,
)
from scrape_exchange.youtube.rescrape import (
    UNKNOWN_MIGRATION_DELAY_SECONDS,
    MigrationResult,
    below_rescrape_floor,
    check_channel_migration,
    has_scrape_history,
    historical_subscribers,
    is_numbered_volume_url,
    record_rescrape_outcome,
)
from scrape_exchange.youtube.settings import (
    DEFAULT_CHANNEL_MIN_SUBSCRIBERS,
    DEFAULT_CHANNEL_PRIVACY_SUBSCRIBERS,
    DEFAULT_CHANNEL_VIEWS_PER_SUBSCRIBER,
    YouTubeScraperSettings,
)
from scrape_exchange.youtube.youtube_channel import (
    ListingCheckpointFn,
    YouTubeChannel,
    fallback_handle,
)
from scrape_exchange.youtube.youtube_channel_tabs import YouTubeChannelTabs
from scrape_exchange.youtube.youtube_rate_limiter import YouTubeRateLimiter
from scrape_exchange.youtube.youtube_types import YouTubeChannelLink
from scrape_exchange.youtube.youtube_video import DENO_PATH, PO_TOKEN_URL

CHANNEL_FILE_POSTFIX = '.json.br'
MIN_CHANNEL_SUBSCRIBERS: int = DEFAULT_CHANNEL_MIN_SUBSCRIBERS
CHANNEL_BATCH_PROGRESS_INTERVAL_SECONDS: float = 30.0

PRIORITY_MAX_RETRIES: int = 5

MAX_NEW_CHANNELS: int = 1000
MAX_RESOLVED_CHANNELS: int = 100


class ChannelNoContentError(RuntimeError):
    '''Raised when a scraped channel has no uploadable content.'''

    def __init__(self, message: str, channel: YouTubeChannel) -> None:
        super().__init__(message)
        self.channel: YouTubeChannel = channel


class ChannelPartialScrapeError(Exception):
    '''Raised after a partial scrape was written to disk: part of the
    content fetch failed, so the channel is retried soon instead of
    being counted as scraped.'''

    def __init__(self, channel: YouTubeChannel) -> None:
        super().__init__(channel.partial_error or 'partial channel scrape')
        self.channel: YouTubeChannel = channel


class ChannelTooSmallError(Exception):
    '''Raised after a channel below ``CHANNEL_MIN_SUBSCRIBERS`` (or of
    unknown size) was written to disk as ``.low_subs``. The channel is
    never uploaded and goes to the LOW_SUBS end state.'''

    def __init__(self, channel: YouTubeChannel) -> None:
        super().__init__(
            f'channel {channel.channel_id!r} is below the minimum '
            'subscriber count',
        )
        self.channel: YouTubeChannel = channel


class ChannelSettings(YouTubeScraperSettings):
    '''
    Tool configuration loaded in priority order:
    CLI flags > environment variables > .env file > built-in defaults.
    '''

    recheck_low_subs: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'CHANNEL_RECHECK_LOW_SUBS', 'recheck_low_subs',
        ),
        description=(
            'Run the low_subs re-check once and exit instead of '
            'scraping. Channels parked as too small (low_subs) get '
            'their current subscriber and view counts from YouTube; '
            'those that are no longer below CHANNEL_MIN_SUBSCRIBERS '
            'go back into the regular scrape queue. Reports only '
            'unless --recheck-apply is set. Run yt_video_scrape.py '
            '--recheck-low-subs afterwards to release their videos.'
        ),
    )
    recheck_apply: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'CHANNEL_RECHECK_APPLY', 'recheck_apply',
        ),
        description=(
            'With --recheck-low-subs: make the changes. Without it '
            'the re-check only reports what it would do.'
        ),
    )
    recheck_after_days: float = Field(
        default=30.0,
        ge=0,
        validation_alias=AliasChoices(
            'CHANNEL_RECHECK_AFTER_DAYS', 'recheck_after_days',
        ),
        description=(
            'With --recheck-low-subs: skip channels that were '
            'checked less than this many days ago and were still '
            'too small.'
        ),
    )
    recheck_limit: int | None = Field(
        default=None,
        ge=1,
        validation_alias=AliasChoices(
            'CHANNEL_RECHECK_LIMIT', 'recheck_limit',
        ),
        description=(
            'With --recheck-low-subs: check at most this many '
            'channels, largest stored subscriber count first.'
        ),
    )
    max_new_channels: int = Field(
        default=MAX_NEW_CHANNELS,
        validation_alias=AliasChoices(
            'MAX_NEW_CHANNELS', 'max_new_channels'
        ),
        description=(
            'Maximum number of new channels to scrape in this run (channels '
            'that have already been scraped or marked as not found are not '
            'counted against this limit).'
        )
    )
    max_resolved_channels: int = Field(
        default=MAX_RESOLVED_CHANNELS,
        validation_alias=AliasChoices(
            'MAX_RESOLVED_CHANNELS', 'max_resolved_channels'
        ),
        description=(
            'Maximum number of channels with channel-ids for which '
            'we do try to resolve the channel handle'
        )
    )
    metrics_port: int = Field(
        default=9600,
        validation_alias=AliasChoices(
            'CHANNEL_METRICS_PORT', 'channel_metrics_port'
        ),
        description='Port for the Prometheus metrics HTTP server',
    )
    channel_concurrency: int = Field(
        default=3,
        validation_alias=AliasChoices(
            'CHANNEL_CONCURRENCY', 'channel_concurrency'
        ),
        description=(
            'Number of channels to scrape concurrently inside '
            'one channel scraper process. Channel-scraper-'
            'specific so the video and RSS scrapers can keep '
            'their own concurrency settings independent. '
            'Automatically clamped to 1 when no proxies are '
            'configured.'
        ),
    )
    channel_num_processes: int = Field(
        default=1,
        validation_alias=AliasChoices(
            'CHANNEL_NUM_PROCESSES', 'channel_num_processes'
        ),
        description=(
            'Number of child channel scraper processes to spawn. '
            'When > 1 the invocation becomes a supervisor that '
            'splits the proxy pool into N disjoint chunks and '
            'spawns one child per chunk. Each child runs with '
            'CHANNEL_NUM_PROCESSES=1, gets its own METRICS_PORT '
            '(base + worker_instance, with base reserved for the '
            'supervisor and worker_instance starting at 1) and '
            'log file, if specified.'
        ),
    )
    channel_log_level: str = Field(
        default='INFO',
        validation_alias=AliasChoices(
            'CHANNEL_LOG_LEVEL', 'channel_log_level',
            'LOG_LEVEL', 'log_level',
        ),
        description=(
            'Logging level for the channel scraper '
            '(DEBUG, INFO, WARNING, ERROR, CRITICAL). Honours '
            'CHANNEL_LOG_LEVEL first so this scraper can be '
            'dialled up independently of the video and RSS '
            'scrapers; falls back to LOG_LEVEL when the scraper-'
            'specific var is unset.'
        ),
    )
    channel_log_file: str = Field(
        default='/dev/stdout',
        validation_alias=AliasChoices(
            'CHANNEL_LOG_FILE', 'channel_log_file',
            'LOG_FILE', 'log_file',
        ),
        description=(
            'Log file path for the channel scraper. Honours '
            'CHANNEL_LOG_FILE first so each scraper can write to '
            'its own file; falls back to LOG_FILE when the '
            'scraper-specific var is unset.'
        ),
    )
    uploaded_channels_list: str = Field(
        default='/data/uploaded_channels.lst',
        validation_alias=AliasChoices(
            'YOUTUBE_UPLOADED_CHANNELS_LIST',
            'uploaded_channels_list',
        ),
        description=(
            'Path to a newline-delimited list of channel handles '
            'already uploaded to Scrape Exchange. Channels in this '
            'list are skipped before they are scheduled for '
            'scraping.'
        ),
    )
    channel_priority_queues: str = Field(
        default=(
            '7:1000000,30:100000,'
            '90:10000,180:1000,365:0'
        ),
        validation_alias=AliasChoices(
            'CHANNEL_PRIORITY_QUEUES',
            'channel_priority_queues',
        ),
        description=(
            'Comma-separated tier spec '
            '"interval_days:min_subscribers", highest '
            'priority first. -1 in the interval means drop '
            'the channel from the queue after one '
            'successful scrape. The last tier must have '
            'min_subscribers=0 (catch-all). Mirrors the '
            'RSS scraper\'s RSS_PRIORITY_QUEUES, but in days.'
        ),
    )
    channel_priority_weights: str = Field(
        default='',
        validation_alias=AliasChoices(
            'CHANNEL_PRIORITY_WEIGHTS',
            'channel_priority_weights',
        ),
        description=(
            'Comma-separated weights, one per tier in '
            'CHANNEL_PRIORITY_QUEUES, for sharing scrape capacity '
            'between tiers with due channels. Empty (default) '
            'weights each tier by 1/interval_days.'
        ),
    )
    channel_reschedule_jitter: float = Field(
        default=0.1,
        ge=0.0,
        le=0.5,
        validation_alias=AliasChoices(
            'CHANNEL_RESCHEDULE_JITTER',
            'channel_reschedule_jitter',
        ),
        description=(
            'Fraction (0-0.5) by which a channel\'s next scrape may '
            'come early, so channels scraped together spread out '
            'over time. The next scrape is scheduled between '
            '(1 - jitter) and 1 times the tier interval of '
            'CHANNEL_PRIORITY_QUEUES, never later. 0 disables it.'
        ),
    )
    channel_queue_resolve_batch: int = Field(default=25)
    channel_queue_scrape_batch: int = Field(default=50)
    channel_queue_idle_poll_seconds: float = Field(
        default=2.0,
    )
    channel_resolve_max_attempts: int = Field(default=5)
    channel_resolve_backoff_seconds: int = Field(
        default=300,
    )
    channel_unavailable_hard_threshold: int = Field(
        default=3,
    )
    channel_not_found_terminal_threshold: int = Field(
        default=3,
        validation_alias=AliasChoices(
            'CHANNEL_NOT_FOUND_TERMINAL_THRESHOLD',
            'channel_not_found_terminal_threshold',
        ),
        description=(
            'Number of not_found observations required '
            'before a channel is marked terminal not_found.'
        ),
    )
    channel_not_found_retry_seconds: int = Field(
        default=3600,
        validation_alias=AliasChoices(
            'CHANNEL_NOT_FOUND_RETRY_SECONDS',
            'channel_not_found_retry_seconds',
        ),
        description=(
            'Delay before retrying a channel after a '
            'not_found observation that has not yet reached '
            'the terminal threshold.'
        ),
    )
    channel_missing_subscriber_retry_seconds: int = Field(
        default=24 * 60 * 60,
        gt=0,
        validation_alias=AliasChoices(
            'CHANNEL_MISSING_SUBSCRIBER_RETRY_SECONDS',
            'channel_missing_subscriber_retry_seconds',
        ),
        description=(
            'Delay before retrying a successful channel scrape '
            'that did not return a subscriber count. The retry '
            'refreshes metadata and preserves the current tier.'
        ),
    )
    channel_discover_linked_channels: bool = Field(
        default=True,
        validation_alias=AliasChoices(
            'CHANNEL_DISCOVER_LINKED_CHANNELS',
            'channel_discover_linked_channels',
        ),
        description=(
            'After a successful channel scrape, resolve the channels '
            'featured on the channel home page and enqueue the ones '
            'that are neither known to the creator_map nor already '
            'present on scrape.exchange. Set to false to keep the '
            'scraper from growing its own queue via channel-to-'
            'channel discovery.'
        ),
    )
    channel_first_scrape_max_videos: int = Field(
        default=200,
        ge=0,
        validation_alias=AliasChoices(
            'CHANNEL_FIRST_SCRAPE_MAX_VIDEOS',
            'channel_first_scrape_max_videos',
        ),
        description=(
            'A new channel\'s first full scrape pages the videos, '
            'shorts and live tabs oldest-first and keeps at most this '
            'many IDs per tab; newer videos are found by RSS and '
            'later full scrapes. 0 pages every tab completely.'
        ),
    )
    rss_priority_queues: str = Field(
        default='1:10_000_000,4:1_000_000,12:100_000,72:10_000,168:0',
        validation_alias=AliasChoices(
            'RSS_PRIORITY_QUEUES', 'rss_priority_queues',
        ),
        description=(
            'RSS scraper tier spec (interval_hours:min_subscribers). '
            'Used to add a channel to the RSS queue once its first '
            'full scrape has completed; must match the RSS scraper.'
        ),
    )
    channel_unavailable_soft_retry_seconds: int = Field(
        default=7 * 86400,
        validation_alias=AliasChoices(
            'CHANNEL_UNAVAILABLE_SOFT_RETRY_SECONDS',
            'channel_unavailable_soft_retry_seconds',
        ),
        description=(
            'Delay before retrying a channel whose scrape found no '
            'content. Most of these are abandoned or empty channels, so '
            'a retry costs a scrape slot whenever it comes due; a week '
            'keeps them out of the way without giving up on them.'
        ),
    )
    channel_partial_retry_seconds: int = Field(
        default=6 * 3600,
        gt=0,
        validation_alias=AliasChoices(
            'CHANNEL_PARTIAL_RETRY_SECONDS',
            'channel_partial_retry_seconds',
        ),
        description=(
            'Seconds before retrying a channel whose scrape was '
            'uploaded but partial (part of its content could not be '
            'fetched).'
        ),
    )
    channel_partial_max_retries: int = Field(
        default=3,
        ge=0,
        validation_alias=AliasChoices(
            'CHANNEL_PARTIAL_MAX_RETRIES',
            'channel_partial_max_retries',
        ),
        description=(
            'Consecutive partial scrapes of a channel that are retried '
            'early; the next one counts as a normal scrape.'
        ),
    )
    channel_soft_reap_interval_seconds: int = Field(
        default=60,
    )
    channel_priority_drain_interval_seconds: int = Field(
        default=60,
        validation_alias=AliasChoices(
            'CHANNEL_PRIORITY_DRAIN_INTERVAL_SECONDS',
            'channel_priority_drain_interval_seconds',
        ),
        description=(
            'Seconds between priority-directory drain cycles in '
            'the Redis-driven channel scraper. Runs only on '
            'worker_id=1.'
        ),
    )

    @field_validator('channel_log_level', mode='before')
    @classmethod
    def _normalize_channel_log_level(cls, v: str) -> str:
        return normalize_log_level(v)


# Prometheus metrics — shared declarations live in scraper_metrics to
# avoid duplicate-registration errors when multiple tool modules are
# imported in the same process (e.g. test runners).
METRIC_UNIQUE_CHANNELS_READ = Gauge(
    'unique_channels_read',
    'Number of unique channel names read from the channel list',
    ['platform', 'scraper', 'entity', 'worker_id'],
    multiprocess_mode='livemostrecent',
)

METRIC_CHANNEL_IDS_TO_RESOLVE = Gauge(
    'pending_channel_id_resolutions',
    'Number of channel IDs that needed to be resolved to channel names',
    ['platform', 'scraper', 'entity', 'worker_id'],
    multiprocess_mode='livemostrecent',
)
# channel_id_resolutions_total — resolved/failed collapsed into one
# counter with outcome label per the new naming convention.
METRIC_CHANNEL_IDS_RESOLVED = Counter(
    'channel_id_resolutions_total',
    'Channel ID resolution outcomes, labelled by outcome '
    '(resolved / failed).',
    ['platform', 'scraper', 'entity', 'outcome', 'worker_id'],
)
METRIC_CHANNEL_ID_RESOLUTION_FAILURES = METRIC_CHANNEL_IDS_RESOLVED
METRIC_CHANNEL_NO_CONTENT_FOUND = Counter(
    'channel_no_content_found_total',
    'Number of channels scraped that had no videos, playlists, courses, '
    'podcasts, or products',
    [
        'platform', 'scraper', 'entity', 'worker_id', 'proxy_ip',
        'proxy_port', 'proxy_file',
    ],
)
METRIC_CHANNEL_RESOLVE_CLAIM: Counter = Counter(
    'channel_resolve_claim_total',
    'Per-id resolution-claim outcomes for cross-fleet '
    'deduplication of channel_id resolutions',
    [
        'platform', 'scraper', 'entity', 'outcome',
        'worker_id',
    ],
)
METRIC_CHANNEL_EXCHANGE_SET_LOOKUP: Counter = Counter(
    'channel_exchange_set_lookups_total',
    'Per-handle lookups against youtube:exchange_channels',
    [
        'platform', 'scraper', 'entity', 'outcome',
        'worker_id',
    ],
)
METRIC_CHANNEL_SCRAPE_CLAIM: Counter = Counter(
    'channel_scrape_claim_total',
    'Per-handle scrape-claim outcomes for cross-host '
    'deduplication of channel scrapes',
    [
        'platform', 'scraper', 'entity', 'outcome',
        'worker_id',
    ],
)
CHANNEL_STATE_SIZE: Gauge = Gauge(
    'channel_state_size',
    'Number of channels currently in each '
    'workflow state.',
    ['state'],
    multiprocess_mode='mostrecent',
)
CHANNEL_QUEUE_TIER_SIZE_NEW: Gauge = Gauge(
    'channel_queue_tier_size',
    'Number of channels in each scheduled tier.',
    ['tier'],
    multiprocess_mode='mostrecent',
)
CHANNEL_VIDEO_LISTING_STATUS: Gauge = Gauge(
    'channel_video_listing_status',
    'Active (scheduled) channels per tier by how completely their '
    'video IDs have been listed: complete (every tab paged to the '
    'end), partial (scraped, not yet fully listed), pre_tracking '
    '(last scraped before progress tracking) and never_scraped.',
    ['tier', 'status'],
    multiprocess_mode='mostrecent',
)
CHANNEL_RESOLVE_OUTCOMES: Counter = Counter(
    'channel_queue_resolve_outcomes_total',
    'Resolve-phase outcomes per attempt.',
    ['outcome'],
)
CHANNEL_SCRAPE_OUTCOMES: Counter = Counter(
    'channel_queue_scrape_outcomes_total',
    'Scrape-phase outcomes per attempt.',
    ['outcome'],
)
CHANNEL_PRIVACY_OUTCOMES: Counter = Counter(
    'youtube_channel_privacy_outcomes_total',
    'Privacy limits applied to scraped channels: low_subs (kept on '
    'disk, not uploaded), masked or unmasked.',
    ['outcome'],
)
CHANNEL_SOFT_REAP: Counter = Counter(
    'channel_queue_soft_reap_total',
    'Soft-unavailable reaper outcomes.',
    ['outcome'],
)
CHANNEL_EXCHANGE_EXISTENCE_CHECK: Counter = Counter(
    'channel_exchange_existence_check_total',
    'Outcomes of scrape.exchange existence checks '
    'done before scraping a channel from the queue.',
    ['outcome'],
)
CHANNEL_LINK_DISCOVERY: Counter = Counter(
    'channel_link_discovery_outcomes_total',
    'Outcomes of channel-to-channel discovery from the '
    'featured channels found on a scraped channel.',
    ['outcome'],
)
CHANNEL_FORCE_RESCRAPE_TOTAL: Counter = Counter(
    'channel_force_rescrape_total',
    'Forced channel re-scrape requests consumed by workers.',
    ['mode', 'outcome'],
)
CHANNEL_FULL_ENUMERATION: Counter = Counter(
    'channel_full_enumeration_total',
    'One-time full enumerations of a channel\'s videos, shorts and '
    'live broadcasts. outcome=completed when the channel was marked '
    'enumerated, incomplete when paging stopped early.',
    ['outcome'],
)


def _validate_settings(settings: ChannelSettings) -> None:
    '''
    Validate settings that are required for either the supervisor
    or the worker to run. Exits the process with code 1 and an
    error message on any violation.

    ``channel_list`` is only required in the deprecated file-based
    path (``REDIS_DSN`` unset). In Redis mode, channels are popped
    from ``RedisChannelScrapeQueue`` and the file is never read.
    '''

    if not settings.channel_data_directory:
        print(
            'Error: Directory for scraped channel data must be '
            'provided via --channel-data-directory or environment '
            'variable YOUTUBE_CHANNEL_DATA_DIR'
        )
        sys.exit(1)
    if not os.path.isdir(settings.channel_data_directory):
        print(
            f'Directory {settings.channel_data_directory} does '
            'not exist. It will be created.'
        )
        os.makedirs(settings.channel_data_directory, exist_ok=True)
    if settings.redis_dsn:
        try:
            parse_channel_priority_weights(
                settings.channel_priority_weights,
                parse_channel_priority_queues(
                    settings.channel_priority_queues,
                ),
            )
        except ValueError as exc:
            print(
                f'Error: invalid CHANNEL_PRIORITY_QUEUES or '
                f'CHANNEL_PRIORITY_WEIGHTS: {exc}'
            )
            sys.exit(1)
        return
    if not settings.channel_list:
        print(
            'Error: file containing channels to scrape must be '
            'provided via --channel-list or environment variable '
            'YOUTUBE_CHANNEL_LIST'
        )
        sys.exit(1)
    if not os.path.isfile(settings.channel_list):
        print(
            f'Error: Channel list file {settings.channel_list} '
            'does not exist'
        )
        sys.exit(1)


def _build_identity_maps(
    settings: ChannelSettings,
) -> tuple[CreatorMap, NullHandleMap | RedisHandleMap, NameMap]:
    '''Build the creator / handle / name map backends.

    Constructor contracts differ and are easy to get wrong:
    ``RedisCreatorMap`` and ``RedisNameMap`` take a **DSN string** and
    build their own client, while ``RedisHandleMap`` takes a
    **pre-built** client. Passing a client to ``RedisNameMap`` crashes
    the worker at startup.
    '''
    if settings.redis_dsn:
        creator_map_backend: CreatorMap = RedisCreatorMap(
            settings.redis_dsn, platform='youtube',
        )
        handle_map_backend: NullHandleMap | RedisHandleMap = (
            RedisHandleMap(
                creator_map_backend.redis_client,
                platform='youtube',
            )
        )
        name_map_backend: NameMap = RedisNameMap(
            settings.redis_dsn, platform='youtube',
        )
    else:
        creator_map_backend = FileCreatorMap(
            settings.channel_map_file,
        )
        handle_map_backend = NullHandleMap()
        name_map_backend = NullNameMap()
    return (
        creator_map_backend,
        handle_map_backend,
        name_map_backend,
    )


def _build_channel_queue(
    settings: ChannelSettings,
    redis_client: aioredis.Redis,
) -> ChannelScrapeQueue:
    '''The channel scrape queue, configured from *settings*.'''

    queue_settings: ChannelScrapeQueueSettings = (
        ChannelScrapeQueueSettings(
            channel_priority_queues=(
                settings.channel_priority_queues
            ),
            channel_priority_weights=(
                settings.channel_priority_weights
            ),
            channel_reschedule_jitter=(
                settings.channel_reschedule_jitter
            ),
            channel_queue_resolve_batch=(
                settings.channel_queue_resolve_batch
            ),
            channel_queue_scrape_batch=(
                settings.channel_queue_scrape_batch
            ),
            channel_queue_idle_poll_seconds=(
                settings.channel_queue_idle_poll_seconds
            ),
            channel_resolve_max_attempts=(
                settings.channel_resolve_max_attempts
            ),
            channel_resolve_backoff_seconds=(
                settings.channel_resolve_backoff_seconds
            ),
            channel_unavailable_hard_threshold=(
                settings
                .channel_unavailable_hard_threshold
            ),
            channel_not_found_terminal_threshold=(
                settings
                .channel_not_found_terminal_threshold
            ),
            channel_not_found_retry_seconds=(
                settings
                .channel_not_found_retry_seconds
            ),
            channel_missing_subscriber_retry_seconds=(
                settings
                .channel_missing_subscriber_retry_seconds
            ),
            channel_unavailable_soft_retry_seconds=(
                settings
                .channel_unavailable_soft_retry_seconds
            ),
            channel_partial_retry_seconds=(
                settings.channel_partial_retry_seconds
            ),
            channel_partial_max_retries=(
                settings.channel_partial_max_retries
            ),
            channel_soft_reap_interval_seconds=(
                settings
                .channel_soft_reap_interval_seconds
            ),
        )
    )
    return channel_queue_from_settings(
        queue_settings, redis_client,
    )


def _channel_rescrape_floor(settings: ChannelSettings) -> int:
    '''The configured subscriber floor, or 0 when disabled.'''
    value: object = getattr(
        settings, 'youtube_rescrape_min_subscribers', 0,
    )
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return value if value > 0 else 0


async def _validate_rescrape_server_capability(
    queue: ChannelScrapeQueue, settings: ChannelSettings,
) -> None:
    '''Refuse to start claiming when the gate needs a capability the
    configured queue backend cannot verify.'''
    if _channel_rescrape_floor(settings) <= 0:
        return
    try:
        await queue.require_delayed_release()
    except DelayedReleaseUnsupported as exc:
        logging.critical(
            f'Rescrape gate cannot start claiming: {exc}',
        )
        raise SystemExit(1) from exc


def _validate_rescrape_startup(
    settings: ChannelSettings, client: ExchangeClient | None,
) -> None:
    '''Refuse to start with the gate enabled and no authenticated
    Exchange account.'''
    if _channel_rescrape_floor(settings) <= 0:
        return
    username: str | None = (
        client.authenticated_username if client is not None else None
    )
    if not username:
        logging.critical(
            'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS is enabled but the '
            'channel worker has no authenticated Exchange account; '
            'configure the API credentials or disable the gate',
        )
        raise SystemExit(1)


async def _defer_small_channel(
    queue: ChannelScrapeQueue,
    channel_id: str,
    *,
    delay_seconds: int,
    forced: bool,
    worker_index: int,
    settings: ChannelSettings,
) -> None:
    '''Return a popped small channel to the queue; never raises a
    scheduling error into the generic scrape failure path.'''
    try:
        deferred: bool = await queue.defer_scheduled(
            channel_id, delay_seconds=int(delay_seconds),
        )
    except asyncio.CancelledError:
        raise
    except DelayedReleaseUnsupported:
        raise
    except Exception as exc:  # noqa: BLE001 - isolated scheduling error
        record_rescrape_outcome('channel_scraper', 'defer_error')
        logging.warning(
            'Could not defer small channel; recovering queue state',
            exc_info=exc,
            extra={
                'channel_id': channel_id,
                'worker_index': worker_index,
                'delay_seconds': delay_seconds,
            },
        )
        try:
            await asyncio.shield(
                queue.requeue_interrupted(channel_id, now=time.time()),
            )
        except Exception:  # noqa: BLE001 - alert and keep working
            logging.critical(
                'Could not recover interrupted channel after defer '
                'failure; reconcile manually',
                exc_info=True,
                extra={
                    'channel_id': channel_id,
                    'worker_index': worker_index,
                },
            )
            record_rescrape_outcome('channel_scraper', 'recovery_failed')
        await _worker_sleep(
            max(1.0, float(settings.channel_queue_idle_poll_seconds)),
            worker_index=worker_index,
        )
        return
    if not deferred:
        record_rescrape_outcome('channel_scraper', 'stale')
        logging.info(
            'Small channel deferral left alone (stale claim or state '
            'changed)',
            extra={'channel_id': channel_id, 'worker_index': worker_index},
        )
        return
    record_rescrape_outcome('channel_scraper', 'deferred')
    if forced:
        record_rescrape_outcome('channel_scraper', 'forced_deferred')
        logging.info(
            'Deferred forced scrape request for small channel',
            extra={
                'channel_id': channel_id,
                'worker_index': worker_index,
                'delay_seconds': delay_seconds,
            },
        )


async def _run_worker(
    ctx: ScraperRunContext,
) -> None:
    '''
    Run a single in-process channel scraper worker (the leaf of
    the supervisor tree). Runs the scrape pass using
    the context provided by ScraperRunner.
    '''

    settings: ChannelSettings = ctx.settings
    _validate_rescrape_startup(settings, ctx.client)

    _: int
    _hard: int
    _, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    _target: int = (
        _hard if _hard != resource.RLIM_INFINITY else 1048576
    )
    resource.setrlimit(
        resource.RLIMIT_NOFILE,
        (_target, _hard),
    )

    logging.info(
        'Starting YouTube channel scrape tool',
        extra={'settings': settings.model_dump()}
    )

    # AssetFileManagement creates the 'uploaded' subdirectory
    # automatically and owns all read/write/marker operations
    # under channel_data_directory.
    fm: AssetFileManagement = AssetFileManagement(
        settings.channel_data_directory,
    )

    creator_map_backend: CreatorMap
    handle_map_backend: NullHandleMap | RedisHandleMap
    name_map_backend: NameMap
    (
        creator_map_backend,
        handle_map_backend,
        name_map_backend,
    ) = _build_identity_maps(settings)

    identity_store: ChannelIdentityStore = ChannelIdentityStore(
        creator_map=creator_map_backend,
        handle_map=handle_map_backend,
    )

    if settings.redis_dsn:
        redis_client: aioredis.Redis = (
            creator_map_backend.redis_client
        )
        channel_queue: ChannelScrapeQueue = (
            _build_channel_queue(settings, redis_client)
        )
        await _validate_rescrape_server_capability(
            channel_queue, settings,
        )

    if not settings.proxies:
        logging.info(
            'No proxies configured, using direct '
            'connection for scraping',
        )
        settings.channel_concurrency = 1

    logging.info('Starting scraping channels')
    if settings.redis_dsn:
        worker_id: str = get_worker_id()
        shutdown_event: asyncio.Event = asyncio.Event()
        # TODO(task-26): replace stub callables once
        # a standalone handle→channel_id resolver and
        # a channel_id-accepting scrape function exist.
        # resolve_fn: handle → channel_id (no analogue
        #   yet; _resolve_channel_id_via_innertube is a
        #   private YouTubeChannel instance method).
        # scrape_fn: channel_id → obj with .sub_count
        #   (no analogue yet; scrape_channel takes a
        #   handle and returns bool, not sub_count).
        http_client: httpx.AsyncClient = (
            httpx.AsyncClient(
                timeout=10.0,
                follow_redirects=True,
                # HTTP/2 multiplexes concurrent exchange checks onto
                # one warm connection: the 64-wide video-existence
                # sweeps would otherwise open dozens of TCP
                # connections per second and saturate per-host
                # session limits on intermediate NAT gateways.
                # keepalive_expiry keeps the connection warm across
                # idle gaps between sweep cycles.
                http2=True,
                limits=httpx.Limits(
                    max_connections=16,
                    max_keepalive_connections=8,
                    keepalive_expiry=300.0,
                ),
            )
        )
        try:
            # Supervisor assigns WORKER_ID='1' to the
            # first child (worker_instance = index + 1 in
            # scraper_supervisor.spawn_children). Standalone
            # processes default to '0'. RSS gates its
            # publisher on '1' (yt_rss_scrape.py:2254), so
            # the publisher does not run in standalone dev
            # mode — only in production under a supervisor.
            if worker_id == '1':
                loop_task: asyncio.Task[None] = (
                    asyncio.create_task(
                        _queue_driven_loop(
                            channel_queue,
                            identity_store,
                            settings,
                            fm,
                            creator_map_backend,
                            is_reap_worker=True,
                            shutdown_event=shutdown_event,
                            http_client=http_client,
                            name_map=name_map_backend,
                            exchange_client=ctx.client,
                        ),
                    )
                )
                publisher_task: asyncio.Task[None] = (
                    asyncio.create_task(
                        _publish_channel_queue_sizes(
                            channel_queue,
                            shutdown_event=shutdown_event,
                        ),
                    )
                )
                drain_task: asyncio.Task[None] = (
                    asyncio.create_task(
                        _priority_drain_loop(
                            channel_queue,
                            identity_store,
                            settings,
                            shutdown_event,
                        ),
                    )
                )
                try:
                    await asyncio.gather(
                        loop_task, publisher_task, drain_task,
                    )
                finally:
                    for task in (
                        loop_task, publisher_task, drain_task,
                    ):
                        if not task.done():
                            task.cancel()
            else:
                await _queue_driven_loop(
                    channel_queue,
                    identity_store,
                    settings,
                    fm,
                    creator_map_backend,
                    is_reap_worker=False,
                    shutdown_event=shutdown_event,
                    http_client=http_client,
                    name_map=name_map_backend,
                    exchange_client=ctx.client,
                )
        finally:
            await http_client.aclose()
    else:
        await scrape_channels(
            settings, fm, creator_map_backend,
            identity_store,
            exchange_client=ctx.client,
        )


def _build_channel_rate_limiter(
    s: ChannelSettings,
) -> YouTubeRateLimiter:
    '''
    Construct (or fetch) the per-process YouTubeRateLimiter
    singleton.
    '''
    rl: YouTubeRateLimiter = YouTubeRateLimiter.get(
        state_dir=s.rate_limiter_state_dir,
        redis_dsn=s.redis_dsn,
    )
    return rl


async def _run_low_subs_recheck(settings: ChannelSettings) -> int:
    '''
    One-shot ``--recheck-low-subs`` pass: re-check the channels parked
    in ``low_subs`` and print a summary line. Returns the exit code.
    '''

    if not settings.redis_dsn:
        logging.error(
            '--recheck-low-subs needs REDIS_DSN: the channel queue '
            'lives in Redis',
        )
        return 2
    # browse_channel() acquires through the YouTubeRateLimiter.get()
    # singleton; building it here seeds it with the Redis DSN and
    # state directory before the first InnerTube call.
    _build_channel_rate_limiter(settings)
    redis_client: aioredis.Redis = redis_from_url(
        settings.redis_dsn,
        component='youtube-channel-recheck',
        decode_responses=True,
    )
    queue: RedisChannelScrapeQueue = _build_channel_queue(
        settings, redis_client,
    )
    proxies: list[str] = list(settings.proxies or [])
    counter: itertools.count = itertools.count()
    exchange_client: ExchangeClient | None = None
    migration_filter: Callable[[Any], Awaitable[bool]] | None = None
    if settings.youtube_rescrape_min_subscribers > 0:
        setup_client: ExchangeClient
        try:
            setup_client = await ExchangeClient.setup(
                api_key_id=settings.api_key_id or '',
                api_key_secret=settings.api_key_secret or '',
                exchange_url=settings.exchange_url,
            )
        except Exception as exc:  # noqa: BLE001 - startup failure
            logging.error(
                'Rescrape gate requires an authenticated Exchange '
                f'client: {exc}',
            )
            return 1
        exchange_client = setup_client
        if not setup_client.authenticated_username:
            logging.error(
                'Rescrape gate requires an authenticated Exchange '
                'account; configure the API credentials or disable '
                'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS',
            )
            await setup_client.aclose()
            exchange_client = None
            return 1

        async def gate_filter(entry: Any) -> bool:
            floor: int = settings.youtube_rescrape_min_subscribers
            count: int | None = parse_count(entry.subscriber_count)
            count_missing: bool = count is None or count <= 0
            if not (count_missing or below_rescrape_floor(count, floor)):
                return True
            result: MigrationResult = await check_channel_migration(
                setup_client,
                redis_client,
                entry.channel_id,
                scraper='channel_scraper',
                write_cache=bool(settings.recheck_apply),
            )
            if not result.should_defer(count_missing=count_missing):
                return True
            record_rescrape_outcome('channel_scraper', 'deferred')
            return False

        migration_filter = gate_filter

    async def browse(channel_id: str) -> BrowseResult:
        proxy: str | None = (
            proxies[next(counter) % len(proxies)] if proxies else None
        )
        tabs: YouTubeChannelTabs = YouTubeChannelTabs(channel_id, proxy)
        data: dict = await tabs.browse_channel()
        return BrowseResult(data=data, is_topic=bool(tabs.is_topic))

    try:
        summary: RecheckSummary = await recheck_low_subs_channels(
            queue, settings, browse,
            apply=settings.recheck_apply,
            now=time.time(),
            recheck_after_days=settings.recheck_after_days,
            limit=settings.recheck_limit,
            concurrency=max(settings.channel_concurrency, 1),
            migration_filter=migration_filter,
        )
    finally:
        if exchange_client is not None:
            await exchange_client.aclose()
    sys.stdout.write(f'{summary.line(settings.recheck_apply)}\n')
    return 0


def main() -> None:
    '''
    Top-level entry point. Reads settings and dispatches to
    either the shared supervisor or the in-process scraper worker.
    '''

    settings: ChannelSettings = ChannelSettings()
    _validate_settings(settings)
    if settings.recheck_low_subs:
        sys.exit(asyncio.run(_run_low_subs_recheck(settings)))

    runner: ScraperRunner = ScraperRunner(
        settings=settings,
        scraper_label='channel',
        platform='youtube',
        num_processes=(settings.channel_num_processes),
        concurrency=split_child_concurrency(
            settings.channel_concurrency,
            len(settings.proxies),
            settings.channel_num_processes,
        ),
        metrics_port=settings.metrics_port,
        log_file=settings.channel_log_file,
        log_level=settings.channel_log_level,
        rate_limiter_factory=_build_channel_rate_limiter,
        client_required=False,
        # Each child gets a disjoint slice of the proxies instead of
        # the full pool, which made every child run len(proxies)
        # tasks whatever CHANNEL_CONCURRENCY said.
        split_proxy_pool=True,
    )
    sys.exit(runner.run_sync(_run_worker))


# DEPRECATED: replaced by _queue_driven_loop
async def scrape_channels(
    settings: ChannelSettings,
    fm: AssetFileManagement,
    creator_map_backend: CreatorMap,
    identity_store: ChannelIdentityStore,
    *,
    exchange_client: ExchangeClient | None = None,
) -> None:

    uploaded_handles: set[str] = _load_uploaded_channel_handles(
        settings.uploaded_channels_list,
    )
    logging.info(
        'Read uploaded channels list',
        extra={
            'uploaded_channels_list': settings.uploaded_channels_list,
            'uploaded_handles_count': len(uploaded_handles),
        },
    )

    # Drain the priority directory first so that flagged
    # channels are scraped ahead of the channels.lst backlog.
    priority_ids: dict[str, Path] = (
        await _drain_priority_directory(
            settings, identity_store,
        )
    )
    logging.info(
        'Priority directory drained',
        extra={
            'priority_ids_count': len(priority_ids),
        },
    )

    new_channels: set[str] = await read_channels(
        settings.channel_list,
        creator_map_backend, fm,
        settings.max_new_channels,
        settings.max_resolved_channels,
        uploaded_handles,
        settings.channel_concurrency,
        identity_store,
    )

    logging.info(
        'Read unique channel names from .lst files not '
        'already scraped or marked as not found',
        extra={'new_channels_length': len(new_channels)},
    )
    # All entries are channel_ids now. Priority ids come first; the
    # channels.lst tail is shuffled independently so priority ordering
    # is preserved.
    regular_list: list[str] = [
        cid for cid in new_channels
        if cid and cid not in priority_ids
    ]
    shuffle(regular_list)
    channel_list: list[str] = (
        list(priority_ids.keys()) + regular_list
    )

    # Feed channel_ids through a queue so only
    # ``channel_concurrency`` scrapes are live at any
    # time.
    queue: asyncio.Queue[str | None] = asyncio.Queue()
    for channel_id in channel_list:
        queue.put_nowait(channel_id)

    errors: int = 0
    abort: bool = False

    async def worker() -> None:
        nonlocal errors, abort
        while not abort:
            channel_id: str | None = await queue.get()
            if channel_id is None:
                queue.task_done()
                break
            try:
                failed: bool = await scrape_channel(
                    settings, fm,
                    channel_id, creator_map_backend,
                    exchange_client=exchange_client,
                )
                if failed:
                    errors += 1
                    if errors > 100:
                        abort = True
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                errors += 1
                log_failure(
                    logging.getLogger(), exc,
                    'Unexpected error in channel '
                    'scrape worker',
                    exc=exc,
                    extra={'channel_id': channel_id},
                    level=logging.ERROR,
                )
                if errors > 100:
                    abort = True
            finally:
                queue.task_done()

    concurrency: int = max(
        settings.channel_concurrency,
        len(settings.proxies),
        1,
    )
    workers: list[asyncio.Task] = [
        asyncio.create_task(
            worker(),
            name=f'channel-scrape-worker-{i}',
        )
        for i in range(concurrency)
    ]

    await queue.join()

    # Signal workers to exit
    for _ in workers:
        queue.put_nowait(None)
    await asyncio.gather(*workers, return_exceptions=True)

    # Resolve the fate of every priority entry now that all
    # workers have finished: delete on success/sentinel,
    # rename to .failed otherwise.
    _priority_post_cleanup(priority_ids, fm)

    if abort:
        logging.critical(
            'Too many errors encountered, aborting',
        )
        raise RuntimeError(
            'Too many errors encountered during '
            'scraping'
        )


# ---------------------------------------------------------------------------
# Priority-directory drain helpers
# ---------------------------------------------------------------------------

_CHANNEL_ID_RE: re.Pattern[str] = re.compile(
    r'^UC[A-Za-z0-9_-]{22}$', re.IGNORECASE,
)
# Backwards-compatible alias for the priority-drain call site.
_PRIORITY_CHANNEL_ID_RE: re.Pattern[str] = _CHANNEL_ID_RE


def _rename_priority_to_failed(path: Path) -> None:
    '''Move *path* to ``marked/<path>.failed``.
    Logs a warning on OSError rather than propagating so
    that one bad rename does not abort the drain loop.
    '''
    failed: Path = AssetFileManagement.storage_path(
        path.parent, f'{path.name}.failed',
    )
    try:
        failed.parent.mkdir(exist_ok=True)
        path.rename(failed)
    except OSError as exc:
        logging.warning(
            'Failed to rename priority entry to .failed',
            extra={
                'path': str(path),
                'error': str(exc),
            },
        )


def _is_valid_input_channel_handle(handle: str) -> bool:
    return (
        is_valid_channel_handle(handle)
        and not any(c.isspace() for c in handle)
        and '/' not in handle
    )


async def _drain_priority_directory(
    settings: ChannelSettings,
    identity_store: ChannelIdentityStore,
    *,
    channel_queue: RedisChannelScrapeQueue | None = None,
) -> dict[str, Path]:
    '''Drain bare channel-ID or channel-handle priority files.

    Legacy file mode returns a ``{channel_id: Path}`` map (the path is
    the priority file) for :func:`_priority_post_cleanup`; every entry
    is resolved to its channel_id so the id-internal worker queue stays
    id-keyed. Redis mode enqueues each resolved channel at priority and
    renames its source file to ``.processed``.
    '''
    priority_dir: Path = Path(
        settings.channel_priority_directory_path,
    )
    if not priority_dir.is_dir():
        return {}

    resolved_ids: dict[str, Path] = {}
    for path in sorted(priority_dir.iterdir()):
        if not path.is_file():
            continue
        if path.suffix in ('.failed', '.processed'):
            continue
        channel_id: str | None = None
        handle: str | None = None
        if _PRIORITY_CHANNEL_ID_RE.fullmatch(path.name):
            channel_id = path.name
            # The handle is optional metadata: a channel_id is enough to
            # scrape (via /channel/<id>). A failed/empty resolution does
            # not block queueing — we proceed without a handle.
            try:
                handle = await resolve_channel_id(channel_id)
            except Exception as exc:
                log_failure(
                    logging.getLogger(), exc,
                    'Priority drain: resolve_channel_id raised; '
                    'enqueuing by channel_id without a handle',
                    extra={
                        'channel_id': channel_id,
                        'error': str(exc),
                    },
                )
                handle = None
        else:
            handle = path.name.removeprefix('@')
            if not _is_valid_input_channel_handle(handle):
                logging.warning(
                    'Priority drain: invalid channel handle, '
                    'renaming to .failed',
                    extra={'handle': handle},
                )
                _rename_priority_to_failed(path)
                continue
            try:
                channel_id = await identity_store.handle_map.get(
                    handle,
                )
                if channel_id is None:
                    channel_id = await resolve_channel_handle(
                        handle,
                    )
            except Exception as exc:
                log_failure(
                    logging.getLogger(), exc,
                    'Priority drain: channel handle resolution '
                    'raised',
                    extra={
                        'handle': handle,
                        'error': str(exc),
                    },
                )
                _rename_priority_to_failed(path)
                continue
            if channel_id is None:
                logging.warning(
                    'Priority drain: handle unresolvable, '
                    'renaming to .failed',
                    extra={'handle': handle},
                )
                _rename_priority_to_failed(path)
                continue

        # Best-effort identity bind: only when a handle is known, and a
        # conflict never blocks queueing — the channel is scrapable by
        # channel_id regardless.
        if handle:
            try:
                await identity_store.bind(channel_id, handle)
            except InconsistentIdentityError as exc:
                logging.warning(
                    'Priority drain: inconsistent identity bind; '
                    'enqueuing by channel_id anyway',
                    extra={
                        'channel_id': channel_id,
                        'handle': handle,
                        'error': str(exc),
                    },
                )

        logging.info(
            'Priority drain: resolved priority entry',
            extra={
                'channel_id': channel_id,
                'handle': handle,
            },
        )
        if channel_queue is None:
            resolved_ids[channel_id] = path
            continue
        await channel_queue.enqueue_scheduled(
            channel_id,
            source='priority_directory',
            priority=True,
        )
        path.rename(path.with_name(path.name + '.processed'))

    return resolved_ids


def _priority_post_cleanup(
    priority_ids: dict[str, Path],
    fm: AssetFileManagement,
) -> None:
    # Legacy file-based path only. Redis mode renames each priority
    # entry immediately after enqueueing it.
    '''After all workers finish, walk every priority entry
    and decide its fate:

    * **Delete** the priority file if a scraped
      ``channel-{channel_id}.json.br`` or
      ``channel-partial-{channel_id}.json.br``, a ``.not_found``
      sentinel, or a ``.unresolved`` sentinel exists in
      ``fm.base_dir``.
    * **Rename to .failed** otherwise.
    '''
    for channel_id, path in priority_ids.items():
        scraped: str = (
            f'{CHANNEL_FILE_PREFIX}{channel_id}'
            f'{CHANNEL_FILE_POSTFIX}'
        )
        not_found: str = (
            f'{CHANNEL_FILE_PREFIX}{channel_id}.not_found'
        )
        unresolved: str = (
            f'{CHANNEL_FILE_PREFIX}{channel_id}.unresolved'
        )
        invalid: str = (
            f'{scraped}.invalid'
        )
        success_markers: list[str] = [
            scraped, partial_channel_filename(channel_id),
            not_found, unresolved, invalid,
        ]
        succeeded: bool = any(
            fm.resolve_path(fm.base_dir, name).exists()
            for name in success_markers
        )
        if succeeded:
            try:
                path.unlink(missing_ok=True)
            except OSError as exc:
                logging.warning(
                    'Failed to delete priority entry '
                    'after successful scrape',
                    extra={
                        'channel_id': path.name,
                        'error': str(exc),
                    },
                )
        else:
            _rename_priority_to_failed(path)


async def _priority_drain_loop(
    channel_queue: RedisChannelScrapeQueue,
    identity_store: ChannelIdentityStore,
    settings: ChannelSettings,
    shutdown_event: asyncio.Event,
) -> None:
    '''Drain priority-directory entries into Redis periodically.

    The Redis worker starts this only on ``WORKER_ID='1'`` so a
    single worker owns the local priority directory.
    '''
    while not shutdown_event.is_set():
        try:
            await _drain_priority_directory(
                settings,
                identity_store,
                channel_queue=channel_queue,
            )
        except Exception as exc:
            log_failure(
                logging.getLogger(), exc,
                'Priority drain cycle raised; will retry next cycle',
                extra={'error': str(exc)},
            )
        try:
            await asyncio.wait_for(
                shutdown_event.wait(),
                timeout=(
                    settings
                    .channel_priority_drain_interval_seconds
                ),
            )
        except TimeoutError:
            pass


async def resolve_and_bind_for_entry(
    *,
    channel_id: str,
    store: ChannelIdentityStore,
) -> str | None:
    '''Resolve *channel_id* to a handle via the shared channel
    identity library and persist both directions to Redis.

    Returns the resolved handle or ``None`` if YouTube did not
    return one (caller leaves the entry as unresolved).
    '''
    resolved: str | None = await resolve_channel_id(channel_id)
    if resolved:
        await store.bind(channel_id, resolved)
    return resolved


async def _publish_channel_queue_sizes(
    queue: RedisChannelScrapeQueue,
    *,
    interval: float = 30.0,
    shutdown_event: asyncio.Event,
) -> None:
    '''Publish gauges for channel_state_size,
    channel_queue_tier_size and channel_video_listing_status.
    Run on a single elected worker per host.'''
    while not shutdown_event.is_set():
        try:
            counts: dict[ChannelState, int] = (
                await queue.count_by_state()
            )
            for state, n in counts.items():
                CHANNEL_STATE_SIZE.labels(
                    state=state.value,
                ).set(n)
            tier_counts: dict[int, int] = (
                await queue.count_by_tier()
            )
            for tier, n in tier_counts.items():
                CHANNEL_QUEUE_TIER_SIZE_NEW.labels(
                    tier=str(tier + 1),
                ).set(n)
            listing: dict[tuple[int, str], int] = (
                await queue.count_listing()
            )
            tiers: set[int] = set(tier_counts) | {
                tier for tier, _ in listing
            }
            status: str
            for tier in tiers:
                for status in LISTING_STATUSES:
                    CHANNEL_VIDEO_LISTING_STATUS.labels(
                        tier=str(tier + 1), status=status,
                    ).set(listing.get((tier, status), 0))
        except Exception:
            logging.warning(
                'channel queue metrics publish '
                'failed',
                exc_info=True,
            )
        try:
            await asyncio.wait_for(
                shutdown_event.wait(),
                timeout=interval,
            )
        except TimeoutError:
            pass


async def _queue_driven_loop(
    queue: RedisChannelScrapeQueue,
    identity: object,
    settings: ChannelSettings,
    fm: AssetFileManagement,
    creator_map_backend: CreatorMap,
    *,
    is_reap_worker: bool,
    shutdown_event: asyncio.Event,
    http_client: httpx.AsyncClient,
    name_map: NameMap | None = None,
    exchange_client: ExchangeClient | None = None,
) -> None:
    '''Queue-driven main loop.

    Long-lived scheduled-scrape workers pull one channel at a time
    from Redis. This avoids batch head-of-line blocking where a few
    very large channels prevent the process from claiming more work.

    The foreground loop:
    1. Drains a batch from the unresolved queue → resolve.
    2. On the elected reap worker, runs the
       soft-unavailable reaper at the configured
       interval.
    3. Sleeps ``idle_poll_seconds`` if the unresolved queue is empty.
    '''
    last_reap: float = 0.0
    active_started_at: dict[str, float] = {}
    completed_count: int = 0
    worker_count: int = _channel_scrape_worker_count(settings)

    def record_completed() -> None:
        nonlocal completed_count
        completed_count += 1

    scrape_workers: list[asyncio.Task[None]] = [
        asyncio.create_task(
            _scrape_scheduled_worker(
                worker_index=index,
                queue=queue,
                settings=settings,
                fm=fm,
                creator_map_backend=creator_map_backend,
                http_client=http_client,
                identity=identity,
                name_map=name_map,
                shutdown_event=shutdown_event,
                active_started_at=active_started_at,
                record_completed=record_completed,
                exchange_client=exchange_client,
            ),
        )
        for index in range(worker_count)
    ]
    reporter: asyncio.Task[None] = asyncio.create_task(
        _report_scrape_worker_progress(
            active_started_at,
            get_completed_count=lambda: completed_count,
            worker_count=worker_count,
            shutdown_event=shutdown_event,
        )
    )
    try:
        while not shutdown_event.is_set():
            # Top-of-loop watchdog progress signal: ticks on every
            # resolve/reap wave, including idle waves.
            Watchdog.get().touch_work()
            handles: list[str] = (
                await queue.pop_unresolved(
                    settings.channel_queue_resolve_batch,
                )
            )
            await asyncio.gather(*(
                _resolve_one_queued(
                    handle,
                    queue=queue,
                    identity=identity,
                    settings=settings,
                )
                for handle in handles
            ))
            now: float = time.time()
            if (
                is_reap_worker
                and (
                    now - last_reap
                    >= (
                        settings
                        .channel_soft_reap_interval_seconds
                    )
                )
            ):
                try:
                    reaped: int = (
                        await queue.reap_soft_unavailable(
                            now=now,
                        )
                    )
                    if reaped:
                        CHANNEL_SOFT_REAP.labels(
                            outcome='reaped',
                        ).inc(reaped)
                except Exception:
                    logging.warning(
                        'soft-unavailable reap failed',
                        exc_info=True,
                    )
                last_reap = now
            if not handles:
                await asyncio.sleep(
                    settings
                    .channel_queue_idle_poll_seconds,
                )
    finally:
        shutdown_event.set()
        for task in [*scrape_workers, reporter]:
            if not task.done():
                task.cancel()
        await asyncio.gather(
            *scrape_workers, reporter,
            return_exceptions=True,
        )


def _channel_scrape_worker_count(
    settings: ChannelSettings,
) -> int:
    return max(
        settings.channel_concurrency,
        len(settings.proxies),
        1,
    )


async def _report_scrape_worker_progress(
    active_started_at: dict[str, float],
    *,
    get_completed_count: Callable[[], int],
    worker_count: int,
    shutdown_event: asyncio.Event,
) -> None:
    while not shutdown_event.is_set():
        try:
            await asyncio.wait_for(
                shutdown_event.wait(),
                timeout=CHANNEL_BATCH_PROGRESS_INTERVAL_SECONDS,
            )
            return
        except TimeoutError:
            pass

        if not active_started_at:
            continue

        Watchdog.get().touch_work()
        now: float = time.monotonic()
        oldest_age: float = max(
            now - started
            for started in active_started_at.values()
        )
        logging.info(
            'channel scrape worker progress',
            extra={
                'active_count': len(active_started_at),
                'completed_count': get_completed_count(),
                'worker_count': worker_count,
                'oldest_inflight_seconds': round(oldest_age, 1),
            },
        )


#: How often a long listing renews its scrape lease.
LEASE_HEARTBEAT_SECONDS: float = 300.0

#: A completion that keeps hitting a full store is abandoned after
#: this long; the channel's lease then expires and it is retried.
STORE_FULL_COMPLETION_CAP_SECONDS: float = 3600.0


@asynccontextmanager
async def _lease_heartbeat(
    queue: ChannelScrapeQueue,
    channel_id: str,
    *,
    interval: float = LEASE_HEARTBEAT_SECONDS,
) -> AsyncIterator[None]:
    '''Renew the scrape lease every *interval* seconds while a listing
    runs, and stop as soon as the listing ends (cancelled on exit).

    The channel-server gives a popped channel a lease; a listing that
    takes hours must keep touching it or another worker may take the
    channel. The Redis backend has no leases and answers ``True``.
    '''

    async def beat() -> None:
        while True:
            await asyncio.sleep(interval)
            try:
                renewed: bool = await queue.touch(channel_id)
            except Exception:
                logging.warning(
                    'Could not renew the channel scrape lease',
                    exc_info=True,
                    extra={'channel_id': channel_id},
                )
                continue
            if not renewed:
                logging.info(
                    'Channel scrape lease was lost',
                    extra={'channel_id': channel_id},
                )
                return

    task: asyncio.Task[None] = asyncio.create_task(beat())
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


async def _worker_sleep(seconds: float, *, worker_index: int) -> None:
    '''Sleep, publishing the delay in ``worker_sleep_seconds`` (0 while
    the worker is active).'''
    gauge = METRIC_WORKER_SLEEP_SECONDS.labels(
        platform='youtube', scraper='channel_scraper',
        worker_id=str(worker_index),
    )
    gauge.set(seconds)
    try:
        await asyncio.sleep(seconds)
    finally:
        gauge.set(0)


async def _complete_scrape(
    queue: ChannelScrapeQueue,
    channel_id: str,
    *,
    worker_index: int = 0,
    **kwargs: Any,
) -> tuple[bool | None, bool]:
    '''Commit a finished scrape's progress and reschedule.

    Only a full store is retried, for up to an hour in total. A lost
    connection is logged and abandoned: completion is a mutating
    command, so it must never be re-sent; the channel's lease expires
    and the channel is scraped again.

    :returns: the backend's committed flag and whether the completion
        was abandoned
    '''
    deadline: float = (
        time.monotonic() + STORE_FULL_COMPLETION_CAP_SECONDS
    )
    while True:
        try:
            committed: bool | None = await queue.update_tier(
                channel_id, **kwargs,
            )
            return committed, False
        except ChannelStoreFull as exc:
            remaining: float = deadline - time.monotonic()
            if remaining <= 0:
                break
            delay: float = min(
                max(float(exc.retry_after), 0.05), remaining,
            )
            logging.warning(
                'Channel store full; retrying scrape completion',
                extra={
                    'channel_id': channel_id,
                    'failure_reason': 'store_full',
                    'retry_after': delay,
                },
            )
            await _worker_sleep(delay, worker_index=worker_index)
        except ChannelServerUnavailable:
            logging.warning(
                'Channel server unavailable during completion; leaving '
                'the channel to its lease timeout',
                exc_info=True,
                extra={
                    'channel_id': channel_id,
                    'failure_reason': 'server_unavailable',
                },
            )
            CHANNEL_SCRAPE_OUTCOMES.labels(
                outcome='server_unavailable',
            ).inc()
            return None, True
    logging.warning(
        'Channel store full for an hour; abandoning scrape completion',
        extra={
            'channel_id': channel_id,
            'failure_reason': 'store_full',
        },
    )
    CHANNEL_SCRAPE_OUTCOMES.labels(outcome='store_full').inc()
    return None, True


async def _scrape_scheduled_worker(
    *,
    worker_index: int,
    queue: RedisChannelScrapeQueue,
    settings: ChannelSettings,
    fm: AssetFileManagement,
    creator_map_backend: CreatorMap,
    http_client: httpx.AsyncClient,
    shutdown_event: asyncio.Event,
    active_started_at: dict[str, float],
    record_completed: Callable[[], None],
    identity: ChannelIdentityStore | None = None,
    name_map: NameMap | None = None,
    exchange_client: ExchangeClient | None = None,
) -> None:
    '''Continuously claim and scrape scheduled channel IDs.'''
    while not shutdown_event.is_set():
        Watchdog.get().touch_work()
        if _channel_rescrape_floor(settings) > 0:
            try:
                await queue.require_delayed_release()
            except DelayedReleaseUnsupported as exc:
                logging.critical(
                    f'Rescrape gate stopped claiming: {exc}',
                )
                record_rescrape_outcome(
                    'channel_scraper', 'unsupported_server',
                )
                shutdown_event.set()
                return
        try:
            ids: list[str] = await queue.pop_scheduled(
                1,
                now=time.time(),
            )
        except asyncio.CancelledError:
            raise
        except ChannelStoreFull as exc:
            delay: float = max(float(exc.retry_after), 0.01)
            logging.warning(
                'Channel store full; worker backing off',
                extra={
                    'worker_index': worker_index,
                    'failure_reason': 'store_full',
                    'retry_after': delay,
                },
            )
            CHANNEL_SCRAPE_OUTCOMES.labels(outcome='store_full').inc()
            await _worker_sleep(delay, worker_index=worker_index)
            continue
        except Exception:
            logging.warning(
                'scheduled channel pop failed',
                exc_info=True,
                extra={'worker_index': worker_index},
            )
            await asyncio.sleep(
                settings.channel_queue_idle_poll_seconds,
            )
            continue

        if not ids:
            await asyncio.sleep(
                settings.channel_queue_idle_poll_seconds,
            )
            continue

        channel_id: str = ids[0]
        active_key: str = f'{worker_index}:{channel_id}'
        active_started_at[active_key] = time.monotonic()
        try:
            await _scrape_one_queued(
                channel_id,
                queue=queue,
                settings=settings,
                fm=fm,
                creator_map_backend=creator_map_backend,
                http_client=http_client,
                identity=identity,
                name_map=name_map,
                worker_index=worker_index,
                exchange_client=exchange_client,
            )
        except asyncio.CancelledError:
            # Shutdown: the popped channel is in no scheduled tier until
            # its scrape ends, so put it back before the worker exits.
            await asyncio.shield(
                _requeue_interrupted(queue, channel_id),
            )
            raise
        except DelayedReleaseUnsupported as exc:
            logging.critical(
                'Delayed release rejected by channel-server; '
                f'stopping claims: {exc}',
            )
            record_rescrape_outcome(
                'channel_scraper', 'unsupported_server',
            )
            shutdown_event.set()
            return
        except ChannelServerUnavailable:
            # Do not re-send a mutating command. The lease expires and
            # another worker (or this one after reconnecting) retries.
            logging.warning(
                'Channel server unavailable; leaving the channel to its '
                'lease timeout',
                exc_info=True,
                extra={
                    'channel_id': channel_id,
                    'worker_index': worker_index,
                },
            )
            CHANNEL_SCRAPE_OUTCOMES.labels(
                outcome='server_unavailable',
            ).inc()
        except Exception as exc:
            log_failure(
                logging.getLogger(), exc,
                'queued channel scrape failed after pop',
                extra={'channel_id': channel_id},
                exc_info=True,
                level=logging.ERROR,
            )
            try:
                await queue.mark_soft_unavailable(
                    channel_id,
                    last_error=str(exc),
                )
            except Exception:
                # The write may have landed. Leave recovery to the queue
                # and keep this task available to claim more work.
                logging.getLogger(__name__).exception(
                    'Could not mark channel soft unavailable after scrape',
                    extra={
                        'channel_id': channel_id,
                        'worker_index': worker_index,
                    },
                )
                CHANNEL_SCRAPE_OUTCOMES.labels(
                    outcome='mark_soft_unavailable_failed',
                ).inc()
                await _worker_sleep(
                    settings.channel_queue_idle_poll_seconds,
                    worker_index=worker_index,
                )
                continue
            CHANNEL_SCRAPE_OUTCOMES.labels(
                outcome='soft_unavailable',
            ).inc()
        finally:
            active_started_at.pop(active_key, None)
            record_completed()
            Watchdog.get().touch_work()


async def _requeue_interrupted(
    queue: RedisChannelScrapeQueue, channel_id: str,
) -> None:
    '''Put a channel whose scrape was cancelled back in the queue;
    never raises, so the cancellation carries on.'''
    try:
        requeued: bool = await queue.requeue_interrupted(
            channel_id, now=time.time(),
        )
    except Exception:
        logging.warning(
            'Could not requeue interrupted channel scrape',
            exc_info=True,
            extra={'channel_id': channel_id},
        )
        return
    logging.info(
        'Requeued interrupted channel scrape',
        extra={'channel_id': channel_id, 'requeued': str(requeued)},
    )


async def _resolve_one_queued(
    handle: str,
    *,
    queue: RedisChannelScrapeQueue,
    identity: ChannelIdentityStore,
    settings: ChannelSettings,
) -> None:
    '''Resolve a single handle popped from the
    unresolved queue via InnerTube, dispatching state
    transitions based on the outcome.

    Uses YouTubeChannel._resolve_channel_id_via_innertube
    directly so no external callable is needed.
    '''
    canonical: str = (
        handle.strip().removeprefix('@').strip()
    )
    member: str = f'h:{canonical}'
    if not _is_valid_input_channel_handle(canonical):
        mapped: str | None = None
        handle_map = getattr(identity, 'handle_map', None)
        if handle_map is not None:
            try:
                mapped = await handle_map.get(canonical)
            except Exception as exc:
                logging.warning(
                    'Invalid queued handle map lookup failed',
                    extra={
                        'handle': canonical,
                        'error': str(exc),
                    },
                )
        if isinstance(mapped, str) and mapped:
            await queue.promote_to_scheduled(handle, mapped)
            CHANNEL_RESOLVE_OUTCOMES.labels(
                outcome='resolved',
            ).inc()
            return
        await queue.mark(
            member,
            state=ChannelState.INVALID_HANDLE,
            last_error='invalid channel_handle',
            extra={'handle': canonical},
        )
        CHANNEL_RESOLVE_OUTCOMES.labels(
            outcome='invalid_handle',
        ).inc()
        return
    channel: YouTubeChannel = YouTubeChannel(
        channel_handle=handle,
        deno_path=DENO_PATH,
        po_token_url=PO_TOKEN_URL,
        debug=False,
        save_dir=settings.channel_data_directory,
        with_download_client=False,
    )
    channel._create_browse_client(
        proxies=settings.proxies,
    )
    try:
        ok: bool = (
            await channel
            ._resolve_channel_id_via_innertube()
        )
    except OSError as exc:
        meta: dict[str, str] = (
            await queue.get_meta(member)
        )
        attempts: int = (
            int(meta.get('resolve_attempts', '0'))
            + 1
        )
        await queue.set_meta(
            member,
            resolve_attempts=str(attempts),
        )
        if (
            attempts
            >= settings.channel_resolve_max_attempts
        ):
            await queue.mark(
                member,
                state=ChannelState.UNRESOLVED,
                last_error=str(exc),
            )
            CHANNEL_RESOLVE_OUTCOMES.labels(
                outcome='unresolved',
            ).inc()
        else:
            await queue.requeue_with_backoff(
                handle,
                seconds=(
                    settings
                    .channel_resolve_backoff_seconds
                ),
                now=time.time(),
                unresolved=True,
            )
            CHANNEL_RESOLVE_OUTCOMES.labels(
                outcome='backoff',
            ).inc()
        return
    if not ok or not channel.channel_id:
        terminal: bool = await queue.mark_not_found_confirmed(
            member,
            last_error='InnerTube returned no id',
        )
        CHANNEL_RESOLVE_OUTCOMES.labels(
            outcome='not_found' if terminal else 'backoff',
        ).inc()
        return
    try:
        await identity.bind(
            channel.channel_id, canonical,
        )
        await queue.promote_to_scheduled(
            handle, channel.channel_id,
        )
    except InconsistentIdentityError as exc:
        await queue.mark(
            member,
            state=ChannelState.INCONSISTENT_IDENTITY,
            last_error=str(exc),
        )
        CHANNEL_RESOLVE_OUTCOMES.labels(
            outcome='inconsistent_identity',
        ).inc()
        return
    except ValueError as exc:
        # bind() and promote_to_scheduled both reject non-canonical
        # channel_ids. With normalise_channel_id wired into the
        # resolver this should not fire; if it ever does, mark the
        # entry terminal rather than crashing the worker.
        await queue.mark(
            member,
            state=ChannelState.INCONSISTENT_IDENTITY,
            last_error=str(exc),
        )
        CHANNEL_RESOLVE_OUTCOMES.labels(
            outcome='inconsistent_identity',
        ).inc()
        return
    CHANNEL_RESOLVE_OUTCOMES.labels(
        outcome='promoted',
    ).inc()


async def _channel_exists_on_exchange(
    http_client: httpx.AsyncClient,
    exchange_url: str,
    channel_id: str,
) -> bool | None:
    '''Check whether scrape.exchange already has the
    channel record. Returns True if the platform has
    at least one record under
    /api/v1/data/content/youtube/channel/<channel_id>.

    A 404 response means the channel is confirmed missing.
    Transient failures (network errors, 502/503/504) are
    retried once after a short backoff: the dominant failure
    mode is a slow TCP connect on the scraper host's route to
    the exchange, which a single retry absorbs. On a final
    error, returns None and increments the error metric. This
    keeps an unavailable existence check distinct from a
    confirmed missing channel.
    '''
    url: str = (
        f'{exchange_url.rstrip("/")}'
        f'/api/v1/data/content/youtube/channel/'
        f'{channel_id}'
    )
    resp: httpx.Response | None = None
    for attempt in range(_EXCHANGE_CHECK_MAX_ATTEMPTS):
        if attempt:
            await asyncio.sleep(
                _EXCHANGE_CHECK_RETRY_BACKOFF_SECONDS,
            )
        try:
            resp = await http_client.get(
                url,
            )
        except Exception as exc:
            resp = None
            logging.debug(
                'channel existence check attempt failed',
                exc_info=exc,
                extra={
                    'channel_id': channel_id,
                    'attempt': attempt + 1,
                },
            )
            continue
        if resp.status_code in (
            502, 503, 504,
        ) and attempt < _EXCHANGE_CHECK_MAX_ATTEMPTS - 1:
            logging.debug(
                'channel existence check got a transient '
                'status; retrying',
                extra={
                    'channel_id': channel_id,
                    'attempt': attempt + 1,
                    'status': resp.status_code,
                },
            )
            resp = None
            continue
        break
    if resp is None:
        CHANNEL_EXCHANGE_EXISTENCE_CHECK.labels(
            outcome='error',
        ).inc()
        return None
    if resp.status_code == 404:
        CHANNEL_EXCHANGE_EXISTENCE_CHECK.labels(
            outcome='not_exists',
        ).inc()
        return False
    if resp.status_code != 200:
        CHANNEL_EXCHANGE_EXISTENCE_CHECK.labels(
            outcome='error',
        ).inc()
        return None
    try:
        body: dict[str, any] = resp.json()
    except Exception:
        CHANNEL_EXCHANGE_EXISTENCE_CHECK.labels(
            outcome='error',
        ).inc()
        return None
    total_count: int = int(
        body.get('total_count', 0),
    )
    if total_count > 0:
        CHANNEL_EXCHANGE_EXISTENCE_CHECK.labels(
            outcome='exists',
        ).inc()
        return True
    CHANNEL_EXCHANGE_EXISTENCE_CHECK.labels(
        outcome='not_exists',
    ).inc()
    return False


async def _self_heal_identity(
    channel: YouTubeChannel,
    identity: ChannelIdentityStore | None,
    name_map: NameMap | None,
) -> None:
    '''Best-effort write-back of the canonical handle and title
    discovered during a successful scrape, so creator_map / name_map
    self-heal. Never raises into the scrape outcome: an
    ``InconsistentIdentityError`` or a backend error is logged and
    swallowed.'''
    cid: str | None = channel.channel_id
    if identity is not None and cid and channel.channel_handle:
        try:
            await identity.bind(cid, channel.channel_handle)
        except InconsistentIdentityError as exc:
            logging.warning(
                'self-heal identity.bind skipped',
                extra={'channel_id': cid, 'error': str(exc)},
            )
        except ValueError as exc:
            # A display-name fallback handle ('artist - topic') is not
            # a YouTube handle, so the identity store rejects it.
            logging.debug(
                'self-heal identity.bind skipped: not a handle',
                extra={'channel_id': cid, 'error': str(exc)},
            )
    if name_map is not None and cid and channel.title:
        try:
            await name_map.put(channel.title, cid)
        except Exception:
            logging.warning(
                'self-heal name_map.put failed',
                exc_info=True,
                extra={'channel_id': cid},
            )


# Upper bound on concurrent InnerTube handle resolutions during
# channel-to-channel discovery, so a channel with a large featured
# channels list does not monopolise the worker's event loop.
_DISCOVERY_RESOLVE_CONCURRENCY: int = 4

# Existence-check retry: the dominant failure mode on hosts with a
# lossy direct route to the exchange is a slow TCP connect, which a
# single retry after a short backoff absorbs. The check blocks the
# scrape decision (and discovery fan-out), so attempts stay at two
# with a small delay rather than a long retry ladder.
_EXCHANGE_CHECK_MAX_ATTEMPTS: int = 2
_EXCHANGE_CHECK_RETRY_BACKOFF_SECONDS: float = 1.0


async def _resolve_discovered_link_id(
    link_handle: str,
    identity: ChannelIdentityStore | None,
) -> str | None:
    '''Resolve a featured-channel link identifier to a channel_id.

    ``extract_linked_channels`` yields bare handles but can also
    produce ``channel/UC...`` paths when a featured entry links by
    id. A bare UC-id is returned unchanged, a ``channel/UC...``
    path is unwrapped, anything else must be a valid handle which is
    resolved via the shared handle_map first and then InnerTube
    ``resolve_channel_handle``. Returns ``None`` when the link
    cannot be resolved; never raises.
    '''
    token: str = link_handle or ''
    if 'channel/' in token:
        token = token.split('channel/')[-1]
    token = token.removeprefix('@').strip()
    if not token:
        return None
    if _CHANNEL_ID_RE.fullmatch(token):
        return token
    if not _is_valid_input_channel_handle(token):
        return None
    if identity is not None:
        try:
            mapped: str | None = await identity.handle_map.get(token)
        except Exception:
            mapped = None
        if mapped:
            return mapped
    try:
        return await resolve_channel_handle(token)
    except Exception as exc:
        logging.debug(
            'discovery: handle resolution raised',
            exc_info=exc,
            extra={'channel_handle': token},
        )
        return None


async def _enqueue_discovered_channel_links(
    channel: YouTubeChannel,
    *,
    queue: RedisChannelScrapeQueue,
    settings: ChannelSettings,
    creator_map_backend: CreatorMap,
    http_client: httpx.AsyncClient,
    identity: ChannelIdentityStore | None = None,
) -> None:
    '''Queue featured-channel links found on a scraped channel.

    Each linked channel is resolved to its channel_id, then skipped
    when the parent scrape itself found it (self link), when the
    creator_map already knows it, or when scrape.exchange already
    has a record for it. Otherwise the channel is added to the
    scheduled scrape queue with source ``discovered_link``.

    Per-link failures are logged and counted, never propagated:
    discovery must not fail the parent scrape.
    '''
    if not settings.channel_discover_linked_channels:
        return

    links: list = list(channel.channel_links or [])
    if not links:
        return

    parent_id: str | None = channel.channel_id
    extra: dict[str, str] = {
        'channel_id': parent_id or '',
        'channel_handle': channel.channel_handle or '',
    }
    # Redis-first: the id-keyed ``youtube:exchange_channels`` set
    # (maintained by the bulk-upload write-back) answers
    # "already on the exchange" without an HTTP round-trip.
    exchange_set_redis = creator_map_backend.redis_client
    exchange_set: RedisExchangeChannelsSet | None = (
        RedisExchangeChannelsSet(exchange_set_redis)
        if exchange_set_redis is not None else None
    )
    semaphore: asyncio.Semaphore = asyncio.Semaphore(
        _DISCOVERY_RESOLVE_CONCURRENCY,
    )

    async def process_link(link: YouTubeChannelLink) -> str:
        link_extra: dict[str, str] = {
            **extra,
            'link_channel_handle': link.channel_handle,
        }
        if below_min_subscribers(
            link.subscriber_count, settings.channel_min_subscribers,
        ):
            CHANNEL_LINK_DISCOVERY.labels(
                outcome='below_min_subscribers',
            ).inc()
            return 'below_min_subscribers'

        async with semaphore:
            link_id: str | None = await _resolve_discovered_link_id(
                link.channel_handle, identity,
            )
        if not link_id:
            CHANNEL_LINK_DISCOVERY.labels(
                outcome='resolve_failed',
            ).inc()
            return 'resolve_failed'
        link_extra['link_channel_id'] = link_id
        if link_id == parent_id:
            CHANNEL_LINK_DISCOVERY.labels(
                outcome='self_link',
            ).inc()
            return 'self_link'

        try:
            known: str | None = await creator_map_backend.get(link_id)
        except Exception:
            known = None
        if known:
            CHANNEL_LINK_DISCOVERY.labels(
                outcome='already_scraped',
            ).inc()
            return 'already_scraped'

        if exchange_set is not None:
            try:
                membered: dict[str, bool] = (
                    await exchange_set.contains_many([link_id])
                )
            except Exception:
                membered = {}
            if membered.get(link_id):
                CHANNEL_LINK_DISCOVERY.labels(
                    outcome='on_exchange',
                ).inc()
                return 'on_exchange'

        exists: bool | None = await _channel_exists_on_exchange(
            http_client, settings.exchange_url, link_id,
        )
        if exists is True:
            CHANNEL_LINK_DISCOVERY.labels(
                outcome='on_exchange',
            ).inc()
            return 'on_exchange'
        if exists is None:
            # The exchange check failed; do not enqueue blindly, the
            # link will be rediscovered on the next full scrape.
            CHANNEL_LINK_DISCOVERY.labels(
                outcome='exchange_check_failed',
            ).inc()
            return 'exchange_check_failed'

        enqueued: bool = await queue.enqueue_scheduled(
            link_id,
            source='discovered_link',
        )
        if not enqueued:
            # The queue atomically refused: the channel sits in a
            # terminal state (removed/terminated/...). Operator
            # removals and scraper verdicts must not be undone by
            # link discovery.
            CHANNEL_LINK_DISCOVERY.labels(
                outcome='terminal_skipped',
            ).inc()
            logging.info(
                'discovery: linked channel is in a terminal state; '
                'not re-enqueueing',
                extra=link_extra,
            )
            return 'terminal_skipped'
        CHANNEL_LINK_DISCOVERY.labels(
            outcome='enqueued',
        ).inc()
        logging.info(
            'discovery: enqueued linked channel',
            extra=link_extra,
        )
        return 'enqueued'

    tally: dict[str, int] = {}
    outcomes: list = await asyncio.gather(
        *(process_link(link) for link in links),
        return_exceptions=True,
    )
    for outcome in outcomes:
        if isinstance(outcome, BaseException):
            tally['processing_error'] = (
                tally.get('processing_error', 0) + 1
            )
            log_failure(
                logging.getLogger(), outcome,
                'discovery: per-link processing failed',
                exc_info=outcome,
                extra=extra,
            )
        else:
            tally[outcome] = tally.get(outcome, 0) + 1
    summary_extra: dict[str, object] = {
        **extra,
        'links_found': len(links),
        'links_enqueued': tally.get('enqueued', 0),
        'links_known': (
            tally.get('already_scraped', 0)
            + tally.get('on_exchange', 0)
        ),
    }
    for outcome, count in sorted(tally.items()):
        summary_extra[f'outcome_{outcome}'] = count
    logging.info(
        'discovery: channel link summary',
        extra=summary_extra,
    )


async def _scrape_one_queued(
    channel_id: str,
    *,
    queue: RedisChannelScrapeQueue,
    settings: ChannelSettings,
    fm: AssetFileManagement,
    creator_map_backend: CreatorMap,
    http_client: httpx.AsyncClient,
    identity: ChannelIdentityStore | None = None,
    name_map: NameMap | None = None,
    worker_index: int = 0,
    exchange_client: ExchangeClient | None = None,
) -> None:
    '''Scrape a single channel_id popped from the
    scheduled queue.

    The channel is scraped by ``channel_id`` (via
    ``/channel/<id>``), so a missing creator_map handle does
    not block or divert it. The handle, when present, is only
    a logging label. On a successful scrape the discovered
    canonical handle and title are bound back into the
    identity / name maps (best-effort self-heal) when
    ``identity`` / ``name_map`` are supplied.
    '''
    member: str = f'i:{channel_id}'
    meta: dict[str, str] = await queue.get_meta(member)
    if not isinstance(meta, dict):
        meta = {}
    force_mode: str | None = meta.get(
        'force_rescrape_mode',
    )
    if force_mode not in ('full', 'metadata'):
        force_mode = None
    migrated_existence: bool | None = None
    floor: int = _channel_rescrape_floor(settings)
    count: int | None = historical_subscribers(meta)
    count_missing: bool = count is None
    if floor > 0 and (
        below_rescrape_floor(count, floor)
        or (count_missing and has_scrape_history(meta))
    ):
        result: MigrationResult = await check_channel_migration(
            exchange_client,
            getattr(creator_map_backend, 'redis_client', None),
            channel_id,
            scraper='channel_scraper',
        )
        if result.should_defer(count_missing=count_missing):
            if result.outcome == 'not_migrated':
                delay_seconds: int = random.randint(86400, 95040)
            else:
                delay_seconds = UNKNOWN_MIGRATION_DELAY_SECONDS
            await _defer_small_channel(
                queue,
                channel_id,
                delay_seconds=delay_seconds,
                forced=force_mode is not None,
                worker_index=worker_index,
                settings=settings,
            )
            return
        migrated_existence = result.exchange_exists
    # Optional: a display label only. A missing handle is a non-event —
    # the scrape keys on channel_id.
    handle: str | None = (
        await creator_map_backend.get(channel_id)
    )
    filename: str = get_channel_filename(channel_id)
    if migrated_existence is True:
        existence: bool | None = True
    else:
        try:
            existence = await _channel_exists_on_exchange(
                http_client, settings.exchange_url, channel_id,
            )
        except Exception:
            logging.warning(
                'existence check raised unexpectedly; '
                'falling back to unknown channel status',
                exc_info=True,
                extra={'channel_id': channel_id},
            )
            CHANNEL_EXCHANGE_EXISTENCE_CHECK.labels(
                outcome='error',
            ).inc()
            existence = None
    progress: ChannelScrapeProgress = await queue.get_scrape_progress(
        channel_id, existing=existence is True,
    )
    scrape_decision: str
    channel_status: str
    if existence is True:
        channel_status = 'existing'
    elif existence is False:
        channel_status = 'new'
    else:
        channel_status = 'unknown'
    if force_mode == 'full':
        metadata_only = False
        scrape_decision = 'forced_full'
    elif force_mode == 'metadata':
        metadata_only = not (
            meta.get('force_source') == 'missing_subscriber_count'
            and progress.full_scrape_due
        )
        scrape_decision = (
            'forced_metadata' if metadata_only else 'periodic_full'
        )
    elif existence is True and progress.full_scrape_due:
        metadata_only = False
        scrape_decision = 'periodic_full'
    else:
        if existence is None:
            metadata_only = False
            scrape_decision = 'exchange_error'
        else:
            metadata_only = existence
            scrape_decision = (
                'exchange_exists'
                if existence
                else 'exchange_missing'
            )
    needs_full_enumeration: bool = _needs_full_enumeration(
        meta, progress,
    )
    if needs_full_enumeration:
        # One exhaustive pass per channel: earlier scrapes may have
        # stopped early (first-scrape cap, known-ID stop) and missed
        # videos; page everything once before trusting early stops.
        metadata_only = False
        scrape_decision = 'full_enumeration'
    extra: dict[str, str] = {
        'channel_id': channel_id,
        'channel_handle': handle or '',
        'metadata_only': str(metadata_only),
        'scrape_decision': scrape_decision,
        'channel_status': channel_status,
    }
    if force_mode:
        extra['force_rescrape_mode'] = force_mode
    if meta.get('force_source') == 'missing_subscriber_count':
        extra['force_source'] = 'missing_subscriber_count'
    summary: FullScrapeSummary = FullScrapeSummary(channel_id)
    first_full_scrape: bool = (
        not metadata_only and progress.successful_scrapes == 0
    )
    oldest_first_limit: int = (
        settings.channel_first_scrape_max_videos
        if first_full_scrape and force_mode != 'full' else 0
    )
    known_video_ids: KnownVideoIds | None = None
    if not needs_full_enumeration and _allow_incremental_enumeration(
        metadata_only=metadata_only, force_mode=force_mode,
        progress=progress,
    ):
        known_video_ids = await _load_known_video_ids(
            settings, creator_map_backend, http_client, channel_id,
            extra,
        )
    exchange_video_ids: ExchangeVideoIds = ExchangeVideoIds(
        http_client, settings.exchange_url, channel_id,
        known=(
            known_video_ids.exchange_ids
            if known_video_ids is not None else None
        ),
    )
    # A full enumeration may take hours for a channel with millions
    # of videos: resume it from where an earlier scrape stopped.
    listing_resume: dict[str, str] | None = None
    on_listing_checkpoint: ListingCheckpointFn | None = None
    if needs_full_enumeration:
        listing_resume = _parse_listing_resume(meta, extra)
        on_listing_checkpoint = _listing_checkpoint_fn(
            queue, member, listing_resume,
            settings=settings,
            stored_counts=_stored_counts(meta),
            redis=creator_map_backend.redis_client,
            http_client=http_client,
            exchange_video_ids=exchange_video_ids,
            extra=extra,
        )
    full_outcome: str = 'failure'
    partial: bool = False
    try:
        try:
            async with _lease_heartbeat(queue, channel_id):
                channel: YouTubeChannel = (
                    await _do_scrape_channel_to_disk_typed(
                        settings, fm, handle, filename, extra,
                        metadata_only=metadata_only,
                        known_video_ids=known_video_ids,
                        oldest_first_limit=oldest_first_limit,
                        stored_counts=_stored_counts(meta),
                        listing_resume=listing_resume,
                        on_listing_checkpoint=on_listing_checkpoint,
                        exchange_video_ids=exchange_video_ids,
                    )
                )
        except ChannelTooSmallError as exc:
            full_outcome = 'terminal'
            count_fields = _count_meta(exc.channel)
            if count_fields:
                await queue.set_meta(member, **count_fields)
            await _mark_channel_end_state(
                queue, member, channel_id, exc.channel,
                ChannelState.LOW_SUBS,
                force_mode=force_mode,
                last_error=str(exc),
            )
            return
        except ChannelNoContentError as exc:
            end_state: ChannelState | None = _channel_end_state(
                exc.channel, settings, _stored_counts(meta),
            )
            if end_state is not None:
                full_outcome = 'terminal'
                await _mark_channel_end_state(
                    queue, member, channel_id, exc.channel, end_state,
                    force_mode=force_mode,
                    last_error=str(exc),
                )
                return
            await queue.mark_soft_unavailable(
                channel_id, last_error=str(exc),
            )
            CHANNEL_SCRAPE_OUTCOMES.labels(
                outcome='soft_unavailable',
            ).inc()
            if force_mode:
                CHANNEL_FORCE_RESCRAPE_TOTAL.labels(
                    mode=force_mode,
                    outcome='soft_unavailable',
                ).inc()
            return
        except ChannelNotFoundError as exc:
            terminal: bool = await queue.mark_not_found_confirmed(
                member,
                last_error=str(exc),
            )
            CHANNEL_SCRAPE_OUTCOMES.labels(
                outcome='not_found' if terminal else 'backoff',
            ).inc()
            if force_mode:
                CHANNEL_FORCE_RESCRAPE_TOTAL.labels(
                    mode=force_mode,
                    outcome='not_found',
                ).inc()
            return
        except ChannelRedirectedError as exc:
            target: str = exc.target_channel_id
            if exc.to_system_page:
                # Folded into a YouTube system page (e.g. the Movies &
                # TV store): no creator channel to follow.
                await queue.mark(
                    member,
                    state=ChannelState.REMOVED,
                    last_error=str(exc),
                    note='redirects to a YouTube system page',
                    extra={'redirected_to': target},
                )
                CHANNEL_SCRAPE_OUTCOMES.labels(
                    outcome='redirected_system_page',
                ).inc()
                return
            # YouTube redirects this ID to the channel's new ID: queue
            # the new one (if unknown) and record where this one went.
            try:
                await queue.enqueue_new(target, source='channel_redirect')
            except Exception:
                logging.warning(
                    'Could not queue the channel a redirect points to',
                    exc_info=True,
                    extra=extra | {'moved_to': target},
                )
            await queue.mark(
                member,
                state=ChannelState.MOVED,
                last_error=str(exc),
                extra={'moved_to': target},
            )
            CHANNEL_SCRAPE_OUTCOMES.labels(
                outcome='moved',
            ).inc()
            if force_mode:
                CHANNEL_FORCE_RESCRAPE_TOTAL.labels(
                    mode=force_mode,
                    outcome='moved',
                ).inc()
            return
        except ChannelTerminatedError as exc:
            await queue.mark(
                member,
                state=ChannelState.TERMINATED,
                last_error=str(exc),
            )
            CHANNEL_SCRAPE_OUTCOMES.labels(
                outcome='terminated',
            ).inc()
            if force_mode:
                CHANNEL_FORCE_RESCRAPE_TOTAL.labels(
                    mode=force_mode,
                    outcome='terminated',
                ).inc()
            return
        except ChannelPartialScrapeError as exc:
            # Written to disk; deliver what it found, then retry soon.
            channel = exc.channel
            partial = True
        except (RuntimeError, OSError) as exc:
            await queue.mark_soft_unavailable(
                channel_id, last_error=str(exc),
            )
            CHANNEL_SCRAPE_OUTCOMES.labels(
                outcome='soft_unavailable',
            ).inc()
            if force_mode:
                CHANNEL_FORCE_RESCRAPE_TOTAL.labels(
                    mode=force_mode,
                    outcome='soft_unavailable',
                ).inc()
            return
        summary.video_ids_found = len(channel.video_ids)
        await _self_heal_identity(channel, identity, name_map)
        try:
            await _enqueue_discovered_channel_links(
                channel,
                queue=queue,
                settings=settings,
                creator_map_backend=creator_map_backend,
                http_client=http_client,
                identity=identity,
            )
        except Exception as exc:
            # Discovery is best-effort: it must never fail the
            # parent scrape.
            log_failure(
                logging.getLogger(), exc,
                'channel link discovery failed; scrape continues',
                exc_info=True,
                extra=extra,
            )
        count_fields: dict[str, str] = _count_meta(channel)
        if count_fields:
            await queue.set_meta(member, **count_fields)
        end_state: ChannelState | None = _channel_end_state(
            channel, settings, _stored_counts(meta),
        )
        if end_state is not None:
            full_outcome = 'terminal'
            await _mark_channel_end_state(
                queue, member, channel_id, channel, end_state,
                force_mode=force_mode,
            )
            return
        if not metadata_only:
            await queue_channel_videos(
                channel,
                redis=creator_map_backend.redis_client,
                http_client=http_client,
                exchange_url=settings.exchange_url,
                summary=summary,
                exchange_ids=exchange_video_ids.fetched,
            )
        if partial:
            handled: str | None = await _retry_partial_scrape(
                queue, member, meta, channel,
                progress=progress,
                needs_full_enumeration=needs_full_enumeration,
                force_mode=force_mode,
                extra=extra,
            )
            if handled is not None:
                full_outcome = handled
                return
        is_topic: bool = _is_topic_channel_scrape(channel)
        committed: bool | None
        abandoned: bool
        committed, abandoned = await _complete_scrape(
            queue,
            channel_id,
            worker_index=worker_index,
            sub_count=channel.subscriber_count,
            now=time.time(),
            progress=progress,
            full_scrape=not metadata_only,
            topic=is_topic,
        )
        if abandoned:
            # Left to its lease timeout; a mutating command is never
            # re-sent after a disconnect.
            full_outcome = 'abandoned'
            return
        if committed is False:
            full_outcome = 'superseded'
            return
        await _record_full_enumeration(
            queue, member, meta, channel,
            metadata_only=metadata_only,
            needs_full_enumeration=needs_full_enumeration,
            extra=extra,
        )
        if first_full_scrape:
            # New channels join the RSS queue only now, so RSS cannot
            # make their newest videos 'known' before the first full
            # scrape has enumerated the back catalogue.
            await _add_channel_to_rss_queue(settings, channel, extra)
        count_outcome: str = 'scraped'
        if channel.subscriber_count is None and not is_topic:
            # The queue decided between a retry and 'not public'; a
            # retry leaves force_source set, 'not public' clears it.
            after: dict[str, str] = await queue.get_meta(member)
            not_public: bool = (
                'subscriber_count_not_public' in after
                and after.get('force_source') != 'missing_subscriber_count'
            )
            count_outcome = (
                'subscriber_count_not_public' if not_public
                else 'subscriber_count_missing'
            )
            logging.info(
                'Channel scrape completed without subscriber count; '
                + (
                    'count not public, scheduled normally' if not_public
                    else 'scheduling a metadata refresh'
                ),
                extra=extra,
            )
        elif force_mode:
            await queue.clear_force_rescrape(member)
        if force_mode:
            CHANNEL_FORCE_RESCRAPE_TOTAL.labels(
                mode=force_mode,
                outcome='scraped',
            ).inc()
        CHANNEL_SCRAPE_OUTCOMES.labels(
            outcome=(
                count_outcome
            ),
        ).inc()
        full_outcome = 'success'
    finally:
        if not metadata_only:
            summary.report(full_outcome)


def normalize_channel_name(channel_handle: str) -> str:
    '''
    Normalises a YouTube channel name extracted from user input by
    stripping whitespace and a leading '@'. Also strips URL prefixes
    and anything after an '@' when the input looks like an email
    address.

    Case is preserved: input at this stage may not yet be the
    canonical handle.

    :param channel_handle: The original channel name.
    :returns: The stripped channel name.
    '''

    name: str = channel_handle.strip().lstrip('@')
    if name.startswith('https://'):
        name = name.split('/')[-1]
        logging.debug(
            'Extracted channel name from URL',
            extra={
                'original_channel_name': channel_handle,
                'name': name,
            },
        )
    # If the name is an email address
    if '@' in name:
        name = name.split('@')[0]
        logging.debug(
            'Extracted channel name from email',
            extra={
                'original_channel_name': channel_handle,
                'name': name,
            },
        )

    return name


def get_channel_filename(channel_id: str) -> str:
    return f'{CHANNEL_FILE_PREFIX}{channel_id}{CHANNEL_FILE_POSTFIX}'


def _is_topic_channel_scrape(channel: YouTubeChannel) -> bool:
    '''Only a ' - Topic' title makes a topic channel: a handle ending
    in '-topic' can belong to any personal channel, which must keep the
    privacy rules.'''
    return is_topic_channel_title(channel.title)


# (subscriber_count, view_count) last stored in the channel queue meta.
StoredCounts = tuple[int | None, int | None]
NO_STORED_COUNTS: StoredCounts = (None, None)


def _stored_counts(meta: dict[str, str]) -> StoredCounts:
    return (
        parse_count(meta.get('subscriber_count')),
        parse_count(meta.get('view_count')),
    )


def _channel_size(
    channel: YouTubeChannel,
    settings: YouTubeScraperSettings | None = None,
    stored_counts: StoredCounts = NO_STORED_COUNTS,
) -> ChannelSize:
    '''Size class of *channel*. A count the scrape did not find falls
    back to the one stored in the channel queue, so a single parse
    miss does not make a known channel tiny.

    A topic channel is always ``LARGE``: it is exempt from the privacy
    limits, so it is never stopped early, masked, written as
    ``.low_subs`` or parked in the ``low_subs`` state.'''
    if _is_topic_channel_scrape(channel):
        return ChannelSize.LARGE
    subscriber_count: int | None = (
        channel.subscriber_count
        if channel.subscriber_count is not None
        else stored_counts[0]
    )
    view_count: int | None = (
        channel.view_count
        if channel.view_count is not None
        else stored_counts[1]
    )
    if settings is not None:
        return classify_for_settings(
            subscriber_count, view_count, settings,
        )
    return classify_channel_size(
        subscriber_count, view_count,
        min_subscribers=MIN_CHANNEL_SUBSCRIBERS,
        privacy_subscribers=DEFAULT_CHANNEL_PRIVACY_SUBSCRIBERS,
        views_per_subscriber=DEFAULT_CHANNEL_VIEWS_PER_SUBSCRIBER,
    )


def _channel_has_low_subscribers(
    channel: YouTubeChannel,
    settings: YouTubeScraperSettings | None = None,
    stored_counts: StoredCounts = NO_STORED_COUNTS,
) -> bool:
    return (
        _channel_size(channel, settings, stored_counts)
        is ChannelSize.TINY
    )


def _tiny_stop_if(
    settings: YouTubeScraperSettings,
) -> Callable[[YouTubeChannel], bool]:
    '''Stop a scrape once a known subscriber count makes the channel
    tiny. An unknown count never stops it: the view count may still
    arrive later in the scrape.'''

    def stop_if(channel: YouTubeChannel) -> bool:
        return (
            channel.subscriber_count is not None
            and _channel_has_low_subscribers(channel, settings)
        )

    return stop_if


async def _apply_privacy_limits(
    fm: AssetFileManagement,
    filename: str,
    channel: YouTubeChannel,
    settings: YouTubeScraperSettings,
    stored_counts: StoredCounts = NO_STORED_COUNTS,
) -> bool:
    '''Apply the privacy limits before *channel* is written for upload.

    A tiny channel is written as ``<filename>.low_subs`` (kept on disk,
    never uploaded) and True is returned: the caller must not write the
    normal file. A small channel has its description and links masked
    in place. Returns False otherwise.'''
    size: ChannelSize = _channel_size(channel, settings, stored_counts)
    if size is ChannelSize.TINY:
        await fm.write_file(
            f'{filename}{LOW_SUBS_SUFFIX}',
            channel.to_dict(with_video_ids=True),
        )
        CHANNEL_PRIVACY_OUTCOMES.labels(outcome='low_subs').inc()
        return True
    if size is ChannelSize.SMALL:
        mask_channel(channel, allowed_domains(settings))
        CHANNEL_PRIVACY_OUTCOMES.labels(outcome='masked').inc()
    else:
        CHANNEL_PRIVACY_OUTCOMES.labels(outcome='unmasked').inc()
    return False


def _count_meta(channel: YouTubeChannel) -> dict[str, str]:
    '''The known subscriber and view counts of *channel* as channel
    queue meta fields, plus the topic flag the other scrapers read to
    exempt the channel from the privacy limits.'''
    fields: dict[str, str] = {}
    if _is_topic_channel_scrape(channel):
        fields['topic'] = '1'
    if channel.subscriber_count is not None:
        fields['subscriber_count'] = str(channel.subscriber_count)
    if channel.view_count is not None:
        fields['view_count'] = str(channel.view_count)
    return fields


def _channel_has_no_videos(channel: YouTubeChannel) -> bool:
    return channel.video_count == 0


def _channel_end_state(
    channel: YouTubeChannel,
    settings: YouTubeScraperSettings | None = None,
    stored_counts: StoredCounts = NO_STORED_COUNTS,
) -> ChannelState | None:
    if _channel_has_low_subscribers(channel, settings, stored_counts):
        return ChannelState.LOW_SUBS
    if _channel_has_no_videos(channel):
        return ChannelState.NO_VIDEOS
    return None


async def _mark_channel_end_state(
    queue: RedisChannelScrapeQueue,
    member: str,
    channel_id: str,
    channel: YouTubeChannel,
    end_state: ChannelState,
    *,
    force_mode: str | None,
    last_error: str | None = None,
) -> None:
    await queue.mark(
        member,
        state=end_state,
        last_error=(
            last_error
            or f'channel classified as {end_state.value}'
        ),
        extra={
            'channel_id': channel_id,
            'channel_handle': channel.channel_handle or '',
            'channel_title': channel.title or '',
            'subscriber_count': str(
                channel.subscriber_count
                if channel.subscriber_count is not None
                else ''
            ),
            'video_count': str(
                channel.video_count
                if channel.video_count is not None
                else ''
            ),
        },
    )
    CHANNEL_SCRAPE_OUTCOMES.labels(
        outcome=end_state.value,
    ).inc()
    if force_mode:
        await queue.clear_force_rescrape(member)
        CHANNEL_FORCE_RESCRAPE_TOTAL.labels(
            mode=force_mode,
            outcome=end_state.value,
        ).inc()


def _persisted_channel_id_or_fail(
    channel_id: str | None, *, extra: dict[str, str],
) -> str | None:
    '''Return *channel_id* if it is non-empty, else bump the
    ``no_channel_id`` failure metric, log, and return None. A channel
    with no id cannot be keyed on disk, so the caller must treat the
    scrape as failed rather than persist it.'''
    if channel_id:
        return channel_id
    METRIC_SCRAPE_FAILURES.labels(
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        api='html',
        reason='no_channel_id',
        worker_id=get_worker_id(),
        proxy_ip='none',
        proxy_port='none',
        proxy_file=proxy_file_label(''),
    ).inc()
    logging.warning(
        'Scraped channel has no channel_id; not persisting',
        extra=extra,
    )
    return None


def _channel_id_from_filename(filename: str) -> str:
    '''Strip ``channel-`` prefix and ``.json.br`` suffix to recover
    the bare channel_id, the inverse of :func:`get_channel_filename`.

    Used by the bulk-upload write-back into
    ``youtube:exchange_channels`` so apply_bulk_results doesn't need
    to know channel-specific filename conventions.'''
    return filename.removeprefix(
        CHANNEL_FILE_PREFIX,
    ).removesuffix(CHANNEL_FILE_POSTFIX)


async def _resolve_handle_to_channel_id(
    identifier: str,
    identity_store: ChannelIdentityStore,
    fm: AssetFileManagement,
) -> str | None:
    '''Resolve one input-boundary identifier to a ``channel_id``.

    A bare ``UC…`` id is returned unchanged with no I/O. A handle is
    resolved via ``identity_store.handle_map`` (a ``NullHandleMap`` in
    the no-Redis legacy path, so it simply misses there), then via the
    InnerTube ``resolve_channel_handle()`` fallback. A handle-keyed
    ``channel-<handle>.not_found`` negative-cache marker short-circuits
    to ``None`` *before* any InnerTube call; a definitive InnerTube
    miss writes that marker so the handle is not re-resolved next run.

    This handle-keyed marker is the one deliberate exception to the
    id-only keying rule: a handle that resolves to no id has no
    ``channel_id`` to key on. Transient InnerTube failures surface as
    ``resolve_channel_handle`` returning ``None`` today and are treated
    as definitive here; if that proves too aggressive, separate the two
    in ``channel_identity.py`` rather than caching transients.

    Returns ``None`` when the identifier cannot be resolved to an id.
    '''
    if _CHANNEL_ID_RE.fullmatch(identifier):
        return identifier
    handle: str = identifier.lstrip('@')
    if not handle:
        return None
    mapped: str | None = await identity_store.handle_map.get(handle)
    if mapped:
        return mapped
    marker_name: str = f'{CHANNEL_FILE_PREFIX}{handle}'
    if fm.marker_path(marker_name, '.not_found').exists():
        return None
    resolved: str | None = await resolve_channel_handle(handle)
    if resolved:
        return resolved
    await fm.mark_not_found(marker_name, content=f'{handle}\n')
    return None


def _failed_marker_is_stale(
    fm: AssetFileManagement, filename: str,
    base_path: Path, failed_path: Path,
) -> bool:
    '''
    Return True if a ``.failed`` marker has been superseded by a newer
    (re-scraped) base file. In that case the caller should remove the
    marker and proceed rather than skip.
    '''
    try:
        base_mtime: float = base_path.stat().st_mtime
        failed_mtime: float = failed_path.stat().st_mtime
    except OSError:
        return False
    return base_mtime > failed_mtime


async def _skip_due_to_existing_state(
    fm: AssetFileManagement, filename: str,
    base_path: Path, extra: dict[str, str],
) -> bool:
    '''
    Decide whether the channel can be skipped without scraping or
    uploading because of a ``.failed`` or ``.invalid`` marker. Files in
    ``uploaded/`` play no part: channels are scraped periodically, so
    an earlier upload is no reason to skip a scrape.

    :returns: True if the channel should be skipped (caller returns
        ``False``); False if the caller should proceed.
    '''
    failed_path: Path = fm.marker_path(filename, '.failed')
    if failed_path.exists():
        if _failed_marker_is_stale(
            fm, filename, base_path, failed_path,
        ):
            await fm.delete(failed_path.name, fail_ok=True)
            logging.debug(
                'Removed stale .failed marker', extra=extra,
            )
        else:
            logging.debug(
                'Channel has .failed marker, skipping', extra=extra,
            )
            return True

    invalid_path: Path = fm.marker_path(filename, '.invalid')
    if invalid_path.exists():
        logging.debug(
            'Channel has .invalid marker, skipping',
            extra=extra,
        )
        return True

    return False


def _record_scrape_failure(
    channel: YouTubeChannel, message: str, exc: BaseException,
    extra: dict[str, str],
) -> None:
    '''
    Bump the scrape-failure metric and log *message* with proxy labels.
    Reads the proxy off ``channel.browse_client`` if it's still open.
    '''
    proxy_used: str | None = getattr(
        channel.browse_client, 'proxy', None,
    )
    proxy_used_ip: str = (
        extract_proxy_ip(proxy_used) if proxy_used else 'none'
    )
    proxy_used_port: str = (
        extract_proxy_port(proxy_used) if proxy_used else 'none'
    )
    METRIC_SCRAPE_FAILURES.labels(
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        api='html',
        reason='other',
        worker_id=get_worker_id(),
        proxy_ip=proxy_used_ip,
        proxy_port=proxy_used_port,
        proxy_file=proxy_file_label(proxy_used or ''),
    ).inc()
    log_failure(
        logging.getLogger(), exc,
        message, exc=exc, extra=extra | {
            'proxy_ip': proxy_used_ip,
            'proxy_port': proxy_used_port,
        },
    )


async def _try_scrape_channel_typed(
    channel: YouTubeChannel,
    settings: ChannelSettings,
    extra: dict[str, str],
    *,
    metadata_only: bool = False,
    known_video_ids: KnownVideoIds | None = None,
    oldest_first_limit: int = 0,
    stop_if: Callable[[YouTubeChannel], bool] | None = None,
    listing_resume: dict[str, str] | None = None,
    on_listing_checkpoint: ListingCheckpointFn | None = None,
) -> str | None:
    '''Run ``channel.scrape()`` and surface failures as typed
    exceptions for the queue-driven path.  Returns the proxy used
    by ``channel.browse_client`` on success (may be ``None`` for
    the direct path).

    :param metadata_only: when True, passes
        ``with_video_ids=False`` to ``channel.scrape()`` so
        only metadata (about page, subscriber count,
        thumbnails, banners) is fetched.

    Raises:
        ChannelNotFoundError: ``channel.scrape()`` raised
            ``ValueError`` indicating the handle does not resolve
            to a real channel.
        asyncio.CancelledError: propagated unchanged.
        RuntimeError, Exception: propagated unchanged for the
            caller to classify (transient vs permanent).
    '''
    logging.info('Scraping channel', extra=extra)
    try:
        await channel.scrape(
            with_about_page=True,
            max_videos_per_channel=0,
            proxies=settings.proxies,
            with_video_ids=not metadata_only,
            require_complete_video_ids=not metadata_only,
            known_video_ids=known_video_ids,
            oldest_first_limit=oldest_first_limit,
            stop_if=stop_if,
            listing_resume=listing_resume,
            on_listing_checkpoint=on_listing_checkpoint,
        )
    except ValueError as exc:
        logging.debug(
            'Channel not found',
            extra=extra,
        )
        raise ChannelNotFoundError(str(exc)) from exc
    return getattr(
        channel.browse_client, 'proxy', None,
    )


async def _try_scrape_channel(
    channel: YouTubeChannel, settings: ChannelSettings,
    fm: AssetFileManagement, channel_id: str,
    extra: dict[str, str],
) -> tuple[bool, str | None]:
    '''
    Run ``channel.scrape()``, trapping known failure modes and
    returning ``(False, None)`` for each.

    :returns: ``(succeeded, scrape_proxy)``. On any failure mode
        that the caller should treat as a clean miss,
        ``succeeded`` is False and the caller returns ``False``
        from :func:`scrape_channel`.
    '''
    try:
        proxy: str | None = await _try_scrape_channel_typed(
            channel, settings, extra,
        )
        if channel.content_partial:
            # This path does not retry a channel soon, so incomplete
            # content counts as a failure. Without /about the scrape
            # still succeeds, and is written to the partial record.
            _record_scrape_failure(
                channel, 'Incomplete channel scrape',
                RuntimeError(channel.partial_error), extra,
            )
            return False, None
        return True, proxy
    except asyncio.CancelledError:
        raise
    except ChannelNotFoundError:
        try:
            await fm.mark_not_found(
                f'{CHANNEL_FILE_PREFIX}{channel_id}',
                content=f'{channel_id}\n',
            )
        except OSError:
            logging.warning(
                'Failed to write not_found marker '
                'for channel',
                extra=extra,
            )
        return False, None
    except RuntimeError as exc:
        _record_scrape_failure(
            channel, 'Failed to scrape channel', exc, extra,
        )
        return False, None
    except Exception as exc:
        _record_scrape_failure(
            channel,
            'Unexpected error while scraping channel',
            exc, extra,
        )
        return False, None


def _channel_has_no_content(
    channel: YouTubeChannel, scrape_proxy_ip: str,
    scrape_proxy_network: str, scrape_proxy: str | None,
    channel_handle: str,
) -> bool:
    '''
    Return True (and emit the no-content metric) when *channel* has no
    videos, playlists, courses, podcasts, or products to upload.
    '''
    if (channel.video_ids or channel.playlists or channel.courses
            or channel.podcast_ids or channel.merch):
        return False

    if channel.description:
        logging.info(
            'Channel has description but no other content, skipping '
            'upload',
            extra={'channel_handle': channel_handle},
        )
    METRIC_CHANNEL_NO_CONTENT_FOUND.labels(
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        worker_id=get_worker_id(),
        proxy_ip=scrape_proxy_ip,
        proxy_port=(
            extract_proxy_port(scrape_proxy)
            if scrape_proxy else 'none'
        ),
        proxy_file=proxy_file_label(scrape_proxy or ''),
    ).inc()
    logging.info(
        'YouTube channel content counts',
        extra={
            'channel_handle': channel_handle,
            'proxy_ip': scrape_proxy_ip,
            'proxy_port': (
                extract_proxy_port(scrape_proxy)
                if scrape_proxy else 'none'
            ),
            'proxy_network': scrape_proxy_network,
            'playlists_length': len(channel.playlists),
            'courses_length': len(channel.courses),
            'podcast_ids_length': len(channel.podcast_ids),
            'products_length': len(channel.merch),
        },
    )
    return True


_RSS_QUEUE: RedisCreatorQueue | None = None
_RSS_TIERS: list[TierConfig] = []


def _rss_queue_for(settings: ChannelSettings) -> RedisCreatorQueue | None:
    '''Return the process-wide RSS queue handle (None without Redis).'''

    global _RSS_QUEUE, _RSS_TIERS
    if _RSS_QUEUE is None and settings.redis_dsn:
        _RSS_TIERS = parse_priority_queues(settings.rss_priority_queues)
        _RSS_QUEUE = RedisCreatorQueue(
            settings.redis_dsn, get_worker_id(), platform='youtube',
            names_key=YOUTUBE_NAMES_KEY,
        )
    return _RSS_QUEUE


async def _add_channel_to_rss_queue(
    settings: ChannelSettings,
    channel: YouTubeChannel,
    extra: dict[str, str],
) -> None:
    '''Add a channel to the RSS queue after its first full scrape.

    Best-effort: a failure is logged and the RSS scraper's startup
    population picks the channel up later.
    '''
    if not channel.channel_id:
        return
    try:
        rss_queue: RedisCreatorQueue | None = _rss_queue_for(settings)
        if rss_queue is None:
            return
        added: bool = await rss_queue.add_creator(
            channel.channel_id,
            channel.channel_handle or channel.channel_id,
            _RSS_TIERS,
            channel.subscriber_count,
        )
    except Exception:
        logging.warning(
            'Failed to add channel to the RSS queue',
            exc_info=True, extra=extra,
        )
        return
    logging.debug(
        'Added channel to the RSS queue after its first full scrape',
        extra=extra | {'rss_added': str(added)},
    )


async def _retry_partial_scrape(
    queue: RedisChannelScrapeQueue,
    member: str,
    meta: dict[str, str],
    channel: YouTubeChannel,
    *,
    progress: ChannelScrapeProgress,
    needs_full_enumeration: bool,
    force_mode: str | None,
    extra: dict[str, str],
) -> str | None:
    '''Schedule an early retry of a channel whose partial scrape was
    written: keep a resumable listing's resume point, but neither
    count the scrape as successful (no tier update, no enumeration
    mark) nor clear a forced re-scrape.

    :returns: the scrape's outcome, ``'partial'`` or ``'superseded'``
        (the channel's state changed during the scrape and is kept);
        None when the channel's partial retries are used up, so the
        caller handles the scrape as a successful one.
    '''
    retried: bool | None = await queue.mark_partial(
        channel.channel_id,
        last_error=channel.partial_error,
        now=time.time(),
        progress=progress,
    )
    if retried is None:
        return 'superseded'
    if not retried:
        logging.info(
            'Partial channel scrape retries used up; counting this '
            'scrape as a successful one',
            extra=extra | {'partial_error': channel.partial_error or ''},
        )
        return None
    await _record_full_enumeration(
        queue, member, meta, channel,
        metadata_only=False,
        needs_full_enumeration=needs_full_enumeration,
        extra=extra,
    )
    CHANNEL_SCRAPE_OUTCOMES.labels(outcome='partial').inc()
    if force_mode:
        CHANNEL_FORCE_RESCRAPE_TOTAL.labels(
            mode=force_mode,
            outcome='partial',
        ).inc()
    return 'partial'


def _needs_full_enumeration(
    meta: dict[str, str], progress: ChannelScrapeProgress,
) -> bool:
    '''Whether this re-scrape must page every video, short and live
    broadcast: true until a scrape has recorded a complete
    enumeration of the channel. A channel's first scrape keeps its
    capped 'Oldest' enumeration.'''
    return (
        progress.successful_scrapes >= 1
        and not meta.get(VIDEO_IDS_ENUMERATED_FIELD)
    )


async def _record_full_enumeration(
    queue: RedisChannelScrapeQueue,
    member: str,
    meta: dict[str, str],
    channel: YouTubeChannel,
    *,
    metadata_only: bool,
    needs_full_enumeration: bool,
    extra: dict[str, str],
) -> None:
    '''Mark the channel enumerated once a committed scrape paged
    every tab to its end, so later re-scrapes may stop at known IDs.
    Any complete enumeration counts, including a small channel's
    capped first scrape that reached the end of every tab.'''
    if metadata_only or meta.get(VIDEO_IDS_ENUMERATED_FIELD):
        return
    if not channel.video_listing_complete:
        if needs_full_enumeration:
            if channel.listing_state:
                await queue.set_meta(
                    member,
                    **{LISTING_RESUME_FIELD: json.dumps(
                        channel.listing_state,
                    )},
                )
            CHANNEL_FULL_ENUMERATION.labels(outcome='incomplete').inc()
            logging.warning(
                'Full enumeration stopped early; resuming on the next '
                'scrape',
                extra=extra | {
                    'tabs_pending': ','.join(sorted(
                        tab for tab, token in channel.listing_state.items()
                        if token
                    )),
                },
            )
        return
    await queue.set_meta(
        member, **{VIDEO_IDS_ENUMERATED_FIELD: str(int(time.time()))},
    )
    # Checkpoints of this scrape may have saved a resume point too.
    await queue.delete_meta(member, LISTING_RESUME_FIELD)
    if needs_full_enumeration:
        CHANNEL_FULL_ENUMERATION.labels(outcome='completed').inc()
        logging.info(
            'Full enumeration of channel videos completed',
            extra=extra | {
                'video_ids_found': str(len(channel.video_ids)),
            },
        )


def _parse_listing_resume(
    meta: dict[str, str], extra: dict[str, str],
) -> dict[str, str]:
    '''The saved resume point of the channel's full listing; empty
    when there is none or it cannot be read.'''
    raw: str | None = meta.get(LISTING_RESUME_FIELD)
    if not raw:
        return {}
    try:
        data: object = json.loads(raw)
    except ValueError:
        data = None
    if not isinstance(data, dict) or not all(
        isinstance(tab, str) and isinstance(token, str)
        for tab, token in data.items()
    ):
        logging.warning(
            'Ignoring unreadable channel listing resume point',
            extra=extra,
        )
        return {}
    return data


def _listing_checkpoint_fn(
    queue: RedisChannelScrapeQueue,
    member: str,
    listing_resume: dict[str, str],
    *,
    settings: ChannelSettings,
    stored_counts: StoredCounts,
    redis: aioredis.Redis | None,
    http_client: httpx.AsyncClient,
    exchange_video_ids: ExchangeVideoIds,
    extra: dict[str, str],
) -> ListingCheckpointFn | None:
    '''Build the checkpoint callback of a resumable full listing.

    Each checkpoint first queues the video IDs found since the
    previous one, then saves the tab's continuation token, so a
    scrape that dies resumes after IDs already delivered. A channel
    that is tiny, or not yet known not to be, gets no checkpoints:
    its videos must never be queued (see :func:`_apply_privacy_limits`).
    '''
    if redis is None:
        return None
    state: dict[str, str] = dict(listing_resume)
    topic_marked: bool = False

    async def checkpoint(
        channel: YouTubeChannel, tab: str, token: str,
        video_ids: set[str],
    ) -> None:
        nonlocal topic_marked
        if _channel_has_low_subscribers(channel, settings, stored_counts):
            return
        if not topic_marked and _is_topic_channel_scrape(channel):
            # The video scraper reads this flag to exempt the tracks
            # from the privacy limits, so it must be set before the
            # first track is queued.
            await queue.set_meta(member, topic='1')
            topic_marked = True
        exchange_ids: set[str] = await exchange_video_ids.get()
        summary: FullScrapeSummary = FullScrapeSummary(channel.channel_id)
        await queue_video_ids(
            video_ids, channel.channel_id, channel.channel_handle,
            redis=redis, http_client=http_client,
            exchange_url=settings.exchange_url,
            summary=summary, exchange_ids=exchange_ids,
        )
        state[tab] = token
        await queue.set_meta(
            member, **{LISTING_RESUME_FIELD: json.dumps(state)},
        )
        logging.debug(
            'Saved channel listing checkpoint',
            extra=extra | {
                'tab': tab,
                'video_ids_added': str(summary.video_ids_added),
            },
        )

    return checkpoint


def _allow_incremental_enumeration(
    *,
    metadata_only: bool,
    force_mode: str | None,
    progress: ChannelScrapeProgress,
) -> bool:
    '''Whether a full scrape may stop paging at already-known IDs.

    Only re-scrapes of channels that completed an earlier full
    enumeration qualify: a first scrape pages every tab so videos
    already known from RSS or search cannot hide the back catalogue,
    and an operator-forced full scrape always pages everything.
    '''
    return (
        not metadata_only
        and force_mode != 'full'
        and progress.successful_scrapes >= 1
    )


async def _load_known_video_ids(
    settings: ChannelSettings,
    creator_map_backend: CreatorMap,
    http_client: httpx.AsyncClient,
    channel_id: str,
    extra: dict[str, str],
) -> KnownVideoIds | None:
    '''Prefetch the known-ID lookup for incremental tab paging.

    Returns None (page every tab) when the exchange lookup fails for
    any reason; it is only an optimisation, so the scrape then
    proceeds as a normal full scrape.
    '''
    known: KnownVideoIds = KnownVideoIds(
        redis=creator_map_backend.redis_client,
        http_client=http_client,
        exchange_url=settings.exchange_url,
        channel_id=channel_id,
    )
    try:
        await known.load()
    except asyncio.CancelledError:
        raise
    except Exception:
        logging.warning(
            'Exchange video lookup failed; paging all channel tabs',
            exc_info=True,
            extra=extra,
        )
        return None
    return known


class ExchangeVideoIds:
    '''The exchange's video IDs of one channel, fetched at most once
    per scrape and shared by the listing checkpoints, the video_ids
    union and the video delivery.'''

    def __init__(
        self,
        http_client: httpx.AsyncClient,
        exchange_url: str,
        channel_id: str,
        known: set[str] | None = None,
    ) -> None:
        ''':param known: the IDs when already fetched, e.g. by
            :class:`KnownVideoIds`'''
        self._http_client: httpx.AsyncClient = http_client
        self._exchange_url: str = exchange_url
        self._channel_id: str = channel_id
        self._ids: set[str] | None = known

    @property
    def fetched(self) -> set[str] | None:
        '''The IDs when fetched, else None.'''
        return self._ids

    async def get(self) -> set[str]:
        '''The IDs, fetched on first use.

        :raises FilterQueryError: the lookup failed; a later call
            tries again
        '''
        if self._ids is None:
            self._ids = await fetch_exchange_video_ids(
                self._http_client, self._exchange_url, self._channel_id,
            )
        return self._ids


async def _union_previous_video_ids(
    fm: AssetFileManagement,
    channel: YouTubeChannel,
    exchange_video_ids: ExchangeVideoIds,
) -> None:
    '''Restore the full video_ids list after an incomplete
    enumeration, so the written record never drops a stored ID.

    Adds to the newly scraped IDs the video_ids of all of the channel's
    local records, complete and partial, pending and uploaded, and the
    exchange's video IDs for the channel. Uploads never carry
    video_ids, so the exchange's channel records cannot supply them,
    and the union only keeps the local record whole: when the
    exchange's video IDs cannot be read, the local record's IDs are
    kept and the scrape carries on.
    '''
    previous: set[str] = set()
    record: LocalChannelRecord
    async for record in iter_local_channel_records(fm, channel.channel_id):
        previous.update(record.data.get('video_ids') or [])
    exchange_ids: set[str]
    try:
        exchange_ids = await exchange_video_ids.get()
    except FilterQueryError as exc:
        logging.warning(
            'Could not read the exchange video IDs of the channel; '
            'keeping the local record\'s IDs only',
            exc=exc,
            extra={'channel_id': channel.channel_id},
        )
        exchange_ids = set()
    channel.video_ids |= previous | exchange_ids


async def _persist_scraped_channel(
    fm: AssetFileManagement, channel: YouTubeChannel,
    channel_handle: str, *, scraped_at: datetime,
    index: FreshnessIndex | None, metadata_only: bool = False,
) -> bool:
    '''
    Write the freshly-scraped channel to disk. Returns True on success,
    False on a write failure (caller should propagate as "failed").

    A complete scrape replaces the channel's record. Any other scrape
    adds the fields it fetched to the channel's partial record, so that
    it does not clear what it did not fetch.

    :param scraped_at: when the scrape started, saved with a complete
        record.
    :param index: tells other hosts about a complete record.
    '''
    complete: bool = is_complete_channel_scrape(
        channel, metadata_only=metadata_only,
    )
    filename: str = (
        get_channel_filename(channel.channel_id) if complete
        else partial_channel_filename(channel.channel_id)
    )
    try:
        data: dict = channel.to_dict(
            with_video_ids=True, only_fetched=not complete,
        )
        if complete:
            data['scraped_timestamp'] = scraped_at.isoformat()
            await save_scrape(
                fm, filename, data, platform='youtube',
                entity='channel', index=index,
            )
        else:
            await fm.update_file(
                filename,
                lambda pending, uploaded: merge_partial_channel(
                    pending, uploaded, data,
                ),
            )
    except Exception as exc:
        logging.error(
            'Failed to write channel file to disk',
            exc=exc,
            extra={
                'channel_handle': channel_handle, 'filename': filename,
            },
        )
        return False
    return True


async def _try_acquire_scrape_claim(
    channel_id: str,
    creator_map_backend: CreatorMap,
) -> tuple[RedisClaim | None, str]:
    '''Try to acquire ``claim:youtube:channel:<channel_id>`` on the
    Redis behind ``creator_map_backend``. The claim coordinates
    cross-host scrape work so two hosts running the same channel
    list don't both burn an InnerTube ``BROWSE`` budget on the
    same channel_id.

    Returns ``(claim, status)`` where ``status`` is one of:

    * ``'won'``: claim is held; caller must call
      ``RedisClaim.release(channel_id)`` on terminal outcome.
    * ``'lost'``: a peer host holds the claim; caller should
      skip the scrape.
    * ``'no_redis'``: ``creator_map_backend`` has no Redis
      backend; ``claim`` is ``None`` and the caller should
      proceed without cross-host coordination.

    Emits ``channel_scrape_claim_total`` on won/lost so the
    caller doesn't have to repeat the labels. TTL is 60 minutes
    — matched to the ``YOUTUBE_UPLOADED_CHANNELS_LIST`` refresh
    cadence so a peer host hitting the same handle within a
    refresh window still sees the claim (and skips) even if our
    process crashed without calling ``release``. Channel_id is the
    claim key (was the handle) so cross-host coordination matches the
    id-keyed filenames and markers. Channel scrapes
    typically finish in seconds, so the TTL is the
    crash-recovery floor, not the expected hold time.
    '''
    redis_for_claim: aioredis.Redis | None = (
        creator_map_backend.redis_client
    )
    if redis_for_claim is None:
        return None, 'no_redis'
    claim: RedisClaim = RedisClaim(
        redis_for_claim,
        key_prefix='claim:youtube:channel:',
        ttl_seconds=3600,
        owner=get_worker_id(),
    )
    won: bool = await claim.try_claim(channel_id)
    METRIC_CHANNEL_SCRAPE_CLAIM.labels(
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        outcome='won' if won else 'lost',
        worker_id=get_worker_id(),
    ).inc()
    if not won:
        return None, 'lost'
    return claim, 'won'


async def _scrape_channel_to_disk(
    settings: ChannelSettings,
    fm: AssetFileManagement,
    channel_id: str,
    filename: str,
    creator_map_backend: CreatorMap,
    extra: dict[str, str],
    redis: aioredis.Redis | None = None,
) -> tuple[bool, bool | None, YouTubeChannel | None]:
    '''Acquire the cross-host scrape claim, run InnerTube, persist
    on success. Returns
    ``(should_continue, early_return, channel)``:

    * ``(True, None, channel)`` — file is on disk.
    * ``(False, False, None)`` — claim lost, scrape failed, or
      channel had no content; caller should ``return False``.
    * ``(False, True, None)`` — persist failed; caller should
      ``return True``.

    The claim is held only across the InnerTube scrape + persist.
    '''
    scrape_claim: RedisClaim | None
    claim_status: str
    scrape_claim, claim_status = (
        await _try_acquire_scrape_claim(
            channel_id, creator_map_backend,
        )
    )
    if claim_status == 'lost':
        logging.debug(
            'Channel scrape claim held by peer host, skipping',
            extra=extra,
        )
        return False, False, None

    try:
        return await _do_scrape_channel_to_disk(
            settings, fm, channel_id, filename, extra, redis,
        )
    finally:
        if scrape_claim is not None:
            await scrape_claim.release(channel_id)


async def _do_scrape_channel_to_disk(
    settings: ChannelSettings,
    fm: AssetFileManagement,
    channel_id: str,
    filename: str,
    extra: dict[str, str],
    redis: aioredis.Redis | None = None,
) -> tuple[bool, bool | None, YouTubeChannel | None]:
    '''Inner half of :func:`_scrape_channel_to_disk` — runs while
    the cross-host scrape claim is held. Same return contract.

    Id-primary: the channel is fetched by ``channel_id`` (the
    ``/channel/<id>`` URL). A handle, if known, is carried in
    ``extra['channel_handle']`` for the fetch URL preference and
    logging only; it is never required.'''
    scrape_timer: ScrapeTimer = ScrapeTimer.start()
    scraped_at: datetime = datetime.now(UTC)
    logging.debug(
        'Channel not scraped, scraping now', extra=extra,
    )
    log_handle: str = extra.get('channel_handle') or channel_id
    channel: YouTubeChannel = YouTubeChannel(
        channel_handle=extra.get('channel_handle'),
        deno_path=DENO_PATH,
        po_token_url=PO_TOKEN_URL, debug=True,
        save_dir=settings.channel_data_directory,
        channel_id=channel_id,
        with_download_client=False,
    )
    ok: bool
    scrape_proxy: str | None
    ok, scrape_proxy = await _try_scrape_channel(
        channel, settings, fm, channel_id, extra,
    )
    if not ok:
        observe_scrape(
            scrape_timer,
            platform='youtube',
            scraper='channel_scraper',
            entity='channel',
            api='html',
            outcome='failure',
            innertube_calls='none',
        )
        return False, False, None

    scrape_proxy_ip: str = (
        extract_proxy_ip(scrape_proxy)
        if scrape_proxy else 'none'
    )
    scrape_proxy_network: str = proxy_network_for(
        scrape_proxy_ip,
    )
    scrape_proxy_port: str = (
        extract_proxy_port(scrape_proxy)
        if scrape_proxy else 'none'
    )

    if await _apply_privacy_limits(fm, filename, channel, settings):
        return False, False, None

    if _channel_has_no_content(
        channel, scrape_proxy_ip,
        scrape_proxy_network, scrape_proxy, log_handle,
    ):
        return False, False, None

    await enrich_channel_category(
        channel,
        redis=redis,
        video_data_directory=settings.video_data_directory,
    )
    await set_channel_country(redis, channel_id, channel.country)

    if not await _persist_scraped_channel(
        fm, channel, log_handle, scraped_at=scraped_at,
        index=freshness_index(settings, 'channel_scraper'),
    ):
        return False, True, None

    # ``api`` reflects which path produced the scrape:
    # - ``html`` if /about succeeded (the InnerTube call below it
    #   ran too, but /about supplied the channel-only fields)
    # - ``innertube`` if /about failed and only the InnerTube
    #   fallback produced data (Fix #2; quantifies its share)
    success_api: str = (
        'html' if channel.about_page_succeeded else 'innertube'
    )
    METRIC_CHANNELS_SCRAPED.labels(
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        api=success_api,
        worker_id=get_worker_id(),
        proxy_ip=scrape_proxy_ip,
        proxy_port=scrape_proxy_port,
        proxy_file=proxy_file_label(scrape_proxy or ''),
        channel_status=extra.get('channel_status', 'unknown'),
    ).inc()
    observe_scrape(
        scrape_timer,
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        api=success_api,
        outcome='success',
        innertube_calls='none',
    )
    logging.info(
        'Downloaded channel',
        extra={
            'channel_handle': log_handle,
            'channel_id': channel_id,
            'proxy_ip': scrape_proxy_ip,
            'proxy_port': scrape_proxy_port,
            'proxy_network': scrape_proxy_network,
        },
    )
    return True, None, channel


async def _do_scrape_channel_to_disk_typed(
    settings: ChannelSettings,
    fm: AssetFileManagement,
    channel_handle: str | None,
    filename: str,
    extra: dict[str, str],
    *,
    metadata_only: bool = False,
    known_video_ids: KnownVideoIds | None = None,
    oldest_first_limit: int = 0,
    stored_counts: StoredCounts = NO_STORED_COUNTS,
    listing_resume: dict[str, str] | None = None,
    on_listing_checkpoint: ListingCheckpointFn | None = None,
    exchange_video_ids: ExchangeVideoIds,
) -> YouTubeChannel:
    '''Typed-exception variant of
    :func:`_do_scrape_channel_to_disk` for the
    queue-driven path. Performs the same scrape +
    no-content check + persistence sequence; on
    success returns the populated
    ``YouTubeChannel`` instance. The same Prometheus
    metric labels (``METRIC_SCRAPE_DURATION``,
    ``METRIC_CHANNELS_SCRAPED``) are emitted.

    :param metadata_only: when True, passes
        ``with_video_ids=False`` to the scrape and
        skips the no-content check (an existing
        channel without new video_ids is the expected
        outcome, not a failure).
    :param known_video_ids: when set, tab paging stops at
        already-known IDs and the channel's earlier video_ids
        are merged back in before the file is written.
    :param oldest_first_limit: when > 0, tabs are paged oldest-first
        and capped at this many IDs each (a new channel's first
        full scrape).
    :param listing_resume: makes a full listing resumable; see
        :meth:`YouTubeChannel.scrape`.
    :param on_listing_checkpoint: see :meth:`YouTubeChannel.scrape`.
    :param exchange_video_ids: the exchange's video IDs of the
        channel, which keep an incomplete enumeration's video_ids whole.

    Raises:
        ChannelNotFoundError: channel returned 404.
        ChannelNoContentError: scrape produced no content
            (no video_ids, playlists, courses, podcasts,
            products) when ``metadata_only`` is False.
        RuntimeError: scrape transient failure or
            persistence failure. Caller decides
            whether to soft-unavailable or retry.
        Other exceptions: propagated unchanged.
    '''
    scrape_timer: ScrapeTimer = ScrapeTimer.start()
    scraped_at: datetime = datetime.now(UTC)
    channel: YouTubeChannel = YouTubeChannel(
        channel_handle=channel_handle,
        channel_id=extra.get('channel_id'),
        deno_path=DENO_PATH,
        po_token_url=PO_TOKEN_URL, debug=True,
        save_dir=settings.channel_data_directory,
        with_download_client=False,
    )
    channel.subscriber_count_retry = (
        extra.get('force_source') == 'missing_subscriber_count'
    )
    try:
        scrape_proxy: str | None = (
            await _try_scrape_channel_typed(
                channel, settings, extra,
                metadata_only=metadata_only,
                known_video_ids=known_video_ids,
                oldest_first_limit=oldest_first_limit,
                stop_if=_tiny_stop_if(settings),
                listing_resume=listing_resume,
                on_listing_checkpoint=on_listing_checkpoint,
            )
        )
    except ChannelNotFoundError:
        observe_scrape(
            scrape_timer,
            platform='youtube',
            scraper='channel_scraper',
            entity='channel',
            api='html',
            outcome='failure',
            innertube_calls='none',
        )
        raise

    scrape_proxy_ip: str = (
        extract_proxy_ip(scrape_proxy)
        if scrape_proxy else 'none'
    )
    scrape_proxy_network: str = proxy_network_for(
        scrape_proxy_ip,
    )
    scrape_proxy_port: str = (
        extract_proxy_port(scrape_proxy)
        if scrape_proxy else 'none'
    )

    if await _apply_privacy_limits(
        fm, filename, channel, settings, stored_counts,
    ):
        raise ChannelTooSmallError(channel)

    if _persisted_channel_id_or_fail(
        channel.channel_id or extra.get('channel_id'), extra=extra,
    ) is None:
        raise RuntimeError(
            f'channel {channel_handle!r} scraped without a channel_id',
        )

    if not channel.channel_handle and _is_topic_channel_scrape(channel):
        # A topic channel has no vanity handle: its handle is its
        # title, like the display-name handles in the creator map.
        channel.channel_handle = fallback_handle(channel.title)
    if not channel.channel_handle:
        raise RuntimeError(
            f'channel {channel.channel_id!r} scraped without a '
            'channel_handle',
        )

    if not channel.video_ids_complete:
        await _union_previous_video_ids(
            fm, channel, exchange_video_ids,
        )

    # A scrape whose content fetch failed is written even without
    # content: its metadata is what the exchange should get. When only
    # /about failed, the content is complete and the check applies.
    partial: bool = bool(channel.partial_error)
    if not metadata_only and not channel.content_partial and (
        _channel_has_no_content(
            channel, scrape_proxy_ip,
            scrape_proxy_network, scrape_proxy,
            channel_handle,
        )
    ):
        raise ChannelNoContentError(
            f'channel {channel_handle!r} scraped but '
            f'has no content',
            channel,
        )

    if not await _persist_scraped_channel(
        fm, channel, channel_handle, metadata_only=metadata_only,
        scraped_at=scraped_at,
        index=freshness_index(settings, 'channel_scraper'),
    ):
        raise RuntimeError(
            f'failed to persist scraped channel '
            f'{channel_handle!r}',
        )

    success_api: str = (
        'html' if channel.about_page_succeeded
        else 'innertube'
    )
    METRIC_CHANNELS_SCRAPED.labels(
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        api=success_api,
        worker_id=get_worker_id(),
        proxy_ip=scrape_proxy_ip,
        proxy_port=scrape_proxy_port,
        proxy_file=proxy_file_label(
            scrape_proxy or '',
        ),
        channel_status=extra.get('channel_status', 'unknown'),
    ).inc()
    observe_scrape(
        scrape_timer,
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        api=success_api,
        outcome='partial' if partial else 'success',
        innertube_calls='none',
    )
    logging.info(
        'Downloaded partial channel' if partial else 'Downloaded channel',
        extra={
            'channel_handle': channel_handle,
            'proxy_ip': scrape_proxy_ip,
            'proxy_port': scrape_proxy_port,
            'proxy_network': scrape_proxy_network,
        },
    )
    if partial:
        raise ChannelPartialScrapeError(channel)
    return channel


async def _local_subscribers(
    fm: AssetFileManagement, channel_id: str,
) -> tuple[bool, int | None]:
    '''Return whether a matching saved record exists and the newest
    subscriber count, from complete, partial and parked records. The
    count is ``None`` if no record has one.'''
    known: bool = False
    record: LocalChannelRecord
    async for record in iter_local_channel_records(
        fm, channel_id, include_parked=True,
    ):
        if record.data.get('channel_id') != channel_id:
            continue
        known = True
        count: int | None = parse_count(record.data.get('subscriber_count'))
        if count is not None:
            return True, count
    return known, None


async def _local_rescrape_defers(
    settings: ChannelSettings,
    fm: AssetFileManagement,
    channel_id: str,
    creator_map_backend: CreatorMap,
    exchange_client: ExchangeClient | None,
) -> bool:
    '''True when the local list worker must skip *channel_id* for this
    run because its saved record triggers the migration gate.'''
    floor: int = _channel_rescrape_floor(settings)
    if floor <= 0:
        return False
    known, count = await _local_subscribers(fm, channel_id)
    count_missing: bool = count is None or count <= 0
    if not (
        below_rescrape_floor(count, floor) or (known and count_missing)
    ):
        return False
    result: MigrationResult = await check_channel_migration(
        exchange_client,
        getattr(creator_map_backend, 'redis_client', None),
        channel_id,
        scraper='channel_scraper',
    )
    if not result.should_defer(count_missing=count_missing):
        return False
    record_rescrape_outcome('channel_scraper', 'deferred')
    logging.info(
        'Deferred local channel until its record is migrated',
        extra={
            'channel_id': channel_id,
            'subscriber_count': str(count),
            'migration_outcome': result.outcome,
        },
    )
    return True


async def scrape_channel(
    settings: ChannelSettings,
    fm: AssetFileManagement,
    channel_id: str,
    creator_map_backend: CreatorMap,
    *,
    exchange_client: ExchangeClient | None = None,
) -> bool:
    '''
    Scrapes a single YouTube channel and stores it on disk.

    Id-primary: the channel is keyed and fetched by ``channel_id``
    (already resolved at the input boundary). The handle, if cheaply
    known from the creator map, is carried only as a log field and to
    prefer the ``/@handle`` URL — it is never required for the fetch.

    :param settings: Tool settings.
    :param fm: AssetFileManagement instance owning the channel data
        directory.
    :param channel_id: The YouTube channel_id to scrape.
    :param creator_map_backend: Shared CreatorMap for
        channel_id → handle persistence.
    :returns: whether channel scraping failed
    :raises: (none)
    '''

    extra: dict[str, str] = {'channel_id': channel_id}
    handle: str | None = await creator_map_backend.get(channel_id)
    if handle:
        extra['channel_handle'] = handle
    logging.debug('Processing channel', extra=extra)
    filename: str = get_channel_filename(channel_id)
    extra['filename'] = filename
    base_path: Path = fm.base_dir / filename

    if await _skip_due_to_existing_state(
        fm, filename, base_path, extra,
    ):
        return False

    if await _local_rescrape_defers(
        settings, fm, channel_id, creator_map_backend, exchange_client,
    ):
        return False

    if not base_path.exists():
        proceed: bool
        early: bool | None
        proceed, early, _ = (
            await _scrape_channel_to_disk(
                settings, fm, channel_id, filename,
                creator_map_backend, extra,
                getattr(creator_map_backend, 'redis_client', None),
            )
        )
        if not proceed:
            return bool(early)
    return False


def _resolve_known_channel_id(
    channel_id: str,
    fm: AssetFileManagement,
) -> tuple[str | None, str | None]:
    '''
    Decide how to route a bare channel_id parsed from the list.
    Returns ``(handle, channel_id)``: the handle slot is always
    ``None`` because id-primary scraping fetches the ``/channel/<id>``
    URL directly, so a known/unknown distinction no longer matters —
    the id itself is the candidate. A prior ``.unresolved`` marker
    still suppresses the id (returns ``(None, None)``).
    '''

    marker: Path = fm.marker_path(
        f'{CHANNEL_FILE_PREFIX}{channel_id}', '.unresolved',
    )
    if marker.exists():
        logging.debug(
            'Channel ID previously failed to resolve, skipping',
            extra={'channel_id': channel_id},
        )
        return None, None
    return None, channel_id


def _parse_channel_line(
    raw_line: str,
    fm: AssetFileManagement,
) -> tuple[str | None, str | None]:
    '''
    Parse one line from the channel list file. Delegates form
    recognition to
    :func:`scrape_exchange.channel_list_parsing.parse_channel_handle`
    so the recognised URL forms, JSONL handling, comma-form
    direction, and case-insensitive dedup match
    ``cleanup_channel_list.py``. The only logic kept here is the
    cross-reference against this scraper's CreatorMap snapshot
    and ``.unresolved`` markers — :func:`_resolve_known_channel_id`
    decides whether a bare channel ID is already known, queued
    for resolution, or previously failed.

    :returns: a ``(channel_handle, unresolved_channel_id)`` tuple.
        Either or both may be ``None``. An ``unresolved_channel_id``
        indicates a channel ID for which no mapping is known yet and
        which the caller should submit to the resolution step.
    '''

    handle: str | None
    channel_id: str | None
    handle, channel_id = parse_channel_handle(raw_line)
    if handle is not None:
        return handle, None
    if channel_id is not None:
        return _resolve_known_channel_id(channel_id, fm)
    return None, None


def _load_uploaded_channel_handles(path: str | None) -> set[str]:
    '''Return uploaded channel handles from *path*, or empty set
    if the file is unset or missing.'''
    if not path:
        return set()
    list_path: Path = Path(path)
    if not list_path.exists():
        return set()
    try:
        with list_path.open('r', encoding='utf-8') as f:
            return {
                line.strip()
                for line in f
                if line.strip()
            }
    except OSError as exc:
        logging.warning(
            'Failed to read uploaded channels list; '
            'continuing with empty set',
            exc=exc,
            extra={'uploaded_channels_list': str(list_path)},
        )
        return set()


async def _filter_unscraped_candidates(
    identifiers: list[str], fm: AssetFileManagement,
    uploaded_handles: set[str],
    identity_store: ChannelIdentityStore,
    creator_map_backend: CreatorMap,
    max_candidates: int,
) -> list[str]:
    '''
    Resolve input identifiers (handles or bare ``UC…`` ids) to
    channel_ids, dropping any we already have local data for, and
    stop once *max_candidates* fresh channel_ids have been gathered.

    Resolution is lazy / budget-bounded: a handle in the no-Redis
    legacy path costs an InnerTube call, so we resolve only until the
    budget is met. Bare ids and negative-cached handles cost no HTTP.
    Dedup keys (``.not_found`` marker, and without Redis a scraped
    file in ``base_dir`` or ``uploaded_dir``) are all channel_id-based.
    With Redis, local channel files are not consulted: the
    exchange-channels set decides what is new. The
    ``uploaded_handles`` membership test
    (loaded from ``YOUTUBE_UPLOADED_CHANNELS_LIST``, which is
    handle-valued) maps the id back to its handle via the creator map.
    A pending scraped file of such a channel is left for the uploader:
    it can be newer than what was uploaded.
    '''

    candidates: list[str] = []
    seen: set[str] = set()
    for identifier in identifiers:
        if len(candidates) >= max_candidates:
            break
        if not identifier:
            continue
        channel_id: str | None = (
            await _resolve_handle_to_channel_id(
                identifier, identity_store, fm,
            )
        )
        if not channel_id or channel_id in seen:
            continue
        seen.add(channel_id)
        # Complete records only: a channel with just a partial record
        # still has to be scraped.
        filename: str = get_channel_filename(channel_id)
        scraped_path: Path = fm.base_dir / filename
        handle: str | None = (
            await creator_map_backend.get(channel_id)
        )
        if handle and handle in uploaded_handles:
            logging.debug(
                'Skipping channel; already in uploaded channels list',
                extra={'channel_id': channel_id},
            )
            continue
        not_found_path: Path = fm.marker_path(
            f'{CHANNEL_FILE_PREFIX}{channel_id}', '.not_found',
        )
        uploaded_path: Path = fm.uploaded_dir / filename
        # With Redis, the exchange-channels set (see
        # _select_new_channels_via_set) decides what is known;
        # local channel files are only consulted without Redis.
        has_local_file: bool = (
            creator_map_backend.redis_client is None
            and (scraped_path.exists() or uploaded_path.exists())
        )
        if not_found_path.exists() or has_local_file:
            logging.debug(
                'Skipping channel as we already have data for it',
                extra={'channel_id': channel_id},
            )
            continue
        candidates.append(channel_id)
    return candidates


def _select_new_channels(
    candidates: list[str],
    max_new_channels: int, already_resolved_count: int,
) -> set[str]:
    '''
    Select up to the per-run scrape budget of channel_ids when no
    Redis ``youtube:exchange_channels`` set is available.
    '''

    remaining: int = max(max_new_channels - already_resolved_count, 0)
    selected: set[str] = set(candidates[:remaining])
    if len(selected) >= remaining:
        logging.info(
            'Reached maximum new channels to scrape, stopping read',
            extra={'max_new_channels': max_new_channels},
        )
    return selected


async def _select_new_channels_via_set(
    candidates: list[str],
    exchange_channels: RedisExchangeChannelsSet,
    max_new_channels: int,
    already_resolved_count: int,
) -> set[str]:
    '''Same contract as :func:`_select_new_channels` but uses a single
    batched ``SISMEMBER`` of channel_ids against the id-keyed
    ``youtube:exchange_channels`` set.'''
    capped: list[str] = candidates[:max_new_channels]
    membership: dict[str, bool] = (
        await exchange_channels.contains_many(capped)
    )
    selected: set[str] = set()
    for channel_id in capped:
        if membership.get(channel_id, False):
            METRIC_CHANNEL_EXCHANGE_SET_LOOKUP.labels(
                platform='youtube',
                scraper='channel_scraper',
                entity='channel',
                outcome='hit',
                worker_id=get_worker_id(),
            ).inc()
            continue
        METRIC_CHANNEL_EXCHANGE_SET_LOOKUP.labels(
            platform='youtube',
            scraper='channel_scraper',
            entity='channel',
            outcome='miss',
            worker_id=get_worker_id(),
        ).inc()
        selected.add(channel_id)
        if (
            len(selected) + already_resolved_count
        ) >= max_new_channels:
            logging.info(
                'Reached maximum new channels to scrape, '
                'stopping read',
                extra={
                    'max_new_channels': max_new_channels,
                },
            )
            break
    return selected


async def _read_channel_list_file(
    file_path: str,
) -> tuple[list[str], list[str]]:
    '''
    Read the channel list file once and split it into ``(header,
    entries)`` where *header* is the run of leading comment /
    blank lines (preserved verbatim, without the trailing
    newline) and *entries* is every other non-blank, non-comment
    line stripped of whitespace.

    The header is preserved separately so the write-back step
    can re-emit it unchanged when the deduplicated entry list is
    persisted, matching the ``channels.lst`` layout convention
    (leading comment header, then one entry per line).
    '''
    header: list[str] = []
    entries: list[str] = []
    in_header: bool = True

    line: str
    async with aiofiles.open(file_path, 'r') as file_desc:
        async for line in file_desc:
            stripped: str = line.strip()
            if not stripped or stripped.startswith('#'):
                if in_header:
                    header.append(line.rstrip('\n'))
                continue
            in_header = False
            entries.append(stripped)

    return header, entries


async def _persist_deduped_channel_list(
    file_path: str,
    header: list[str],
    deduped: list[str],
) -> None:
    '''
    Write *deduped* back to *file_path*, preserving *header*
    verbatim. Backs up the original to ``<file_path>.bak``
    before writing so an operator can recover the prior content
    if the dedup ever drops something it shouldn't. All errors
    are logged at warning and swallowed — failure to write back
    must never abort the scraper, since the in-memory dedup is
    already correct.

    Write-back preserves the ``channels.lst`` on-disk shape
    (leading comment header, then one entry per line).
    '''
    list_path: Path = Path(file_path)
    backup: Path = list_path.with_suffix(
        list_path.suffix + '.bak',
    )
    try:
        shutil.copy2(list_path, backup)
    except OSError as exc:
        logging.warning(
            'Failed to back up channel list before dedup '
            'write; skipping write to avoid data loss',
            exc=exc,
            extra={'file_path': file_path},
        )
        return

    body: str = '\n'.join(deduped) + '\n'
    if header:
        body = '\n'.join(header) + '\n' + body
    payload: bytes = body.encode('utf-8')
    try:
        await atomic_write_bytes(list_path, payload)
    except OSError as exc:
        logging.warning(
            'Failed to write deduplicated channel list back to '
            'disk; in-memory dedup is still applied',
            exc=exc,
            extra={'file_path': file_path},
        )
        return
    logging.info(
        'Wrote deduplicated channel list back to disk',
        extra={
            'file_path': file_path,
            'entries': len(deduped),
            'backup': str(backup),
        },
    )


async def read_channels(
    file_path: str, creator_map_backend: CreatorMap,
    fm: AssetFileManagement,
    max_new_channels: int, max_resolved_channels: int,
    uploaded_handles: set[str],
    concurrency: int = 3,
    identity_store: ChannelIdentityStore | None = None,
) -> set[str]:
    '''
    Reads .lst files from the specified directory and extracts YouTube channel
    handles. This function accepts:
    - Lines that start with 'UC' or 'uc' and are 24 characters long, which are
      treated as channel IDs (these will be resolved to channel names later).
    - Lines that contain a tab character, where the channel name is expected to
      be the second word (after the tab).
    - Lines that start with youtube URL
    - a JSON object on a line

    :param directory: The directory containing .lst files with channel names.
    :param concurrency: Number of channel ID resolutions to run concurrently.
    :returns: A list of YouTube channel names.
    :raises: (none)
    '''

    logging.info('Reading channel names', extra={'file_path': file_path})

    new_channel_handles: set[str] = set()
    unresolved_ids: set[str] = set()

    # Read every line first so we can run the same case-insensitive
    # dedup the cleanup tool uses (``dedupe_preserving_case``) before
    # per-line parsing. This keeps the scraper from queuing both
    # ``MyChannel`` and ``mychannel`` as separate candidates, and
    # makes URL / JSONL / comma-form variants for the same channel
    # collapse to one entry — matching ``cleanup_channel_list.py``.
    # The leading-comment header is captured separately so the
    # write-back step below preserves it verbatim.
    header: list[str]
    raw_entries: list[str]
    header, raw_entries = await _read_channel_list_file(file_path)

    deduped: list[str] = dedupe_preserving_case(raw_entries)
    duplicates_dropped: int = len(raw_entries) - len(deduped)
    if duplicates_dropped:
        logging.info(
            'Collapsed lower-case duplicates from channel list',
            extra={
                'raw_lines': len(raw_entries),
                'deduped_lines': len(deduped),
                'dropped': duplicates_dropped,
            },
        )
        await _persist_deduped_channel_list(
            file_path, header, deduped,
        )

    for entry in deduped:
        channel_handle: str | None
        unresolved_id: str | None
        channel_handle, unresolved_id = _parse_channel_line(
            entry, fm,
        )
        if channel_handle:
            new_channel_handles.add(channel_handle)
        if unresolved_id:
            unresolved_ids.add(unresolved_id)

    logging.info(
        'Found unique channel handles in file', extra={
            'new_channel_handles_length': len(new_channel_handles),
            'file_path': file_path,
        },
    )

    if unresolved_ids:
        logging.info(
            'Found unresolved channel IDs, will not '
            'resolve more than the configured maximum in this run',
            extra={
                'unresolved_ids_length': len(unresolved_ids),
                'max_resolved_channels': max_resolved_channels,
            },
        )
        METRIC_CHANNEL_IDS_TO_RESOLVE.labels(
            platform='youtube',
            scraper='channel_scraper',
            entity='channel',
            worker_id=get_worker_id(),
        ).set(len(unresolved_ids))
        resolve_claim: RedisClaim | None = None
        redis_client = creator_map_backend.redis_client
        if redis_client is not None:
            resolve_claim = RedisClaim(
                redis_client=redis_client,
                key_prefix='claim:youtube:channel:',
                ttl_seconds=60,
                owner=get_worker_id(),
            )
        # review_unresolved_ids binds id→handle in the creator/handle
        # maps as a background enrichment; the bare ids themselves flow
        # to the id-primary candidate selection below, so its return is
        # no longer needed to turn ids into candidates.
        await review_unresolved_ids(
            unresolved_ids, creator_map_backend, fm,
            concurrency, max_resolved_channels,
            claim=resolve_claim,
            identity_store=identity_store,
        )

    # Resolve handles (and pass bare ids through) to channel_ids at this
    # input boundary; everything downstream is keyed on channel_id.
    if identity_store is None:
        identity_store = ChannelIdentityStore(
            creator_map=creator_map_backend,
            handle_map=NullHandleMap(),
        )
    identifiers: list[str] = (
        list(new_channel_handles) + list(unresolved_ids)
    )
    candidates: list[str] = await _filter_unscraped_candidates(
        identifiers, fm, uploaded_handles, identity_store,
        creator_map_backend, max_new_channels,
    )

    logging.info(
        'Checking channel_ids against local/Redis state',
        extra={'max_new_channels': max_new_channels},
    )
    checked_channel_ids: set[str]
    redis_client_for_set: aioredis.Redis | None = (
        creator_map_backend.redis_client
    )
    if redis_client_for_set is not None:
        exchange_set: RedisExchangeChannelsSet = (
            RedisExchangeChannelsSet(redis_client_for_set)
        )
        checked_channel_ids = (
            await _select_new_channels_via_set(
                candidates, exchange_set,
                max_new_channels, 0,
            )
        )
    else:
        checked_channel_ids = (
            _select_new_channels(
                candidates,
                max_new_channels,
                0,
            )
        )

    METRIC_UNIQUE_CHANNELS_READ.labels(
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        worker_id=get_worker_id(),
    ).set(len(checked_channel_ids))
    logging.info(
        'Read unique channel_ids from file',
        extra={
            'checked_channel_ids_length': (
                len(checked_channel_ids)
            ),
            'file_path': file_path,
        },
    )
    return checked_channel_ids


async def _innertube_resolve(
    channel_id: str,
    creator_map_backend: CreatorMap,
    fm: AssetFileManagement,
    identity_store: ChannelIdentityStore | None = None,
) -> str | None:
    '''Call YouTube InnerTube and update creator_map.

    Returns the resolved handle, or None on any failure.
    Owns all metric increments for the resolved/failed
    outcomes.
    '''
    try:
        name: str = (
            await YouTubeChannel.resolve_channel_id(channel_id)
        )
    except Exception as e:
        METRIC_CHANNEL_ID_RESOLUTION_FAILURES.labels(
            platform='youtube',
            scraper='channel_scraper',
            entity='channel',
            outcome='failed',
            worker_id=get_worker_id(),
        ).inc()
        logging.debug(
            'Error while resolving channel ID',
            exc=e,
            extra={'channel_id': channel_id},
        )
        return None

    if not name:
        unresolved_file_path: Path = fm.marker_path(
            f'{CHANNEL_FILE_PREFIX}{channel_id}',
            '.unresolved',
        )
        if unresolved_file_path.exists():
            logging.debug(
                'Channel ID previously failed to '
                'resolve, skipping',
                extra={'channel_id': channel_id},
            )
        else:
            logging.info(
                'Failed to resolve channel ID, '
                'touching unresolved file',
                extra={
                    'channel_id': channel_id,
                    'unresolved_file_path':
                        unresolved_file_path,
                },
            )
            await fm.mark_unresolved(
                f'{CHANNEL_FILE_PREFIX}{channel_id}',
                content=f'{channel_id}\n',
            )
        METRIC_CHANNEL_ID_RESOLUTION_FAILURES.labels(
            platform='youtube',
            scraper='channel_scraper',
            entity='channel',
            outcome='failed',
            worker_id=get_worker_id(),
        ).inc()
        return None

    if ' ' in name:
        logging.info(
            'Resolved channel ID to name with spaces; '
            'marking unresolved to avoid re-querying',
            extra={'channel_id': channel_id, 'name': name},
        )
        await fm.mark_unresolved(
            f'{CHANNEL_FILE_PREFIX}{channel_id}',
            content=f'{channel_id}\t{name}\n',
        )
        METRIC_CHANNEL_ID_RESOLUTION_FAILURES.labels(
            platform='youtube',
            scraper='channel_scraper',
            entity='channel',
            outcome='failed',
            worker_id=get_worker_id(),
        ).inc()
        return None

    if identity_store is not None:
        await identity_store.bind(channel_id, name)
    else:
        await creator_map_backend.put(channel_id, name)
    logging.debug(
        'Resolved channel ID to name',
        extra={'channel_id': channel_id, 'name': name},
    )
    METRIC_CHANNEL_IDS_RESOLVED.labels(
        platform='youtube',
        scraper='channel_scraper',
        entity='channel',
        outcome='resolved',
        worker_id=get_worker_id(),
    ).inc()
    return name


async def review_unresolved_ids(
    unresolved_ids: set[str],
    creator_map_backend: CreatorMap,
    fm: AssetFileManagement,
    concurrency: int, max_resolved_channels: int,
    claim: RedisClaim | None = None,
    identity_store: ChannelIdentityStore | None = None,
) -> set[str]:
    '''
    See if we can resolve a channel ID to a channel handle

    :param unresolved_ids: Set of channel IDs that need to be
    resolved to channel names.
    :param creator_map_backend: Backend for storing resolved
    channel ID-name pairs.
    :param fm: AssetFileManagement instance owning the channel
    data directory.
    :param concurrency: Number of channel ID resolutions to run
    concurrently.
    :param max_resolved_channels: Cap on how many ids to resolve
    per call.
    :param claim: Optional RedisClaim for cross-fleet per-id
    deduplication. When set, only one worker per id fires an
    InnerTube call.
    :returns: Set of resolved channel names corresponding to the
    input channel IDs.
    :raises: (none)
    '''

    semaphore: asyncio.Semaphore = asyncio.Semaphore(concurrency)
    resolved_channel_names: set[str] = set()

    async def resolve(channel_id: str) -> str | None:
        async with semaphore:
            # Per-id recheck: a peer worker may have resolved
            # this id since the snapshot in read_channels was
            # taken. Cheap HGET avoids a redundant browse call.
            existing: str | None = (
                await creator_map_backend.get(channel_id)
            )
            if existing:
                METRIC_CHANNEL_IDS_RESOLVED.labels(
                    platform='youtube',
                    scraper='channel_scraper',
                    entity='channel',
                    outcome='resolved_by_peer',
                    worker_id=get_worker_id(),
                ).inc()
                return existing

            # Cross-fleet claim: if a peer wins, we skip and
            # rely on the next read_channels pass to pick up
            # the resolved handle from creator_map.
            if claim is not None:
                won: bool = await claim.try_claim(channel_id)
                if not won:
                    METRIC_CHANNEL_RESOLVE_CLAIM.labels(
                        platform='youtube',
                        scraper='channel_scraper',
                        entity='channel',
                        outcome='lost',
                        worker_id=get_worker_id(),
                    ).inc()
                    return None
                METRIC_CHANNEL_RESOLVE_CLAIM.labels(
                    platform='youtube',
                    scraper='channel_scraper',
                    entity='channel',
                    outcome='won',
                    worker_id=get_worker_id(),
                ).inc()

            try:
                return await _innertube_resolve(
                    channel_id,
                    creator_map_backend,
                    fm,
                    identity_store=identity_store,
                )
            finally:
                if claim is not None:
                    await claim.release(channel_id)

    ids: list[str] = list(unresolved_ids)
    shuffle(ids)
    deferred: int = max(0, len(ids) - max_resolved_channels)
    ids = ids[:max_resolved_channels]
    if deferred:
        logging.info(
            'Deferred channel IDs over the per-run resolution cap',
            extra={
                'deferred_count': deferred,
                'max_resolved_channels': max_resolved_channels,
                'total_unresolved': len(unresolved_ids),
            },
        )

    results: list[str | None] = await asyncio.gather(
        *(resolve(cid) for cid in ids)
    )
    for name in results:
        if name is not None:
            resolved_channel_names.add(name)

    logging.info(
        'Completed resolution of channel IDs',
        extra={
            'resolved_count': len(resolved_channel_names),
            'unresolved_count':
                len(unresolved_ids) - len(resolved_channel_names),
        },
    )
    return resolved_channel_names


if __name__ == '__main__':
    main()
