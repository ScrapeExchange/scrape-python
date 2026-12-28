#!/usr/bin/env python3

'''
A worker tool that periodically reads YouTube channel RSS feeds and checks
whether the videos are already stored in Scrape Exchange.

Processes up to a configurable number of channels concurrently, then sleeps
until the next polling interval.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import errno
import http.cookiejar
import os
import resource
import sys
import asyncio
import logging
from dataclasses import dataclass
from time import monotonic
from datetime import UTC
from datetime import datetime
from typing import Any, Awaitable, TypeVar
from uuid import uuid4

from scrape_exchange.asset_files import install_asset, install_scrape
from scrape_exchange.brotli import brotli_read
import orjson
import untangle

import httpx2 as httpx  # proxy fetch paths migrated to httpx2 (HTTP/2)
from httpx2 import Response

import redis.asyncio as aioredis

from prometheus_client import Counter, Gauge, Histogram

from pathlib import Path

from pydantic import (
    AliasChoices, Field, field_validator, model_validator,
)

from scrape_exchange.connectivity import log_failure
from scrape_exchange.exchange_client import ExchangeClient
from scrape_exchange.file_management import (
    CHANNEL_RSS_FILE_PREFIX,
    LOW_SUBS_SUFFIX,
    AssetFileManagement,
)
from scrape_exchange.freshness import (
    freshness_index,
    freshness_target,
    publish_scrape,
)
from scrape_exchange.schema_validator import (
    SchemaValidator,
    fetch_schema_dict,
)
from scrape_exchange.scraper_runner import (
    ScraperRunContext,
    ScraperRunner,
)
from scrape_exchange.scraper_supervisor import (
    split_child_concurrency,
)
from scrape_exchange.settings import normalize_log_level
from scrape_exchange.http_timeouts import (
    HTTP_CONNECT_TIMEOUT,
    HTTP_REQUEST_TIMEOUT,
)
from scrape_exchange.proxy_phase_metrics import (
    make_rss_phase_trace,
)
from scrape_exchange.proxy_loader import (
    jitter_pool_warmup,
    load_proxy_catalog,
    borrow_pooled_httpx_client_for_entry,
    release_pooled_httpx_client,
    retire_pooled_httpx_client,
    proxy_file_label,
    set_active_catalog,
)
from scrape_exchange.util import (
    extract_proxy_ip,
    extract_proxy_port,
    proxy_network_for,
)
from scrape_exchange.youtube.youtube_channel import (
    YouTubeChannel,
    canonical_handle_from_browse,
    fallback_handle,
    record_subscriber_count_parse,
)
from scrape_exchange.youtube.youtube_channel_tabs import (
    YouTubeChannelTabs,
)
from scrape_exchange.youtube.youtube_rate_limiter import (
    YouTubeRateLimiter, YouTubeCallType
)
from scrape_exchange.youtube.youtube_client import (
    CONSENT_COOKIES,
    INNERTUBE_CLIENT_NAME,
    INNERTUBE_CLIENT_VERSION,
    generate_visitor_info,
)
from scrape_exchange.youtube.youtube_video import YouTubeVideo
from scrape_exchange.youtube.video_age import (
    TooOldPersistenceError, is_too_old, mark_too_old,
)

from scrape_exchange.wait_tracking import ScrapeTimer
from scrape_exchange.worker_id import get_worker_id
from scrape_exchange.watchdog import Watchdog
from scrape_exchange.youtube.settings import YouTubeScraperSettings
from scrape_exchange.creator_map import (
    CreatorMap,
    FileCreatorMap,
    RedisCreatorMap,
    CREATOR_HANDLE_MISMATCH_TOTAL,
    CREATOR_MAP_RESOLUTION_TOTAL,
)
from scrape_exchange.name_map import (
    NameMap,
    NullNameMap,
    RedisNameMap,
)
from scrape_exchange.creator_queue import (
    YOUTUBE_NAMES_KEY,
    CreatorQueue,
    DEFAULT_ORPHAN_RECOVERY_INTERVAL_SECONDS,
    FileCreatorQueue,
    RedisCreatorQueue,
    TierConfig,
    parse_priority_queues,
)
from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueueSettings,
)
from scrape_exchange.channel_state_reader import (
    ChannelStateReader,
    ChannelStateUnavailable,
    RedisChannelStateReader,
    channel_state_reader_from_settings,
)
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.video_queue_factory import make_video_scrape_queue
from scrape_exchange.video_scrape_queue import (
    VideoScrapeQueue,
    VideoScrapeQueueSettings,
)
from scrape_exchange.youtube.exchange_video_exists import (
    exchange_video_exists,
)
from scrape_exchange.youtube.channel_video_refresh import (
    VIDEOS_SKIPPED_MIN_SUBSCRIBERS,
)
from scrape_exchange.youtube.privacy import (
    ChannelSize,
    allowed_domains,
    classify_channel_size,
    classify_for_settings,
    is_topic_channel_title,
    lookup_channel_counts,
    mask_channel_record,
    parse_count,
)
from scrape_exchange.youtube.rescrape import (
    UNKNOWN_MIGRATION_DELAY_SECONDS,
    MigrationResult,
    below_rescrape_floor,
    check_channel_migration,
    has_scrape_history,
    historical_subscribers,
    record_rescrape_outcome,
)


CHANNEL_FILENAME_PREFIX: str = 'channel-'

MIN_CHANNEL_INTERVAL_SECONDS: int = 30 * 60         # 30 minutes
RETRY_INTERVAL_SECONDS: int = 60 * 60 * 4           # 4 hours
DEFAULT_PRIORITY_QUEUES: str = '1:10000000,4:1000000,12:100000,24:10000,48:0'
MAX_CONCURRENT_CHANNELS: int = 3

FILE_EXTENSION: str = '.json.br'

BACKUP_SUFFIX: str = 'bak'

YOUTUBE_RSS_URL: str = (
    'https://www.youtube.com/feeds/videos.xml?channel_id={channel_id}'
)

FAILURE_DELAY: int = 60

CHANNEL_SCHEMA_OWNER: str = 'boinko'
CHANNEL_SCHEMA_VERSION: str = '0.0.2'
CHANNEL_SCHEMA_PLATFORM: str = 'youtube'
CHANNEL_SCHEMA_ENTITY: str = 'channel'

T_Phase = TypeVar('T_Phase')

MIN_SLEEP_SECONDS: float = 1.8
MAX_SLEEP_SECONDS: float = 4.5

MSG_NO_RSS_FEED: str = 'RSS feed not found for channel'

# Browser-navigation headers for YouTube RSS fetches. The endpoint returns
# XML, but a real Chrome navigation to the URL presents a document-like
# request shape rather than a bare library default.
RSS_BROWSER_HEADERS: dict[str, str] = {
    'User-Agent': (
        'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 '
        '(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36'
    ),
    'Accept': (
        'text/html,application/xhtml+xml,application/xml;q=0.9,'
        'image/avif,image/webp,image/apng,*/*;q=0.8'
    ),
    'Accept-Language': 'en-US,en;q=0.9',
    'Accept-Encoding': 'gzip, deflate, br',
    'Cache-Control': 'max-age=0',
    'Upgrade-Insecure-Requests': '1',
    'Sec-Fetch-Dest': 'document',
    'Sec-Fetch-Mode': 'navigate',
    'Sec-Fetch-Site': 'none',
    'Sec-Fetch-User': '?1',
    'sec-ch-ua': (
        '"Chromium";v="125", "Google Chrome";v="125", '
        '"Not.A/Brand";v="24"'
    ),
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Linux"',
    'X-YouTube-Client-Name': INNERTUBE_CLIENT_NAME,
    'X-YouTube-Client-Version': INNERTUBE_CLIENT_VERSION,
}

_RSS_VISITOR_INFO_BY_PROXY: dict[str | None, str] = {}

# Prometheus metrics
# Shared metric declarations (avoids duplicate-registration when
# multiple tool modules are imported in the same process).
from scrape_exchange.scraper_metrics import (
    METRIC_CHANNEL_PRIORITY_WRITES,
    METRIC_SCRAPES_COMPLETED as METRIC_RSS_DOWNLOADED,
    METRIC_SCRAPE_FAILURES as METRIC_RSS_FAILURES,
    METRIC_SCRAPE_QUEUE_ENQUEUES,
    METRIC_SCRAPE_QUEUE_SIZE as METRIC_QUEUE_SIZE,
    METRIC_RSS_CIRCUIT_TRANSITIONS,
    METRIC_RSS_CIRCUIT_WAIT_SECONDS,
    METRIC_RSS_CIRCUIT_STATE,
    METRIC_RSS_CIRCUIT_OPEN_SECONDS,
    observe_scrape,
)
from scrape_exchange.youtube.rss_circuit_breaker import (
    RssCircuitBreaker,
)
from scrape_exchange.youtube._rss_circuit_state import (
    CircuitReport,
)
METRIC_CHANNEL_MAP_SIZE: Gauge = Gauge(
    'channel_map_size',
    'Number of channels in the channel map',
    ['platform', 'scraper', 'worker_id'],
    multiprocess_mode='livemostrecent',
)
# Where the subscriber count that sets a channel's RSS tier came from
# after a successful poll: 'parsed' from the channel page, 'last_known'
# from the channel state when the page shows no count, 'lowest_tier'
# when no count is known at all, or 'unavailable' when the channel
# state could not be read (the channel keeps its current tier).
METRIC_RSS_TIER_COUNT_SOURCE: Counter = Counter(
    'rss_tier_subscriber_count_source_total',
    'Source of the subscriber count used to set the RSS tier of a '
    'polled channel: parsed, last_known, lowest_tier or unavailable.',
    ['platform', 'scraper', 'source'],
)

METRIC_NO_FEED_LIMIT_HIT: Counter = Counter(
    'rss_no_feed_limit_hit_total',
    'Number of times a channel hit the no-feed failure limit',
    ['platform', 'scraper', 'worker_id', 'limit'],
)
# api_calls_total — exchange API calls for channel and video
# entities, and InnerTube API calls (success/failed), all
# collapsed into one counter with entity, api, and status labels.
METRIC_API_CALLS: Counter = Counter(
    'api_calls_total',
    'Number of API calls made by the RSS scraper, labelled '
    'by entity, api endpoint, and status.',
    [
        'platform', 'scraper', 'entity', 'api', 'status',
        'worker_id', 'proxy_ip', 'proxy_port', 'proxy_file',
    ],
)
METRIC_API_CHANNEL_CALLS: Counter = METRIC_API_CALLS
METRIC_INNERTUBE_SUCCESS: Counter = METRIC_API_CALLS
METRIC_INNERTUBE_FAILURES: Counter = METRIC_API_CALLS
METRIC_CONCURRENCY: Gauge = Gauge(
    'worker_concurrency',
    'Number of channels being processed concurrently in the '
    'current batch',
    ['platform', 'scraper', 'worker_id'],
    multiprocess_mode='livemostrecent',
)
METRIC_CHANNEL_SECONDS_SINCE_LAST_PROCESSED: Gauge = Gauge(
    'channel_seconds_since_last_processed',
    'Seconds elapsed since the channel was last processed '
    '(only set for channels that have been processed before)',
    ['platform', 'scraper', 'tier', 'worker_id'],
    multiprocess_mode='livemostrecent',
)
METRIC_TIER_ON_TIME: Counter = Counter(
    'channel_tier_on_time_total',
    'Channels processed within the tier interval',
    ['platform', 'scraper', 'tier', 'worker_id'],
)
METRIC_TIER_OVERDUE: Counter = Counter(
    'channel_tier_overdue_total',
    'Channels processed after the tier interval expired',
    ['platform', 'scraper', 'tier', 'worker_id'],
)
METRIC_PHASE_DURATION: Histogram = Histogram(
    'rss_phase_duration_seconds',
    'Per-phase time spent inside the RSS scrape pipeline.\n'
    'Streamer-level phases (one observation per cid):\n'
    '  claim, process, release, idle.\n'
    'process_channel sub-phases (one observation per cid '
    'unless the path is short-circuited):\n'
    '  fetch_rss      — the /feeds/videos.xml HTTP GET\n'
    '  innertube      — sum of InnerTube hot-path calls for '
    'newly-discovered videos\n'
    '  exchange_post  — exchange API POSTs for discovered '
    'videos\n'
    '  creator_map    — creator_map / canonicalisation '
    'updates triggered by this scrape.\n'
    'Buckets extend to 377 s so a saturated p95 actually '
    'tells us the upper bound rather than just the histogram '
    'ceiling.',
    ['platform', 'scraper', 'phase', 'worker_id'],
    buckets=(
        0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 5.0,
        8.0, 13.0, 21.0, 34.0, 55.0,
        89.0, 144.0, 233.0, 377.0,
    ),
)
METRIC_TIER_POPULATION: Gauge = Gauge(
    'channel_tier_population',
    'Total cids in rss:<platform>:tiers HASH bucketed by '
    'their assigned tier. Includes queued, claimed, no_feeds '
    'and orphan cids alike — for the queued subset see '
    'scrape_queue_size{state=N}. Populated by the dedicated '
    'queue-metrics loop on a single worker per host; '
    'aggregate across instances with max by (tier), not sum.',
    ['platform', 'scraper', 'tier'],
    multiprocess_mode='max',
)
METRIC_ORPHANS_RECOVERED: Counter = Counter(
    'channel_orphans_recovered_total',
    'Creator ids re-enqueued by '
    'scan_and_recover_orphans because they were in '
    'the tiers hash but absent from every queue, not '
    'claimed, and not flagged no_feeds.',
    ['platform', 'scraper', 'tier'],
)
# Per-fetch RSS feed download duration. Companion to
# METRIC_PHASE_DURATION{phase="fetch_rss"} but split by
# status (success / not_found / server_error / timeout_* /
# network / bind_failed / no_data / unknown / setup_failed)
# and proxy_network so per-proxy success/fail rates and
# latency distributions can be sliced directly.
METRIC_RSS_FETCH_DURATION: Histogram = Histogram(
    'rss_feed_fetch_duration_seconds',
    'Duration of a single /feeds/videos.xml HTTP GET, '
    'not counting the rate-limiter wait, '
    'split by outcome status. The proxy_network label was '
    'dropped to reduce series cardinality; use '
    'scrape_failures_total / proxy_file to recover the '
    'per-network view.',
    ['platform', 'scraper', 'worker_id', 'status'],
    buckets=(
        0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 5.0,
        8.0, 13.0, 21.0, 34.0, 55.0, 89.0,
    ),
)


# Track interval between RSS feed checks per channel
CHANNEL_LAST_CHECKED: dict[str, float] = {}


class RssSettings(YouTubeScraperSettings):
    '''
    Worker configuration loaded in priority order:
    CLI flags > environment variables > .env file > built-in defaults.

    Backward-compatible env var names (e.g. SCRAPE_EXCHANGE_URL,
    MIN_CHANNEL_INTERVAL_SECONDS) are accepted alongside the shorter
    field-name-based names (e.g. EXCHANGE_URL, MIN_INTERVAL).
    '''

    schema_version: str = Field(
        default='0.0.1',
        validation_alias=AliasChoices(
            'SCHEMA_VERSION', 'schema_version'
        ),
        description='Schema version to use for uploads',
    )
    schema_owner: str = Field(
        default='boinko',
        validation_alias=AliasChoices(
            'SCHEMA_USERNAME', 'schema_owner'
        ),
        description='Username of the schema owner used for data API calls',
    )
    youtube_rescrape_rollout: str = Field(
        default='v1',
        validation_alias=AliasChoices(
            'YOUTUBE_RESCRAPE_ROLLOUT',
            'youtube_rescrape_rollout',
        ),
        description=(
            'Namespace for RSS-only subscriber-count observations used '
            'by the temporary rescrape floor gate. Change it to a '
            'fresh value whenever the gate is reactivated so stale '
            'observations are never reused.'
        ),
    )
    queue_file: str = Field(
        default='yt-rss-reader-queue.json',
        validation_alias=AliasChoices(
            'RSS_QUEUE_FILE', 'rss_queue_file'
        ),
        description='Path to JSON file for persisting the channel queue',
    )
    rss_enrich_subscriber_counts: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'RSS_ENRICH_SUBSCRIBER_COUNTS',
            'rss_enrich_subscriber_counts',
        ),
        description=(
            'Without Redis only: run the startup pass that GETs '
            'subscriber counts from scrape.exchange for every '
            'channel not already in the queue. Useful only '
            'for first-time setup or post-recovery; routine '
            'restarts should leave this False because the pass '
            'serializes ~80k API GETs and blocks the scrape loop '
            'for many minutes. With this False, un-enriched '
            'channels default to the lowest tier and get '
            're-tiered after their first successful scrape '
            '(which always re-records the subscriber_count).'
        ),
    )
    rss_max_no_feed_failures: int = Field(
        default=10,
        validation_alias=AliasChoices(
            'RSS_MAX_NO_FEED_FAILURES',
            'rss_max_no_feed_failures',
        ),
        description=(
            'Number of consecutive RSS 404 failures '
            'before a channel is skipped. YouTube '
            'silently degrades RSS feeds for flagged '
            'IPs, so a higher threshold avoids '
            'permanently blacklisting channels that '
            'are only transiently unreachable. A single '
            'successful RSS fetch clears the counter via '
            'clear_no_feeds().'
        ),
    )
    rss_max_no_feed_failures_had_feed: int = Field(
        default=50,
        validation_alias=AliasChoices(
            'RSS_MAX_NO_FEED_FAILURES_HAD_FEED',
            'rss_max_no_feed_failures_had_feed',
        ),
        description=(
            'Threshold (consecutive RSS 404 '
            'failures) before a channel is dropped '
            'from the queue, when that channel has '
            'previously served at least one '
            'successful RSS feed. Intended to be '
            'larger than rss_max_no_feed_failures so '
            'that established channels are not lost '
            'to transient YouTube soft-bans.'
        ),
    )
    rss_priority_enqueue: bool = Field(
        default=True,
        validation_alias=AliasChoices(
            'RSS_PRIORITY_ENQUEUE', 'rss_priority_enqueue',
        ),
        description=(
            'Put newly found videos at the front of the video '
            'scrape queue so they are scraped within minutes '
            'instead of weeks. Set to false to queue them '
            'behind the backlog.'
        ),
    )
    had_feed_file: str = Field(
        default='yt-rss-reader-had-feed.txt',
        validation_alias=AliasChoices(
            'HAD_FEED_FILE', 'had_feed_file',
        ),
        description=(
            'Path to file used by FileCreatorQueue '
            'to persist the set of channel ids that '
            'have ever successfully served an RSS '
            'feed. Used to decide which threshold '
            '(rss_max_no_feed_failures vs. '
            'multiplier * rss_max_no_feed_failures) '
            'applies to a given channel.'
        ),
    )
    eligibility_fraction: float = Field(
        default=0.5,
        validation_alias=AliasChoices(
            'RSS_ELIGIBILITY_FRACTION',
            'eligibility_fraction',
        ),
        description=(
            'Fraction of the tier interval after '
            'which a channel becomes eligible to be '
            'RSS-fetched again. 0.5 means a channel '
            're-enters the queue once half its tier '
            'interval has elapsed since the last run. '
            'Setting this < 1.0 introduces headroom '
            'so the SLA panel can report on-time '
            'fetches.'
        ),
    )
    reschedule_jitter: float = Field(
        default=0.1,
        ge=0.0,
        le=0.5,
        validation_alias=AliasChoices(
            'RSS_RESCHEDULE_JITTER',
            'reschedule_jitter',
        ),
        description=(
            'Spread RSS polls of a tier so channels polled '
            'together do not all come due together again. After '
            'a successful poll the next one is scheduled at a '
            'random point between (1 - jitter) and 1 times the '
            'usual delay (tier interval x eligibility fraction), '
            'never later. Failed polls are not jittered. 0 '
            'disables it.'
        ),
    )
    rss_proxy_files: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'RSS_PROXY_FILES', 'rss_proxy_files',
        ),
        description=(
            'RSS-only override for PROXY_FILES. When set, the RSS '
            'scraper loads its proxy catalog from this comma-'
            'separated list of files instead of PROXY_FILES, while '
            'video and channel scrapers keep the inherited list. '
            'Use this to exclude networks that YouTube has RSS-'
            'banned (returns 404 on /feeds/videos.xml) but still '
            'serves for HTML and InnerTube. Same line format as '
            'PROXY_FILES.'
        ),
    )

    freshness_rss_min_subscribers: int = Field(
        default=100_000,
        ge=0,
        validation_alias=AliasChoices(
            'FRESHNESS_RSS_MIN_SUBSCRIBERS',
            'freshness_rss_min_subscribers',
        ),
        description=(
            'Tell other hosts about saved RSS scrapes of channels with '
            'at least this many subscribers, so that they do not upload '
            'older ones later. Each channel takes about 100 bytes of '
            'Redis memory. 0 includes every channel with a known count.'
        ),
    )

    def proxy_file_paths(self) -> list[Path]:
        '''``RSS_PROXY_FILES`` when set, else ``PROXY_FILES``.'''
        if not self.rss_proxy_files:
            return super().proxy_file_paths()
        return [
            Path(p.strip())
            for p in self.rss_proxy_files.split(',')
            if p.strip()
        ]

    @model_validator(mode='after')
    def _apply_rss_proxy_files_override(
        self,
    ) -> 'RssSettings':
        '''When ``rss_proxy_files`` is set, replace the proxy
        catalog loaded by the parent ``_load_proxy_catalog``
        validator with one built from the RSS-specific list.
        Runs after the parent validator (MRO-ordered) so the
        override always wins.'''
        if not self.rss_proxy_files:
            return self
        paths: list[Path] = [
            Path(p.strip())
            for p in self.rss_proxy_files.split(',')
            if p.strip()
        ]
        catalog = load_proxy_catalog(paths)
        object.__setattr__(self, 'proxies', catalog.entries)
        set_active_catalog(catalog)
        return self

    @field_validator('eligibility_fraction')
    @classmethod
    def _validate_eligibility_fraction(
        cls, v: float,
    ) -> float:
        if not (0.0 < v <= 1.0):
            raise ValueError(
                'eligibility_fraction must be in '
                f'(0.0, 1.0]; got {v!r}'
            )
        return v

    no_feeds_file: str = Field(
        default='yt-rss-reader-no-feeds.txt',
        validation_alias=AliasChoices(
            'NO_FEEDS_FILE', 'no_feeds_file'
        ),
        description=(
            'Path to text file where channel names with missing RSS feeds are '
            'logged (one channel name per line)'
        ),
    )
    min_interval: int = Field(
        default=MIN_CHANNEL_INTERVAL_SECONDS,
        validation_alias=AliasChoices(
            'MIN_CHANNEL_INTERVAL_SECONDS', 'min_interval'
        ),
        description=(
            f'Minimum seconds between RSS polls per channel '
            f'(default: {MIN_CHANNEL_INTERVAL_SECONDS})'
        ),
    )
    priority_queues: str = Field(
        default='1:10_000_000,4:1_000_000,12:100_000,72:10_000,168:0',
        validation_alias=AliasChoices(
            'RSS_PRIORITY_QUEUES', 'priority_queues',
        ),
        description=(
            'Comma-separated interval_hours:min_subscribers '
            'pairs defining priority tiers, ordered by '
            'priority (first = highest).'
        ),
    )
    retry_interval: int = Field(
        default=RETRY_INTERVAL_SECONDS,
        validation_alias=AliasChoices(
            'RETRY_INTERVAL_SECONDS', 'retry_interval'
        ),
        description=(
            f'Minimum seconds before a failed channel '
            f'is polled again. Applied as a floor on '
            f'top of the tier interval: effective '
            f'delay is '
            f'max(tier.interval_hours*3600, '
            f'retry_interval) after any failed '
            f'process_channel attempt. Successful '
            f'attempts ignore this and use the tier '
            f'interval directly. Default: '
            f'{RETRY_INTERVAL_SECONDS}.'
        ),
    )
    metrics_port: int = Field(
        default=9500,
        validation_alias=AliasChoices('RSS_METRICS_PORT', 'rss_metrics_port'),
        description='Port for the Prometheus metrics HTTP server',
    )
    rss_concurrency: int = Field(
        default=3,
        validation_alias=AliasChoices(
            'RSS_CONCURRENCY', 'rss_concurrency'
        ),
        description=(
            'Number of channels to fetch in parallel inside one '
            'RSS scraper process. RSS-scraper-specific so the '
            'video scraper can keep its own CONCURRENCY setting '
            'independent.'
        ),
    )
    rss_tier_population_interval_seconds: float = Field(
        default=900.0,
        ge=30.0,
        validation_alias=AliasChoices(
            'RSS_TIER_POPULATION_INTERVAL_SECONDS',
            'rss_tier_population_interval_seconds',
        ),
        description=(
            'Minimum seconds between two counts of channels per '
            'tier for the channel_tier_population metric. Counting '
            'scans every channel in the RSS queue in Redis, so only '
            'one worker in the whole fleet does it per interval and '
            'every host publishes the stored result.'
        ),
    )
    rss_exchange_existence_concurrency: int = Field(
        default=64,
        validation_alias=AliasChoices(
            'RSS_EXCHANGE_EXISTENCE_CONCURRENCY',
            'rss_exchange_existence_concurrency',
        ),
        description=(
            'Maximum concurrent scrape.exchange video-existence '
            'GETs per RSS worker process. Waits above this limit '
            'happen before ExchangeClient.get(), so connection-pool '
            'backpressure is reflected in '
            'rss_phase_duration_seconds{phase="check_existence"} '
            'instead of exchange_api_request_duration_seconds.'
        ),
    )
    rss_num_processes: int = Field(
        default=1,
        validation_alias=AliasChoices(
            'RSS_NUM_PROCESSES', 'rss_num_processes'
        ),
        description=(
            'Number of child RSS scraper processes to spawn. When '
            '> 1 the invocation becomes a supervisor that splits '
            'the proxy pool into N disjoint chunks and spawns one '
            'child per chunk. Each child runs with '
            'RSS_NUM_PROCESSES=1, gets its own METRICS_PORT '
            '(base + worker_instance, with base reserved for the '
            'supervisor and worker_instance starting at 1) and '
            'log file, if specified. Use this to bypass the GIL '
            'when polling many RSS feeds in parallel and to '
            'distribute Innertube fetch load across processes.'
        ),
    )
    rss_log_level: str = Field(
        default='INFO',
        validation_alias=AliasChoices(
            'RSS_LOG_LEVEL', 'rss_log_level',
            'LOG_LEVEL', 'log_level',
        ),
        description=(
            'Logging level for the RSS scraper '
            '(DEBUG, INFO, WARNING, ERROR, CRITICAL). Honours '
            'RSS_LOG_LEVEL first so this scraper can be dialled '
            'up independently of the video and channel scrapers; '
            'falls back to LOG_LEVEL when the scraper-specific '
            'var is unset.'
        ),
    )
    rss_log_file: str = Field(
        default='/dev/stdout',
        validation_alias=AliasChoices(
            'RSS_LOG_FILE', 'rss_log_file',
            'LOG_FILE', 'log_file',
        ),
        description=(
            'Log file path for the RSS scraper. Honours '
            'RSS_LOG_FILE first so each scraper can write to its '
            'own file; falls back to LOG_FILE when the '
            'scraper-specific var is unset.'
        ),
    )

    @field_validator('rss_log_level', mode='before')
    @classmethod
    def _normalize_rss_log_level(cls, v: str) -> str:
        return normalize_log_level(v)


_EXCHANGE_EXISTENCE_SEMAPHORES: dict[
    tuple[int, int], asyncio.Semaphore
] = {}


def _get_exchange_existence_semaphore(
    settings: RssSettings,
) -> asyncio.Semaphore:
    '''Return the per-event-loop gate for exchange existence GETs.'''

    raw_limit: object = getattr(
        settings, 'rss_exchange_existence_concurrency', 64,
    )
    try:
        limit: int = int(raw_limit)
    except (TypeError, ValueError):
        limit = 64
    limit = max(1, limit)
    loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
    key: tuple[int, int] = (id(loop), limit)
    gate: asyncio.Semaphore | None = (
        _EXCHANGE_EXISTENCE_SEMAPHORES.get(key)
    )
    if gate is None:
        gate = asyncio.Semaphore(limit)
        _EXCHANGE_EXISTENCE_SEMAPHORES[key] = gate
    return gate


# Re-export under the old private name so existing references in this
# module (and in its tests) keep working. Canonical definition lives
# in scrape_exchange.util.extract_proxy_ip so the channel and video
# scrapers can reuse it without a cross-tool import.
_extract_proxy_ip = extract_proxy_ip
_extract_proxy_port = extract_proxy_port


def _record_rss_failure(
    reason: str,
    proxy_ip: str | None,
    proxy_port: str | None,
    proxy_file: str,
) -> None:
    METRIC_RSS_FAILURES.labels(
        platform='youtube',
        scraper='rss_scraper',
        entity='rss_feed',
        api='rss',
        reason=reason,
        worker_id=get_worker_id(),
        proxy_ip=proxy_ip or 'none',
        proxy_port=proxy_port or 'none',
        proxy_file=proxy_file,
    ).inc()


def _rss_browser_headers() -> dict[str, str]:
    return dict(RSS_BROWSER_HEADERS)


def _rss_visitor_info(proxy: str | None) -> str:
    visitor_id: str | None = _RSS_VISITOR_INFO_BY_PROXY.get(proxy)
    if visitor_id is None:
        visitor_id = generate_visitor_info()
        _RSS_VISITOR_INFO_BY_PROXY[proxy] = visitor_id
    return visitor_id


def _load_cookie_file(path: str) -> dict[str, str]:
    jar: http.cookiejar.MozillaCookieJar = (
        http.cookiejar.MozillaCookieJar()
    )
    jar.load(path, ignore_discard=True, ignore_expires=True)
    return {cookie.name: cookie.value for cookie in jar}


def _rss_browser_cookies(proxy: str | None) -> dict[str, str]:
    cookies: dict[str, str] = dict(CONSENT_COOKIES)
    cookie_file: str | None = (
        YouTubeRateLimiter.get().get_cookie_file_cached(proxy)
    )
    if isinstance(cookie_file, str) and cookie_file:
        try:
            cookies.update(_load_cookie_file(cookie_file))
        except (OSError, http.cookiejar.LoadError) as exc:
            logging.warning(
                'Failed to load cached YouTube cookies for RSS fetch',
                exc=exc,
                extra={
                    'cookie_file': cookie_file,
                    'proxy_ip': (
                        _extract_proxy_ip(proxy) if proxy else 'none'
                    ),
                    'proxy_port': (
                        _extract_proxy_port(proxy) if proxy else 'none'
                    ),
                },
            )
    cookies.setdefault('VISITOR_INFO1_LIVE', _rss_visitor_info(proxy))
    return cookies


def _handle_http_status_error(
    exc: httpx.HTTPStatusError,
    rss_url: str,
    proxy: str | None,
    proxy_ip: str | None,
    extra: dict[str, object],
) -> None:
    '''
    Classify an HTTP status error, bump the appropriate failure metric,
    and raise the caller-facing exception. Always raises.
    '''
    logging.debug(
        'HTTP error fetching RSS feed',
        extra=extra | {
            'status_code': exc.response.status_code,
            'response_text': exc.response.text,
        },
    )
    pf: str = proxy_file_label(proxy or '')
    proxy_port: str = (
        _extract_proxy_port(proxy) if proxy else 'none'
    )
    status_code: int = exc.response.status_code
    if status_code == 404:
        _record_rss_failure('not_found', proxy_ip, proxy_port, pf)
        raise ValueError(
            f'RSS feed not found: {rss_url}'
        ) from exc
    if 500 <= status_code < 600:
        _record_rss_failure('server_error', proxy_ip, proxy_port, pf)
        raise RuntimeError(
            f'Server error fetching RSS feed: {rss_url}'
        ) from exc
    raise exc


# Connection-establishment failures after which the pooled feed
# client for the proxy is replaced. Read timeouts are excluded: they
# are common on healthy connections and recycling would discard
# working keep-alive tunnels.
_POOL_RETIRING_ERRORS: tuple[type[Exception], ...] = (
    httpx.PoolTimeout,
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.ProxyError,
)


async def fetch_rss(
    rss_url: str,
    channel_handle: str,
    proxy: str | None = None,
) -> list[YouTubeVideo] | None:
    '''
    Fetches and parses the YouTube RSS feed for a channel.

    :param rss_url: The URL of the YouTube RSS feed.
    :param channel_handle: Canonical channel handle (typically from
        the creator map, falling back to the queue's stored handle)
        to stamp onto every YouTubeVideo parsed from the feed.
    :param proxy: Optional proxy URL for the HTTP request. When
        supplied, the RSS limiter bucket for that same proxy is
        acquired so all YouTube calls for the channel stay on one
        outbound identity.
    :returns: A list of YouTubeVideo instances populated from the RSS feed.
    :raises: httpx.HTTPStatusError on non-2xx HTTP responses.
    :raises: httpx.RequestError on network-level failures.
    '''

    scrape_start: float = monotonic()
    # Times the fetch without the rate-limiter wait, for
    # METRIC_SCRAPE_DURATION and METRIC_RSS_FETCH_DURATION.
    scrape_timer: ScrapeTimer = ScrapeTimer.start()
    # Tracked for METRIC_RSS_FETCH_DURATION (set in the finally
    # block below). The proxy is acquired inside the outer try
    # so these are initialised conservatively in case acquisition
    # or proxy_ip parsing itself raises.
    fetch_status: str = 'setup_failed'
    proxy_port: str | None = None
    try:
        extra: dict[str, object] = {'rss_url': rss_url}

        logging.debug('Fetching RSS feed', extra=extra)
        proxy = (
            await YouTubeRateLimiter.get().acquire(
                YouTubeCallType.RSS, proxy=proxy,
            )
        )
        try:
            proxy_ip: str | None = _extract_proxy_ip(proxy) if proxy else None
            proxy_port = _extract_proxy_port(proxy) if proxy else None
        except ValueError as exc:
            logging.warning(
                'Failed to parse proxy URL to get proxy_ip for metrics '
                'labeling',
                exc=exc,
                extra={
                    'proxy_ip': 'invalid',
                    'proxy_port': 'invalid',
                },
            )
            proxy_ip = None
        proxy_network: str = proxy_network_for(proxy_ip)
        extra['proxy_ip'] = proxy_ip or 'none'
        extra['proxy_port'] = proxy_port or 'none'
        extra['proxy_network'] = proxy_network
        pfl: str = proxy_file_label(proxy or '')
        try:
            http: httpx.AsyncClient = (
                borrow_pooled_httpx_client_for_entry(proxy)
            )
            try:
                # Stagger the first CONNECT tunnel from this worker
                # to *proxy* by a random 0-3s. Cold-start
                # coincidence across N worker processes was the
                # dominant timeout_connect source.
                await jitter_pool_warmup(proxy)
                response: Response = await http.get(
                    rss_url,
                    headers=_rss_browser_headers(),
                    cookies=_rss_browser_cookies(proxy),
                    timeout=httpx.Timeout(
                        HTTP_REQUEST_TIMEOUT,
                        connect=HTTP_CONNECT_TIMEOUT,
                    ),
                    extensions={
                        'trace': make_rss_phase_trace(
                            proxy_file=pfl,
                        ),
                    },
                )
            except _POOL_RETIRING_ERRORS as exc:
                # A failed proxy tunnel can stay in the pool; once
                # enough pile up every fetch raises PoolTimeout.
                await retire_pooled_httpx_client(proxy, expected=http)
                await YouTubeRateLimiter.get().report_proxy_result(
                    proxy, False, exc,
                )
                raise
            finally:
                await release_pooled_httpx_client(http)
            # Any HTTP response (even a 404) proves the proxy works.
            await YouTubeRateLimiter.get().report_proxy_result(proxy, True)
            response.raise_for_status()
            duration: float = monotonic() - scrape_start
            data: str = response.text
            logging.debug(
                'Fetched RSS feed successfully',
                extra=extra | {
                    'duration': duration,
                    'status_code': getattr(response, 'status_code', None),
                },
            )
            YouTubeRateLimiter.get().report_rss_success(proxy)
        except httpx.HTTPStatusError as exc:
            duration = monotonic() - scrape_start
            status_code: int = exc.response.status_code
            if status_code == 404:
                fetch_status = 'not_found'
            elif 500 <= status_code < 600:
                fetch_status = 'server_error'
            else:
                fetch_status = f'http_{status_code}'
            _handle_http_status_error(
                exc, rss_url, proxy, proxy_ip,
                extra | {'duration': duration},
            )
        except httpx.TimeoutException as exc:
            duration = monotonic() - scrape_start
            # Split connect vs read so SYN-drop pressure (the
            # dominant signal in production) is visible in
            # Prometheus instead of bundled into a single
            # ``timeout`` reason.
            if isinstance(exc, httpx.ConnectTimeout):
                timeout_kind: str = 'timeout_connect'
                YouTubeRateLimiter.get().report_rss_timeout(proxy)
            elif isinstance(exc, httpx.ReadTimeout):
                timeout_kind = 'timeout_read'
            elif isinstance(exc, httpx.PoolTimeout):
                timeout_kind = 'timeout_pool'
            else:
                timeout_kind = 'timeout_other'
            fetch_status = timeout_kind
            _record_rss_failure(
                timeout_kind, proxy_ip, proxy_port, pfl,
            )
            logging.debug(
                'Timeout fetching RSS feed',
                exc=exc,
                extra=extra | {
                    'timeout_kind': timeout_kind,
                    'duration': duration,
                },
            )
            raise
        except (httpx.NetworkError, httpx.ProxyError) as exc:
            duration = monotonic() - scrape_start
            cause: BaseException | None = (
                exc.__cause__ or exc.__context__
            )
            if (
                isinstance(cause, OSError)
                and cause.errno == errno.EADDRNOTAVAIL
            ):
                fetch_status = 'bind_failed'
                _record_rss_failure(
                    'bind_failed', proxy_ip, proxy_port, pfl,
                )
                logging.warning(
                    'Local IP not bound on this host',
                    exc=exc, extra=extra | {'duration': duration},
                )
            else:
                fetch_status = 'network'
                _record_rss_failure(
                    'network', proxy_ip, proxy_port, pfl,
                )
                logging.debug(
                    'Network error fetching RSS feed',
                    exc=exc, extra=extra | {'duration': duration},
                )
            raise
        except Exception as exc:
            duration = monotonic() - scrape_start
            fetch_status = 'unknown'
            _record_rss_failure(
                'unknown', proxy_ip, proxy_port, pfl,
            )
            logging.debug(
                'Getting RSS data failed',
                exc=exc,
                extra=extra | {'duration': duration},
            )
            raise

        if not data:
            duration = monotonic() - scrape_start
            fetch_status = 'no_data'
            _record_rss_failure(
                'no_data', proxy_ip, proxy_port, pfl,
            )
            logging.warning(
                'No data received from RSS feed',
                extra=extra | {'duration': duration},
            )
            raise RuntimeError(
                f'No data received from RSS feed {rss_url}'
            )

        METRIC_RSS_DOWNLOADED.labels(
            platform='youtube',
            scraper='rss_scraper',
            entity='rss_feed',
            api='rss',
            worker_id=get_worker_id(),
            proxy_ip=proxy_ip or 'none',
            proxy_port=proxy_port or 'none',
            proxy_file=pfl,
            channel_status='none',
        ).inc()

        feed: untangle.Element = untangle.parse(data)
        raw_entries: list | object = getattr(feed.feed, 'entry', [])
        if not isinstance(raw_entries, list):
            raw_entries = [raw_entries]

        videos: list[YouTubeVideo] = []
        for entry in raw_entries:
            try:
                video: YouTubeVideo = YouTubeVideo.from_rss_entry(
                    entry,
                    channel_handle=channel_handle,
                )
                videos.append(video)
            except AttributeError as exc:
                logging.warning(
                    'Skipping malformed RSS entry', exc=exc, extra=extra
                )

        fetch_status = 'success'
        observe_scrape(
            scrape_timer,
            platform='youtube',
            scraper='rss_scraper',
            entity='rss_feed',
            api='rss',
            outcome='success',
        )
        return videos
    except Exception:
        observe_scrape(
            scrape_timer,
            platform='youtube',
            scraper='rss_scraper',
            entity='rss_feed',
            api='rss',
            outcome='failure',
        )
        raise
    finally:
        METRIC_RSS_FETCH_DURATION.labels(
            platform='youtube',
            scraper='rss_scraper',
            worker_id=get_worker_id(),
            status=fetch_status,
        ).observe(scrape_timer.active())


async def check_video_exists(
    client: ExchangeClient, settings: RssSettings, video_id: str,
    gate: asyncio.Semaphore | None = None,
) -> bool:
    '''
    Checks whether a video is already stored in Scrape Exchange.

    :param client: The authenticated Scrape Exchange API client.
    :param settings: Worker settings.
    :param video_id: The YouTube video ID to look up.
    :returns: True if the video is already stored, False if not found.
    :raises: RuntimeError on unexpected API response status codes.
    '''

    if gate is None:
        return await exchange_video_exists(
            client, settings.exchange_url, video_id,
        )
    async with gate:
        return await exchange_video_exists(
            client, settings.exchange_url, video_id,
        )


MSG_PROCESSED_VIDEOS: str = 'Processed videos for channel'


async def _fetch_rss_safe(
    rss_url: str,
    channel_handle: str,
    proxy: str | None = None,
) -> list[YouTubeVideo] | None | Exception:
    '''
    Wrapper around :func:`fetch_rss` that captures
    exceptions so the result can be used inside
    ``asyncio.gather`` without aborting sibling tasks.
    '''
    try:
        return await fetch_rss(
            rss_url,
            channel_handle=channel_handle,
            proxy=proxy,
        )
    except Exception as exc:
        return exc


async def _queue_video_for_scrape(
    video: YouTubeVideo,
    channel_handle: str,
    video_queue: VideoScrapeQueue,
    *,
    priority: bool = False,
) -> str | None:
    '''
    Enqueue a video id onto the Redis-backed video scrape queue so
    the video scraper picks it up. Returns the video id on success,
    ``None`` on failure.

    :param channel_handle: Display name of the channel, used only
        for logging.
    :param video_queue: Redis-backed scrape queue the video scraper
        consumes from.
    :param priority: Put a newly seen video in the queue's priority
        lane instead of behind the backlog.
    '''

    video_id: str = str(video.video_id)
    extra: dict[str, str] = {
        'video_id': video_id,
        'channel_handle': channel_handle,
    }
    try:
        video_channel_id: str | None = (
            video.channel_id if isinstance(video.channel_id, str)
            and video.channel_id else None
        )
        video_channel_handle: str | None = (
            video.channel_handle
            if isinstance(video.channel_handle, str)
            and video.channel_handle else channel_handle
        )
        video_channel_url: str | None = (
            video.channel_url if isinstance(video.channel_url, str)
            and video.channel_url else None
        )
        video_channel_is_verified: bool | None = (
            video.channel_is_verified
            if isinstance(video.channel_is_verified, bool) else None
        )
        added: bool = await video_queue.enqueue(
            video_id,
            source='rss',
            channel_id=video_channel_id,
            channel_handle=video_channel_handle,
            channel_url=video_channel_url,
            channel_is_verified=video_channel_is_verified,
            priority=priority,
        )
    except Exception as exc:
        logging.warning(
            'Failed to enqueue video for scrape, '
            'skipping video',
            exc=exc, extra=extra,
        )
        return None

    if added:
        # enqueue() is True only for IDs the queue has never seen in
        # any state, so this counts newly discovered videos.
        METRIC_SCRAPE_QUEUE_ENQUEUES.labels(
            platform='youtube', scraper='rss_scraper',
            entity='video', source='rss',
        ).inc()

    logging.debug(
        'Queued video-id request for video scraper',
        extra=extra,
    )
    return video_id


def _get_rss_circuit_breaker(
    settings: 'RssSettings',
) -> RssCircuitBreaker:
    '''Process-wide singleton breaker, parameterised from settings.

    Pulled out as a function so the unit suite can monkey-patch
    it to inject a stub.
    '''
    return RssCircuitBreaker.get(
        redis_dsn=settings.redis_dsn,
        state_dir=settings.rate_limiter_state_dir,
        fail_threshold=settings.rss_circuit_fail_threshold,
        window_size=settings.rss_circuit_window_size,
        initial_open_seconds=(
            settings.rss_circuit_initial_open_seconds
        ),
        max_open_seconds=settings.rss_circuit_max_open_seconds,
        impaired_reopen_threshold=(
            settings.rss_circuit_impaired_reopen_threshold
        ),
        recovery_threshold=(
            settings.rss_circuit_recovery_threshold
        ),
        wait_jitter_seconds=(
            settings.rss_circuit_wait_jitter_seconds
        ),
    )


_CIRCUIT_STATES: tuple[str, ...] = (
    'closed-regular', 'open-regular',
    'closed-impaired', 'open-impaired',
)


async def _publish_circuit_gauges_once(
    breaker: RssCircuitBreaker,
) -> None:
    state = await breaker._backend.read_state()
    is_open_str: str = 'open' if state.is_open else 'closed'
    label: str = f'{is_open_str}-{state.mode}'
    for s in _CIRCUIT_STATES:
        METRIC_RSS_CIRCUIT_STATE.labels(
            platform='youtube', state=s,
        ).set(1.0 if s == label else 0.0)
    METRIC_RSS_CIRCUIT_OPEN_SECONDS.labels(
        platform='youtube',
    ).set(float(state.current_cooldown_s))


async def _circuit_gauge_reaper(
    settings: 'RssSettings',
    poll_interval_seconds: float = 5.0,
) -> None:
    '''Poll the breaker's state and publish the state gauge.

    Only WORKER_ID=='1' runs this so each host has one publisher.
    '''
    if get_worker_id() != '1':
        return
    breaker: RssCircuitBreaker = _get_rss_circuit_breaker(
        settings,
    )
    while True:
        try:
            await _publish_circuit_gauges_once(breaker)
        except Exception as exc:
            logging.warning(
                'Circuit gauge reaper failed', exc=exc,
            )
        await asyncio.sleep(poll_interval_seconds)


RSS_OBSERVATION_TTL_SECONDS: int = 604800


def _rescrape_floor(settings: RssSettings) -> int:
    '''The configured subscriber floor, or 0 when disabled.'''
    value: object = getattr(
        settings, 'youtube_rescrape_min_subscribers', 0,
    )
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return value if value > 0 else 0


@dataclass(frozen=True)
class RssHistory:
    '''Subscriber evidence read once for a claimed channel.'''

    channel_count: int | None
    observed_count: int | None
    tier_count: int | None
    unavailable: bool = False
    previously_scraped: bool = False


def rss_observation_key(rollout: str, channel_id: str) -> str:
    '''Per-channel key holding an RSS-only observed subscriber count.'''
    return f'youtube:rss:rescrape:{rollout}:{channel_id}'


async def _load_rss_history(
    creator_queue: CreatorQueue,
    reader: ChannelStateReader | None,
    settings: RssSettings,
    channel_id: str,
) -> RssHistory:
    '''Read channel history and, when it lacks a count, the RSS-only
    observation in one place. A failed required state read returns
    ``unavailable``; a failed optional observation read is ignored.'''
    history_fields: tuple[str, ...] = (
        'state', 'successful_scrapes', 'last_attempt_at',
        'subscriber_count',
    )
    meta: dict[str, str | None] | None = None
    if reader is not None:
        try:
            found: dict[str, dict[str, str | None] | None] = (
                await reader.lookup([channel_id], history_fields)
            )
            meta = found.get(channel_id)
        except Exception as exc:  # noqa: BLE001 - required read failed
            logging.warning(
                'Channel state unavailable; leaving claim for recovery',
                exc_info=exc, extra={'channel_id': channel_id},
            )
            record_rescrape_outcome('rss_scraper', 'lookup_error')
            return RssHistory(
                channel_count=None, observed_count=None,
                tier_count=None, unavailable=True,
            )
    channel_count: int | None = historical_subscribers(
        meta, allow_parked=True,
    )
    observed_count: int | None = None
    if channel_count is None:
        redis: Any = getattr(creator_queue, 'redis_client', None)
        if redis is not None:
            key: str = rss_observation_key(
                settings.youtube_rescrape_rollout, channel_id,
            )
            try:
                raw: Any = await redis.get(key)
            except Exception as exc:  # noqa: BLE001 - optional lookup
                logging.warning(
                    'Could not read RSS subscriber observation',
                    extra={
                        'channel_id': channel_id, 'error': str(exc),
                    },
                )
                record_rescrape_outcome(
                    'rss_scraper', 'observation_lookup_error',
                )
                raw = None
            value: int | None = parse_count(raw)
            if value is not None and value > 0:
                observed_count = value
    tier_count: int | None = (
        channel_count if channel_count is not None else observed_count
    )
    return RssHistory(
        channel_count=channel_count,
        observed_count=observed_count,
        tier_count=tier_count,
        previously_scraped=has_scrape_history(meta, allow_parked=True),
        unavailable=False,
    )


async def _remember_rss_observation(
    creator_queue: CreatorQueue,
    settings: RssSettings,
    channel_id: str,
    parsed_count: int,
    history: RssHistory | None,
) -> None:
    '''Persist a positive RSS-parsed count for RSS-only channels.'''
    if _rescrape_floor(settings) <= 0:
        return
    if history is None or history.channel_count is not None:
        return
    if parsed_count <= 0:
        return
    redis: Any = getattr(creator_queue, 'redis_client', None)
    if redis is None:
        return
    key: str = rss_observation_key(
        settings.youtube_rescrape_rollout, channel_id,
    )
    try:
        await redis.set(
            key, str(parsed_count), ex=RSS_OBSERVATION_TTL_SECONDS,
        )
    except Exception as exc:  # noqa: BLE001 - poll still succeeded
        logging.warning(
            'Could not store RSS subscriber observation',
            extra={'channel_id': channel_id, 'error': str(exc)},
        )
        record_rescrape_outcome('rss_scraper', 'observation_write_error')


async def _tier_subscriber_count(
    creator_queue: CreatorQueue, channel_id: str, sub_count: int | None,
    reader: ChannelStateReader | None = None,
    history: RssHistory | None = None,
) -> int | None:
    '''
    The subscriber count that sets the RSS tier of a channel after a
    successful poll, or ``None`` when the channel state could not be
    read and the channel must keep its current tier.

    Many channels show no subscriber count on their page. Leaving such
    a channel in its tier would keep it in tier 1 forever, because a
    channel of unknown size starts in tier 1 to be polled quickly; the
    hourly polls of those channels then starve every other tier. So
    when the page shows no count, use the last count the channel
    scraper recorded, so a one-off parse miss does not demote a known
    channel. Without one, return 0, which puts the channel in the
    lowest tier.

    :param creator_queue: the RSS queue; with a Redis queue and no
        explicit *reader*, its own client is used for the lookup
    :param channel_id: the YouTube channel ID
    :param sub_count: the count parsed from this poll, or None
    :param reader: the channel state reader for the configured backend
    :param history: evidence already read for this claim, avoiding a
        second state lookup
    :returns: the count to pass to ``update_tier``, or None when the
        channel state is unavailable and the tier must not change
    '''

    source: str = 'parsed'
    count: int | None = sub_count
    if count is None and history is not None:
        if history.unavailable:
            return None
        if history.tier_count is not None:
            count = history.tier_count
            source = 'last_known'
        else:
            count = 0
            source = 'lowest_tier'
        METRIC_RSS_TIER_COUNT_SOURCE.labels(
            platform='youtube', scraper='rss_scraper', source=source,
        ).inc()
        return count
    if count is None:
        active: ChannelStateReader | None = reader
        if active is None and isinstance(
            creator_queue, RedisCreatorQueue,
        ):
            active = RedisChannelStateReader(creator_queue.redis_client)
        if active is not None:
            try:
                counts: tuple[int | None, int | None] | None = (
                    await lookup_channel_counts(active, channel_id)
                )
            except ChannelStateUnavailable as exc:
                logging.warning(
                    'Channel state unavailable; keeping the current '
                    'RSS tier',
                    exc_info=exc, extra={'channel_id': channel_id},
                )
                METRIC_RSS_TIER_COUNT_SOURCE.labels(
                    platform='youtube', scraper='rss_scraper',
                    source='unavailable',
                ).inc()
                return None
            except Exception as exc:
                logging.debug(
                    'Could not look up the last known subscriber count',
                    exc=exc, extra={'channel_id': channel_id},
                )
                counts = None
            if counts is not None and counts[0] is not None:
                count = counts[0]
                source = 'last_known'
    if count is None:
        count = 0
        source = 'lowest_tier'
    METRIC_RSS_TIER_COUNT_SOURCE.labels(
        platform='youtube', scraper='rss_scraper', source=source,
    ).inc()
    return count


async def process_channel(
    channel_handle: str, channel_id: str, client: ExchangeClient,
    creator_queue: CreatorQueue, settings: RssSettings,
    creator_map_backend: CreatorMap,
    name_map_backend: NameMap,
    channel_validator: SchemaValidator,
    tier: int,
    video_queue: VideoScrapeQueue,
    reader: ChannelStateReader | None = None,
    history: RssHistory | None = None,
) -> bool | None:
    '''
    Fetches the RSS feed for one channel and checks or stores each video.

    Returns ``True`` on success, ``False`` on transient failure (the
    channel stays in the queue for retry), or ``None`` when the
    channel should be permanently removed from the queue (e.g.
    too many consecutive no-feed failures).

    Raises on RSS fetch failure or if any video could not be stored, so
    the worker loop can schedule a retry for the whole channel.

    :param channel_handle: Human-readable channel name (for logging).
    :param channel_id: YouTube channel ID.
    :param client: The authenticated Scrape Exchange API client.
    :param creator_queue: Queue backend (file or Redis).
    :param settings: Worker settings.
    :param tier: Priority tier the channel was claimed from; used
        as a Prometheus label on the
        ``channel_seconds_since_last_processed`` gauge.
    :returns: bool if the channel should be scheduled again
    :raises: httpx.HTTPError if the RSS feed cannot be retrieved.
    :raises: RuntimeError if one or more videos could not be stored.
    '''

    proxy: str | None = YouTubeRateLimiter.get().select_proxy(
        YouTubeCallType.BROWSE
    )
    proxy_ip: str = _extract_proxy_ip(proxy) if proxy else 'none'
    proxy_port: str = _extract_proxy_port(proxy) if proxy else 'none'
    extra: dict[str, str] = {
        'channel_handle': channel_handle,
        'channel_id': channel_id,
        'proxy_ip': proxy_ip,
        'proxy_port': proxy_port,
    }
    if channel_id in CHANNEL_LAST_CHECKED:
        elapsed: float = monotonic() - CHANNEL_LAST_CHECKED[channel_id]
        METRIC_CHANNEL_SECONDS_SINCE_LAST_PROCESSED.labels(
            platform='youtube',
            scraper='rss_scraper',
            tier=str(tier),
            worker_id=get_worker_id(),
        ).set(elapsed)
        logging.debug(
            'Processing channel', extra=extra | {'elapsed': elapsed},
        )
    else:
        logging.debug(
            'First time processing channel', extra=extra,
        )

    rss_url: str = YOUTUBE_RSS_URL.format(channel_id=channel_id)
    extra['rss_url'] = rss_url

    # Store failures in the no-feeds store to avoid repeatedly
    # hitting the same missing feed
    no_feed_entry: tuple[str, str, int] | None = (
        await creator_queue.get_no_feeds(channel_id)
    )
    fail_count: int = 0
    if no_feed_entry is not None:
        _: str
        rss_url, _, fail_count = no_feed_entry
        threshold: int = settings.rss_max_no_feed_failures
        if await creator_queue.has_had_feed(channel_id):
            threshold = (
                settings.rss_max_no_feed_failures_had_feed
            )
        if fail_count >= threshold:
            logging.debug(
                'Channel has exceeded no-feed failure '
                'threshold, removing from queue',
                extra=extra | {
                    'fail_count': fail_count,
                    'threshold': threshold,
                },
            )
            METRIC_NO_FEED_LIMIT_HIT.labels(
                platform='youtube',
                scraper='rss_scraper',
                worker_id=get_worker_id(),
                limit='all',
            ).inc()
            return None
        logging.debug(
            'Channel had missing RSS feed',
            extra=extra | {
                'fail_count': fail_count,
                'threshold': threshold,
            },
        )

    CHANNEL_LAST_CHECKED[channel_id] = monotonic()

    # Resolve the canonical channel handle from the creator
    # map so fetch_rss can stamp it onto every YouTubeVideo
    # it parses. If the channel is not yet mapped, fall back
    # to the queue's stored handle
    mapped_handle: str | None = (
        await creator_map_backend.get(channel_id)
    )
    rss_channel_handle: str = mapped_handle or channel_handle

    # --- Phase 1: channel update + RSS fetch in parallel ---
    # Each branch is wrapped in ``_timed`` independently so the
    # phase histogram can attribute the cost of update_channel
    # (an InnerTube call) separately from the RSS feed fetch
    # (an HTTP GET to /feeds/videos.xml). Both run concurrently
    # via asyncio.gather; the wall-clock duration of the gather
    # is dominated by the slower of the two.
    breaker: RssCircuitBreaker = _get_rss_circuit_breaker(
        settings,
    )
    wait_seconds: float = await breaker.acquire()
    METRIC_RSS_CIRCUIT_WAIT_SECONDS.labels(
        platform='youtube',
    ).observe(wait_seconds)

    update_result: tuple[bool, int | None, str | None, bool]
    rss_result: list[YouTubeVideo] | None | Exception
    update_result, rss_result = await asyncio.gather(
        _timed(
            'update_channel',
            update_channel(
                channel_handle, channel_id,
                creator_map_backend, name_map_backend,
                channel_validator, proxy,
                settings=settings,
            ),
        ),
        _timed(
            'fetch_rss',
            _fetch_rss_safe(
                rss_url,
                channel_handle=rss_channel_handle,
                proxy=proxy,
            ),
        ),
    )
    update_ok: bool = update_result[0]
    # None when InnerTube did not expose a subscriber count.
    sub_count: int | None = update_result[1]
    resolved_handle: str | None = update_result[2]
    # True when the lite record's title marks the channel as a topic
    # channel, which exempts it from the privacy limits.
    is_topic: bool = update_result[3]

    if not update_ok:
        # Leave the tier unchanged — don't overwrite a
        # known subscriber count with 0 just because
        # InnerTube failed this time.
        await creator_queue.set_no_feeds(
            channel_id, rss_url, channel_handle, 1,
        )
        return False
    if sub_count is not None:
        await _remember_rss_observation(
            creator_queue, settings, channel_id, sub_count, history,
        )
    tier_count: int | None = await _tier_subscriber_count(
        creator_queue, channel_id, sub_count, reader, history=history,
    )
    if tier_count is not None:
        await creator_queue.update_tier(channel_id, tier_count)

    # Bind had_feed once; used by both error and success paths.
    had_feed: bool = await creator_queue.has_had_feed(channel_id)

    # Handle RSS fetch errors.
    if isinstance(rss_result, RuntimeError):
        # 5xx: unchanged behavior — log, no fail-count bump,
        # no breaker.
        logging.debug(
            'Server error fetching RSS feed',
            extra=extra | {'error': str(rss_result)},
        )
        return True

    if isinstance(rss_result, ValueError):
        # HTTP 404: report to the circuit breaker.
        report: CircuitReport = await breaker.report(
            channel_id=channel_id,
            has_had_feed=had_feed,
            was_not_found=True,
        )
        if report.transition is not None:
            METRIC_RSS_CIRCUIT_TRANSITIONS.labels(
                platform='youtube',
                from_state=report.transition.from_state,
                to_state=report.transition.to_state,
            ).inc()
        for rollback_cid in report.rollback_channel_ids:
            await creator_queue.rollback_no_feeds(rollback_cid)
        logging.debug(
            'Failed to fetch RSS feed for channel',
            exc=rss_result,
            extra=extra | {'error': str(rss_result)},
        )
        if not report.suppress_channel_failure:
            await creator_queue.set_no_feeds(
                channel_id, rss_url, channel_handle, 1,
            )
        return False

    if isinstance(rss_result, Exception):
        # Network/timeout or other unexpected error: no
        # breaker, no suppress logic — preserve pre-breaker
        # behavior.
        logging.debug(
            'Failed to fetch RSS feed for channel',
            exc=rss_result,
            extra=extra | {'error': str(rss_result)},
        )
        await creator_queue.set_no_feeds(
            channel_id, rss_url, channel_handle, 1,
        )
        return False

    videos: list[YouTubeVideo] | None = rss_result
    if not isinstance(videos, list):
        logging.debug(MSG_NO_RSS_FEED, extra=extra)
        await creator_queue.set_no_feeds(
            channel_id, rss_url, channel_handle, 1
        )
        return False

    await creator_queue.mark_had_feed(channel_id)
    success_report: CircuitReport = await breaker.report(
        channel_id=channel_id,
        has_had_feed=had_feed,
        was_not_found=False,
    )
    if success_report.transition is not None:
        METRIC_RSS_CIRCUIT_TRANSITIONS.labels(
            platform='youtube',
            from_state=success_report.transition.from_state,
            to_state=success_report.transition.to_state,
        ).inc()

    no_feed_entry = await creator_queue.get_no_feeds(channel_id)
    if no_feed_entry is not None:
        await creator_queue.clear_no_feeds(channel_id)

    if not videos:
        logging.debug(
            'No videos found in RSS feed for channel', extra=extra
        )
        return True

    logging.debug(
        'Videos found in RSS feed',
        extra=extra | {'video_count': len(videos)},
    )

    # --- Phase 2: check existence in Redis, then on
    #     scrape.exchange. Redis is the source of truth: local
    #     files are not consulted, as per-video exists() calls
    #     flood the kernel dentry cache with negative entries.
    candidates: list[YouTubeVideo] = []
    age_failures: int = 0
    for video in videos:
        if not video:
            continue
        if is_too_old(video.published_timestamp, settings.video_publish_cutoff):
            try:
                await mark_too_old(
                    str(video.video_id), video.published_timestamp,
                    queue=video_queue,
                    redis=getattr(creator_map_backend, 'redis_client', None),
                )
            except TooOldPersistenceError as exc:
                age_failures += 1
                logging.getLogger(__name__).warning(
                    'Could not record old RSS video; retrying channel later',
                    extra={'video_id': str(video.video_id), 'error': str(exc)},
                )
            continue
        candidates.append(video)
    videos_existing: int = 0

    if not candidates:
        logging.info(
            MSG_PROCESSED_VIDEOS,
            extra=extra | {
                'videos_uploaded': 0,
                'videos_existing': videos_existing,
                'videos_failed': 0,
                'video_count': len(videos),
            },
        )
        return age_failures == 0

    # Batch-check existence concurrently. The whole gather
    # is timed under ``check_existence`` — when there are many
    # candidates the slowest exchange API call dominates, which
    # is the right thing to measure for capacity planning.
    #
    # Redis-first: videos the fleet already uploaded (uploaded
    # set) are on the exchange, and videos the scrape queue
    # already tracks (queued or terminal meta) cannot be —
    # uploads delete the queue record on completion. Neither
    # needs an existence GET.
    redis_uploaded: set[str] = set()
    redis_tracked: set[str] = set()
    redis_tracked_videos: list[YouTubeVideo] = []
    precheck_ok: bool = False
    try:
        candidate_ids: list[str] = [
            str(v.video_id) for v in candidates
        ]
        uploaded_flags: dict[str, bool] = await video_queue.done_many(
            candidate_ids,
            api_fallback=False,
        )
        queue_states: dict = await video_queue.get_states(
            candidate_ids,
        )
        redis_uploaded = {
            video_id
            for video_id, flag in uploaded_flags.items()
            if flag
        }
        redis_tracked = {
            video_id
            for video_id, state in queue_states.items()
            if state is not None
        }
        precheck_ok = True
    except Exception as exc:
        logging.debug(
            'Redis existence pre-check failed; checking '
            'scrape.exchange for all candidates',
            exc_info=exc, extra=extra,
        )
    to_check: list[YouTubeVideo] = []
    for video in candidates:
        video_id_str: str = str(video.video_id)
        if video_id_str in redis_uploaded:
            logging.debug(
                'Video already uploaded per Redis, skipping',
                extra=extra | {'video_id': video.video_id},
            )
            videos_existing += 1
        elif video_id_str in redis_tracked:
            # Already in the scrape queue: not on the exchange,
            # and the queue enqueue below dedupes. No GET needed.
            redis_tracked_videos.append(video)
        else:
            to_check.append(video)
    candidates = to_check

    # When the backlog server records every upload, an ID it has
    # never seen is not on scrape.exchange: no GET needed. Only if
    # the lookup above answered; otherwise fall back to the GETs.
    # ``is True`` keeps a test double's auto-attribute from counting.
    if (
        candidates
        and precheck_ok
        and video_queue.knows_every_upload is True
    ):
        logging.debug(
            'Videos unknown to the backlog server, treating as new',
            extra=extra | {'video_count': len(candidates)},
        )
        redis_tracked_videos.extend(candidates)
        candidates = []

    exist_started: float = monotonic()
    existence_gate: asyncio.Semaphore = (
        _get_exchange_existence_semaphore(settings)
    )
    exist_results: list[bool | Exception] = (
        await asyncio.gather(
            *[
                check_video_exists(
                    client, settings, v.video_id,
                    gate=existence_gate,
                )
                for v in candidates
            ],
            return_exceptions=True,
        )
    )
    _observe_phase('check_existence', exist_started)

    new_videos: list[YouTubeVideo] = []
    for video, exists in zip(
        candidates, exist_results,
    ):
        extra['video_id'] = video.video_id
        extra['title'] = video.title
        if isinstance(exists, Exception):
            logging.warning(
                'Failed to check video existence on '
                'scrape.exchange, will upload anyway',
                exc=exists, extra=extra,
            )
            new_videos.append(video)
        elif exists:
            logging.debug('Video already on scrape.exchange', extra=extra)
            videos_existing += 1
            # Self-healing: the queue answers this ID from now on.
            await video_queue.mark_uploaded([str(video.video_id)])
        else:
            new_videos.append(video)

    # Redis-tracked videos skip the existence GET entirely and
    # rejoin the queue phase here; their enqueue dedupes against
    # the existing queue record.
    new_videos.extend(redis_tracked_videos)

    if not new_videos:
        logging.info(
            MSG_PROCESSED_VIDEOS,
            extra=extra | {
                'videos_uploaded': 0,
                'videos_existing': videos_existing,
                'videos_failed': 0,
                'video_count': len(videos),
            },
        )
        return age_failures == 0

    if _rss_channel_is_tiny(sub_count, settings, topic=is_topic):
        VIDEOS_SKIPPED_MIN_SUBSCRIBERS.labels(
            scraper='rss_scraper',
        ).inc(len(new_videos))
        logging.info(
            MSG_PROCESSED_VIDEOS,
            extra=extra | {
                'videos_uploaded': 0,
                'videos_existing': videos_existing,
                'videos_failed': 0,
                'videos_skipped_min_subscribers': len(new_videos),
                'subscriber_count': sub_count,
                'video_count': len(videos),
            },
        )
        return age_failures == 0

    # --- Phase 3: queue new videos for the video scraper ---
    # update_ok was True above, so resolved_handle is set; assert for
    # the type-checker.
    assert resolved_handle is not None
    queue_started: float = monotonic()
    queue_results: list[str | None | Exception] = (
        await asyncio.gather(
            *[
                _queue_video_for_scrape(
                    video, channel_handle, video_queue,
                    priority=settings.rss_priority_enqueue,
                )
                for video in new_videos
            ],
            return_exceptions=True,
        )
    )
    _observe_phase('queue_videos', queue_started)

    videos_queued: int = 0
    videos_failed: int = 0
    for video, result in zip(
        new_videos, queue_results,
    ):
        if isinstance(result, Exception):
            log_failure(
                logging.getLogger(), result,
                'Failed to process video',
                exc=result, extra=extra
            )
            videos_failed += 1
        elif result is None:
            videos_failed += 1
        else:
            videos_queued += 1

    missed: int = (
        len(new_videos) - videos_queued - videos_failed
    )
    logging.info(
        MSG_PROCESSED_VIDEOS, extra={
            'channel_handle': channel_handle,
            'videos_queued': videos_queued,
            'videos_existing': videos_existing,
            'videos_failed': videos_failed,
            'video_count': len(videos),
        },
    )
    if missed > 0:
        raise RuntimeError(
            f'{missed} out of {len(videos)} videos '
            f'for channel {channel_handle!r} could not '
            f'be processed'
        )

    videos = []
    return age_failures == 0


async def _ensure_priority_directory(
    settings: RssSettings,
) -> None:
    '''Create the channel priority directory if missing
    and verify it is writable. Called once at RSS scraper
    startup before any worker loop runs so a
    misconfigured mount surfaces immediately.

    :raises OSError: directory cannot be created or a
        temp-file write fails. Propagated so the
        supervisor exits non-zero and operators see the
        failure in container logs.
    '''
    path: str = settings.channel_priority_directory_path
    os.makedirs(path, exist_ok=True)
    probe: Path = (
        Path(path) / f'.write_probe.{os.getpid()}'
    )
    try:
        await asyncio.to_thread(
            probe.write_bytes, b'ok',
        )
    finally:
        try:
            await asyncio.to_thread(probe.unlink)
        except FileNotFoundError:
            pass


def _rss_channel_is_tiny(
    subscriber_count: int | None, settings: RssSettings,
    topic: bool = False,
) -> bool:
    '''True when this poll's subscriber count puts the channel below
    ``CHANNEL_MIN_SUBSCRIBERS``; an unknown count counts as below it.
    The RSS scraper rarely sees a view count, so only the subscriber
    count is used here. A topic channel (*topic*) is never tiny: topic
    channels are exempt from the privacy limits.'''
    if topic:
        return False
    return classify_channel_size(
        subscriber_count, None,
        min_subscribers=settings.channel_min_subscribers,
        privacy_subscribers=0,
        views_per_subscriber=1,
    ) is ChannelSize.TINY


def _apply_rss_privacy_limits(
    record_dict: dict, settings: RssSettings,
) -> str:
    '''Apply the privacy limits to an RSS lite channel record. Returns
    the marker suffix to write it with: ``.low_subs`` for a tiny
    channel (kept on disk, never uploaded), ``''`` otherwise. A small
    channel's description is masked in place. The decision is per
    poll; end states are left to the channel scraper.

    A record whose title is a topic channel's title is exempt: it is
    written unmasked with no marker suffix.'''
    if is_topic_channel_title(record_dict.get('title')):
        return ''
    size: ChannelSize = classify_for_settings(
        record_dict.get('subscriber_count'),
        record_dict.get('view_count'),
        settings,
    )
    if size is ChannelSize.TINY:
        return LOW_SUBS_SUFFIX
    if size is ChannelSize.SMALL:
        mask_channel_record(record_dict, allowed_domains(settings))
    return ''


async def _write_channel(
    record_dict: dict, settings: RssSettings,
    marker_suffix: str = '', *, scraped_at: datetime,
) -> None:
    '''Persist the RSS-derived channel-stat record under
    ``settings.channel_data_directory`` as
    ``channel-rss-<channel_id>.json.br``. The
    ``tools/scrape_upload.py`` picks these files up
    alongside the standard ``channel-`` records and POSTs
    each to scrape.exchange.

    The file is keyed on ``channel_id``; a record with no
    ``channel_id`` cannot be named on disk, so it is skipped
    (no write), a warning is logged, and the
    ``reason="no_channel_id"`` failure metric is bumped.

    An uploadable file also gets ``scraped_timestamp``, which
    the uploader removes again. It never replaces a newer
    scrape. The time is published for the other hosts if the
    channel has at least ``FRESHNESS_RSS_MIN_SUBSCRIBERS``.

    :param marker_suffix: set for a record that is kept but
        never uploaded.
    :param scraped_at: when the scrape started.

    :raises OSError: filesystem write failed; propagated
        so the streamer's outer exception handler logs it
        and the supervisor respawns the worker. The
        operator gets a ``Child crashed; will respawn``
        signal that something on the filesystem side is
        wrong (disk full, permission, missing mount).
    '''
    base_dir: str = settings.channel_data_directory
    channel_id: str = record_dict.get('channel_id') or ''
    if not channel_id:
        METRIC_RSS_FAILURES.labels(
            platform='youtube',
            scraper='rss_scraper',
            entity='channel',
            api='rss',
            reason='no_channel_id',
            worker_id=get_worker_id(),
            proxy_ip='none',
            proxy_port='none',
            proxy_file='none',
        ).inc()
        logging.warning(
            'RSS channel record has no channel_id; skipping write',
            extra={
                'channel_handle': record_dict.get('channel_handle'),
            },
        )
        return
    target: Path = AssetFileManagement.storage_path(
        base_dir,
        f'{CHANNEL_RSS_FILE_PREFIX}{channel_id}.json.br{marker_suffix}',
    )
    target.parent.mkdir(parents=True, exist_ok=True)
    if marker_suffix:
        await asyncio.to_thread(install_asset, target, record_dict)
        return
    data: dict = {
        **record_dict, 'scraped_timestamp': scraped_at.isoformat(),
    }
    if await asyncio.to_thread(install_scrape, target, data) is None:
        return
    subscribers: int | None = record_dict.get('subscriber_count')
    if (
        subscribers is not None
        and subscribers >= settings.freshness_rss_min_subscribers
    ):
        await publish_scrape(
            freshness_target('youtube', 'channel', target.name, data),
            data, freshness_index(settings, 'rss_scraper'),
        )


def _resolve_creator_handle(
    canonical: str | None,
    channel_handle: str | None,
    channel_id: str,
) -> str | None:
    '''Decide the handle to persist in creator_map.

    Order: the canonical handle from the browse response wins; else a
    deterministic fallback derived from a *real* input handle; else
    ``None`` (nothing to write). A ``channel_handle`` equal to the
    ``channel_id`` is the queue's id-only seed label, not a real handle,
    so it is treated as absent — never written, never passed to
    ``fallback_handle``.
    '''
    if canonical:
        return canonical
    if channel_handle and channel_handle != channel_id:
        return fallback_handle(channel_handle)
    return None


async def update_channel(
    channel_handle: str | None,
    channel_id: str,
    creator_map_backend: CreatorMap,
    name_map_backend: NameMap,
    validator: SchemaValidator,
    proxy: str | None = None,
    *,
    settings: RssSettings,
) -> tuple[bool, int | None, str | None, bool]:
    '''
    Fetches channel metadata via InnerTube and updates the channel
    data on Scrape Exchange via a priority file.

    :param channel_handle: The channel handle / vanity name as known
        to the caller (may be mis-cased; canonicalised here).
    :param channel_id: The YouTube channel ID.
    :param creator_map_backend: CreatorMap to persist the resolved
        handle for reads by other scrapers.
    :param name_map_backend: NameMap to persist the
        ``(channel_title, channel_id)`` pair so re-ingest can
        recover ids from legacy display-name-only records.
    :param proxy: Optional proxy URL for the InnerTube request.
    :returns: Tuple of (success, subscriber_count, resolved_handle,
        is_topic). ``success`` is True if the channel data was fetched
        and uploaded. ``subscriber_count`` is None when it could not be
        determined (the uploaded record still carries 0).
        ``resolved_handle`` is None when fetch failed. ``is_topic`` is
        True when the record's title makes the channel a YouTube topic
        channel; False on every failure return.
    :raises: (none)
    '''

    scraped_at: datetime = datetime.now(UTC)
    proxy_ip: str = _extract_proxy_ip(proxy) if proxy else 'none'
    proxy_port: str = _extract_proxy_port(proxy) if proxy else 'none'
    try:
        tabs: YouTubeChannelTabs = YouTubeChannelTabs(channel_id, proxy)
        channel_data: dict = await tabs.browse_channel()
    except Exception as exc:
        logging.debug(
            'Failed to browse channel via InnerTube',
            exc=exc,
            extra={
                'channel_handle': channel_handle,
                'proxy_ip': proxy_ip,
                'proxy_port': proxy_port,
            },
        )
        METRIC_INNERTUBE_FAILURES.labels(
            platform='youtube',
            scraper='rss_scraper',
            entity='channel',
            api='innertube',
            status='failed',
            worker_id=get_worker_id(),
            proxy_ip=proxy_ip,
            proxy_port=proxy_port,
            proxy_file=proxy_file_label(proxy or ''),
        ).inc()
        return False, None, None, False

    METRIC_INNERTUBE_SUCCESS.labels(
        platform='youtube',
        scraper='rss_scraper',
        entity='channel',
        api='innertube',
        status='success',
        worker_id=get_worker_id(),
        proxy_ip=proxy_ip,
        proxy_port=proxy_port,
        proxy_file=proxy_file_label(proxy or ''),
    ).inc()

    canonical: str | None = canonical_handle_from_browse(channel_data)
    resolved_handle: str | None = _resolve_creator_handle(
        canonical, channel_handle, channel_id,
    )
    # A real input handle (not the id-only seed label).
    real_input: str | None = (
        channel_handle
        if channel_handle and channel_handle != channel_id
        else None
    )
    if canonical:
        CREATOR_MAP_RESOLUTION_TOTAL.labels(
            platform='youtube',
            scraper='rss_scraper',
            outcome='canonical',
        ).inc()
    elif resolved_handle is not None:
        CREATOR_MAP_RESOLUTION_TOTAL.labels(
            platform='youtube',
            scraper='rss_scraper',
            outcome='fallback',
        ).inc()

    if resolved_handle is not None:
        if real_input and real_input != resolved_handle:
            CREATOR_HANDLE_MISMATCH_TOTAL.labels(
                platform='youtube', scraper='rss_scraper',
            ).inc()
            logging.info(
                'RSS update_channel: canonicalising handle',
                extra={
                    'channel_id': channel_id,
                    'input_name': real_input,
                    'canonical_handle': resolved_handle,
                },
            )
        await creator_map_backend.put(channel_id, resolved_handle)

    metadata: dict = channel_data.get(
        'metadata', {}
    ).get('channelMetadataRenderer', {})

    # Title for name_map: prefer the scraped title, else a real input
    # handle — never the id-only seed label.
    title: str | None = metadata.get('title') or real_input
    if title:
        await name_map_backend.put(
            asset_title=title, asset_id=channel_id,
        )
    description: str = metadata.get('description', '')

    parsed_subscriber_count: int | None
    subscriber_outcome: str
    parsed_subscriber_count, subscriber_outcome = (
        YouTubeChannel.parse_subscriber_count_with_outcome(channel_data)
    )
    record_subscriber_count_parse(
        'innertube', subscriber_outcome, is_retry=False,
    )
    subscriber_count: int | None = parsed_subscriber_count
    # YouTube no longer surfaces lifetime views on the channel
    # header — they only appear on the About tab, which the
    # RSS scraper does not fetch. ``parse_view_count`` returns
    # ``None`` in that case; omit the field rather than write
    # ``0`` (indistinguishable from a real zero-view channel)
    # so the server keeps whatever value the full channel
    # scraper last wrote.
    view_count: int | None = (
        YouTubeChannel.parse_view_count(channel_data)
    )
    video_count: int = (
        YouTubeChannel.parse_video_count(
            channel_data,
        ) or 0
    )

    # Fire-and-forget: background worker inside ExchangeClient handles
    # the POST with retries. No file_manager is passed because an RSS
    # channel update has no on-disk asset backing it; success is
    # tracked via uploads_completed_total.
    #
    # platform_content_id and platform_creator_id are intentionally
    # omitted: the server derives them from the channel schema's
    # ``x-scrape-field`` markers (``channel_id`` →
    # ``platform_content_id``, ``channel_handle`` →
    # ``platform_creator_id``) which are now present in the data
    # dict under the schema-declared field names.
    channel_url: str = (
        f'https://www.youtube.com/channel/{channel_id}'
    )
    record_dict: dict = {
        'channel_id': channel_id,
        'channel_handle': resolved_handle,
        'url': channel_url,
        'title': title,
        'video_count': video_count,
        'description': description,
    }
    if subscriber_count is not None:
        record_dict['subscriber_count'] = subscriber_count
    if view_count is not None:
        record_dict['view_count'] = view_count
    is_topic: bool = is_topic_channel_title(record_dict.get('title'))
    marker_suffix: str = _apply_rss_privacy_limits(record_dict, settings)
    err: str | None = validator.validate(record_dict)
    if err is not None:
        logging.warning(
            'RSS channel update failed schema validation, '
            'skipping upload',
            extra={
                'channel_id': channel_id,
                'channel_handle': resolved_handle,
                'validation_error': err,
            },
        )
        return False, parsed_subscriber_count, resolved_handle, False

    await _write_channel(
        record_dict, settings, marker_suffix, scraped_at=scraped_at,
    )
    METRIC_CHANNEL_PRIORITY_WRITES.labels(
        platform='youtube',
        scraper='rss_scraper',
        worker_id=get_worker_id(),
    ).inc()

    return True, parsed_subscriber_count, resolved_handle, is_topic


def read_channel_file(filepath: str) -> dict[str, any]:
    '''
    Reads a channel data file, which may be compressed with Brotli.

    :param filepath: Path to the channel data file.
    :returns: The parsed channel data as a dictionary.
    :raises: OSError if there is an error reading the file.
             orjson.JSONDecodeError if the file contents cannot be parsed as
             JSON.
    '''

    if filepath.endswith(FILE_EXTENSION):
        return brotli_read(filepath)
    elif filepath.endswith('.json'):
        with open(filepath, 'r') as f:
            return orjson.loads(f.read())


def _log_channel_result(
    result: object,
    name: str,
    cid: str,
) -> None:
    '''Log the outcome of a single process_channel call.'''

    if (isinstance(result, ValueError)
            or (
                isinstance(result, bool)
                and result is False
            )):
        logging.info(
            MSG_NO_RSS_FEED,
            extra={
                'channel_handle': name,
                'channel_id': cid,
            },
        )
    elif (isinstance(result, BaseException)
            and not isinstance(result, FileExistsError)):
        log_failure(
            logging.getLogger(), result,
            'Channel failed',
            exc_info=result,
            extra={
                'channel_handle': name,
                'error_type': type(result).__name__,
                'error': result,
            },
        )


def _is_on_time(
    scheduled_time: float,
    now: float,
    interval_seconds: float,
    eligibility_fraction: float,
) -> bool:
    '''Return True iff *now* is within the tier's
    full target interval.

    The queue score (*scheduled_time*) is set to
    ``last_run + eligibility_fraction * interval``
    by ``release()``, so the deadline for an on-time
    fetch is::

        scheduled + (1 - eligibility_fraction)
                  * interval

    which is equivalent to ``last_run + interval``.

    With ``eligibility_fraction = 1.0`` the deadline
    collapses to *scheduled_time* itself; combined
    with the claim cutoff (``score <= now``) every
    fetch is then overdue. That is the historical
    behaviour and is mathematically correct: with no
    scheduling headroom there is no room to be
    on-time.
    '''

    deadline: float = (
        scheduled_time
        + (1.0 - eligibility_fraction) * interval_seconds
    )
    return now <= deadline


def _record_tier_sla(
    tier: int,
    scheduled_time: float,
    now: float,
    interval_seconds: float,
    eligibility_fraction: float,
) -> None:
    '''Increment the on-time or overdue SLA counter.'''

    wid: str = get_worker_id()
    if _is_on_time(scheduled_time, now,
                   interval_seconds, eligibility_fraction):
        METRIC_TIER_ON_TIME.labels(
            platform='youtube',
            scraper='rss_scraper',
            tier=str(tier),
            worker_id=wid,
        ).inc()
    else:
        METRIC_TIER_OVERDUE.labels(
            platform='youtube',
            scraper='rss_scraper',
            tier=str(tier),
            worker_id=wid,
        ).inc()


async def _publish_queue_sizes(
    creator_queue: CreatorQueue,
) -> None:
    '''Set the per-tier queue size gauges from Redis ZCARD.

    Queue size is shared state, not per-worker. The metric still
    carries ``worker_id`` as part of the shared scrape_queue_size
    schema; RSS publishes it as the empty string so every worker on
    one host collides into one live-most-recent series. Publication is
    gated to a single worker per host (``WORKER_ID == '1'``) by the
    caller. Multiple publishers fleet-wide must be collapsed with
    ``max by (tier)`` in PromQL before summing; summing raw series
    would double-count.
    '''

    sizes: dict[int, int] = (
        await creator_queue.queue_sizes_by_tier()
    )
    for tier, count in sizes.items():
        METRIC_QUEUE_SIZE.labels(
            platform='youtube',
            scraper='rss_scraper',
            entity='rss_feed',
            state=str(tier),
            worker_id='',
        ).set(count)


async def _publish_tier_population(
    creator_queue: CreatorQueue,
) -> None:
    '''Set the ``channel_tier_population`` gauge to the count of
    cids per tier in the ``rss:youtube:tiers`` HASH.

    Reads the counts cached by :func:`_refresh_tier_population_loop`
    (one small HGETALL). Scanning the tiers hash itself on every
    tick, on every host, kept a full HSCAN of ~9M cids running
    almost continuously and took ~45% of Redis CPU.
    '''
    counts: dict[int, int] = (
        await creator_queue.cached_tier_population()
    )
    for tier, count in counts.items():
        METRIC_TIER_POPULATION.labels(
            platform='youtube',
            scraper='rss_scraper',
            tier=str(tier),
        ).set(count)


async def _publish_queue_metrics_loop(
    creator_queue: CreatorQueue,
    interval_seconds: float = 30.0,
) -> None:
    '''Lightweight periodic publisher for the queue-size and
    tier-population gauges. Cheap (5 ZCARDs + one HGETALL of the
    cached tier counts per tick); safe to run alongside other
    workers.

    Gating to a single worker per host is the caller's
    responsibility.
    '''
    while True:
        try:
            await _publish_queue_sizes(creator_queue)
            await _publish_tier_population(creator_queue)
        except Exception:
            logging.warning(
                'queue metrics publish failed',
                exc_info=True,
            )
        await asyncio.sleep(interval_seconds)


async def _refresh_tier_population_loop(
    creator_queue: CreatorQueue,
    interval_seconds: float,
    check_seconds: float = 60.0,
) -> None:
    '''Keep the cached tier-population counts fresh.

    Every *check_seconds* this tries to take the fleet-wide lock;
    only the worker that gets it scans the tiers hash, so the fleet
    scans it at most once per *interval_seconds* however many hosts
    run the RSS scraper.
    '''
    while True:
        try:
            refreshed: bool = (
                await creator_queue.refresh_tier_population(
                    interval_seconds,
                )
            )
            if refreshed:
                logging.info(
                    'Refreshed tier population counts',
                    extra={'interval_seconds': interval_seconds},
                )
        except Exception:
            logging.warning(
                'tier population refresh failed',
                exc_info=True,
            )
        await asyncio.sleep(min(check_seconds, interval_seconds))


async def _scan_and_recover_loop(
    creator_queue: CreatorQueue,
    interval_seconds: float = (
        DEFAULT_ORPHAN_RECOVERY_INTERVAL_SECONDS
    ),
) -> None:
    '''Periodic orphan recovery loop.

    Runs forever until the task is cancelled. Failures are
    logged at WARNING and the loop continues on the next tick.

    Metric publishing has been moved to
    :func:`_publish_queue_metrics_loop` because the per-cid
    pipelined HSCAN here was not completing in production. This
    loop now only re-enqueues orphans (cids in the tiers hash
    absent from every queue) and increments the
    ``channel_orphans_recovered_total`` counter.

    Gating to a single worker is the caller's responsibility.
    '''
    while True:
        try:
            breakdown: dict[int, dict[str, int]] | None = (
                await creator_queue
                .scan_and_recover_orphans_with_fleet_lock(
                    recover=True,
                )
            )
            if breakdown is None:
                await asyncio.sleep(interval_seconds)
                continue
            for tier, counts in breakdown.items():
                METRIC_ORPHANS_RECOVERED.labels(
                    platform='youtube',
                    scraper='rss_scraper',
                    tier=str(tier),
                ).inc(counts.get('orphan', 0))
        except Exception:
            logging.warning(
                'orphan recovery scan failed',
                exc_info=True,
            )
        await asyncio.sleep(interval_seconds)


async def _enrich_subscriber_counts(
    client: ExchangeClient,
    channel_map: dict[str, str],
    subscriber_counts: dict[str, int],
    known_ids: set[str] | None = None,
) -> None:
    '''
    Fill in missing subscriber counts by querying the
    scrape.exchange content API.  Modifies
    *subscriber_counts* in place.

    Skips channels that already have a subscriber
    count in *subscriber_counts* or are already
    enqueued in *known_ids* (from Redis).  This
    avoids 100K+ API calls on startup when most
    channels are already in the queue from a
    previous run.
    '''

    skip: set[str] = set(subscriber_counts.keys())
    if known_ids:
        skip |= known_ids

    missing: list[str] = [
        cid for cid in channel_map
        if cid not in skip
    ]
    if not missing:
        return

    # Cap API lookups to avoid blocking startup
    # indefinitely.  Un-enriched channels default to
    # the lowest tier and get re-tiered after first
    # scrape.
    _MAX_LOOKUPS: int = 100_000
    if len(missing) > _MAX_LOOKUPS:
        logging.info(
            'Capping API enrichment (rest default to '
            'lowest tier)',
            extra={
                'enrichment_cap': _MAX_LOOKUPS,
                'missing_count': len(missing),
            },
        )
        missing = missing[:_MAX_LOOKUPS]

    logging.info(
        'Fetching subscriber counts from API '
        'for channels without local data',
        extra={
            'count': len(missing),
            'skipped_known': (
                len(channel_map) - len(missing)
            ),
        },
    )
    fetched: int = 0
    for cid in missing:
        name: str = channel_map[cid]
        url: str = (
            f'{client.exchange_url}'
            f'{ExchangeClient.GET_CONTENT_API}'
            f'/youtube/channel/{name}'
        )
        try:
            resp: Response = await client.get(url)
        except Exception:
            continue
        if resp.status_code != 200:
            continue
        try:
            data: dict = resp.json()
        except Exception:
            continue
        sub_count: int = data.get(
            'subscriber_count', 0,
        )
        if sub_count:
            subscriber_counts[cid] = sub_count
            fetched += 1

    if fetched:
        logging.info(
            'Enriched subscriber counts from API',
            extra={'fetched': fetched},
        )


async def _populate_file_queue(
    settings: RssSettings,
    client: ExchangeClient,
    channel_fm: AssetFileManagement,
    creator_queue: CreatorQueue,
    tiers: list[TierConfig],
    creator_map_backend: CreatorMap,
) -> int:
    '''Fill a file-backed (no Redis) creator queue from the creator
    map at startup.

    :returns: number of creators added
    '''
    channel_map_data: dict[str, str] = (
        await creator_map_backend.get_all()
    )
    subscriber_counts: dict[str, int] = {}
    known_ids: set[str] = await creator_queue.known_creator_ids()
    if settings.rss_enrich_subscriber_counts:
        await _enrich_subscriber_counts(
            client, channel_map_data, subscriber_counts,
            known_ids=known_ids,
        )
    else:
        logging.info(
            'Skipping subscriber-count enrichment '
            '(RSS_ENRICH_SUBSCRIBER_COUNTS=false); '
            'un-enriched channels default to lowest tier',
        )
    return await creator_queue.populate(
        channel_map_data, channel_fm, tiers, subscriber_counts,
    )


def _observe_phase(phase: str, started: float) -> None:
    '''Record a duration observation against
    ``METRIC_PHASE_DURATION`` for *phase*. ``started`` is the
    ``time.monotonic()`` value captured at the start of the
    measured interval.'''
    METRIC_PHASE_DURATION.labels(
        platform='youtube',
        scraper='rss_scraper',
        phase=phase,
        worker_id=get_worker_id(),
    ).observe(monotonic() - started)


async def _timed(
    phase: str, coro: Awaitable[T_Phase],
) -> T_Phase:
    '''Await *coro* while recording its wall-clock duration into
    ``METRIC_PHASE_DURATION`` under the given *phase* label.
    The observation fires on both the success and exception
    paths so a wrapped failure is still attributed to its
    phase.'''
    started: float = monotonic()
    try:
        return await coro
    finally:
        _observe_phase(phase, started)


async def _recover_unavailable_claim(
    creator_queue: CreatorQueue,
    channel_id: str,
    claim_identity: str | None,
) -> None:
    '''Reschedule a channel whose required state read failed.

    ``RedisCreatorQueue.claim_batch`` removes the member from
    its tier queue and leaves only a field-TTL claim, so a
    worker that cannot read channel state would otherwise
    leave the channel unqueued until the claim expires and a
    fleet-wide orphan scan re-queues it. When the claim was
    taken with a unique identity, the claim is preserved (no
    poll, no normal release, no feed/failure state change, no
    SLA) and the member is atomically rescheduled into its
    established tier at the claim's expiry.

    Any failure here is non-fatal: the claim simply expires
    and the existing orphan recovery remains the fallback.
    '''
    if claim_identity is None:
        return
    if not isinstance(creator_queue, RedisCreatorQueue):
        return
    try:
        rescheduled: bool = await creator_queue.recover_claim(
            channel_id, claim_identity,
        )
    except Exception as exc:
        logging.warning(
            'Targeted claim recovery failed; leaving claim '
            'for orphan recovery',
            exc_info=exc, extra={'channel_id': channel_id},
        )
        return
    if not rescheduled:
        logging.info(
            'Claim recovery skipped; the claim is no longer '
            'held under this identity',
            extra={'channel_id': channel_id},
        )


async def _stream_processor(
    streamer_id: int,
    creator_queue: CreatorQueue,
    client: ExchangeClient,
    creator_map_backend: CreatorMap,
    name_map_backend: NameMap,
    channel_validator: SchemaValidator,
    settings: RssSettings,
    video_queue: VideoScrapeQueue,
    reader: ChannelStateReader | None = None,
) -> None:
    '''Single-channel streaming processor.

    Replaces the prior ``claim_batch(N) → asyncio.gather(N)``
    pattern which suffered from gather tail-latency dominance:
    one slow channel held up the entire batch's worker, leaving
    most of the fleet's task budget idle. With one channel per
    streamer task, a slow channel only delays its own streamer;
    sibling streamers continue at the rate-limiter's natural
    pace.

    Each iteration records four phase timings into
    ``METRIC_PHASE_DURATION`` so the next bottleneck is
    diagnosable from Prometheus alone:

    * ``claim``   — time inside ``creator_queue.claim_batch(1)``
    * ``process`` — total time inside ``process_channel``
    * ``release`` — Redis release / remove + SLA bookkeeping
    * ``idle``    — backoff sleep after an empty claim batch

    :param streamer_id: 0-indexed identifier within the worker
        process. Used only as a logging attribution; the
        Prometheus ``worker_id`` label still groups all
        streamers within a process under a single series.
    '''
    worker_id: str = get_worker_id()
    while True:
        # Top-of-loop progress signal: ticks on busy and empty-claim
        # iterations alike, so a wedged streamer is detectable while a
        # genuinely idle queue keeps the watchdog fresh.
        Watchdog.get().touch_work()
        try:
            floor: int = _rescrape_floor(settings)
            claim_identity: str | None = None
            if (
                floor > 0
                and isinstance(creator_queue, RedisCreatorQueue)
            ):
                # Unique per-claim identity: worker_id alone
                # repeats across claims by the same worker, so
                # a stale recovery write from an earlier claim
                # could otherwise clobber a newer one.
                claim_identity = f'{worker_id}:{uuid4().hex}'
            t0: float = monotonic()
            batch: list[tuple[str, str, float]] = (
                await creator_queue.claim_batch(
                    1, worker_id, claim_identity=claim_identity,
                )
            )
            _observe_phase('claim', t0)

            if not batch:
                t_idle: float = monotonic()
                await asyncio.sleep(MIN_SLEEP_SECONDS)
                _observe_phase('idle', t_idle)
                continue

            cid, name, sched = batch[0]
            claim_tier: int = (
                await creator_queue.get_tier(cid)
            )

            history: RssHistory | None = None
            if floor > 0:
                history = await _load_rss_history(
                    creator_queue, reader, settings, cid,
                )
                if history.unavailable:
                    await _recover_unavailable_claim(
                        creator_queue, cid, claim_identity,
                    )
                    continue
                effective_count: int | None = (
                    history.channel_count
                    if history.channel_count is not None
                    else history.observed_count
                )
                count_missing: bool = effective_count is None
                if (
                    below_rescrape_floor(effective_count, floor)
                    or (history.previously_scraped and count_missing)
                ):
                    migration: MigrationResult = (
                        await check_channel_migration(
                            client,
                            getattr(creator_queue, 'redis_client', None),
                            cid,
                            scraper='rss_scraper',
                        )
                    )
                    if migration.should_defer(count_missing=count_missing):
                        t_rel: float = monotonic()
                        if migration.outcome == 'not_migrated':
                            await creator_queue.release(cid)
                        else:
                            await creator_queue.release(
                                cid,
                                delay_seconds=(
                                    UNKNOWN_MIGRATION_DELAY_SECONDS
                                ),
                            )
                        record_rescrape_outcome('rss_scraper', 'deferred')
                        _observe_phase('release', t_rel)
                        continue

            t_proc: float = monotonic()
            try:
                result: object = await process_channel(
                    name, cid, client,
                    creator_queue, settings,
                    creator_map_backend, name_map_backend,
                    channel_validator,
                    claim_tier,
                    video_queue,
                    reader,
                    history,
                )
            except Exception as exc:
                result = exc
            _observe_phase('process', t_proc)

            _log_channel_result(result, name, cid)

            t_rel: float = monotonic()
            if result is None:
                await creator_queue.remove(cid)
            else:
                tier: int = (
                    await creator_queue.get_tier(cid)
                )
                interval_seconds: float = (
                    creator_queue.get_tier_interval(tier)
                    * 3600
                )
                failed: bool = (
                    result is False
                    or isinstance(result, Exception)
                )
                retry_s: float | None = (
                    float(settings.retry_interval)
                    if failed else None
                )
                await creator_queue.release(
                    cid,
                    retry_interval_seconds=retry_s,
                )
                _record_tier_sla(
                    tier, sched,
                    datetime.now(UTC).timestamp(),
                    interval_seconds,
                    settings.eligibility_fraction,
                )
            _observe_phase('release', t_rel)

        except asyncio.CancelledError:
            raise
        except Exception:
            logging.exception(
                'Stream processor uncaught error',
                extra={'streamer_id': streamer_id},
            )
            # Don't let an unexpected error kill the streamer;
            # back off briefly and retry to avoid hot-looping
            # against a transient problem.
            await asyncio.sleep(MIN_SLEEP_SECONDS)


async def worker_loop(
    settings: RssSettings,
    client: ExchangeClient,
    channel_fm: AssetFileManagement,
    creator_queue: CreatorQueue,
    tiers: list[TierConfig],
    creator_map_backend: CreatorMap,
    name_map_backend: NameMap,
    channel_validator: SchemaValidator,
    video_queue: VideoScrapeQueue,
    reader: ChannelStateReader | None = None,
) -> None:
    '''
    Runs indefinitely, processing channels in priority order.

    Each channel is assigned a next-check timestamp based on its
    subscriber-count tier. The loop pops up to rss_concurrency
    channels that are due, processes them concurrently, then
    re-schedules them via the queue's tier-aware release logic.

    :param settings: Worker settings.
    :param client: The authenticated Scrape Exchange API client.
    :param channel_fm: AssetFileManagement instance owning the
        channel data directory.
    :param creator_queue: Queue backend (file or Redis).
    :param tiers: Priority tier configuration.
    :param creator_map_backend: Creator map backend (file or Redis).
    '''

    added: int = 0
    if isinstance(creator_queue, RedisCreatorQueue):
        # No startup populate: loading the whole creator map in
        # every worker costs hundreds of MB that the allocator never
        # returns. New channels join the RSS queue when the channel
        # scraper finishes their first full scrape (add_creator);
        # ``yt_channel_queue reconcile --repair rss-seed`` is the
        # periodic safety net for any it missed.
        await creator_queue.prepare(tiers)
    else:
        added = await _populate_file_queue(
            settings, client, channel_fm, creator_queue, tiers,
            creator_map_backend,
        )
    channel_map_size: int = await creator_map_backend.size()
    # Re-enqueue creators whose tier hash entry exists but
    # which are missing from every tier zset (abandoned
    # claims from worker crashes, stale state from older
    # schema versions, etc.). Runs once at startup after
    # populate so repopulation and recovery complete before
    # workers start claiming.
    recovered: int = await creator_queue.cleanup_stale_claims()
    logging.info(
        'Recovered orphan creators at startup',
        extra={'recovered_count': recovered},
    )
    # Hold strong references to the long-running background
    # tasks so the asyncio event loop's weak-ref tracking does
    # not garbage-collect them mid-execution. Without this, a
    # pause in the worker_loop's inner scope at the wrong
    # moment can let the GC reap an in-flight scan.
    _bg_tasks: list[asyncio.Task[None]] = []
    if get_worker_id() == '1':
        _bg_tasks.append(asyncio.create_task(
            _scan_and_recover_loop(creator_queue),
        ))
        _bg_tasks.append(asyncio.create_task(
            _publish_queue_metrics_loop(creator_queue),
        ))
        _bg_tasks.append(asyncio.create_task(
            _refresh_tier_population_loop(
                creator_queue,
                settings.rss_tier_population_interval_seconds,
            ),
        ))
        _bg_tasks.append(asyncio.create_task(
            _circuit_gauge_reaper(settings),
        ))
        logging.info(
            'Started orphan-recovery and queue-metrics loops',
            extra={
                'recovery_interval_seconds': (
                    DEFAULT_ORPHAN_RECOVERY_INTERVAL_SECONDS
                ),
                'metrics_interval_seconds': 30,
            },
        )
    queue_size: int = await creator_queue.queue_size()
    METRIC_CHANNEL_MAP_SIZE.labels(
        platform='youtube',
        scraper='rss_scraper',
        worker_id=get_worker_id(),
    ).set(channel_map_size)
    # Initial publish so the gauge is non-zero before the
    # first metric-loop tick; the loop takes over after that.
    if get_worker_id() == '1':
        await _publish_queue_sizes(creator_queue)
        await _publish_tier_population(creator_queue)

    effective_concurrency: int = max(
        settings.rss_concurrency,
        len(settings.proxies),
        1,
    )

    logging.info(
        'Worker started',
        extra={
            'channel_count': queue_size,
            'channels_added': added,
            'min_interval': settings.min_interval,
            'retry_interval': settings.retry_interval,
            'rss_concurrency': settings.rss_concurrency,
            'effective_concurrency': effective_concurrency,
            'discovered_channels': channel_map_size,
        },
    )

    # Spawn ``rss_concurrency`` independent stream processors.
    # Replaces the prior ``claim_batch(N) → asyncio.gather(N)``
    # pattern: with one channel per streamer task, a slow
    # channel only delays its own streamer; sibling streamers
    # keep running at the rate-limiter's natural pace and the
    # full task budget stays utilised. The startup-time
    # populate / cleanup_stale_claims above seeded the queue;
    # the queue-empty rebuild path (formerly an inline branch)
    # is no longer needed because the queue has 414 K entries
    # in production and would not naturally drain — empty
    # claims are absorbed by each streamer's own backoff
    # without any worker-level coordination.
    METRIC_CONCURRENCY.labels(
        platform='youtube',
        scraper='rss_scraper',
        worker_id=get_worker_id(),
    ).set(effective_concurrency)
    streamers: list[asyncio.Task[None]] = [
        asyncio.create_task(
            _stream_processor(
                streamer_id=i,
                creator_queue=creator_queue,
                client=client,
                creator_map_backend=creator_map_backend,
                name_map_backend=name_map_backend,
                channel_validator=channel_validator,
                settings=settings,
                video_queue=video_queue,
                reader=reader,
            ),
        )
        for i in range(effective_concurrency)
    ]
    try:
        await asyncio.gather(*streamers)
    except asyncio.CancelledError:
        for s in streamers:
            s.cancel()
        raise


async def _run_worker(
    ctx: ScraperRunContext,
) -> None:
    '''
    Run a single in-process RSS scraper worker (the leaf of the
    supervisor tree). Receives an already-configured
    :class:`ScraperRunContext` from :class:`ScraperRunner` and
    enters :func:`worker_loop`.
    '''
    settings: RssSettings = ctx.settings
    if _rescrape_floor(settings) > 0 and (
        ctx.client is None or not ctx.client.authenticated_username
    ):
        logging.critical(
            'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS is enabled but the RSS '
            'worker has no authenticated Exchange account. Configure '
            'the API credentials or disable the gate.',
        )
        raise SystemExit(1)

    # Raise the open-file soft limit to the hard limit so
    # _queue_video_for_scrape's path.touch() does not hit
    # EMFILE (errno 24) and silently drop new video IDs.
    # Default container soft limit is 1024; the hard limit
    # is typically 524288. Matches yt_channel_scrape.py.
    _: int
    _hard: int
    _, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    _target: int = (
        _hard if _hard != resource.RLIM_INFINITY
        else 1048576
    )
    resource.setrlimit(
        resource.RLIMIT_NOFILE,
        (_target, _hard),
    )

    # Fail fast on a misconfigured priority directory so
    # the supervisor exits non-zero instead of silently
    # losing channel updates on every scrape.
    await _ensure_priority_directory(settings)

    # AssetFileManagement creates channel_data_directory and its
    # 'uploaded' subdirectory automatically. video_data_directory is
    # still managed by YouTubeVideo.to_file directly, so we create
    # it manually here.
    channel_fm: AssetFileManagement = AssetFileManagement(
        settings.channel_data_directory
    )
    os.makedirs(settings.video_data_directory, exist_ok=True)

    creator_queue: CreatorQueue
    if settings.redis_dsn:
        creator_queue = RedisCreatorQueue(
            settings.redis_dsn,
            get_worker_id(),
            platform='youtube',
            eligibility_fraction=settings.eligibility_fraction,
            reschedule_jitter=settings.reschedule_jitter,
            names_key=YOUTUBE_NAMES_KEY,
        )
    else:
        creator_queue = FileCreatorQueue(
            settings.queue_file,
            settings.no_feeds_file,
            eligibility_fraction=settings.eligibility_fraction,
            had_feed_file=settings.had_feed_file,
            reschedule_jitter=settings.reschedule_jitter,
        )

    # The video scrape queue is Redis-only by design (see ADR
    # 0001 + Phase 3 plan). RSS produces into it; the video
    # scraper consumes from it. Without redis_dsn we cannot run
    # the producer in any sensible way -- the old filesystem
    # path.touch() producer was removed at the same time.
    if not settings.redis_dsn:
        raise RuntimeError(
            'redis_dsn is required: the RSS scraper produces '
            'into the Redis-backed video scrape queue and has '
            'no filesystem fallback. Set REDIS_DSN in .env.',
        )
    video_queue_redis: aioredis.Redis = redis_from_url(
        settings.redis_dsn,
        component='youtube-rss-video-queue',
        decode_responses=True,
    )
    video_queue: VideoScrapeQueue = make_video_scrape_queue(
        platform='youtube',
        redis=video_queue_redis,
        settings=VideoScrapeQueueSettings(),
        component='youtube-rss-video-queue',
    )
    # One reader for the process. The server backend always reads
    # through channel-server; the redis backend only falls back to the
    # channel state when the creator queue itself is Redis-backed,
    # matching the RSS scraper's old behaviour.
    channel_queue_settings: ChannelScrapeQueueSettings = (
        ChannelScrapeQueueSettings()
    )
    channel_reader: ChannelStateReader | None = None
    if (
        channel_queue_settings.channel_queue_backend == 'server'
        or isinstance(creator_queue, RedisCreatorQueue)
    ):
        channel_reader = channel_state_reader_from_settings(
            channel_queue_settings, video_queue_redis,
        )
    # One shared wrapper over the worker's pool: the per-channel
    # Redis existence pre-check must not open its own connection.

    creator_map_backend: CreatorMap
    if settings.redis_dsn:
        creator_map_backend = RedisCreatorMap(
            settings.redis_dsn,
            platform='youtube',
        )
    else:
        creator_map_backend = FileCreatorMap(
            settings.channel_map_file,
        )

    name_map_backend: NameMap
    if settings.redis_dsn:
        name_map_backend = RedisNameMap(
            settings.redis_dsn, platform='youtube',
        )
    else:
        name_map_backend = NullNameMap()

    tiers: list[TierConfig] = parse_priority_queues(
        settings.priority_queues,
    )

    # Build the schema validators once at startup. The RSS scraper
    # uploads only channel-stat updates — video-min files are
    # written to disk but uploaded by the video scraper, which
    # owns the boinko/youtube/video schema.  Records that don't
    # conform to the channel schema are logged at WARNING and
    # dropped (RSS records have no on-disk asset to mark
    # ``.invalid``).
    channel_schema_dict: dict = await fetch_schema_dict(
        ctx.client,
        settings.exchange_url,
        CHANNEL_SCHEMA_OWNER,
        CHANNEL_SCHEMA_PLATFORM,
        CHANNEL_SCHEMA_ENTITY,
        CHANNEL_SCHEMA_VERSION,
    )
    channel_validator: SchemaValidator = SchemaValidator(
        channel_schema_dict,
    )

    await worker_loop(
        settings, ctx.client, channel_fm,
        creator_queue, tiers,
        creator_map_backend, name_map_backend,
        channel_validator,
        video_queue,
        channel_reader,
    )


def main() -> None:
    '''
    Top-level entry point. Reads settings and dispatches to either
    the supervisor (when ``rss_num_processes > 1``) or the
    in-process scraper worker (when ``rss_num_processes == 1``).
    '''
    settings: RssSettings = RssSettings()

    if not settings.api_key_id or (
        not settings.api_key_secret
    ):
        print(
            'Error: API key ID and secret must be '
            'provided via --api-key-id/--api-key-'
            'secret, environment variables '
            'API_KEY_ID/API_KEY_SECRET, or a .env '
            'file'
        )
        sys.exit(1)

    runner: ScraperRunner = ScraperRunner(
        settings=settings,
        scraper_label='rss',
        platform='youtube',
        num_processes=settings.rss_num_processes,
        concurrency=split_child_concurrency(
            settings.rss_concurrency,
            len(settings.proxies),
            settings.rss_num_processes,
        ),
        metrics_port=settings.metrics_port,
        log_file=settings.rss_log_file,
        log_level=settings.rss_log_level,
        rate_limiter_factory=lambda s: (
            YouTubeRateLimiter.get(
                state_dir=s.rate_limiter_state_dir,
                redis_dsn=s.redis_dsn,
            )
        ),
        # Each child gets a disjoint slice of the proxies instead of
        # the full pool, which made every child run len(proxies)
        # tasks whatever RSS_CONCURRENCY said.
        split_proxy_pool=True,
    )
    sys.exit(runner.run_sync(_run_worker))


if __name__ == '__main__':
    main()
