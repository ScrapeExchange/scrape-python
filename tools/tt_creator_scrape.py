'''
TikTok creator scrape daemon.

Continuously scrapes TikTok creator/profile records to disk, driven
by a Redis-backed tiered priority queue. Each creator's re-scrape
cadence is set by its follower-count tier; higher-follower creators
are polled more often. This is the first of the deferred TikTok
scraper tools that consume the hardened ``TikTokSessionPool``
(one Camoufox browser per proxy, main-world signing/fetch, per-proxy
ms_token jar + refresh loop).

Scrape-to-disk only: records are written as Brotli ``.json.br`` via
``AssetFileManagement``; uploading them to scrape.exchange is a
separate tool (``scrape_upload.py``).

Design: docs/superpowers/specs/
2026-06-10-tiktok-creator-scrape-tool-design.md

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import json
import logging
import os
import random
import resource
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Annotated, Any, Iterator, Literal
from urllib.parse import urlparse
from uuid import uuid4

# Stays on httpx (0.23): httpx_curl_cffi's transport is built on it.
import httpx
from playwright.async_api import Error as PlaywrightError
from pydantic import AliasChoices, Field, PrivateAttr, field_validator
from pydantic_settings import NoDecode
from redis import exceptions as redis_exceptions

from scrape_exchange.asset_names import (
    creator_filename,
    creator_prefix_rankings,
    creator_username_prefixes,
    is_creator_name_file,
)
from scrape_exchange.connectivity import log_failure
from scrape_exchange.creator_map import (
    CreatorMap,
    RedisCreatorMap,
)
from scrape_exchange.creator_queue import (
    DEFAULT_ORPHAN_RECOVERY_INTERVAL_SECONDS,
    CreatorQueue,
    MissResult,
    RedisCreatorQueue,
    TierConfig,
    parse_priority_queues,
)
from scrape_exchange.creator_unavailable import (
    CreatorUnavailableSettings,
    build_breaker,
    record_miss,
)
from scrape_exchange.file_management import (
    AssetFileManagement,
)
from scrape_exchange.freshness import (
    freshness_index,
    save_scrape,
)
from scrape_exchange.handle_map import (
    HandleMap,
    RedisHandleMap,
)
from scrape_exchange.proxy_phase_metrics import (
    TransferMetricsCurlTransport,
)
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.retry_jitter import jittered_retry_delay
from scrape_exchange.scraper_metrics import (
    METRIC_FILES_WITHOUT_STABLE_ID,
    METRIC_SCRAPE_FAILURES,
    METRIC_SCRAPE_LOW_SUBS,
    METRIC_SCRAPE_QUEUE_ENQUEUES,
    METRIC_SCRAPE_QUEUE_SIZE,
    METRIC_SCRAPE_RECORDS_WRITTEN,
    METRIC_SCRAPE_RETRIES,
    METRIC_SCRAPES_COMPLETED,
    METRIC_TIKTOK_SHORT_URL_RESOLUTIONS,
    observe_scrape,
)
from scrape_exchange.scraper_runner import (
    ScraperRunContext,
    ScraperRunner,
)
from scrape_exchange.scraper_supervisor import (
    distribute_total_concurrency,
    random_proxy_subset,
)
from scrape_exchange.settings import (
    ScraperSettings,
    normalize_log_level,
)
from scrape_exchange.tiktok import (
    TikTokCallType,
    TikTokCreator,
    TikTokPlaylistRef,
    TikTokRateLimiter,
    TikTokSessionPool,
    TikTokVideoRef,
    classify_tiktok_error,
)
from scrape_exchange.tiktok.settings import (
    TikTokScraperSettings,
)
from scrape_exchange.tiktok.short_url import (
    ShortUrlOutcome,
    is_tiktok_short_url,
    resolve_creator_short_url,
)
from scrape_exchange.tiktok.tiktok_api_fallback import (
    ApiFallback,
    ApiFallbackError,
    CamoufoxLookupBrowser,
)
from scrape_exchange.tiktok.tiktok_error_classification import (
    TikTokLocalError,
)
from scrape_exchange.tiktok.tiktok_metrics import (
    API_CALL_DURATION_SECONDS,
    API_CALL_TOTAL,
    ATTEMPTS_PER_ITEM,
)
from scrape_exchange.tiktok.tiktok_response_validation import (
    ENDPOINT_ITEM_LIST,
    ENDPOINT_USER_DETAIL,
    ResponseOutcome,
    TikTokResponseValidationError,
    http_outcome,
    raise_for_outcome,
    validate_item_list,
    validate_user_detail,
)
from scrape_exchange.tiktok.tiktok_session_probe import (
    SessionProbe,
    make_creator_session_probe,
)
from scrape_exchange.unavailable_breaker import UnavailableBreaker
from scrape_exchange.util import extract_proxy_ip, extract_proxy_port
from scrape_exchange.video_queue_factory import (
    close_backlog_clients,
    make_video_scrape_queue,
)
from scrape_exchange.video_scrape_queue import (
    VideoScrapeQueue,
    VideoScrapeQueueSettings,
)
from scrape_exchange.wait_tracking import ScrapeTimer
from scrape_exchange.watchdog import Watchdog
from scrape_exchange.worker_id import get_worker_id

_LOGGER: logging.Logger = logging.getLogger(__name__)

SCRAPER_LABEL: str = 'tiktok_creator'
PLATFORM: str = 'tiktok'
ENTITY: str = 'creator'
API_LABEL: str = 'tiktokapi'

PREFIX_RANKINGS: dict[str, list[str]] = creator_prefix_rankings(PLATFORM)
USERNAME_PREFIXES: tuple[str, ...] = creator_username_prefixes(PLATFORM)
REPOST_ITEM_LIST_URL: str = (
    'https://www.tiktok.com/api/repost/item_list/'
)

# Default fd-heavy ceiling when the hard limit is unbounded.
_FD_TARGET: int = 1_048_576

# When to ask again about a restricted creator whose API lookup gave
# no answer. Long enough that an outage does not flood the queue.
API_FALLBACK_RETRY_SECONDS: float = 86400.0
# The lookup ends this long before the claim expires, which leaves time
# to store the result.
API_FALLBACK_CLAIM_MARGIN_SECONDS: float = 120.0

FETCH_MODE_HTTP: str = 'http'
FETCH_MODE_BROWSER: str = 'browser'
PROFILE_URL_TEMPLATE: str = 'https://www.tiktok.com/@{username}'
# curl-cffi's Chrome impersonation supplies User-Agent and client
# hints matching its TLS fingerprint; only add what it leaves out.
_HTTP_PROFILE_HEADERS: dict[str, str] = {
    'Accept-Language': 'en-US,en;q=0.9',
    'Referer': 'https://www.tiktok.com/',
}
_HTTP_TIMEOUT_SECONDS: float = 30.0
_HTTP_BOT_STATUSES: frozenset[int] = frozenset({403, 429})
# Markers of an anti-bot interstitial instead of a profile page.
_BOT_CHECK_MARKERS: tuple[str, ...] = (
    'verify.tiktok.com',
    'captcha-verify',
    'please wait',
)


@dataclass
class CreatorIdentityMaps:
    '''Redis identity maps maintained by successful creator scrapes.'''

    user_id_to_username: CreatorMap
    username_to_user_id: HandleMap


class TikTokProfileResponseError(TikTokResponseValidationError):
    '''TikTok returned no usable user object for a profile request.'''

    def __init__(
        self,
        response: object,
        missing: object,
        outcome: ResponseOutcome | None = None,
        http_status: int | None = None,
    ) -> None:
        if outcome is None:
            outcome = validate_user_detail(
                http_status,
                response if isinstance(response, dict) else None,
            )
            if outcome == ResponseOutcome.OK:
                outcome = ResponseOutcome.MALFORMED
        status: object = None
        if isinstance(response, dict):
            status = response.get(
                'statusCode', response.get('status_code'),
            )
        super().__init__(
            'invalid TikTok user detail response: '
            f'status={status!r} missing={missing!r}',
            outcome=outcome,
            endpoint=ENDPOINT_USER_DETAIL,
            http_status=http_status,
        )
        self.response: object = response


class TikTokProfileIdentityError(RuntimeError):
    '''TikTok returned a different creator than the one requested.'''

    def __init__(self, requested: str, returned: str) -> None:
        super().__init__(
            'invalid TikTok profile identity response: '
            f'requested={requested!r} returned={returned!r}',
        )


class TikTokProfileHttpError(TikTokResponseValidationError):
    '''The profile page could not be fetched over plain HTTP.

    Classified by type: 403 and 429 (and a bot-check page, a
    soft block) are rate_limit; other statuses and transport errors
    are transient.
    '''

    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        outcome: ResponseOutcome = ResponseOutcome.HTTP_ERROR,
    ) -> None:
        super().__init__(
            message,
            outcome=outcome,
            endpoint=ENDPOINT_USER_DETAIL,
            http_status=http_status,
        )


class TikTokVideoListResponseError(RuntimeError):
    '''TikTok omitted videos that the public profile reports.'''

    def __init__(self, username: str, video_count: int) -> None:
        super().__init__(
            'invalid TikTok video list response: '
            f'username={username!r} profile_video_count={video_count}',
        )


def _proxy_endpoint(proxy: str) -> str:
    '''Credential-free proxy endpoint for logs.'''
    parsed = urlparse(proxy)
    host: str = parsed.hostname or proxy
    return (
        f'{host}:{parsed.port}'
        if parsed.port is not None else host
    )


class CreatorSettings(CreatorUnavailableSettings, TikTokScraperSettings):
    '''
    Configuration for ``tt_creator_scrape.py``. Adds the tool's
    process/metrics/queue knobs on top of the shared TikTok scraper
    settings (proxies, redis_dsn, session_state_dir, ms_token_*,
    creator_data_directory).
    '''

    metrics_port: int = Field(
        default=9930,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_METRICS_PORT', 'metrics_port',
        ),
        description='Prometheus metrics port (supervisor base).',
    )
    creator_concurrency: int = Field(
        default=0,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_CONCURRENCY', 'creator_concurrency',
        ),
        description=(
            'Fleet-wide async worker upper bound. Set to 0 or leave '
            'unset to use the proxy count, capped by '
            'TIKTOK_CREATOR_MAX_BROWSERS. In multi-process mode this '
            'budget is split across child processes; each proxy still '
            'allows at most one in-flight TikTok call.'
        ),
    )
    creator_fetch_mode: Literal['http', 'browser'] = Field(
        default='http',
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_FETCH_MODE', 'creator_fetch_mode',
        ),
        description=(
            "'http' reads the profile page over curl-cffi (Chrome "
            'impersonation, no browser) and records creator info '
            "only. 'browser' loads the profile in Camoufox and also "
            'collects video, repost and playlist refs.'
        ),
    )
    creator_api_fallback: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_API_FALLBACK', 'creator_api_fallback',
        ),
        description=(
            'Look up creators whose profile page TikTok hides (status '
            "209002) through TikTok's API instead. Runs one browser "
            '(about 1.2 GB of RAM) on a proxy set aside for it. Works '
            "in 'http' fetch mode with one process and at least two "
            'proxies.'
        ),
    )
    # The proxy set aside for the API lookups; None when they are off.
    _api_fallback_proxy: str | None = PrivateAttr(default=None)
    creator_max_browsers: int = Field(
        default=12,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_MAX_BROWSERS', 'creator_max_browsers',
        ),
        description=(
            'Cap on browser sessions (one per proxy) when '
            'TIKTOK_CREATOR_CONCURRENCY is 0. Each Camoufox browser '
            'uses roughly 250-300 MB of RAM. 0 = no cap. Ignored in '
            "'http' fetch mode."
        ),
    )
    creator_num_processes: int = Field(
        default=1,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_NUM_PROCESSES',
            'creator_num_processes',
        ),
        description=(
            'Supervisor child count. When > 1 the invocation '
            'becomes a supervisor that splits PROXIES into disjoint '
            'slices, one child per slice (own browsers + metrics '
            'port).'
        ),
    )
    creator_log_file: str = Field(
        default='/dev/stdout',
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_LOG_FILE', 'creator_log_file',
            'LOG_FILE', 'log_file',
        ),
        description=(
            'Log file path for the TikTok creator scraper. Honours '
            'TIKTOK_CREATOR_LOG_FILE first so this scraper can write '
            'to its own file; falls back to LOG_FILE when the scraper-'
            'specific var is unset.'
        ),
    )
    creator_log_level: str = Field(
        default='INFO',
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_LOG_LEVEL', 'creator_log_level',
            'LOG_LEVEL', 'log_level',
        ),
        description=(
            'Logging level for the TikTok creator scraper '
            '(DEBUG, INFO, WARNING, ERROR, CRITICAL). Honours '
            'TIKTOK_CREATOR_LOG_LEVEL first so this scraper can be '
            'dialled up independently; falls back to LOG_LEVEL when '
            'the scraper-specific var is unset.'
        ),
    )
    creator_priority_queues: str = Field(
        default='168:1000000,336:100000,720:10000,4320:0',
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_PRIORITY_QUEUES',
            'creator_priority_queues',
        ),
        description=(
            'Comma-separated interval_hours:min_followers tiers, '
            'highest priority first; last tier must be :0.'
        ),
    )
    min_subs: int = Field(
        default=100,
        validation_alias=AliasChoices('MIN_SUBS', 'min_subs'),
        description=(
            'Minimum follower count a creator must report to be kept. '
            'A creator below it is not written or queued for videos: '
            'it is parked in the terminal low_subs state and dropped '
            'from the scrape queue. 0 disables the filter.'
        ),
    )
    creator_claim_ttl_seconds: int = Field(
        default=600,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_CLAIM_TTL', 'creator_claim_ttl_seconds',
        ),
        description=(
            'Per-creator claim TTL; the claim of a crashed worker '
            'expires after this and the creator is recovered.'
        ),
    )
    creator_queue_idle_poll_seconds: float = Field(
        default=30.0,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_QUEUE_IDLE_POLL',
            'creator_queue_idle_poll_seconds',
        ),
        description='Sleep ceiling when nothing is due.',
    )
    creator_orphan_recovery_interval_seconds: float = Field(
        default=DEFAULT_ORPHAN_RECOVERY_INTERVAL_SECONDS,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_ORPHAN_RECOVERY_INTERVAL',
            'creator_orphan_recovery_interval_seconds',
        ),
        description=(
            'Minimum interval between full creator queue orphan '
            'recovery scans. Queue-size metrics still update on '
            'creator_queue_idle_poll_seconds.'
        ),
    )
    creator_retry_interval_seconds: float = Field(
        default=300.0,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_RETRY_INTERVAL',
            'creator_retry_interval_seconds',
        ),
        description=(
            'Floor on the next-check delay after a transient '
            'failure.'
        ),
    )
    creator_rate_limit_retry_interval_seconds: float = Field(
        default=1800.0,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_RATE_LIMIT_RETRY_INTERVAL',
            'creator_rate_limit_retry_interval_seconds',
        ),
        description=(
            'Floor on the next-check delay after TikTok bot-detection '
            'or rate-limit responses. Kept much longer than ordinary '
            'transient retry delay to avoid retry storms.'
        ),
    )
    creator_retry_jitter_fraction: float = Field(
        default=0.25,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_RETRY_JITTER_FRACTION',
            'creator_retry_jitter_fraction',
        ),
        description=(
            'Random +/- fraction applied to retry delays so many '
            'failed creators do not become due at the same instant.'
        ),
    )
    creator_bot_failure_threshold: int = Field(
        default=1,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_BOT_FAILURE_THRESHOLD',
            'creator_bot_failure_threshold',
        ),
        description=(
            'Consecutive bot-detection responses from one proxy '
            'before rebuilding its browser session.'
        ),
    )
    creator_bot_cooldown_seconds: float = Field(
        default=1800.0,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_BOT_COOLDOWN',
            'creator_bot_cooldown_seconds',
        ),
        description=(
            'Delay after rebuilding a bot-detected proxy before it '
            'may claim another creator.'
        ),
    )
    creator_bot_cooldown_max_seconds: float = Field(
        default=3600.0,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_BOT_COOLDOWN_MAX',
            'creator_bot_cooldown_max_seconds',
        ),
        description=(
            'Maximum exponential cooldown for a proxy repeatedly '
            'hitting TikTok bot detection.'
        ),
    )
    creator_video_ref_count: int = Field(
        default=0,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_VIDEO_REF_COUNT',
            'creator_video_ref_count',
        ),
        description=(
            'Maximum number of video ids/URLs to collect from each '
            'profile collection: videos, reposts, and liked posts. '
            '0 means unlimited (paginate until TikTok has no more).'
        ),
    )
    creator_playlist_ref_count: int = Field(
        default=20,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_PLAYLIST_REF_COUNT',
            'creator_playlist_ref_count',
        ),
        description=(
            'Maximum number of playlist references to collect from '
            'each creator profile.'
        ),
    )
    creator_short_url_resolve_timeout_seconds: float = Field(
        default=10.0,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_SHORT_URL_RESOLVE_TIMEOUT',
            'creator_short_url_resolve_timeout_seconds',
        ),
        description=(
            'HTTP timeout when resolving a vm/vt.tiktok.com short '
            'link to a creator handle.'
        ),
    )
    creator_short_url_retry_interval_seconds: float = Field(
        default=300.0,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_SHORT_URL_RETRY_INTERVAL',
            'creator_short_url_retry_interval_seconds',
        ),
        description=(
            'Fixed delay before retrying a transient short-URL '
            'resolution failure (tier-independent).'
        ),
    )
    creator_short_url_user_agent: str = Field(
        default=(
            'Mozilla/5.0 (iPhone; CPU iPhone OS 17_5 like Mac OS X) '
            'AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 '
            'Mobile/15E148 Safari/604.1'
        ),
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_SHORT_URL_USER_AGENT',
            'creator_short_url_user_agent',
        ),
        description='User-Agent for short-URL resolution requests.',
    )
    creator_session_probe_usernames: Annotated[
        list[str], NoDecode,
    ] = Field(
        default_factory=list,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_SESSION_PROBE_USERNAMES',
            'creator_session_probe_usernames',
        ),
        description=(
            'Comma-separated TikTok usernames (without @) of public '
            'creators that are expected to stay online, used by '
            'TIKTOK_SESSION_PROBE_ENABLED to test each new browser '
            'session by loading the profile page. A username whose '
            'account is gone is skipped for the next one; list two '
            'or three. Only used in browser fetch mode.'
        ),
    )

    @field_validator('creator_session_probe_usernames', mode='before')
    @classmethod
    def _split_probe_usernames(cls, value: Any) -> Any:
        value = TikTokScraperSettings.split_comma_list(value)
        if isinstance(value, list):
            return [str(item).strip().lstrip('@') for item in value]
        return value

    @field_validator('creator_log_level', mode='before')
    @classmethod
    def _normalize_creator_log_level(cls, v: str) -> str:
        return normalize_log_level(v)


def _validate_settings(settings: CreatorSettings) -> None:
    '''
    Validate runtime prerequisites; exit 1 with a message on any
    violation.
    '''
    if not settings.redis_dsn:
        print(
            'Error: Redis must be configured via '
            '--redis-dsn or REDIS_DSN',
        )
        sys.exit(1)
    if not settings.creator_data_directory:
        print(
            'Error: scraped creator data directory must be set via '
            '--creator-data-directory or TIKTOK_CREATOR_DATA_DIR',
        )
        sys.exit(1)
    if not os.path.isdir(settings.creator_data_directory):
        print(
            f'Directory {settings.creator_data_directory} does not '
            'exist. It will be created.',
        )
        os.makedirs(
            settings.creator_data_directory, exist_ok=True,
        )


def _creator_filename(creator: TikTokCreator) -> str:
    filename: str = creator_filename(
        PLATFORM, creator.sec_uid, creator.username,
    )
    if is_creator_name_file(filename):
        METRIC_FILES_WITHOUT_STABLE_ID.labels(
            platform=PLATFORM, scraper=SCRAPER_LABEL, entity=ENTITY,
        ).inc()
    return filename


def _below_min_subs(
    creator: TikTokCreator, settings: CreatorSettings,
) -> bool:
    '''True when the ``MIN_SUBS`` filter is enabled (a positive
    threshold) and *creator* reports fewer followers than it.
    Profiles without a follower count never get here: see
    ``_creator_from_detail``.'''
    minimum: int = max(settings.min_subs, 0)
    return minimum > 0 and creator.follower_count < minimum


def _effective_creator_concurrency(
    settings: CreatorSettings,
    ready_proxy_count: int,
) -> int:
    '''Return the hard per-process creator worker count.'''
    if ready_proxy_count <= 0:
        return 1
    requested: int = _resolve_creator_concurrency(
        settings, ready_proxy_count,
    )
    return max(1, min(requested, ready_proxy_count))


def _auto_creator_concurrency(
    proxy_count: int, num_processes: int,
) -> int:
    '''Derive fleet-wide concurrency from proxy count.'''
    if proxy_count <= 0:
        return 1
    return max(int(proxy_count), 1)


def _resolve_creator_concurrency(
    settings: CreatorSettings,
    proxy_count: int,
) -> int:
    '''Return explicit fleet-wide concurrency or the auto value.'''
    requested: int = int(settings.creator_concurrency)
    if requested > 0:
        return requested
    auto: int = _auto_creator_concurrency(
        proxy_count, settings.creator_num_processes,
    )
    if settings.creator_fetch_mode == FETCH_MODE_HTTP:
        return auto
    max_browsers: int = int(settings.creator_max_browsers)
    if max_browsers > 0:
        return min(auto, max_browsers)
    return auto


def _effective_process_count(
    requested_processes: int,
    total_concurrency: int,
    proxy_count: int,
) -> int:
    '''Return process count that cannot exceed worker/proxy capacity.'''
    requested: int = max(int(requested_processes), 1)
    capacity: int = max(int(total_concurrency), 1)
    if proxy_count > 0:
        capacity = min(capacity, int(proxy_count))
    return max(1, min(requested, capacity))



def _build_creator_identity_maps(
    settings: CreatorSettings,
) -> CreatorIdentityMaps:
    '''
    Build Redis-backed TikTok creator identity maps.

    Redis keys mirror the YouTube channel identity maps:
    ``tiktok:creator_map`` stores user_id -> username and
    ``tiktok:handle_map`` stores username -> user_id.
    '''
    user_id_to_username: RedisCreatorMap = RedisCreatorMap(
        settings.redis_dsn, platform=PLATFORM,
    )
    return CreatorIdentityMaps(
        user_id_to_username=user_id_to_username,
        username_to_user_id=RedisHandleMap(
            user_id_to_username.redis_client,
            platform=PLATFORM,
        ),
    )


async def _persist_creator_identity(
    creator: TikTokCreator,
    identity_maps: CreatorIdentityMaps,
) -> None:
    '''
    Persist identity lookups learned from a successful creator scrape.
    '''
    await identity_maps.user_id_to_username.put(
        creator.user_id, creator.username,
    )
    await identity_maps.username_to_user_id.put(
        creator.username, creator.user_id,
    )


def _creator_video_ids(creator: TikTokCreator) -> list[str]:
    '''Return unique video ids discovered from a creator scrape.'''
    seen: set[str] = set()
    out: list[str] = []
    for refs in (creator.videos, creator.reposts, creator.liked):
        for ref in refs:
            video_id: str = ref.video_id
            if video_id and video_id not in seen:
                seen.add(video_id)
                out.append(video_id)
    return out


async def _enqueue_creator_videos(
    creator: TikTokCreator,
    video_queue: VideoScrapeQueue,
) -> int:
    '''Queue the ids of videos discovered on a scraped creator.'''
    video_ids: list[str] = _creator_video_ids(creator)
    if not video_ids:
        return 0
    try:
        enqueued: int = await video_queue.enqueue_many(
            video_ids, source='tiktok_creator',
        )
    except Exception as exc:
        _LOGGER.warning(
            'Failed to enqueue TikTok creator videos',
            extra={
                'username': creator.username,
                'video_count': len(video_ids),
                'error': str(exc),
            },
        )
        return 0
    if enqueued:
        METRIC_SCRAPE_QUEUE_ENQUEUES.labels(
            platform=PLATFORM,
            scraper=SCRAPER_LABEL,
            entity='video',
            source='tiktok_creator',
        ).inc(enqueued)
    return enqueued


async def _handle_failure(
    exc: BaseException,
    username: str,
    queue: RedisCreatorQueue,
    settings: CreatorSettings,
    proxy_endpoint: str | None = None,
    *,
    claim: str = '',
    worker_id: str = '',
    proxy_ip: str = '',
    breaker: UnavailableBreaker | None = None,
    previously_scraped: bool = False,
) -> str:
    '''
    Classify *exc* and act: banned or missing accounts go through the
    soft and hard unavailable states; transient/rate-limit/auth errors
    are released with a retry floor; everything else, including
    ``restricted`` accounts (they exist, but the page does not show
    them), is released at the normal tier interval. Returns the reason.
    '''
    reason: str = classify_tiktok_error(exc)
    if reason == 'unavailable' and not isinstance(
        exc, TikTokResponseValidationError,
    ):
        # Only TikTok's own account status proves that an account is
        # gone, not the text of some other error.
        reason = 'other'
    miss: MissResult | None = None
    if reason == 'unavailable':
        miss = await record_miss(
            queue, username, claim, settings, PLATFORM,
            breaker=breaker, previously_scraped=previously_scraped,
            jitter_fraction=settings.creator_retry_jitter_fraction,
            error=str(exc), worker_id=worker_id, proxy_ip=proxy_ip,
        )
    elif breaker is not None and reason != 'local':
        breaker.record(
            previously_scraped=previously_scraped, unavailable=False,
        )
    if miss is not None:
        pass
    elif isinstance(exc, ApiFallbackError):
        # A fixed delay: the tier interval can be half a year.
        await queue.release(
            username,
            delay_seconds=jittered_retry_delay(
                API_FALLBACK_RETRY_SECONDS,
                settings.creator_retry_jitter_fraction,
            ),
        )
    elif reason in ('transient', 'rate_limit', 'auth'):
        retry_interval: float = settings.creator_retry_interval_seconds
        if reason == 'rate_limit':
            retry_interval = (
                settings.creator_rate_limit_retry_interval_seconds
            )
        retry_interval = jittered_retry_delay(
            retry_interval,
            settings.creator_retry_jitter_fraction,
        )
        await queue.release(
            username,
            retry_interval_seconds=retry_interval,
        )
        METRIC_SCRAPE_RETRIES.labels(
            platform=PLATFORM,
            scraper=SCRAPER_LABEL,
            entity=ENTITY,
            api=API_LABEL,
            reason=reason,
        ).inc()
    else:
        await queue.release(username)
    log_failure(
        _LOGGER, exc,
        'Creator scrape failed',
        extra={
            'username': username,
            'reason': reason,
            'error': str(exc),
            'proxy_endpoint': proxy_endpoint,
            'availability': miss.availability if miss else None,
            'unavailable_count': miss.count if miss else None,
            'retry_seconds': miss.delay_seconds if miss else None,
        },
    )
    return reason


def _video_ref_from_payload(payload: dict) -> TikTokVideoRef | None:
    '''Build a compact video reference from a TikTok item payload.'''
    video_id_raw: object = payload.get('id')
    if video_id_raw is None:
        return None
    video_id: str = str(video_id_raw)
    if not video_id:
        return None
    author: object = payload.get('author')
    username: str | None = None
    if isinstance(author, dict):
        author_username: object = author.get('uniqueId')
        if isinstance(author_username, str) and author_username:
            username = author_username
    elif isinstance(author, str) and author:
        username = author
    if not username:
        return None
    return TikTokVideoRef(
        video_id=video_id,
        username=username,
        url=f'https://www.tiktok.com/@{username}/video/{video_id}',
    )


async def _collect_video_refs_from_iterator(
    iterator: Any,
    count: int,
) -> list[TikTokVideoRef]:
    '''Collect compact refs from a TikTokApi async video iterator.
    ``count <= 0`` means unlimited.'''
    limited: bool = count > 0
    refs: list[TikTokVideoRef] = []
    async for video in iterator:
        payload: dict | None = getattr(video, 'as_dict', None)
        if not isinstance(payload, dict):
            continue
        ref: TikTokVideoRef | None = _video_ref_from_payload(payload)
        if ref is not None:
            refs.append(ref)
        if limited and len(refs) >= count:
            break
    return refs


async def _collect_repost_refs(
    api: Any,
    sec_uid: str,
    count: int,
) -> list[TikTokVideoRef]:
    '''
    Collect reposted videos via TikTok's web item-list endpoint.
    TikTokApi 7.6.0 exposes User.videos()/liked(), but not reposts.
    ``count <= 0`` means unlimited.
    '''
    limited: bool = count > 0
    refs: list[TikTokVideoRef] = []
    cursor: int = 0
    while not limited or len(refs) < count:
        resp: dict | None = await api.make_request(
            url=REPOST_ITEM_LIST_URL,
            params={
                'secUid': sec_uid,
                'count': (
                    min(35, count - len(refs))
                    if limited else 35
                ),
                'cursor': cursor,
            },
        )
        if resp is None:
            raise RuntimeError('TikTok returned an empty repost list')
        items: list = resp.get('itemList', [])
        if not items:
            break
        for item in items:
            if not isinstance(item, dict):
                continue
            ref: TikTokVideoRef | None = _video_ref_from_payload(item)
            if ref is not None:
                refs.append(ref)
            if limited and len(refs) >= count:
                break
        if not resp.get('hasMore', False):
            break
        next_cursor: int = int(resp.get('cursor', cursor))
        if next_cursor == cursor:
            break
        cursor = next_cursor
    return refs


def _playlist_ref_from_object(playlist: Any) -> TikTokPlaylistRef | None:
    '''Build a compact playlist reference from a TikTokApi Playlist.'''
    playlist_id_raw: object = getattr(playlist, 'id', None)
    if playlist_id_raw is None:
        return None
    playlist_id: str = str(playlist_id_raw)
    if not playlist_id:
        return None
    video_count: object = getattr(playlist, 'video_count', None)
    return TikTokPlaylistRef(
        playlist_id=playlist_id,
        name=getattr(playlist, 'name', None),
        video_count=(
            int(video_count) if video_count is not None else None
        ),
        cover_url=getattr(playlist, 'cover_url', None),
    )


async def _collect_playlist_refs_from_iterator(
    iterator: Any,
    count: int,
) -> list[TikTokPlaylistRef]:
    '''Collect compact refs from a TikTokApi async playlist iterator.'''
    refs: list[TikTokPlaylistRef] = []
    async for playlist in iterator:
        ref: TikTokPlaylistRef | None = _playlist_ref_from_object(
            playlist,
        )
        if ref is not None:
            refs.append(ref)
        if len(refs) >= count:
            break
    return refs


_PROFILE_STATE_MARKER: str = 'id="__UNIVERSAL_DATA_FOR_REHYDRATION__"'
_PROFILE_SETTLE_SECONDS: float = 12.0
_PROFILE_POLL_SECONDS: float = 0.25
_CAPTURE_ENDPOINTS: dict[str, str] = {
    '/api/post/item_list': 'videos',
    '/api/repost/item_list': 'reposts',
    '/api/user/playlist': 'playlists',
}
# Endpoint label per bucket, matching ``_endpoint_label`` in
# ``tiktok_camoufox_api`` so both fetch paths share one metric.
_CAPTURE_ENDPOINT_LABELS: dict[str, str] = {
    'videos': 'user_videos',
    'reposts': 'repost_videos',
    'playlists': 'user_playlists',
}


def _metrics_context(api: Any) -> tuple[str, str]:
    '''Return the (scraper, worker_id) labels bound to the API.'''
    scraper: str = str(getattr(api, '_scraper_label', 'tiktok_creator'))
    worker_id: str = str(getattr(api, '_worker_id', '0'))
    return scraper, worker_id


def _record_api_call(
    endpoint: str,
    outcome: str,
    scraper: str,
    worker_id: str,
    elapsed: float | None = None,
) -> None:
    '''Count one TikTok API call and, when measured, its latency.'''
    API_CALL_TOTAL.labels(
        platform='tiktok',
        scraper=scraper,
        endpoint=endpoint,
        outcome=outcome,
        worker_id=worker_id,
    ).inc()
    if elapsed is None:
        return
    API_CALL_DURATION_SECONDS.labels(
        platform='tiktok',
        scraper=scraper,
        endpoint=endpoint,
        worker_id=worker_id,
    ).observe(max(elapsed, 0.0))


def _outcome_label(
    outcome: ResponseOutcome,
    endpoint: str,
    http_status: int | None,
) -> str:
    '''Metric outcome for a validated response: ``success`` only
    when usable, else the failure reason the classifier assigns.'''
    try:
        raise_for_outcome(outcome, endpoint, http_status)
    except TikTokResponseValidationError as exc:
        return classify_tiktok_error(exc)
    return 'success'


def _int_status(value: object) -> int | None:
    '''*value* when it is a real HTTP status, else None.'''
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _request_latency_seconds(response: Any) -> float | None:
    '''Return a response's page-side round trip, when Playwright has it.

    ``timing`` values are milliseconds relative to the navigation
    start, so ``responseEnd - requestStart`` is the time the TikTok
    endpoint itself took.
    '''
    timing: Any = getattr(
        getattr(response, 'request', None), 'timing', None,
    )
    if not isinstance(timing, dict):
        return None
    start: Any = timing.get('requestStart')
    end: Any = timing.get('responseEnd')
    if not isinstance(start, (int, float)):
        return None
    if not isinstance(end, (int, float)):
        return None
    if end < start:
        return None
    return (end - start) / 1000.0


def _rehydration_user_detail(html: str) -> dict:
    '''Return the ``webapp.user-detail`` scope of a profile page.'''
    start: int = html.find(_PROFILE_STATE_MARKER)
    if start < 0:
        return {}
    begin: int = html.find('>', start) + 1
    end: int = html.find('</script>', begin)
    if begin <= 0 or end < 0:
        return {}
    try:
        data: Any = json.loads(html[begin:end])
    except json.JSONDecodeError:
        return {}
    if not isinstance(data, dict):
        return {}
    scope: Any = data.get('__DEFAULT_SCOPE__') or {}
    if not isinstance(scope, dict):
        return {}
    detail: Any = scope.get('webapp.user-detail') or {}
    return detail if isinstance(detail, dict) else {}


def _install_page_capture(
    page: Any, scraper: str, worker_id: str,
) -> tuple[dict[str, list[dict]], Any]:
    '''Record the API payloads the profile page fetches for itself.

    Every captured endpoint response is also counted in
    ``tiktok_api_call_total``, because these page-issued requests are
    the only ones the creator scraper makes; ``run_fetch_script``
    (which owns the counter for the main-world path) is not used.
    '''
    captured: dict[str, list[dict]] = {
        'videos': [], 'reposts': [], 'playlists': [],
    }
    tasks: set[asyncio.Task] = set()

    async def store(
        response: Any, bucket: str, started: float,
    ) -> None:
        endpoint: str = _CAPTURE_ENDPOINT_LABELS[bucket]
        status: int | None = _int_status(
            getattr(response, 'status', None),
        )
        outcome: str
        try:
            text: str = await response.text()
        except PlaywrightError:
            # Body already consumed or page closed.
            text = ''
            outcome = 'other'
        else:
            payload: Any = None
            parsed: bool = True
            if text.strip():
                try:
                    payload = json.loads(text)
                except ValueError:
                    parsed = False
            verdict: ResponseOutcome
            if not parsed or (
                payload is not None and not isinstance(payload, dict)
            ):
                verdict = (
                    http_outcome(status) or ResponseOutcome.MALFORMED
                )
            elif bucket == 'playlists':
                verdict = (
                    http_outcome(status)
                    or (
                        ResponseOutcome.OK if payload
                        else ResponseOutcome.SOFT_BLOCK
                    )
                )
            else:
                verdict = validate_item_list(status, payload or None)
            outcome = _outcome_label(verdict, ENDPOINT_ITEM_LIST, status)
            if (
                isinstance(payload, dict)
                and verdict in (
                    ResponseOutcome.OK, ResponseOutcome.VALID_EMPTY,
                )
            ):
                captured[bucket].append(payload)
        elapsed: float | None = _request_latency_seconds(response)
        if elapsed is None:
            elapsed = time.monotonic() - started
        _record_api_call(endpoint, outcome, scraper, worker_id, elapsed)

    def on_response(response: Any) -> None:
        url: str = getattr(response, 'url', '')
        for suffix, bucket in _CAPTURE_ENDPOINTS.items():
            if suffix in url:
                task: asyncio.Task = asyncio.ensure_future(
                    store(response, bucket, time.monotonic()),
                )
                tasks.add(task)
                task.add_done_callback(tasks.discard)
                return

    page.on('response', on_response)
    return captured, on_response


async def _load_profile_page(
    api: Any, username: str,
) -> tuple[dict, dict[str, list[dict]]]:
    '''
    Navigate to the creator's profile and harvest what its own
    requests bring back.

    TikTok answers ``/api/user/detail`` and ``/api/post/item_list``
    with an empty body when the call is issued by our main-world
    fetch, but serves the same endpoints to the page's own
    webmssdk-signed requests. Reading those responses avoids the
    signature problem: the rehydration JSON carries the user object
    and the item-list calls carry videos, reposts, and playlists.
    '''
    _, session = api._get_session()
    page = session.page
    limiter: Any = getattr(api, '_rate_limiter', None)
    if limiter is not None:
        await limiter.acquire(
            getattr(
                api, '_rate_limit_call_type', TikTokCallType.CREATOR_API,
            ),
            proxy=getattr(api, '_rate_limit_proxy', ''),
        )
    scraper: str
    worker_id: str
    scraper, worker_id = _metrics_context(api)
    captured, handler = _install_page_capture(page, scraper, worker_id)
    started: float = time.monotonic()
    api.last_http_status = None
    try:
        try:
            nav_response: Any = await page.goto(
                f'https://www.tiktok.com/@{username}',
                wait_until='domcontentloaded',
            )
        except Exception as exc:
            # The navigation is the only user-detail "call" left.
            _record_api_call(
                'user_info',
                classify_tiktok_error(exc),
                scraper,
                worker_id,
                time.monotonic() - started,
            )
            raise
        nav_elapsed: float = time.monotonic() - started
        nav_status: int | None = _int_status(
            getattr(nav_response, 'status', None),
        )
        api.last_http_status = nav_status
        deadline: float = time.monotonic() + _PROFILE_SETTLE_SECONDS
        while time.monotonic() < deadline and not captured['videos']:
            await asyncio.sleep(_PROFILE_POLL_SECONDS)
        await asyncio.sleep(_PROFILE_POLL_SECONDS * 4)
        html: str = await page.content()
        detail: dict = _rehydration_user_detail(html)
        # Success only once the profile payload validates.
        _record_api_call(
            'user_info',
            _outcome_label(
                validate_user_detail(nav_status, detail),
                ENDPOINT_USER_DETAIL,
                nav_status,
            ),
            scraper,
            worker_id,
            nav_elapsed,
        )
    finally:
        try:
            page.remove_listener('response', handler)
        except PlaywrightError:
            # Page already closed by a session quarantine.
            pass
    return detail, captured


def _refs_from_payloads(
    payloads: list[dict], count: int,
) -> list[TikTokVideoRef]:
    '''Flatten captured item-list payloads into compact video refs.'''
    limited: bool = count > 0
    seen: set[str] = set()
    refs: list[TikTokVideoRef] = []
    for payload in payloads:
        items: Any = payload.get('itemList') or []
        if not isinstance(items, list):
            continue
        for item in items:
            if not isinstance(item, dict):
                continue
            ref: TikTokVideoRef | None = _video_ref_from_payload(item)
            if ref is None or ref.video_id in seen:
                continue
            seen.add(ref.video_id)
            refs.append(ref)
            if limited and len(refs) >= count:
                return refs
    return refs


def _playlist_ref_from_payload(
    payload: dict,
) -> TikTokPlaylistRef | None:
    '''Build a compact playlist reference from a playlist payload.'''
    playlist_id: str = str(
        payload.get('mixId')
        or payload.get('playlistId')
        or payload.get('collectionId')
        or payload.get('id')
        or '',
    )
    if not playlist_id:
        return None
    name: Any = payload.get('name') or payload.get('title')
    video_count: Any = (
        payload.get('videoCount')
        or payload.get('total')
        or payload.get('itemCount')
    )
    cover: Any = payload.get('cover')
    cover_url: str | None = None
    if isinstance(cover, str):
        cover_url = cover
    elif isinstance(cover, dict):
        urls: Any = cover.get('urlList') or []
        if isinstance(urls, list) and urls:
            cover_url = str(urls[0])
    return TikTokPlaylistRef(
        playlist_id=playlist_id,
        name=str(name) if name else None,
        video_count=int(video_count) if video_count else None,
        cover_url=cover_url,
    )


def _playlist_refs_from_payloads(
    payloads: list[dict], count: int,
) -> list[TikTokPlaylistRef]:
    '''Flatten captured playlist payloads into playlist refs.'''
    limited: bool = count > 0
    seen: set[str] = set()
    refs: list[TikTokPlaylistRef] = []
    for payload in payloads:
        for key in ('playlistList', 'collectionList', 'mixList'):
            items: Any = payload.get(key) or []
            if not isinstance(items, list):
                continue
            for item in items:
                if not isinstance(item, dict):
                    continue
                ref: TikTokPlaylistRef | None = (
                    _playlist_ref_from_payload(item)
                )
                if ref is None or ref.playlist_id in seen:
                    continue
                seen.add(ref.playlist_id)
                refs.append(ref)
                if limited and len(refs) >= count:
                    return refs
    return refs


def _has_follower_count(detail: dict) -> bool:
    '''True when a validated user detail reports a usable follower
    count. ``TikTokCreator`` reads a missing one as 0, which would
    park the creator as ``low_subs``.'''
    user_info: dict = detail['userInfo']
    value: Any = {
        **(user_info.get('stats') or {}),
        **(user_info.get('statsV2') or {}),
    }.get('followerCount')
    if value is None or isinstance(value, bool):
        return False
    try:
        return int(value) >= 0
    except (TypeError, ValueError):
        return False


def _creator_from_detail(
    detail: dict, username: str, http_status: int | None = None,
) -> TikTokCreator:
    '''
    Build the creator from a profile's ``webapp.user-detail`` scope,
    raising when the response does not validate, has no follower
    count, or TikTok returned a different user.
    '''
    outcome: ResponseOutcome = validate_user_detail(http_status, detail)
    if outcome != ResponseOutcome.OK:
        raise TikTokProfileResponseError(
            detail,
            detail.get('statusMsg') or 'empty userInfo payload',
            outcome=outcome,
            http_status=http_status,
        )
    if not _has_follower_count(detail):
        raise TikTokProfileResponseError(
            detail, 'followerCount',
            outcome=ResponseOutcome.MALFORMED,
            http_status=http_status,
        )
    creator: TikTokCreator = TikTokCreator.from_user_info(detail)
    if creator.username.casefold() != username.casefold():
        raise TikTokProfileIdentityError(
            username, creator.username,
        )
    return creator


async def _scrape_one(
    api: Any, username: str, settings: CreatorSettings,
) -> TikTokCreator:
    '''
    Load the creator's profile page and build the record from what the
    page itself retrieved.

    TikTok returns an empty body to ``/api/user/detail`` and
    ``/api/post/item_list`` calls issued by our main-world fetch, but
    serves them to the page's own requests, so the page is the source
    of truth: its rehydration JSON carries the user object and its
    item-list requests carry the video, repost, and playlist payloads.
    '''
    detail, captured = await _load_profile_page(api, username)
    creator: TikTokCreator = _creator_from_detail(
        detail, username, _int_status(
            getattr(api, 'last_http_status', None),
        ),
    )
    if creator.private_account:
        return creator

    video_count: int = max(0, settings.creator_video_ref_count)
    playlist_count: int = max(
        0, settings.creator_playlist_ref_count,
    )

    creator.videos = _refs_from_payloads(captured['videos'], video_count)
    if creator.video_count > 0 and not creator.videos:
        raise TikTokVideoListResponseError(
            creator.username, creator.video_count,
        )
    creator.reposts = _refs_from_payloads(
        captured['reposts'], video_count,
    )
    if playlist_count > 0:
        creator.playlists = _playlist_refs_from_payloads(
            captured['playlists'], playlist_count,
        )
    return creator


class CreatorFetcher:
    '''
    How proxy workers reach TikTok. One implementation per
    ``TIKTOK_CREATOR_FETCH_MODE``; the worker loop, failure handling
    and bot-detection circuit are shared.
    '''

    async def scrape(
        self, proxy: str, username: str, settings: CreatorSettings,
    ) -> TikTokCreator:
        '''Scrape *username* through *proxy*.'''
        raise NotImplementedError

    async def gate(self, proxy: str) -> None:
        '''Consume one rate-limit token for a non-profile request.'''
        raise NotImplementedError

    async def quarantine(self, proxy: str) -> None:
        '''Drop *proxy*'s identity after repeated bot detection.'''
        raise NotImplementedError

    async def rebuild(self, proxy: str) -> bool:
        '''Give *proxy* a fresh identity; False retires its worker.'''
        raise NotImplementedError

    async def close(self) -> None:
        '''Release every per-proxy resource.'''
        raise NotImplementedError


class BrowserCreatorFetcher(CreatorFetcher):
    '''Profile page in a Camoufox session; collects video refs too.'''

    def __init__(self, pool: TikTokSessionPool) -> None:
        self._pool: TikTokSessionPool = pool

    async def scrape(
        self, proxy: str, username: str, settings: CreatorSettings,
    ) -> TikTokCreator:
        async with self._pool.session_for(proxy) as api:
            return await _scrape_one(api, username, settings)

    async def gate(self, proxy: str) -> None:
        await self._pool.gate_api_request(proxy)

    async def quarantine(self, proxy: str) -> None:
        await self._pool.quarantine(proxy)

    async def rebuild(self, proxy: str) -> bool:
        return await self._pool.rebuild(proxy)

    async def close(self) -> None:
        await self._pool.shutdown()


class HttpCreatorFetcher(CreatorFetcher):
    '''
    Profile page over httpx + curl-cffi (Chrome impersonation). The
    server-rendered ``webapp.user-detail`` scope carries the full
    user object but no videos, so only creator info is recorded.
    One client per proxy keeps TikTok's cookies between requests.
    '''

    def __init__(
        self, rate_limiter: TikTokRateLimiter, worker_id: str,
        api_fallback: ApiFallback[TikTokCreator] | None = None,
    ) -> None:
        self._rate_limiter: TikTokRateLimiter = rate_limiter
        self._worker_id: str = worker_id
        self._api_fallback: ApiFallback[TikTokCreator] | None = (
            api_fallback
        )
        self._clients: dict[str, httpx.AsyncClient] = {}

    def _client(self, proxy: str) -> httpx.AsyncClient:
        client: httpx.AsyncClient | None = self._clients.get(proxy)
        if client is None:
            client = httpx.AsyncClient(
                transport=TransferMetricsCurlTransport(
                    platform=PLATFORM,
                    scraper=SCRAPER_LABEL,
                    call='profile',
                    impersonate='chrome',
                    default_headers=True,
                    proxy=proxy,
                ),
                headers=_HTTP_PROFILE_HEADERS,
                follow_redirects=True,
                timeout=_HTTP_TIMEOUT_SECONDS,
            )
            self._clients[proxy] = client
        return client

    async def _profile_html(self, proxy: str, username: str) -> str:
        try:
            response: httpx.Response = await self._client(proxy).get(
                PROFILE_URL_TEMPLATE.format(username=username),
            )
        except httpx.HTTPError as exc:
            raise TikTokProfileHttpError(
                'tiktok profile http error: '
                f'{type(exc).__name__}: {exc}',
            ) from exc
        if response.status_code in _HTTP_BOT_STATUSES:
            raise TikTokProfileHttpError(
                f'tiktok bot detection: http {response.status_code}',
                http_status=response.status_code,
            )
        if response.status_code >= 400:
            raise TikTokProfileHttpError(
                'tiktok profile http error: '
                f'http {response.status_code}',
                http_status=response.status_code,
            )
        html: str = response.text
        if _PROFILE_STATE_MARKER not in html and any(
            marker in html[:8000].lower()
            for marker in _BOT_CHECK_MARKERS
        ):
            raise TikTokProfileHttpError(
                'tiktok bot detection: bot-check page',
                outcome=ResponseOutcome.SOFT_BLOCK,
            )
        return html

    async def scrape(
        self, proxy: str, username: str, settings: CreatorSettings,
    ) -> TikTokCreator:
        claimed: float = time.monotonic()
        try:
            return await self._scrape_page(proxy, username)
        except TikTokProfileResponseError as exc:
            if (
                self._api_fallback is None
                or exc.outcome is not ResponseOutcome.RESTRICTED
            ):
                raise
        return await self._api_fallback.lookup(
            username,
            settings.creator_claim_ttl_seconds
            - API_FALLBACK_CLAIM_MARGIN_SECONDS
            - (time.monotonic() - claimed),
        )

    async def _scrape_page(
        self, proxy: str, username: str,
    ) -> TikTokCreator:
        await self._rate_limiter.acquire(
            TikTokCallType.CREATOR_API, proxy=proxy,
        )
        started: float = time.monotonic()
        try:
            html: str = await self._profile_html(proxy, username)
            creator: TikTokCreator = _creator_from_detail(
                _rehydration_user_detail(html), username,
            )
        except Exception as exc:
            _record_api_call(
                'user_info',
                classify_tiktok_error(exc),
                SCRAPER_LABEL,
                self._worker_id,
                time.monotonic() - started,
            )
            raise
        # Success only once the profile payload validated.
        _record_api_call(
            'user_info',
            'success',
            SCRAPER_LABEL,
            self._worker_id,
            time.monotonic() - started,
        )
        return creator

    async def gate(self, proxy: str) -> None:
        await self._rate_limiter.acquire(
            TikTokCallType.CREATOR_API, proxy=proxy,
        )

    async def quarantine(self, proxy: str) -> None:
        client: httpx.AsyncClient | None = self._clients.pop(
            proxy, None,
        )
        if client is not None:
            await client.aclose()

    async def rebuild(self, proxy: str) -> bool:
        # The next scrape lazily creates a client with no cookies.
        return True

    async def close(self) -> None:
        if self._api_fallback is not None:
            await self._api_fallback.close()
        clients: list[httpx.AsyncClient] = list(self._clients.values())
        self._clients.clear()
        for client in clients:
            try:
                await client.aclose()
            except (httpx.HTTPError, RuntimeError, OSError):
                pass


@contextmanager
def _local_failures(what: str) -> Iterator[None]:
    '''Re-raise Redis and OS errors from our own storage and queue
    calls as TikTokLocalError (message carries the type only).'''
    try:
        yield
    except (redis_exceptions.RedisError, OSError) as exc:
        raise TikTokLocalError(
            f'local {what} failed: {type(exc).__name__}',
        ) from exc


async def _process_creator(
    username: str,
    proxy: str,
    fetcher: CreatorFetcher,
    queue: RedisCreatorQueue,
    video_queue: VideoScrapeQueue | None,
    fm: AssetFileManagement,
    settings: CreatorSettings,
    worker_id: str,
    proxy_ip: str,
    identity_maps: CreatorIdentityMaps,
    claim: str = '',
    breaker: UnavailableBreaker | None = None,
) -> str | None:
    '''
    Scrape one claimed creator through *proxy*, persist the record,
    re-tier by the freshly measured follower count, and release the
    claim. A creator below ``MIN_SUBS`` is not persisted: it is parked
    in the terminal ``low_subs`` state instead. Failures are classified
    and the claim is released/removed accordingly — a bad creator never
    kills the worker.
    '''
    outcome: str = 'error'
    try:
        timer: ScrapeTimer = ScrapeTimer.start()
        proxy_port: str = extract_proxy_port(proxy)
        previously_scraped: bool = False
        try:
            if breaker is not None:
                # Healthy TikTok creators have no queue state record;
                # the handle map knows who was scraped before.
                with _local_failures('identity maps'):
                    previously_scraped = (
                        await identity_maps.username_to_user_id.contains(
                            username,
                        )
                    )
            creator: TikTokCreator = await fetcher.scrape(
                proxy, username, settings,
            )
            if _below_min_subs(creator, settings):
                with _local_failures('queue'):
                    await queue.park_low_subs(
                        username,
                        creator.follower_count,
                        worker_id=worker_id,
                        proxy_ip=proxy_ip,
                    )
                METRIC_SCRAPE_LOW_SUBS.labels(
                    platform=PLATFORM,
                    scraper=SCRAPER_LABEL,
                    entity=ENTITY,
                ).inc()
                _LOGGER.info(
                    'Creator below MIN_SUBS; parked in low_subs state',
                    extra={
                        'username': username,
                        'follower_count': creator.follower_count,
                        'min_subs': settings.min_subs,
                    },
                )
            else:
                with _local_failures('file write'):
                    await save_scrape(
                        fm, _creator_filename(creator),
                        creator.to_dict(),
                        platform=PLATFORM, entity=ENTITY,
                        index=freshness_index(settings, SCRAPER_LABEL),
                    )
                METRIC_SCRAPE_RECORDS_WRITTEN.labels(
                    platform=PLATFORM,
                    scraper=SCRAPER_LABEL,
                    entity=ENTITY,
                ).inc()
                with _local_failures('identity maps'):
                    await _persist_creator_identity(
                        creator, identity_maps,
                    )
                enqueued_videos: int = 0
                if video_queue is not None:
                    enqueued_videos = await _enqueue_creator_videos(
                        creator, video_queue,
                    )
                if enqueued_videos:
                    _LOGGER.info(
                        'Queued TikTok creator videos for scrape',
                        extra={
                            'username': username,
                            'video_count': enqueued_videos,
                        },
                    )
                with _local_failures('queue'):
                    await queue.update_tier(
                        username, creator.follower_count,
                    )
                    await queue.forget_unavailable(username)
                    await queue.release(username)
            if breaker is not None:
                breaker.record(
                    previously_scraped=previously_scraped,
                    unavailable=False,
                )
            METRIC_SCRAPES_COMPLETED.labels(
                platform=PLATFORM, scraper=SCRAPER_LABEL, entity=ENTITY,
                api=API_LABEL, worker_id=worker_id, proxy_ip=proxy_ip,
                proxy_port=proxy_port,
                proxy_file='',
                channel_status='none',
            ).inc()
            observe_scrape(
                timer,
                platform=PLATFORM, scraper=SCRAPER_LABEL, entity=ENTITY,
                api=API_LABEL, outcome='success', worker_id=worker_id,
                innertube_calls='none',
            )
            outcome = 'success'
            return None
        except Exception as exc:
            reason: str = await _handle_failure(
                exc, username, queue, settings,
                proxy_endpoint=_proxy_endpoint(proxy),
                claim=claim, worker_id=worker_id, proxy_ip=proxy_ip,
                breaker=breaker, previously_scraped=previously_scraped,
            )
            METRIC_SCRAPE_FAILURES.labels(
                platform=PLATFORM, scraper=SCRAPER_LABEL, entity=ENTITY,
                api=API_LABEL, reason=reason, worker_id=worker_id,
                proxy_ip=proxy_ip, proxy_file='',
                proxy_port=proxy_port,
            ).inc()
            observe_scrape(
                timer,
                platform=PLATFORM, scraper=SCRAPER_LABEL, entity=ENTITY,
                api=API_LABEL, outcome='failure', worker_id=worker_id,
                innertube_calls='none',
            )
            outcome = (
                'unavailable' if reason == 'unavailable' else 'failed'
            )
            return reason
    finally:
        ATTEMPTS_PER_ITEM.labels(
            platform=PLATFORM, scraper=SCRAPER_LABEL, entity=ENTITY,
            outcome=outcome,
        ).observe(1)


def _sleep_until(due: float | None, idle_poll: float) -> float:
    '''Seconds to sleep: until the next due creator, bounded by
    *idle_poll*; *idle_poll* when nothing is queued.'''
    if due is None:
        return idle_poll
    delta: float = due - time.time()
    return max(0.0, min(delta, idle_poll))


def _short_url_graduation_weight(settings: CreatorSettings) -> int:
    '''Follower count routing a graduated handle to the next-to-lowest
    tier (matches the operator import default); re-tiered on first
    real scrape.'''
    tiers: list[TierConfig] = parse_priority_queues(
        settings.creator_priority_queues,
    )
    tier: TierConfig = tiers[-2] if len(tiers) >= 2 else tiers[-1]
    return max(tier.min_subscribers, 0)


async def _resolve_and_enqueue_short_url(
    short_url: str,
    proxy: str,
    queue: CreatorQueue,
    settings: CreatorSettings,
    worker_id: str,
    proxy_ip: str,
) -> None:
    '''Resolve a vm/vt short URL to a handle, graduate the handle into
    the queue, and discard the alias. Never raises — a bad short URL
    must not kill the worker.'''
    try:
        res = await resolve_creator_short_url(
            short_url,
            proxy=proxy,
            timeout=settings.creator_short_url_resolve_timeout_seconds,
            user_agent=settings.creator_short_url_user_agent,
        )
    except Exception as exc:  # defensive: resolver shouldn't raise
        log_failure(
            _LOGGER, exc,
            'Short URL resolution crashed',
            extra={'short_url': short_url, 'error': str(exc)},
        )
        await queue.reschedule_in(
            short_url,
            settings.creator_short_url_retry_interval_seconds,
        )
        METRIC_TIKTOK_SHORT_URL_RESOLUTIONS.labels(
            platform=PLATFORM, scraper=SCRAPER_LABEL, entity=ENTITY,
            outcome=ShortUrlOutcome.TRANSIENT.value,
        ).inc()
        return

    if res.outcome is ShortUrlOutcome.RESOLVED and res.handle:
        await queue.schedule_if_absent(
            res.handle, res.handle,
            _short_url_graduation_weight(settings),
        )
        await queue.discard_member(short_url)
    elif res.outcome is ShortUrlOutcome.TRANSIENT:
        await queue.reschedule_in(
            short_url,
            settings.creator_short_url_retry_interval_seconds,
        )
    else:
        await queue.discard_member(short_url)

    METRIC_TIKTOK_SHORT_URL_RESOLUTIONS.labels(
        platform=PLATFORM, scraper=SCRAPER_LABEL, entity=ENTITY,
        outcome=res.outcome.value,
    ).inc()
    _LOGGER.info(
        'Resolved TikTok short URL',
        extra={
            'short_url': short_url,
            'outcome': res.outcome.value,
            'handle': res.handle,
            'proxy_ip': proxy_ip,
            'proxy_port': extract_proxy_port(proxy),
            'worker_id': worker_id,
        },
    )


async def _proxy_worker(
    proxy: str,
    fetcher: CreatorFetcher,
    queue: RedisCreatorQueue,
    video_queue: VideoScrapeQueue | None,
    fm: AssetFileManagement,
    settings: CreatorSettings,
    shutdown_event: asyncio.Event,
    worker_id: str,
    identity_maps: CreatorIdentityMaps,
    breaker: UnavailableBreaker | None = None,
) -> None:
    '''
    One async worker bound to *proxy*. Claims one due creator at a
    time from the shared queue and scrapes it through *fetcher* on
    this proxy, sleeping until the next is due when the queue is empty.
    Touches the watchdog every wave (incl. idle) so a healthy idle
    worker is never reaped.
    '''
    proxy_ip: str = extract_proxy_ip(proxy)
    proxy_port: str = extract_proxy_port(proxy)
    consecutive_bot_failures: int = 0
    circuit_events: int = 0
    _LOGGER.info(
        'TikTok creator proxy worker started',
        extra={
            'proxy_endpoint': _proxy_endpoint(proxy),
            'worker_id': worker_id,
        },
    )
    while not shutdown_event.is_set():
        Watchdog.get().touch_work()
        # Every task here shares worker_id, so that cannot tell claims
        # apart.
        claim: str = f'{worker_id}:{uuid4().hex}'
        try:
            batch: list[tuple[str, str, float]] = (
                await queue.claim_batch(
                    1, worker_id,
                    claim_ttl=settings.creator_claim_ttl_seconds,
                    claim_identity=claim,
                )
            )
        except Exception as exc:
            _LOGGER.warning(
                'claim_batch failed',
                extra={
                    'proxy_ip': proxy_ip,
                    'proxy_port': proxy_port,
                    'error': str(exc),
                },
            )
            await asyncio.sleep(
                settings.creator_queue_idle_poll_seconds,
            )
            continue
        if not batch:
            due: float | None = await queue.next_due_time()
            await asyncio.sleep(
                _sleep_until(
                    due, settings.creator_queue_idle_poll_seconds,
                ),
            )
            continue
        username: str = batch[0][0]
        if is_tiktok_short_url(username):
            await fetcher.gate(proxy)
            await _resolve_and_enqueue_short_url(
                username, proxy, queue, settings, worker_id, proxy_ip,
            )
            continue
        outcome: str | None = await _process_creator(
            username, proxy, fetcher, queue, video_queue, fm, settings,
            worker_id, proxy_ip, identity_maps, claim, breaker,
        )
        if outcome != 'rate_limit':
            consecutive_bot_failures = 0
            continue

        consecutive_bot_failures += 1
        threshold: int = max(
            settings.creator_bot_failure_threshold, 1,
        )
        if consecutive_bot_failures < threshold:
            continue

        _LOGGER.warning(
            'TikTok proxy bot-detection circuit opened; '
            'quarantining session',
            extra={
                'proxy_endpoint': _proxy_endpoint(proxy),
                'consecutive_failures': consecutive_bot_failures,
                'cooldown_seconds': (
                    min(
                        settings.creator_bot_cooldown_seconds
                        * (2 ** circuit_events),
                        settings.creator_bot_cooldown_max_seconds,
                    )
                ),
            },
        )
        await fetcher.quarantine(proxy)
        cooldown_seconds: float = jittered_retry_delay(
            min(
                settings.creator_bot_cooldown_seconds
                * (2 ** circuit_events),
                settings.creator_bot_cooldown_max_seconds,
            ),
            settings.creator_retry_jitter_fraction,
        )
        circuit_events += 1
        consecutive_bot_failures = 0
        _LOGGER.info(
            'TikTok proxy bot-detection cooldown sleeping',
            extra={
                'proxy_endpoint': _proxy_endpoint(proxy),
                'cooldown_seconds': cooldown_seconds,
                'circuit_events': circuit_events,
            },
        )
        await asyncio.sleep(cooldown_seconds)
        rebuilt: bool = await fetcher.rebuild(proxy)
        if not rebuilt:
            _LOGGER.error(
                'TikTok proxy session rebuild failed; retiring worker',
                extra={'proxy_endpoint': _proxy_endpoint(proxy)},
            )
            return
        _LOGGER.info(
            'TikTok proxy session rebuild succeeded; worker resumed',
            extra={
                'proxy_endpoint': _proxy_endpoint(proxy),
                'circuit_events': circuit_events,
            },
        )


async def _maintenance_loop(
    queue: CreatorQueue,
    settings: CreatorSettings,
    worker_id: str,
    shutdown_event: asyncio.Event,
) -> None:
    '''
    Periodic queue housekeeping: recover claims orphaned by crashed
    workers and publish per-tier queue sizes. Touches the watchdog
    each pass.
    '''
    loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
    next_orphan_recovery_at: float = 0.0
    while not shutdown_event.is_set():
        Watchdog.get().touch_work()
        try:
            now: float = loop.time()
            if now >= next_orphan_recovery_at:
                await _recover_creator_queue_orphans(queue)
                next_orphan_recovery_at = (
                    now
                    + settings.creator_orphan_recovery_interval_seconds
                )
            sizes: dict[int, int] = (
                await queue.queue_sizes_by_tier()
            )
            METRIC_SCRAPE_QUEUE_SIZE.labels(
                platform=PLATFORM,
                scraper=SCRAPER_LABEL,
                entity=ENTITY,
                state='queued',
                worker_id=worker_id,
            ).set(sum(sizes.values()))
            for tier, count in sizes.items():
                METRIC_SCRAPE_QUEUE_SIZE.labels(
                    platform=PLATFORM,
                    scraper=SCRAPER_LABEL,
                    entity=ENTITY,
                    state=f'tier:{tier}',
                    worker_id=worker_id,
                ).set(count)
        except Exception as exc:
            _LOGGER.warning(
                'maintenance loop pass failed',
                extra={'error': str(exc)},
            )
        await asyncio.sleep(settings.creator_queue_idle_poll_seconds)


async def _recover_creator_queue_orphans(
    queue: CreatorQueue,
) -> int:
    '''
    Recover queue orphans without running the Redis-wide Lua recovery.

    ``cleanup_stale_claims`` is implemented by ``RedisCreatorQueue`` as a
    single Lua script that scans every creator while holding Redis'
    event loop. The batched scanner yields between HSCAN/pipeline
    chunks, so other scrapers can keep using Redis.
    '''
    breakdown: dict[int, dict[str, int]] | None = (
        await queue.scan_and_recover_orphans_with_fleet_lock(
            recover=True,
        )
    )
    if breakdown is None:
        return 0
    recovered: int = sum(
        counts.get('orphan', 0)
        for counts in breakdown.values()
    )
    if recovered:
        _LOGGER.info(
            'Recovered TikTok creator queue orphans',
            extra={'recovered': recovered},
        )
    return recovered


def _build_queue(
    settings: CreatorSettings,
    worker_id: str,
    tiers: list[TierConfig],
) -> RedisCreatorQueue:
    '''Build the Redis-backed creator queue.'''
    queue: RedisCreatorQueue = RedisCreatorQueue(
        settings.redis_dsn, worker_id, PLATFORM,
        key_namespace='scrape',
    )
    queue._tiers = tiers
    queue._key_queues = queue._build_queue_keys(tiers)
    return queue


def _build_video_queue(redis: Any) -> VideoScrapeQueue:
    '''
    Build the TikTok video scrape queue: backlog-server when
    ``BACKLOG_SERVER_DSN`` is set, else Redis through *redis*.
    '''
    return make_video_scrape_queue(
        platform=PLATFORM,
        redis=redis,
        settings=VideoScrapeQueueSettings(),
        component='tiktok-creator-video-queue',
    )


def _raise_fd_limit() -> None:
    '''Raise the open-file soft limit to the hard limit (one Camoufox
    Firefox per proxy plus sockets is fd-heavy).'''
    hard: int
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target: int = (
        hard if hard != resource.RLIM_INFINITY else _FD_TARGET
    )
    resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))


def _session_probe(settings: CreatorSettings) -> SessionProbe | None:
    '''The pool's session probe: load a known creator's profile page
    the way the scraper does. None when probing is off.'''
    return make_creator_session_probe(
        settings.session_probe_enabled,
        list(settings.creator_session_probe_usernames),
        _load_profile_page,
    )


async def _start_browser_fetcher(
    ctx: ScraperRunContext,
    settings: CreatorSettings,
    worker_id: str,
) -> tuple[CreatorFetcher, list[str], asyncio.Task | None]:
    '''
    Bootstrap one Camoufox browser per proxy in this child's slice.
    Returns the fetcher, the proxies whose browser came up, and the
    ms_token refresh task (``None`` when nothing bootstrapped).
    '''
    proxy_limit: int = _effective_creator_concurrency(
        settings, len(ctx.proxies),
    )
    pool_proxies: list[str] = ctx.proxies[:proxy_limit]
    pool: TikTokSessionPool = TikTokSessionPool(
        proxies=pool_proxies,
        state_dir=settings.session_state_dir,
        ms_token_ttl_seconds=settings.ms_token_ttl_seconds,
        rate_limiter=ctx.rate_limiter,
        scraper_label=SCRAPER_LABEL,
        api_call_type=TikTokCallType.CREATOR_API,
        worker_id=worker_id,
        refresh_fraction=settings.ms_token_refresh_fraction,
        bootstrap_timeout_ms=settings.session_bootstrap_timeout_ms,
        suppress_resource_types=settings.suppress_resource_type_list,
        browser_webgl=settings.browser_webgl,
        browser_max_age_seconds=settings.browser_max_age_seconds,
        probe=_session_probe(settings),
        probe_timeout_seconds=settings.session_probe_timeout_seconds,
    )
    await pool.bootstrap()
    ready: list[str] = pool.ready_proxies()
    if not ready:
        _LOGGER.error(
            'No proxies bootstrapped; nothing to scrape',
            extra={
                'requested': len(ctx.proxies),
                'selected': len(pool_proxies),
            },
        )
        return BrowserCreatorFetcher(pool), [], None
    refresh_task: asyncio.Task = asyncio.create_task(
        pool.run_refresh_loop(
            settings.ms_token_refresh_interval_seconds,
        ),
    )
    return BrowserCreatorFetcher(pool), ready, refresh_task


def _start_http_fetcher(
    ctx: ScraperRunContext, worker_id: str,
) -> tuple[CreatorFetcher, list[str]]:
    '''
    Build the curl-cffi fetcher. Every proxy URL in the slice is
    usable; ``local://`` source-IP entries are not supported by the
    curl transport and are skipped.
    '''
    usable: list[str] = [
        proxy for proxy in ctx.proxies
        if not proxy.startswith('local://')
    ]
    skipped: int = len(ctx.proxies) - len(usable)
    if skipped:
        _LOGGER.warning(
            'Skipping local:// entries in http fetch mode',
            extra={'skipped': skipped},
        )
    if not usable:
        _LOGGER.error(
            'No usable proxies for http fetch mode; nothing to scrape',
            extra={'requested': len(ctx.proxies)},
        )
    fetcher: HttpCreatorFetcher = HttpCreatorFetcher(
        ctx.rate_limiter, worker_id, _build_api_fallback(ctx, worker_id),
    )
    return fetcher, usable


def _build_api_fallback(
    ctx: ScraperRunContext, worker_id: str,
) -> ApiFallback[TikTokCreator] | None:
    '''The API lookup for restricted creators, or None when off.'''
    settings: CreatorSettings = ctx.settings  # type: ignore[assignment]
    proxy: str | None = settings._api_fallback_proxy
    if proxy is None:
        return None
    _LOGGER.info(
        'Looking up restricted creators through the TikTok API',
        extra={'proxy_endpoint': _proxy_endpoint(proxy)},
    )
    return ApiFallback(
        proxy,
        ctx.rate_limiter,
        lambda: CamoufoxLookupBrowser.open(
            proxy, SCRAPER_LABEL, worker_id,
        ),
        _creator_from_detail,
        platform=PLATFORM,
        scraper_label=SCRAPER_LABEL,
        worker_id=worker_id,
        max_age_seconds=settings.browser_max_age_seconds,
    )


async def _run_worker(ctx: ScraperRunContext) -> None:
    '''
    Leaf worker of the supervisor tree. Starts the configured fetcher
    (curl-cffi clients, or one Camoufox browser per proxy), attaches
    to the Redis priority queue, then runs one worker per usable
    proxy plus the queue-maintenance (and, for browsers, ms_token
    refresh) background tasks until shutdown.
    '''
    _raise_fd_limit()
    settings: CreatorSettings = ctx.settings  # type: ignore[assignment]
    worker_id: str = settings.worker_id or get_worker_id()

    fm: AssetFileManagement = AssetFileManagement(
        settings.creator_data_directory,
        prefix_rankings=PREFIX_RANKINGS,
        username_prefixes=USERNAME_PREFIXES,
    )
    tiers: list[TierConfig] = parse_priority_queues(
        settings.creator_priority_queues,
    )
    identity_maps: CreatorIdentityMaps = _build_creator_identity_maps(
        settings,
    )
    fetcher: CreatorFetcher
    ready: list[str]
    refresh_task: asyncio.Task | None = None
    video_queue: VideoScrapeQueue | None = None
    video_queue_redis: Any = None
    if settings.creator_fetch_mode == FETCH_MODE_BROWSER:
        fetcher, ready, refresh_task = await _start_browser_fetcher(
            ctx, settings, worker_id,
        )
    else:
        fetcher, ready = _start_http_fetcher(ctx, worker_id)
    if not ready:
        await fetcher.close()
        return

    queue: RedisCreatorQueue = _build_queue(settings, worker_id, tiers)
    if settings.creator_fetch_mode == FETCH_MODE_BROWSER:
        # Only the browser collects video refs worth queueing.
        video_queue_redis = redis_from_url(
            settings.redis_dsn,
            component='tiktok-creator-video-queue',
            decode_responses=True,
        )
        video_queue = _build_video_queue(video_queue_redis)

    shutdown_event: asyncio.Event = asyncio.Event()
    maintenance_task: asyncio.Task = asyncio.create_task(
        _maintenance_loop(
            queue, settings, worker_id, shutdown_event,
        ),
    )
    active_proxies: list[str] = ready[
        :_effective_creator_concurrency(settings, len(ready))
    ]
    _LOGGER.info(
        'TikTok creator active proxy selection complete',
        extra={
            'fetch_mode': settings.creator_fetch_mode,
            'requested': len(ctx.proxies),
            'ready': len(ready),
            'active': len(active_proxies),
            'configured_concurrency': settings.creator_concurrency,
            'active_proxy_endpoints': [
                _proxy_endpoint(proxy) for proxy in active_proxies
            ],
            'idle_ready_proxy_count': max(
                len(ready) - len(active_proxies), 0,
            ),
            'worker_id': worker_id,
        },
    )
    breaker: UnavailableBreaker = build_breaker(
        settings, PLATFORM, worker_id,
    )
    worker_tasks: list[asyncio.Task] = [
        asyncio.create_task(
            _proxy_worker(
                proxy, fetcher, queue, video_queue, fm, settings,
                shutdown_event, worker_id, identity_maps, breaker,
            ),
        )
        for proxy in active_proxies
    ]
    _LOGGER.info(
        'TikTok creator scrape daemon running',
        extra={'workers': len(worker_tasks), 'worker_id': worker_id},
    )
    try:
        await asyncio.gather(*worker_tasks)
    finally:
        shutdown_event.set()
        background: list[asyncio.Task] = [maintenance_task]
        if refresh_task is not None:
            background.append(refresh_task)
        for task in background:
            task.cancel()
        await asyncio.gather(*background, return_exceptions=True)
        if video_queue_redis is not None:
            await video_queue_redis.aclose()
            await close_backlog_clients()
        await fetcher.close()


def _build_tiktok_rate_limiter(
    settings: ScraperSettings,
) -> TikTokRateLimiter:
    return TikTokRateLimiter(
        state_dir=settings.rate_limiter_state_dir,
        redis_dsn=settings.redis_dsn,
    )


def _reserve_api_fallback_proxy(settings: CreatorSettings) -> None:
    '''Set a proxy aside for the API lookups, when they are on and can
    run; say why when they cannot.'''
    if not settings.creator_api_fallback:
        return
    usable: list[str] = [
        proxy for proxy in settings.proxies
        if not proxy.startswith('local://')
    ]
    problem: str | None = None
    if settings.creator_fetch_mode != FETCH_MODE_HTTP:
        problem = "TIKTOK_CREATOR_FETCH_MODE is not 'http'"
    elif settings.creator_num_processes > 1:
        problem = 'TIKTOK_CREATOR_NUM_PROCESSES is more than 1'
        # Child processes inherit the environment; they must not each
        # start a browser.
        os.environ['TIKTOK_CREATOR_API_FALLBACK'] = 'false'
    elif len(usable) < 2:
        problem = 'it needs at least two proxies'
    if problem is not None:
        print(
            f'Warning: TIKTOK_CREATOR_API_FALLBACK is off: {problem}',
            file=sys.stderr,
        )
        return
    reserved: str = random.choice(usable)
    settings._api_fallback_proxy = reserved
    object.__setattr__(
        settings, 'proxies',
        [proxy for proxy in settings.proxies if proxy != reserved],
    )


def main() -> None:
    '''Entry point: validate, then dispatch through ScraperRunner
    (supervisor when ``creator_num_processes > 1``, else worker).'''
    settings: CreatorSettings = CreatorSettings()
    _validate_settings(settings)
    _reserve_api_fallback_proxy(settings)
    proxy_count: int = len(settings.proxies)
    resolved_concurrency: int = _resolve_creator_concurrency(
        settings, len(settings.proxies),
    )
    if proxy_count > 0:
        resolved_concurrency = min(resolved_concurrency, proxy_count)
        object.__setattr__(
            settings, 'proxies',
            random_proxy_subset(
                list(settings.proxies), resolved_concurrency,
            ),
        )
        proxy_count = len(settings.proxies)
    process_count: int = _effective_process_count(
        settings.creator_num_processes,
        resolved_concurrency,
        proxy_count,
    )
    child_concurrencies: list[int] | None = (
        distribute_total_concurrency(resolved_concurrency, process_count)
        if process_count > 1 else None
    )
    settings.creator_num_processes = process_count
    settings.creator_concurrency = (
        resolved_concurrency if child_concurrencies is None
        else max(child_concurrencies)
    )
    os.environ['TIKTOK_CREATOR_CONCURRENCY'] = str(resolved_concurrency)

    runner: ScraperRunner = ScraperRunner(
        settings=settings,
        scraper_label=SCRAPER_LABEL,
        platform=PLATFORM,
        num_processes=process_count,
        concurrency=resolved_concurrency,
        metrics_port=settings.metrics_port,
        log_file=settings.creator_log_file,
        log_level=settings.creator_log_level,
        rate_limiter_factory=_build_tiktok_rate_limiter,
        client_required=False,
        split_proxy_pool=True,
        concurrency_env_var='TIKTOK_CREATOR_CONCURRENCY',
        child_concurrencies=child_concurrencies,
        browser_tmpdir=(
            settings.creator_fetch_mode == FETCH_MODE_BROWSER
            or settings._api_fallback_proxy is not None
        ),
    )
    sys.exit(runner.run_sync(_run_worker))


if __name__ == '__main__':
    main()
