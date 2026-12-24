#!/usr/bin/env python3

'''
TikTok video scrape daemon.

Consumes TikTok video ids from the TikTok video scrape queue
(backlog-server queue ``tiktok:video`` when ``BACKLOG_SERVER_DSN`` is
set, the Redis queue otherwise), fetches one item payload per id
through the Camoufox-backed TikTok session pool, maps it to
``TikTokVideo``, and writes Brotli JSON records to disk.

Design: docs/superpowers/specs/
2026-06-10-tiktok-video-scrape-tool-design.md

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import heapq
import json
import logging
import os
import re
import resource
import sys
import time
from typing import Annotated, Any, Awaitable, Callable, TypeVar

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import NoDecode
from redis import exceptions as redis_exceptions
from TikTokApi.exceptions import TikTokException

from scrape_exchange.connectivity import (
    is_connectivity_error,
    log_failure,
)
from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.proxy_loader import proxy_file_label
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.scraper_metrics import (
    observe_scrape,
    METRIC_SCRAPE_FAILURES,
    METRIC_SCRAPE_QUEUE_SIZE,
    METRIC_SCRAPE_RECORDS_WRITTEN,
    METRIC_SCRAPE_RETRIES,
    METRIC_SCRAPES_COMPLETED,
    METRIC_VIDEO_RATE_LIMIT_DEFERRALS,
)
from scrape_exchange.retry_jitter import jittered_retry_delay
from scrape_exchange.wait_tracking import ScrapeTimer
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
    TikTokRateLimiter,
    TikTokSessionPool,
    TikTokVideo,
    TikTokCallType,
    classify_tiktok_error,
)
from scrape_exchange.tiktok.settings import TikTokScraperSettings
from scrape_exchange.tiktok.tiktok_error_classification import (
    TikTokLocalError,
)
from scrape_exchange.tiktok.tiktok_metrics import ATTEMPTS_PER_ITEM
from scrape_exchange.tiktok.tiktok_response_validation import (
    ENDPOINT_VIDEO_DETAIL,
    ResponseOutcome,
    TikTokResponseValidationError,
    check_response,
    video_item_from_response,
)
from scrape_exchange.tiktok.tiktok_session_pool import DIRECT_SESSION_PROXY
from scrape_exchange.tiktok.tiktok_session_probe import (
    SessionProbe,
    make_video_session_probe,
)
from scrape_exchange.util import extract_proxy_ip, extract_proxy_port
from scrape_exchange.video_queue_factory import (
    close_backlog_clients,
    make_video_scrape_queue,
)
from scrape_exchange.video_scrape_queue import (
    VideoScrapeQueue,
    VideoScrapeQueueSettings,
    VideoState,
)
from scrape_exchange.watchdog import Watchdog
from scrape_exchange.worker_id import get_worker_id


_LOGGER: logging.Logger = logging.getLogger(__name__)

SCRAPER_LABEL: str = 'tiktok_video'
PLATFORM: str = 'tiktok'
ENTITY: str = 'video'
API_LABEL: str = 'tiktokapi'

VIDEO_FILE_PREFIX: str = 'tiktok-video-'
VIDEO_FILE_POSTFIX: str = '.json.br'
# Queue entries are bare ids; URL entries predate that and are still
# accepted.
VIDEO_URL_RE: re.Pattern[str] = re.compile(
    r'https?://(?:www\.)?tiktok\.com/@[^/]+/video/([^/?#]+)'
)
# TikTok serves the video page for any handle, so the placeholder '_'
# stands in for the author, who is not known from the id alone.
VIDEO_PAGE_URL_TEMPLATE: str = 'https://www.tiktok.com/@_/video/{video_id}'

_FD_TARGET: int = 1_048_576
_REDIS_RETRY_INITIAL_SECONDS: float = 1.0
_REDIS_RETRY_MAX_SECONDS: float = 60.0
_REDIS_RETRY_ERRORS: tuple[type[BaseException], ...] = (
    redis_exceptions.ConnectionError,
    redis_exceptions.TimeoutError,
)

_T = TypeVar('_T')


class VideoSettings(TikTokScraperSettings):
    '''Configuration for ``tt_video_scrape.py``.'''

    metrics_port: int = Field(
        default=9700,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_METRICS_PORT', 'metrics_port',
        ),
        description='Prometheus metrics port.',
    )
    video_concurrency: int = Field(
        default=0,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_CONCURRENCY',
            'TIKTOP_VIDEO_CONCURRENCY',
            'video_concurrency',
        ),
        description=(
            'Fleet-wide async worker upper bound. 0 means use proxy '
            'count, capped by TIKTOK_VIDEO_MAX_BROWSERS. In '
            'multi-process mode this budget is split across child '
            'processes.'
        ),
    )
    video_max_browsers: int = Field(
        default=12,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_MAX_BROWSERS', 'video_max_browsers',
        ),
        description=(
            'Cap on browser sessions (one per proxy) when '
            'TIKTOK_VIDEO_CONCURRENCY is 0. Each Camoufox browser '
            'uses roughly 250-300 MB of RAM. 0 = no cap.'
        ),
    )
    video_num_processes: int = Field(
        default=1,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_NUM_PROCESSES',
            'video_num_processes',
        ),
        description='Supervisor child count.',
    )
    video_log_file: str = Field(
        default='/dev/stdout',
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_LOG_FILE', 'video_log_file',
            'VIDEO_LOG_FILE', 'LOG_FILE', 'log_file',
        ),
        description='Log file path.',
    )
    video_log_level: str = Field(
        default='INFO',
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_LOG_LEVEL', 'video_log_level',
            'VIDEO_LOG_LEVEL', 'LOG_LEVEL', 'log_level',
        ),
        description='Logging level.',
    )
    video_queue_batch: int = Field(
        default=50,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_QUEUE_BATCH', 'VIDEO_QUEUE_BATCH',
            'video_queue_batch',
        ),
        description='Number of video ids popped per queue batch.',
    )
    video_queue_idle_poll_seconds: float = Field(
        default=2.0,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_QUEUE_IDLE_POLL_SECONDS',
            'VIDEO_QUEUE_IDLE_POLL_SECONDS',
            'video_queue_idle_poll_seconds',
        ),
        description='Sleep between empty queue polls.',
    )
    video_transient_max_attempts: int = Field(
        default=3,
        ge=1,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_TRANSIENT_MAX_ATTEMPTS',
            'VIDEO_TRANSIENT_MAX_ATTEMPTS',
            'video_transient_max_attempts',
        ),
        description='Transient attempts before FAILED.',
    )
    video_transient_backoff_seconds: int = Field(
        default=30,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_TRANSIENT_BACKOFF_SECONDS',
            'VIDEO_TRANSIENT_BACKOFF_SECONDS',
            'video_transient_backoff_seconds',
        ),
        description='Backoff between transient attempts.',
    )
    video_session_probe_ids: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_SESSION_PROBE_IDS', 'video_session_probe_ids',
        ),
        description=(
            'Comma-separated ids of public TikTok videos that are '
            'expected to stay online, used by '
            'TIKTOK_SESSION_PROBE_ENABLED to test each new browser '
            'session by fetching the video page. A video that is gone '
            'is skipped for the next one; list two or three.'
        ),
    )

    video_rate_limit_defer_enabled: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_RATE_LIMIT_DEFER_ENABLED',
            'video_rate_limit_defer_enabled',
        ),
        description=(
            'When true, a video that TikTok rate-limits is given back '
            'to the queue so any worker and proxy can retry it later, '
            'instead of being retried at once on the same proxy. It '
            'is never marked FAILED for rate limiting. When false, '
            'rate-limited videos are retried in place like other '
            'transient failures.'
        ),
    )
    video_rate_limit_defer_seconds: int = Field(
        default=1800,
        ge=0,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_RATE_LIMIT_DEFER_SECONDS',
            'video_rate_limit_defer_seconds',
        ),
        description=(
            'With a Redis video queue and deferral enabled, seconds '
            '(randomised by up to 20 percent) before a rate-limited '
            'video goes back to the queue. Not used with '
            'backlog-server, where the lease timeout decides.'
        ),
    )

    @field_validator('video_session_probe_ids', mode='before')
    @classmethod
    def _split_probe_ids(cls, value: Any) -> Any:
        return TikTokScraperSettings.split_comma_list(value)

    @field_validator('video_log_level', mode='before')
    @classmethod
    def _normalize_video_log_level(cls, value: str) -> str:
        return normalize_log_level(value)


def _validate_settings(settings: VideoSettings) -> None:
    if not settings.video_data_directory:
        print(
            'Error: scraped video data directory must be set via '
            '--tiktok-video-data-dir or TIKTOK_VIDEO_DATA_DIR',
            file=sys.stderr,
        )
        raise SystemExit(1)
    if not settings.redis_dsn:
        print(
            'Error: Redis must be configured via --redis-dsn or '
            'REDIS_DSN',
            file=sys.stderr,
        )
        raise SystemExit(1)
    if not os.path.isdir(settings.video_data_directory):
        print(
            f'Directory {settings.video_data_directory} does not '
            'exist. It will be created.',
            file=sys.stderr,
        )
        os.makedirs(settings.video_data_directory, exist_ok=True)


def _video_filename(video_id: str) -> str:
    return f'{VIDEO_FILE_PREFIX}{video_id}{VIDEO_FILE_POSTFIX}'


def _proxy_label(proxy: str | None) -> str:
    if not proxy:
        return 'none'
    if proxy == DIRECT_SESSION_PROXY:
        return 'direct'
    try:
        return extract_proxy_ip(proxy)
    except ValueError:
        return 'unknown'


def _proxy_file_label(proxy: str | None) -> str:
    if not proxy:
        return 'none'
    if proxy == DIRECT_SESSION_PROXY:
        return 'direct'
    return proxy_file_label(proxy)


async def _redis_operation_with_backoff(
    operation: str,
    call: Callable[[], Awaitable[_T]],
) -> _T:
    sleep_seconds: float = _REDIS_RETRY_INITIAL_SECONDS
    while True:
        try:
            return await call()
        except _REDIS_RETRY_ERRORS:
            _LOGGER.warning(
                'Redis operation failed; retrying',
                extra={
                    'operation': operation,
                    'sleep_seconds': sleep_seconds,
                },
                exc_info=True,
            )
            await asyncio.sleep(sleep_seconds)
            sleep_seconds = min(
                sleep_seconds * 2.0,
                _REDIS_RETRY_MAX_SECONDS,
            )


def _unwrap_video_payload(resp: dict) -> dict:
    '''Return an item payload from common TikTok response wrappers.'''
    item: dict | None = video_item_from_response(resp)
    if item is None:
        raise TikTokResponseValidationError(
            'tiktok response validation failed: endpoint='
            f'{ENDPOINT_VIDEO_DETAIL} outcome=malformed '
            'http_status=None',
            outcome=ResponseOutcome.MALFORMED,
            endpoint=ENDPOINT_VIDEO_DETAIL,
        )
    return item


def _video_id_from_ref(video_ref: str) -> str:
    '''Return the item id of a queue entry: a bare id or a video URL.'''
    if video_ref.isdigit():
        return video_ref
    match: re.Match[str] | None = VIDEO_URL_RE.match(video_ref)
    if not match:
        raise ValueError(
            'TikTok video queue entries must be video ids',
        )
    return match.group(1)


def _validation_error_from_tiktok(
    exc: TikTokException,
) -> TikTokResponseValidationError:
    '''Map a TikTokApi exception to a typed validation error. A
    non-2xx ``error_code`` is an HTTP error; anything else is a
    malformed page state. The raw response is never included.'''
    code: Any = getattr(exc, 'error_code', None)
    status: int | None = (
        code if isinstance(code, int) and not isinstance(code, bool)
        else None
    )
    outcome: ResponseOutcome = ResponseOutcome.MALFORMED
    http_status: int | None = None
    if status is not None and not 200 <= status < 300:
        outcome = ResponseOutcome.HTTP_ERROR
        http_status = status
    return TikTokResponseValidationError(
        'tiktok response validation failed: endpoint='
        f'{ENDPOINT_VIDEO_DETAIL} outcome={outcome.value} '
        f'http_status={http_status} cause={type(exc).__name__}',
        outcome=outcome,
        endpoint=ENDPOINT_VIDEO_DETAIL,
        http_status=http_status,
    )


async def _fetch_video_payload(api: Any, video_ref: str) -> dict:
    '''Fetch one TikTok item payload by queued video id.'''
    video_id: str = _video_id_from_ref(video_ref)
    video_obj: Any = api.video(id=video_id)
    # info() reads the page at .url. Setting it directly skips the
    # blocking HEAD request Video(url=...) makes to find the id.
    video_obj.url = VIDEO_PAGE_URL_TEMPLATE.format(video_id=video_id)
    try:
        resp: dict | None = await video_obj.info()
    except (KeyError, IndexError, json.JSONDecodeError) as exc:
        # TikTokApi indexing into a page state that lacks the item.
        raise TikTokResponseValidationError(
            'tiktok response validation failed: endpoint='
            f'{ENDPOINT_VIDEO_DETAIL} outcome=malformed '
            f'cause={type(exc).__name__}',
            outcome=ResponseOutcome.MALFORMED,
            endpoint=ENDPOINT_VIDEO_DETAIL,
        ) from exc
    except TikTokException as exc:
        # info() raises InvalidResponseException on a non-200 response
        # and on a page state with a bad structure or statusCode; map
        # it to the typed error so 403/429 count as rate limits.
        raise _validation_error_from_tiktok(exc) from exc
    # info() reads the page over plain HTTP and raises on non-200,
    # so there is no status to hand the validator.
    check_response(ENDPOINT_VIDEO_DETAIL, None, resp)
    return _unwrap_video_payload(resp)


def _build_queue(
    settings: VideoSettings, redis: Any,
) -> VideoScrapeQueue:
    '''Build the TikTok video queue: backlog-server when
    ``BACKLOG_SERVER_DSN`` is set, else Redis through *redis*.'''
    queue_settings: VideoScrapeQueueSettings = (
        VideoScrapeQueueSettings(
            video_queue_batch=settings.video_queue_batch,
            video_queue_idle_poll_seconds=(
                settings.video_queue_idle_poll_seconds
            ),
            video_transient_max_attempts=(
                settings.video_transient_max_attempts
            ),
            video_transient_backoff_seconds=(
                settings.video_transient_backoff_seconds
            ),
        )
    )
    return make_video_scrape_queue(
        platform=PLATFORM,
        redis=redis,
        settings=queue_settings,
        component='tiktok-video-queue',
    )


async def _scrape_to_disk(
    video_ref: str,
    *,
    api: Any,
    fm: AssetFileManagement,
) -> TikTokVideo:
    payload: dict = await _fetch_video_payload(api, video_ref)
    video: TikTokVideo = TikTokVideo.from_api(payload)
    try:
        await fm.write_file(
            _video_filename(video.video_id), video.to_dict(),
        )
    except OSError as exc:
        raise TikTokLocalError(
            f'local file write failed: {type(exc).__name__}',
        ) from exc
    METRIC_SCRAPE_RECORDS_WRITTEN.labels(
        platform=PLATFORM,
        scraper=SCRAPER_LABEL,
        entity=ENTITY,
    ).inc()
    return video


# 'local' (our own disk or queue failed) says nothing about the
# video, so it is retried in place like a transient failure.
_TRANSIENT_REASONS: frozenset[str] = frozenset({
    'transient', 'rate_limit', 'auth', 'local',
})
_UNAVAILABLE_REASONS: frozenset[str] = frozenset({
    'unavailable',
})


_DEFER_JITTER_FRACTION: float = 0.2
_DEFER_POLL_SECONDS: float = 30.0


class RateLimitDeferrer:
    '''Per-worker heap of rate-limited video ids on a queue without
    leases (Redis). Ids go back to the queue once their jittered due
    time has passed, so another worker can take them. Ids held when
    the worker stops are returned at once by :meth:`drain`.'''

    def __init__(
        self,
        queue: VideoScrapeQueue,
        defer_seconds: float,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._queue: VideoScrapeQueue = queue
        self._defer_seconds: float = defer_seconds
        self._clock: Callable[[], float] = clock
        self._heap: list[tuple[float, str]] = []

    def held(self) -> int:
        return len(self._heap)

    def defer(self, video_ref: str) -> None:
        delay: float = jittered_retry_delay(
            self._defer_seconds, _DEFER_JITTER_FRACTION,
        )
        heapq.heappush(self._heap, (self._clock() + delay, video_ref))

    async def _return(self, video_ref: str) -> None:
        try:
            await self._queue.return_to_queue(video_ref)
        except Exception:
            _LOGGER.warning(
                'Returning deferred video to queue failed',
                extra={'video_ref': video_ref},
                exc_info=True,
            )

    async def release_due(self) -> None:
        now: float = self._clock()
        while self._heap and self._heap[0][0] <= now:
            _, video_ref = heapq.heappop(self._heap)
            await self._return(video_ref)

    async def run(self) -> None:
        while True:
            await self.release_due()
            await asyncio.sleep(_DEFER_POLL_SECONDS)

    async def drain(self) -> None:
        while self._heap:
            _, video_ref = heapq.heappop(self._heap)
            await self._return(video_ref)


async def _scrape_one_queued(
    video_ref: str,
    *,
    queue: VideoScrapeQueue,
    settings: VideoSettings,
    pool: TikTokSessionPool,
    proxy: str,
    fm: AssetFileManagement,
    deferrer: RateLimitDeferrer | None = None,
) -> None:
    attempt_failures: list[tuple[int, str, str]] = []
    # Every failed attempt was a network/proxy problem: log at DEBUG.
    only_connectivity: bool = True
    outcome: str = 'error'
    reached: bool = False
    try:
        attempts_left: int = settings.video_transient_max_attempts
        last_reason: str = 'other'
        worker_id: str = get_worker_id()
        proxy_ip: str = _proxy_label(proxy)
        proxy_port: str = (
            extract_proxy_port(proxy)
            if proxy != DIRECT_SESSION_PROXY
            else 'none'
        )
        proxy_file: str = _proxy_file_label(proxy)

        def log_attempt_failures(
            message: str, level: int = logging.WARNING,
        ) -> None:
            video_id: str | None
            try:
                video_id = _video_id_from_ref(video_ref)
            except ValueError:
                video_id = None
            _LOGGER.log(
                level,
                message,
                extra={
                    'video_id': video_id,
                    'attempt_failures': [
                        list(entry) for entry in attempt_failures
                    ],
                },
            )

        while attempts_left > 0:
            timer: ScrapeTimer = ScrapeTimer.start()
            api: Any
            try:
                async with pool.session_for(proxy) as api:
                    await _scrape_to_disk(video_ref, api=api, fm=fm)
            except Exception as exc:
                reason: str = classify_tiktok_error(exc)
                attempt_number: int = len(attempt_failures) + 1
                attempt_failures.append((attempt_number, proxy_ip, reason))
                only_connectivity = (
                    only_connectivity and is_connectivity_error(exc)
                )
                last_reason = reason
                METRIC_SCRAPE_FAILURES.labels(
                    platform=PLATFORM,
                    scraper=SCRAPER_LABEL,
                    entity=ENTITY,
                    api=API_LABEL,
                    reason=reason,
                    worker_id=worker_id,
                    proxy_ip=proxy_ip,
                    proxy_port=proxy_port,
                    proxy_file=proxy_file,
                ).inc()
                observe_scrape(
                    timer,
                    platform=PLATFORM,
                    scraper=SCRAPER_LABEL,
                    entity=ENTITY,
                    api=API_LABEL,
                    outcome='failure',
                    worker_id=worker_id,
                    innertube_calls='none',
                )
                if reason in _UNAVAILABLE_REASONS:
                    outcome = 'unavailable'
                    await queue.mark(
                        video_ref,
                        state=VideoState.UNAVAILABLE,
                        last_error=reason,
                    )
                    reached = True
                    return
                if (
                    reason == 'rate_limit'
                    and settings.video_rate_limit_defer_enabled is True
                ):
                    # Do not retry on this blocked proxy. With leases the
                    # claim just expires; otherwise hold the id for later.
                    outcome = 'deferred'
                    if queue.has_leases:
                        backend: str = 'backlog'
                    elif deferrer is not None:
                        backend = 'redis'
                        deferrer.defer(video_ref)
                    else:
                        await queue.return_to_queue(video_ref)
                        backend = 'redis'
                    reached = True
                    METRIC_VIDEO_RATE_LIMIT_DEFERRALS.labels(
                        backend=backend,
                    ).inc()
                    log_attempt_failures(
                        'TikTok video deferred after rate limit',
                    )
                    return
                if reason in _TRANSIENT_REASONS:
                    attempts_left -= 1
                    await queue.bump_attempts(
                        video_ref, last_error=reason,
                    )
                    METRIC_SCRAPE_RETRIES.labels(
                        platform=PLATFORM,
                        scraper=SCRAPER_LABEL,
                        entity=ENTITY,
                        api=API_LABEL,
                        reason=reason,
                    ).inc()
                    if attempts_left > 0:
                        await asyncio.sleep(
                            settings.video_transient_backoff_seconds,
                        )
                        continue
                    break
                outcome = 'failed'
                await queue.mark(
                    video_ref,
                    state=VideoState.FAILED,
                    last_error=reason,
                )
                reached = True
                log_attempt_failures(
                    'TikTok video attempts exhausted',
                    logging.DEBUG if only_connectivity else logging.WARNING,
                )
                return
            else:
                outcome = 'success'
                await queue.complete(video_ref)
                reached = True
                METRIC_SCRAPES_COMPLETED.labels(
                    platform=PLATFORM,
                    scraper=SCRAPER_LABEL,
                    entity=ENTITY,
                    api=API_LABEL,
                    worker_id=worker_id,
                    proxy_ip=proxy_ip,
                    proxy_port=proxy_port,
                    proxy_file=proxy_file,
                    channel_status='none',
                ).inc()
                observe_scrape(
                    timer,
                    platform=PLATFORM,
                    scraper=SCRAPER_LABEL,
                    entity=ENTITY,
                    api=API_LABEL,
                    outcome='success',
                    worker_id=worker_id,
                    innertube_calls='none',
                )
                return
        if last_reason == 'local':
            # Our disk or queue failed, not the video: hand it back.
            outcome = 'returned'
            await queue.return_to_queue(video_ref)
            reached = True
            log_attempt_failures('TikTok video returned after local failures')
            return
        outcome = 'failed'
        await queue.mark(
            video_ref,
            state=VideoState.FAILED,
            last_error=f'transient retries exhausted: {last_reason}',
        )
        reached = True
        log_attempt_failures(
            'TikTok video attempts exhausted',
            logging.DEBUG if only_connectivity else logging.WARNING,
        )
    finally:
        attempts: int = len(attempt_failures) + int(outcome == 'success')
        ATTEMPTS_PER_ITEM.labels(
            platform=PLATFORM,
            scraper=SCRAPER_LABEL,
            entity=ENTITY,
            outcome=outcome if reached else 'error',
        ).observe(attempts)


async def _queue_driven_loop(
    queue: VideoScrapeQueue,
    settings: VideoSettings,
    pool: TikTokSessionPool,
    proxies: list[str],
    fm: AssetFileManagement,
    concurrency: int,
) -> None:
    if concurrency < 1:
        raise ValueError('concurrency must be >= 1')
    deferrer: RateLimitDeferrer | None = None
    if (
        settings.video_rate_limit_defer_enabled is True
        and not queue.has_leases
    ):
        deferrer = RateLimitDeferrer(
            queue, settings.video_rate_limit_defer_seconds,
        )
    inflight: asyncio.Queue[str] = asyncio.Queue(
        maxsize=max(settings.video_queue_batch, concurrency),
    )

    async def producer() -> None:
        while True:
            video_refs: list[str] = await _redis_operation_with_backoff(
                'tiktok video queue pop',
                lambda: queue.pop(settings.video_queue_batch),
            )
            if not video_refs:
                Watchdog.get().touch_work()
                await asyncio.sleep(
                    settings.video_queue_idle_poll_seconds,
                )
                continue
            for video_ref in video_refs:
                await inflight.put(video_ref)

    async def consumer(index: int) -> None:
        proxy: str = proxies[index % len(proxies)]
        while True:
            video_ref: str = await inflight.get()
            Watchdog.get().touch_work()
            try:
                await _scrape_one_queued(
                    video_ref,
                    queue=queue,
                    settings=settings,
                    pool=pool,
                    proxy=proxy,
                    fm=fm,
                    deferrer=deferrer,
                )
            except Exception as exc:
                log_failure(
                    _LOGGER, exc,
                    'Unexpected error scraping TikTok video',
                    extra={'video_ref': video_ref},
                    exc_info=True,
                    level=logging.ERROR,
                )
            finally:
                inflight.task_done()

    tasks: list[asyncio.Task[None]] = [
        asyncio.create_task(
            producer(), name='tiktok-video-queue-producer',
        ),
        *[
            asyncio.create_task(
                consumer(i),
                name=f'tiktok-video-queue-consumer-{i}',
            )
            for i in range(concurrency)
        ],
    ]
    if deferrer is not None:
        tasks.append(
            asyncio.create_task(
                deferrer.run(), name='tiktok-video-deferred-returns',
            ),
        )
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if deferrer is not None:
            await deferrer.drain()


async def _publish_video_queue_sizes(
    queue: VideoScrapeQueue,
    *,
    interval: float = 30.0,
) -> None:
    while True:
        try:
            counts: dict[VideoState, int] = (
                await queue.count_by_state()
            )
            for state, count in counts.items():
                METRIC_SCRAPE_QUEUE_SIZE.labels(
                    platform=PLATFORM,
                    scraper=SCRAPER_LABEL,
                    entity=ENTITY,
                    state=state.value,
                    worker_id='',
                ).set(count)
        except Exception:
            _LOGGER.warning(
                'TikTok video queue metrics publish failed',
                exc_info=True,
            )
        await asyncio.sleep(interval)


def _raise_fd_limit() -> None:
    hard: int
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target: int = (
        hard if hard != resource.RLIM_INFINITY else _FD_TARGET
    )
    resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))


def _session_probe(settings: VideoSettings) -> SessionProbe | None:
    '''The pool's session probe: fetch a known video the way the
    scraper does. None when probing is off.'''
    return make_video_session_probe(
        settings.session_probe_enabled,
        list(settings.video_session_probe_ids),
        _fetch_video_payload,
    )


async def _run_worker(ctx: ScraperRunContext) -> None:
    _raise_fd_limit()
    settings: VideoSettings = ctx.settings  # type: ignore[assignment]
    worker_id: str = settings.worker_id or get_worker_id()
    fm: AssetFileManagement = AssetFileManagement(
        settings.video_data_directory,
        prefix_rankings={'video': [VIDEO_FILE_PREFIX]},
    )
    proxy_limit: int = max(
        1,
        min(
            _resolve_video_concurrency(settings, len(ctx.proxies)),
            len(ctx.proxies),
        ),
    )
    pool_proxies: list[str] = ctx.proxies[:proxy_limit]
    pool: TikTokSessionPool = TikTokSessionPool(
        proxies=pool_proxies,
        state_dir=settings.session_state_dir,
        ms_token_ttl_seconds=settings.ms_token_ttl_seconds,
        rate_limiter=ctx.rate_limiter,
        scraper_label=SCRAPER_LABEL,
        api_call_type=TikTokCallType.VIDEO_API,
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
        await pool.shutdown()
        return

    queue_redis: Any = redis_from_url(
        settings.redis_dsn,
        component='tiktok-video-queue',
        decode_responses=True,
    )
    queue: VideoScrapeQueue = _build_queue(settings, queue_redis)
    configured: int = settings.video_concurrency
    concurrency: int = configured if configured > 0 else len(ready)
    concurrency = max(1, min(concurrency, len(ready)))

    refresh_task: asyncio.Task = asyncio.create_task(
        pool.run_refresh_loop(
            settings.ms_token_refresh_interval_seconds,
        ),
    )
    publisher_task: asyncio.Task | None = None
    if get_worker_id() == '1':
        publisher_task = asyncio.create_task(
            _publish_video_queue_sizes(queue),
        )
    try:
        await _queue_driven_loop(
            queue, settings, pool, ready, fm, concurrency,
        )
    finally:
        try:
            await queue.flush()
        except Exception:
            _LOGGER.exception('Flushing video backlog deletes failed')
        refresh_task.cancel()
        tasks: list[asyncio.Task] = [refresh_task]
        if publisher_task is not None:
            publisher_task.cancel()
            tasks.append(publisher_task)
        await asyncio.gather(*tasks, return_exceptions=True)
        await pool.shutdown()
        await queue_redis.aclose()
        await close_backlog_clients()


def _build_tiktok_rate_limiter(
    settings: ScraperSettings,
) -> TikTokRateLimiter:
    return TikTokRateLimiter(
        state_dir=settings.rate_limiter_state_dir,
        redis_dsn=settings.redis_dsn,
    )


def _resolve_video_concurrency(
    settings: VideoSettings,
    proxy_count: int,
) -> int:
    requested: int = int(settings.video_concurrency)
    if requested > 0:
        return requested
    auto: int = int(proxy_count) if proxy_count > 0 else 1
    max_browsers: int = int(settings.video_max_browsers)
    if max_browsers > 0:
        return min(auto, max_browsers)
    return auto


def _effective_process_count(
    requested_processes: int,
    total_concurrency: int,
    proxy_count: int,
) -> int:
    requested: int = max(int(requested_processes), 1)
    capacity: int = max(int(total_concurrency), 1)
    if proxy_count > 0:
        capacity = min(capacity, int(proxy_count))
    return max(1, min(requested, capacity))


def main() -> None:
    settings: VideoSettings = VideoSettings()
    _validate_settings(settings)
    proxy_count: int = len(settings.proxies)
    resolved_concurrency: int = _resolve_video_concurrency(
        settings, proxy_count,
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
        settings.video_num_processes,
        resolved_concurrency,
        proxy_count,
    )
    child_concurrencies: list[int] | None = (
        distribute_total_concurrency(resolved_concurrency, process_count)
        if process_count > 1 else None
    )
    settings.video_num_processes = process_count
    settings.video_concurrency = (
        resolved_concurrency if child_concurrencies is None
        else max(child_concurrencies)
    )
    os.environ['TIKTOK_VIDEO_CONCURRENCY'] = str(resolved_concurrency)
    runner: ScraperRunner = ScraperRunner(
        settings=settings,
        scraper_label=SCRAPER_LABEL,
        platform=PLATFORM,
        num_processes=process_count,
        concurrency=resolved_concurrency,
        metrics_port=settings.metrics_port,
        log_file=settings.video_log_file,
        log_level=settings.video_log_level,
        rate_limiter_factory=_build_tiktok_rate_limiter,
        client_required=False,
        split_proxy_pool=True,
        concurrency_env_var='TIKTOK_VIDEO_CONCURRENCY',
        child_concurrencies=child_concurrencies,
        browser_tmpdir=True,
    )
    sys.exit(runner.run_sync(_run_worker))


if __name__ == '__main__':
    main()
