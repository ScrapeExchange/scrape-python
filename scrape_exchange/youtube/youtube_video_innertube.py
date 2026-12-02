'''
Uses InnerTube to parse data about a video. It is separate from YouTubeVideo
class to keep the source files to a managable length

:author     : boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import logging
import re
import time

import httpx2

from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from innertube import InnerTube
from innertube.errors import RequestError as InnerTubeRequestError
from prometheus_client import Counter, Histogram

from scrape_exchange.youtube.youtube_channel_tabs import (
    borrow_pooled_innertube_for_entry,
    borrow_pooled_player_innertube_for_entry,
    borrow_pooled_transcript_innertube_for_entry,
    refresh_pooled_innertube_for_entry,
    refresh_pooled_transcript_innertube_for_entry,
    refresh_pooled_web_innertube_for_entry,
    release_pooled_innertube,
    release_pooled_player_innertube,
    release_pooled_transcript_innertube,
    run_on_innertube_executor,
)

from dateutil import parser as dateutil_parser

from .youtube_caption import YouTubeCaption
from scrape_exchange.rate_limiter import RateLimitWaitExceeded
from scrape_exchange.worker_id import get_worker_id
from .video_age import DEFAULT_VIDEO_PUBLISH_CUTOFF, raise_if_too_old
from scrape_exchange.wait_tracking import tracked_sleep
from scrape_exchange.proxy_loader import proxy_file_label
from .youtube_video_badges import (
    extract_content_disclosure, extract_hype_points, extract_video_badges,
)
from scrape_exchange.util import extract_proxy_ip, extract_proxy_port
from .youtube_client import METRIC_YT_REQUEST_DURATION, _get_scraper
from .innertube_calls import record_call
from .youtube_format import YouTubeFormat
from .youtube_rate_limiter import YouTubeRateLimiter, YouTubeCallType
from .youtube_thumbnail import YouTubeThumbnail
from .youtube_transcript import (
    build_panel_body, caption_languages, detect_audio_language,
    has_transcript_panel, match_language, parse_transcript_panel,
)
from .youtube_videochapter import YouTubeVideoChapter

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from .youtube_video import YouTubeVideo


_INNERTUBE_CALL_LOCKS: dict[int, asyncio.Lock] = {}

# Time an InnerTube call spends queued before its HTTP request starts:
# phase 'lock' waits for the per-client lock (one call per pooled client
# at a time), phase 'executor' waits for a free InnerTube executor
# thread (INNERTUBE_EXECUTOR_THREADS). api_request_duration_seconds
# excludes this wait.
METRIC_INNERTUBE_CALL_WAIT: Histogram = Histogram(
    'innertube_call_wait_seconds',
    'Seconds an InnerTube call waited before its HTTP request started, '
    'by call (player, next, get_panel) and phase (lock: per-client '
    'lock, executor: free InnerTube executor thread).',
    ['platform', 'scraper', 'call', 'phase', 'worker_id'],
    buckets=(
        0.001, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
        60.0,
    ),
)


@dataclass
class _CallTiming:
    '''When the HTTP request of one InnerTube call started, set from
    the executor thread by :func:`_call_innertube`.'''

    started: float | None = None

    def elapsed(self, fallback_start: float) -> float:
        '''Seconds since the HTTP request started, or since
        *fallback_start* when the call never got to run.'''
        return time.monotonic() - (
            self.started if self.started is not None else fallback_start
        )

_BOT_DETECTION_PENALTY_SECONDS: float = 300.0


class YouTubeBotDetectionError(RuntimeError):
    '''YouTube rejected an automated client instead of returning
    usable player metadata. This is transient and should be retried
    through a different proxy.'''


class YouTubeVideoUnavailableError(RuntimeError):
    '''InnerTube PLAYER returned a non-OK playability status without
    any video metadata (removed, private, sign-in required). There is
    nothing to save and retrying will not help.'''


class YouTubeVideoUpcomingError(RuntimeError):
    '''InnerTube PLAYER described an upcoming premiere or a scheduled
    live stream. Nothing worth saving exists until it has aired, so
    the video is deferred rather than marked unavailable. This is a
    sibling of :class:`YouTubeVideoUnavailableError`, not a
    subclass: an upcoming video will be scraped again later.'''

    def __init__(self, video_id: str, scheduled_ts: int | None) -> None:
        super().__init__(
            f'video_id={video_id} is upcoming, '
            f'scheduled_ts={scheduled_ts}'
        )
        self.video_id: str = video_id
        self.scheduled_ts: int | None = scheduled_ts


# Wall-clock safety net for a single innertube player/next call. The
# inner sync HTTP stack (httpx2) is supposed to enforce its
# own timeouts, but on 2026-05-17 both video scrapers (scraper001 +
# scraper002) went silent within the same 30-second window at 09:17 UTC
# with workers stuck inside the to_thread call, neither raising nor
# returning. Without this outer cap the worker can hang indefinitely
# and the supervisor's queue.join() blocks forever. 60s is far above
# p99 so this only fires on a genuine hang, not on a slow-but-
# progressing call.
_INNERTUBE_CALL_HARD_TIMEOUT_SECONDS: float = 60.0

METRIC_INNERTUBE_PLAYER_RESPONSES: Counter = Counter(
    'innertube_player_responses_total',
    'InnerTube player() response quality by playability status and '
    'bounded reason class. Non-OK or sparse 2xx responses can explain '
    'video-min files that later fail upload validation.',
    [
        'platform', 'scraper', 'status', 'reason_class',
        'has_title', 'has_thumbnails', 'has_channel_id',
        'worker_id', 'proxy_file',
    ],
)

# The transcript is best-effort: never let it hold up a video scrape
# for longer than this waiting for a rate-limit token.
_TRANSCRIPT_MAX_WAIT_SECONDS: float = 15.0
_TRANSCRIPT_PENALTY_SECONDS: float = 30.0

# outcome is one of 'success', 'unavailable' or 'failure'. reason is
# 'none' for success, 'no_panel' or 'empty' for unavailable and one of
# 'rate_limited', 'rate_wait', 'http_error', 'transport', 'timeout',
# 'parse_error' or 'other' for failure.
METRIC_TRANSCRIPT_SCRAPES: Counter = Counter(
    'youtube_transcript_scrapes_total',
    'Attempts to fetch the transcript of a video with InnerTube '
    'get_panel, by outcome (success, unavailable when YouTube has no '
    'transcript for the video, failure) and bounded reason. Failures '
    'never fail the video scrape.',
    [
        'platform', 'scraper', 'outcome', 'reason', 'worker_id',
        'proxy_file',
    ],
)

_CONTENT_UNAVAILABLE_STATUSES: frozenset[str] = frozenset({
    'age_verification_required',
    'live_stream_offline',
    'unplayable',
})

_CLIENT_BLOCK_PATTERNS: tuple[str, ...] = (
    'automated',
    'bot',
    'client',
    'protect our community',
    'robot',
    'traffic',
    'unusual',
)

_RESTRICTED_PATTERNS: tuple[str, ...] = (
    'age',
    'members-only',
    'members only',
    'premium',
    'private',
    'sign in',
)

_UNAVAILABLE_PATTERNS: tuple[str, ...] = (
    'copyright',
    'deleted',
    'not available',
    'removed',
    'unavailable',
)


async def _call_innertube(
    client: InnerTube,
    fn: Callable[..., dict[str, Any]],
    *args: object,
    call: str = 'other',
    timing: _CallTiming | None = None,
) -> dict[str, Any]:
    '''
    Run the synchronous innertube client call in a worker thread.

    The innertube package exposes blocking methods. Calling them
    directly from async scraper tasks serialises all concurrent
    video workers on the event loop. Keep calls for the same pooled
    client serialised, but allow different proxy/client pairs to
    run concurrently in the executor.

    The call is bounded by :data:`_INNERTUBE_CALL_HARD_TIMEOUT_SECONDS`
    so that a hung sync HTTP request cannot wedge the worker
    indefinitely; on timeout :class:`asyncio.TimeoutError` is raised
    and caught by the generic exception handler in
    :func:`InnerTubeVideoParser.scrape`.

    The time spent waiting for the lock and for an executor thread is
    recorded in :data:`METRIC_INNERTUBE_CALL_WAIT`; *timing* receives
    the moment the HTTP request started, so callers can time the
    request alone.
    '''
    timing = timing if timing is not None else _CallTiming()
    lock: asyncio.Lock = _INNERTUBE_CALL_LOCKS.setdefault(
        id(client), asyncio.Lock(),
    )

    def run() -> dict[str, Any]:
        timing.started = time.monotonic()
        return fn(*args)

    def observe(phase: str, seconds: float) -> None:
        METRIC_INNERTUBE_CALL_WAIT.labels(
            platform='youtube', scraper=_get_scraper(), call=call,
            phase=phase, worker_id=get_worker_id(),
        ).observe(seconds)

    queued: float = time.monotonic()
    async with lock:
        locked: float = time.monotonic()
        observe('lock', locked - queued)
        try:
            return await asyncio.wait_for(
                run_on_innertube_executor(run),
                timeout=_INNERTUBE_CALL_HARD_TIMEOUT_SECONDS,
            )
        finally:
            observe(
                'executor',
                (timing.started if timing.started is not None
                 else time.monotonic()) - locked,
            )


def _as_dict(value: Any) -> dict[str, Any]:
    '''
    *value* if it is a dict, otherwise an empty dict. YouTube sometimes
    sends a key with a null value, for which ``dict.get(key, {})`` does
    not return its default.
    '''

    return value if isinstance(value, dict) else {}


def _as_list(value: Any) -> list[Any]:
    '''*value* if it is a list, otherwise an empty list, see
    :func:`_as_dict`'''

    return value if isinstance(value, list) else []


def _safe_int(value: str) -> int | None:
    try:
        return int(value)
    except (ValueError, TypeError):
        return None


def _safe_timestamp(value: str) -> datetime | None:
    try:
        return dateutil_parser.parse(value)
    except (ValueError, TypeError):
        return None


def _text(obj: dict | str | None) -> str | None:
    '''
    Extract plain text from a YouTube API text object.
    '''
    if obj is None:
        return None
    if isinstance(obj, str):
        return obj
    if 'simpleText' in obj:
        return obj['simpleText']
    if 'runs' in obj:
        return ''.join(r.get('text', '') for r in obj['runs'])
    return None


def _parse_count(text: str | None) -> int | None:
    '''
    Parse a YouTube count string to int.
    Handles "1.2M", "42,069 likes", "1.5K views", plain integers.
    '''
    if not text:
        return None
    token: str = text.strip().split()[0].replace(',', '').upper()
    try:
        if token.endswith('K'):
            return int(float(token[:-1]) * 1_000)
        if token.endswith('M'):
            return int(float(token[:-1]) * 1_000_000)
        if token.endswith('B'):
            return int(float(token[:-1]) * 1_000_000_000)
        digits: str = re.sub(r'\D.*$', '', token)
        return int(digits) if digits else None
    except (ValueError, TypeError):
        return None


def _channel_handle_from_url(url: str | None) -> str | None:
    '''
    Extract a canonical YouTube handle from a channel URL.

    InnerTube's ``videoDetails.author`` is the display name, not
    necessarily the ``@handle``.  The watch microformat often carries
    ``ownerProfileUrl`` as ``https://www.youtube.com/@Handle``; when it
    does, prefer that value for ``channel_handle``.
    '''
    if not url or '/@' not in url:
        return None
    handle: str = url.split('/@', 1)[1].split('/', 1)[0]
    handle = handle.split('?', 1)[0].split('#', 1)[0].strip()
    return handle or None


def _youtube_url(path_or_url: str | None) -> str | None:
    if not path_or_url:
        return None
    if path_or_url.startswith(('http://', 'https://')):
        return path_or_url
    if path_or_url.startswith('/'):
        return f'https://www.youtube.com{path_or_url}'
    return None


def _normalise_status(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        return 'missing'
    return value.strip().lower()


def _reason_contains(reason: str, patterns: tuple[str, ...]) -> bool:
    return any(pattern in reason for pattern in patterns)


def _classify_player_reason(player_data: dict[str, Any]) -> str:
    '''
    Return a bounded class explaining why ``player()`` is not useful.

    Raw ``playabilityStatus.reason`` strings can contain video-specific
    text and should not become metric labels. Keep this classification
    intentionally coarse; the raw reason is emitted in structured logs.
    '''

    playability: dict = player_data.get('playabilityStatus', {})
    status: str = _normalise_status(playability.get('status'))
    reason: str = str(playability.get('reason') or '').lower()

    if status == 'ok':
        return 'ok'
    if _reason_contains(reason, _CLIENT_BLOCK_PATTERNS):
        return 'client_block'
    if status in _CONTENT_UNAVAILABLE_STATUSES:
        return 'unavailable'
    if _reason_contains(reason, _UNAVAILABLE_PATTERNS):
        return 'unavailable'
    if status == 'login_required':
        return 'restricted'
    if _reason_contains(reason, _RESTRICTED_PATTERNS):
        return 'restricted'
    if status == 'missing':
        return 'missing_playability'
    return 'other'


def _player_response_shape(player_data: dict[str, Any]) -> dict[str, bool]:
    video_details: dict = player_data.get('videoDetails', {})
    thumbnails: list = (
        video_details.get('thumbnail', {}).get('thumbnails', [])
    )
    return {
        'has_title': bool(video_details.get('title')),
        'has_thumbnails': any(
            bool(thumbnail.get('url')) for thumbnail in thumbnails
            if isinstance(thumbnail, dict)
        ),
        'has_channel_id': bool(video_details.get('channelId')),
    }


def _raise_if_unavailable(
    video_id: str, player_data: dict[str, Any],
) -> None:
    '''
    Raise :class:`YouTubeVideoUnavailableError` when the PLAYER
    response has a non-OK playability status and no title. Such a
    response (removed by the uploader, private, sign-in required)
    carries no video metadata, so saving it would produce an empty
    record that the uploader rejects. Non-OK responses that do carry
    metadata, such as age-restricted videos, are still parsed.
    '''
    playability: dict = _as_dict(player_data.get('playabilityStatus'))
    status: str = _normalise_status(playability.get('status'))
    if status == 'ok':
        return
    if _player_response_shape(player_data)['has_title']:
        return
    raise YouTubeVideoUnavailableError(
        f'InnerTube PLAYER returned no video metadata for '
        f'video_id={video_id}: status={status}, '
        f'reason={playability.get("reason")}'
    )


def _record_player_response(
    video_id: str,
    player_data: dict[str, Any],
    *,
    proxy_ip: str,
    proxy_port: str,
    proxy_file: str,
) -> None:
    playability: dict = player_data.get('playabilityStatus', {})
    status: str = _normalise_status(playability.get('status'))
    reason_class: str = _classify_player_reason(player_data)
    shape: dict[str, bool] = _player_response_shape(player_data)

    METRIC_INNERTUBE_PLAYER_RESPONSES.labels(
        platform='youtube',
        scraper=_get_scraper(),
        status=status,
        reason_class=reason_class,
        has_title=str(shape['has_title']).lower(),
        has_thumbnails=str(shape['has_thumbnails']).lower(),
        has_channel_id=str(shape['has_channel_id']).lower(),
        worker_id=get_worker_id(),
        proxy_file=proxy_file,
    ).inc()

    if (
        status != 'ok'
        or not shape['has_title']
        or not shape['has_thumbnails']
    ):
        logging.warning(
            'InnerTube PLAYER returned sparse videoDetails',
            extra={
                'video_id': video_id,
                'proxy_ip': proxy_ip,
                'proxy_port': proxy_port,
                'playability_status': status,
                'playability_reason': playability.get('reason'),
                'playability_reason_class': reason_class,
                **shape,
            },
        )


def _find(contents: list[dict], key: str) -> dict | None:
    '''
    Return the value for key in the first item of contents that has it.
    '''
    for item in contents:
        if key in item:
            return item[key]
    return None


def _extract_comment_count(next_data: dict) -> int | None:
    '''
    Try to extract the comment count from engagementPanels.
    '''

    for panel in next_data.get('engagementPanels', []):
        renderer = panel.get('engagementPanelSectionListRenderer', {})
        if 'comments' not in renderer.get('panelIdentifier', '').lower():
            continue
        header = renderer.get('header', {})
        for header_key in (
            'engagementPanelTitleHeaderRenderer',
            'commentsEntryPointHeaderRenderer',
        ):
            count_text: str | None = _text(
                header.get(header_key, {}).get('contextualInfo')
            )
            if count_text:
                return _parse_count(count_text)
    return None


class InnerTubeVideoParser:
    def __init__(self, video: YouTubeVideo, innertube: InnerTube | None = None,
                 proxy: str | None = None) -> None:
        self.video: YouTubeVideo | None = video

        self.innertube: InnerTube | None = innertube
        self.player_innertube: InnerTube | None = innertube
        self.next_innertube: InnerTube | None = innertube
        if innertube is None and proxy is None:
            logging.debug(
                'No proxy configured, proceeding without proxy'
            )

    @staticmethod
    async def scrape(video: YouTubeVideo, innertube: InnerTube | None = None,
                     proxy: str | None = None,
                     max_retries: int = 4,
                     max_rate_limit_wait: float | None = None,
                     video_publish_cutoff: date = (
                         DEFAULT_VIDEO_PUBLISH_CUTOFF
                     )) -> None:
        '''Scrape *video* via InnerTube player + next.

        :param max_rate_limit_wait: passed to the rate limiter as
            ``max_wait``; a token wait longer than this raises
            :class:`RateLimitWaitExceeded` so the caller can switch
            proxy.
        '''
        self = InnerTubeVideoParser(video, innertube, proxy)
        limiter: YouTubeRateLimiter = YouTubeRateLimiter.get()
        # Imported here rather than at module scope because upcoming.py
        # imports YouTubeVideoUpcomingError from this module.
        from .upcoming import raise_if_upcoming

        _PLAYER_PENALTY_INITIAL: float = 4.0
        _PLAYER_PENALTY_MAX: float = 300.0
        penalty: float = _PLAYER_PENALTY_INITIAL

        player_data: dict | None = None
        player_client: InnerTube | None = None
        for attempt in range(1, max_retries + 1):
            proxy = await limiter.acquire(
                YouTubeCallType.PLAYER, proxy=proxy,
                max_wait=max_rate_limit_wait,
            )
            proxy_ip: str = (
                extract_proxy_ip(proxy) if proxy else 'none'
            )
            proxy_port: str = (
                extract_proxy_port(proxy) if proxy else 'none'
            )
            proxy_file: str = proxy_file_label(proxy or '')
            start: float = time.monotonic()
            player_timing: _CallTiming = _CallTiming()
            borrowed_player: bool = self.player_innertube is None
            player_client = (
                borrow_pooled_player_innertube_for_entry(proxy)
                if borrowed_player
                else self.player_innertube
            )
            try:
                record_call('player')
                try:
                    player_data = await _call_innertube(
                        player_client,
                        player_client.player,
                        video.video_id,
                        call='player',
                        timing=player_timing,
                    )
                finally:
                    if borrowed_player:
                        await release_pooled_player_innertube(
                            player_client,
                        )
                duration: float = player_timing.elapsed(start)
                METRIC_YT_REQUEST_DURATION.labels(
                    platform='youtube',
                    scraper=_get_scraper(),
                    api='innertube',
                    call='player',
                    status_class='2xx',
                    worker_id=get_worker_id(),
                    proxy_file=proxy_file,
                ).observe(duration)
                logging.debug(
                    'InnerTube request completed',
                    extra={
                        'api': 'player',
                        'video_id': video.video_id,
                        'duration': duration,
                        'proxy_ip': proxy_ip,
                        'proxy_port': proxy_port,
                        'proxy_file': proxy_file,
                        'status_class': '2xx',
                    },
                )
                break
            except InnerTubeRequestError as exc:
                duration = player_timing.elapsed(start)
                status_class: str = (
                    '4xx'
                    if exc.error.code == 429
                    else 'error'
                )
                METRIC_YT_REQUEST_DURATION.labels(
                    platform='youtube',
                    scraper=_get_scraper(),
                    api='innertube',
                    call='player',
                    status_class=status_class,
                    worker_id=get_worker_id(),
                    proxy_file=proxy_file,
                ).observe(duration)
                logging.debug(
                    'InnerTube request failed',
                    exc=exc,
                    extra={
                        'api': 'player',
                        'video_id': video.video_id,
                        'duration': duration,
                        'proxy_ip': proxy_ip,
                        'proxy_port': proxy_port,
                        'proxy_file': proxy_file,
                        'status_class': status_class,
                    },
                )
                if exc.error.code == 429:
                    await limiter.penalise(
                        YouTubeCallType.PLAYER, proxy, penalty
                    )
                    await limiter.penalise(
                        YouTubeCallType.NEXT, proxy, penalty
                    )
                    logging.warning(
                        'InnerTube PLAYER rate-limited',
                        extra={
                            'video_id': video.video_id,
                            'attempt': attempt,
                            'max_retries': max_retries,
                            'penalty_seconds': penalty,
                            'proxy_ip': proxy_ip,
                            'proxy_port': proxy_port,
                        },
                    )
                    penalty = min(penalty * 2, _PLAYER_PENALTY_MAX)
                    if attempt == max_retries:
                        raise RuntimeError(
                            f'InnerTube PLAYER rate-limited after '
                            f'{max_retries} attempts: {exc}'
                        )
                    await tracked_sleep(penalty)
                else:
                    raise RuntimeError(
                        f'InnerTube API call failed: {exc}'
                    )
            except Exception as exc:
                if isinstance(exc, httpx2.TransportError) and not (
                    isinstance(exc, httpx2.ReadTimeout)
                ):
                    await limiter.report_proxy_result(
                        proxy, False, exc,
                    )
                if borrowed_player and isinstance(
                    exc, httpx2.TransportError
                ):
                    await refresh_pooled_innertube_for_entry(
                        proxy,
                        challenged=player_client,
                    )
                duration = player_timing.elapsed(start)
                METRIC_YT_REQUEST_DURATION.labels(
                    platform='youtube',
                    scraper=_get_scraper(),
                    api='innertube',
                    call='player',
                    status_class='error',
                    worker_id=get_worker_id(),
                    proxy_file=proxy_file,
                ).observe(duration)
                logging.debug(
                    'InnerTube request failed',
                    exc=exc,
                    extra={
                        'api': 'player',
                        'video_id': video.video_id,
                        'duration': duration,
                        'proxy_ip': proxy_ip,
                        'proxy_port': proxy_port,
                        'proxy_file': proxy_file,
                        'status_class': 'error',
                    },
                )
                raise RuntimeError(
                    f'InnerTube API call failed: '
                    f'{type(exc).__name__}: {exc}'
                ) from exc

        _record_player_response(
            video.video_id,
            player_data,
            proxy_ip=proxy_ip,
            proxy_port=proxy_port,
            proxy_file=proxy_file,
        )
        if _classify_player_reason(player_data) == 'client_block':
            # A bot check is YouTube blocking this proxy's IP: count it
            # as a proxy failure so proxy health moves traffic away
            # from IPs that keep getting challenged.
            await limiter.report_proxy_result(proxy, False)
            # YouTube challenges the IP together with this host's
            # session, and other hosts' successes on the IP keep the
            # fleet-wide health from reacting: stop using the proxy
            # on this host for a while.
            limiter.report_bot_detection(
                proxy, YouTubeCallType.PLAYER,
            )
            await limiter.penalise(
                YouTubeCallType.PLAYER,
                proxy,
                _BOT_DETECTION_PENALTY_SECONDS,
            )
            await limiter.penalise(
                YouTubeCallType.NEXT,
                proxy,
                _BOT_DETECTION_PENALTY_SECONDS,
            )
            if player_client is not None:
                await refresh_pooled_innertube_for_entry(
                    proxy,
                    challenged=player_client,
                )
            raise YouTubeBotDetectionError(
                f'YouTube bot detection triggered for '
                f'video_id={video.video_id}'
            )
        await limiter.report_proxy_result(proxy, True)
        limiter.report_api_success(proxy, YouTubeCallType.PLAYER)
        microformat: dict = _as_dict(
            _as_dict(player_data.get('microformat')).get(
                'playerMicroformatRenderer',
            ),
        )
        raise_if_too_old(video.video_id, _safe_timestamp(
            microformat.get('publishDate'),
        ), video_publish_cutoff)
        raise_if_upcoming(video.video_id, player_data, time.time())
        _raise_if_unavailable(video.video_id, player_data)
        InnerTubeVideoParser._apply_player_data(video, player_data)

        async def fetch_next() -> dict[str, Any] | None:
            '''Call NEXT with retries; None when it gave no data.'''
            _next_penalty: float = _PLAYER_PENALTY_INITIAL
            next_data: dict[str, Any] | None = None
            for attempt in range(1, max_retries + 1):
                await limiter.acquire(
                    YouTubeCallType.NEXT, proxy=proxy,
                    max_wait=max_rate_limit_wait,
                )
                next_start: float = time.monotonic()
                next_timing: _CallTiming = _CallTiming()
                borrowed_next: bool = self.next_innertube is None
                next_client: InnerTube = (
                    borrow_pooled_innertube_for_entry(proxy)
                    if borrowed_next
                    else self.next_innertube
                )
                try:
                    record_call('next')
                    try:
                        next_data: dict[str, Any] = await _call_innertube(
                            next_client,
                            next_client.next,
                            video.video_id,
                            call='next',
                            timing=next_timing,
                        )
                    finally:
                        if borrowed_next:
                            await release_pooled_innertube(next_client)
                    await limiter.report_proxy_result(proxy, True)
                    duration = next_timing.elapsed(next_start)
                    METRIC_YT_REQUEST_DURATION.labels(
                        platform='youtube',
                        scraper=_get_scraper(),
                        api='innertube',
                        call='next',
                        status_class='2xx',
                        worker_id=get_worker_id(),
                        proxy_file=proxy_file,
                    ).observe(duration)
                    logging.debug(
                        'InnerTube request completed',
                        extra={
                            'api': 'next',
                            'video_id': video.video_id,
                            'duration': duration,
                            'proxy_ip': proxy_ip,
                            'proxy_port': proxy_port,
                            'proxy_file': proxy_file,
                            'status_class': '2xx',
                        },
                    )
                    self._parse_next_data(next_data)
                    break
                except InnerTubeRequestError as exc:
                    duration = next_timing.elapsed(next_start)
                    status_class = (
                        '4xx'
                        if exc.error.code == 429
                        else 'error'
                    )
                    METRIC_YT_REQUEST_DURATION.labels(
                        platform='youtube',
                        scraper=_get_scraper(),
                        api='innertube',
                        call='next',
                        status_class=status_class,
                        worker_id=get_worker_id(),
                        proxy_file=proxy_file,
                    ).observe(duration)
                    logging.debug(
                        'InnerTube request failed',
                        exc=exc,
                        extra={
                            'api': 'next',
                            'video_id': video.video_id,
                            'duration': duration,
                            'proxy_ip': proxy_ip,
                            'proxy_port': proxy_port,
                            'proxy_file': proxy_file,
                            'status_class': status_class,
                        },
                    )
                    if exc.error.code == 429:
                        await limiter.penalise(
                            YouTubeCallType.NEXT, proxy, _next_penalty
                        )
                        await limiter.penalise(
                            YouTubeCallType.PLAYER, proxy, _next_penalty
                        )
                        logging.warning(
                            'InnerTube NEXT rate-limited',
                            extra={
                                'video_id': video.video_id,
                                'attempt': attempt,
                                'max_retries': max_retries,
                                'penalty_seconds': _next_penalty,
                                'proxy_ip': proxy_ip,
                                'proxy_port': proxy_port,
                            },
                        )
                        _next_penalty = min(
                            _next_penalty * 2, _PLAYER_PENALTY_MAX
                        )
                        if attempt < max_retries:
                            await tracked_sleep(_next_penalty)
                    else:
                        break  # non-429 error on NEXT: skip silently
                except Exception as exc:
                    if isinstance(exc, httpx2.TransportError) and not (
                        isinstance(exc, httpx2.ReadTimeout)
                    ):
                        await limiter.report_proxy_result(
                            proxy, False, exc,
                        )
                    if borrowed_next and isinstance(
                        exc, httpx2.TransportError
                    ):
                        await refresh_pooled_web_innertube_for_entry(
                            proxy,
                            challenged=next_client,
                        )
                    duration = next_timing.elapsed(next_start)
                    METRIC_YT_REQUEST_DURATION.labels(
                        platform='youtube',
                        scraper=_get_scraper(),
                        api='innertube',
                        call='next',
                        status_class='error',
                        worker_id=get_worker_id(),
                        proxy_file=proxy_file,
                    ).observe(duration)
                    logging.debug(
                        'InnerTube request failed',
                        exc=exc,
                        extra={
                            'api': 'next',
                            'video_id': video.video_id,
                            'duration': duration,
                            'proxy_ip': proxy_ip,
                            'proxy_port': proxy_port,
                            'proxy_file': proxy_file,
                            'status_class': 'error',
                        },
                    )
                    break  # NEXT is best-effort; never fail the whole scrape
            return next_data

        # The transcript request needs only the video ID and the spoken
        # language, both known after the player call. When the player
        # lists caption tracks the video has a transcript, so fetch it
        # concurrently with NEXT instead of after it. Without caption
        # tracks a transcript is rare: wait for NEXT to tell whether the
        # video has a transcript panel, so no request is wasted.
        available_languages: list[str] = caption_languages(player_data)
        transcript_task: asyncio.Task[None] | None = None
        if available_languages:
            transcript_task = asyncio.create_task(self._scrape_transcript(
                None, proxy, max_rate_limit_wait,
                language=video.default_audio_language,
                available_languages=available_languages,
            ))
        try:
            next_data: dict[str, Any] | None = await fetch_next()
        except BaseException:
            if transcript_task is not None:
                transcript_task.cancel()
            raise

        if transcript_task is not None:
            await transcript_task
        elif next_data is not None:
            await self._scrape_transcript(
                next_data, proxy, max_rate_limit_wait,
                language=video.default_audio_language,
                available_languages=available_languages,
            )

        return video

    async def _scrape_transcript(
        self, next_data: dict[str, Any] | None, proxy: str | None,
        max_rate_limit_wait: float | None = None,
        language: str | None = None,
        available_languages: list[str] | None = None,
    ) -> None:
        '''
        Fetch the transcript of the video from the transcript panel and
        store it in the video. This is best-effort: whatever goes wrong
        is logged and counted in :data:`METRIC_TRANSCRIPT_SCRAPES`, but
        never raised, so a missing transcript cannot fail the video.

        :param next_data: the ``next`` response for the video, which
            tells whether the video has a transcript at all. None when
            the player response already showed caption tracks, so the
            transcript is requested without waiting for ``next``
        :param proxy: the proxy used for the player and next calls
        :param max_rate_limit_wait: caps the wait for a rate-limit
            token, never beyond :data:`_TRANSCRIPT_MAX_WAIT_SECONDS`
        :param language: the language spoken in the video, in which the
            transcript is requested. When unknown, YouTube picks the
            language (usually English).
        :param available_languages: language codes of the caption tracks
            of the video, used to work out the language of the
            transcript, which the panel does not state
        '''

        video_id: str = self.video.video_id
        proxy_file: str = proxy_file_label(proxy or '')
        extra: dict[str, str] = {
            'api': 'get_panel',
            'video_id': video_id,
            'proxy_ip': extract_proxy_ip(proxy) if proxy else 'none',
            'proxy_port': extract_proxy_port(proxy) if proxy else 'none',
            'proxy_file': proxy_file,
        }

        def _count(outcome: str, reason: str = 'none') -> None:
            METRIC_TRANSCRIPT_SCRAPES.labels(
                platform='youtube',
                scraper=_get_scraper(),
                outcome=outcome,
                reason=reason,
                worker_id=get_worker_id(),
                proxy_file=proxy_file,
            ).inc()

        if next_data is not None and not has_transcript_panel(next_data):
            _count('unavailable', 'no_panel')
            return

        limiter: YouTubeRateLimiter = YouTubeRateLimiter.get()
        max_wait: float = _TRANSCRIPT_MAX_WAIT_SECONDS
        if max_rate_limit_wait is not None:
            max_wait = min(max_wait, max_rate_limit_wait)

        borrowed: bool = False
        client: InnerTube | None = None
        start: float = 0.0
        timing: _CallTiming = _CallTiming()
        status_class: str = 'error'
        try:
            await limiter.acquire(
                YouTubeCallType.TRANSCRIPT, proxy=proxy, max_wait=max_wait,
            )
            # Own client, not the NEXT one: calls on a client are
            # serialised, which would make this wait for NEXT.
            borrowed = self.next_innertube is None
            client = (
                borrow_pooled_transcript_innertube_for_entry(proxy)
                if borrowed else self.next_innertube
            )
            start = time.monotonic()
            record_call('transcript')
            try:
                panel_data: dict[str, Any] = await _call_innertube(
                    client, client.adaptor.dispatch, 'get_panel', None,
                    build_panel_body(video_id, language),
                    call='get_panel', timing=timing,
                )
            finally:
                if borrowed:
                    await release_pooled_transcript_innertube(client)

            status_class = '2xx'
            try:
                segments, chapters = parse_transcript_panel(panel_data)
            except Exception as exc:
                _count('failure', 'parse_error')
                logging.debug(
                    'Could not parse transcript', exc=exc, extra=extra,
                )
                return
            if not segments:
                _count('unavailable', 'empty')
                return

            self.video.transcript = segments
            self.video.transcript_chapters = chapters
            self.video.transcript_language = match_language(
                available_languages or [], language or 'en',
            )
            _count('success')
            logging.debug(
                'Fetched transcript',
                extra=extra | {
                    'segments': len(segments), 'chapters': len(chapters),
                },
            )
        except RateLimitWaitExceeded:
            _count('failure', 'rate_wait')
            logging.debug('Skipping transcript: rate limited', extra=extra)
        except InnerTubeRequestError as exc:
            if exc.error.code == 429:
                status_class = '4xx'
                await limiter.penalise(
                    YouTubeCallType.TRANSCRIPT, proxy,
                    _TRANSCRIPT_PENALTY_SECONDS,
                )
                _count('failure', 'rate_limited')
                logging.warning(
                    'InnerTube get_panel rate-limited', extra=extra,
                )
            else:
                _count('failure', 'http_error')
                logging.debug(
                    'InnerTube get_panel failed', exc=exc, extra=extra,
                )
        except asyncio.TimeoutError as exc:
            _count('failure', 'timeout')
            logging.debug('Transcript fetch timed out', exc=exc, extra=extra)
        except httpx2.TransportError as exc:
            if not isinstance(exc, httpx2.ReadTimeout):
                await limiter.report_proxy_result(proxy, False, exc)
            if borrowed and client is not None:
                await refresh_pooled_transcript_innertube_for_entry(
                    proxy, challenged=client,
                )
            _count('failure', 'transport')
            logging.debug('Transcript fetch failed', exc=exc, extra=extra)
        except Exception as exc:
            _count('failure', 'other')
            logging.debug('Transcript fetch failed', exc=exc, extra=extra)
        finally:
            if start:
                METRIC_YT_REQUEST_DURATION.labels(
                    platform='youtube',
                    scraper=_get_scraper(),
                    api='innertube',
                    call='get_panel',
                    status_class=status_class,
                    worker_id=get_worker_id(),
                    proxy_file=proxy_file,
                ).observe(timing.elapsed(start))

    @staticmethod
    def _apply_player_data(
        video: YouTubeVideo, player_data: dict,
    ) -> None:
        '''
        Apply InnerTube ``player`` response fields onto *video*.

        Pure parsing — no I/O, no rate-limiter calls — so the field
        mapping can be unit-tested in isolation.

        Identity fields (``channel_id``, ``channel_handle``,
        ``channel_url``, ``title``, ``description``, ``url``,
        ``embed_url``) use the ``response or existing`` pattern
        rather than ``response.get(key, existing)``: a
        present-but-empty value from YouTube — common for
        unavailable, deleted, or region-blocked videos — must NOT
        clobber data already set by an earlier source (e.g. the
        RSS feed entry).  ``dict.get(k, default)`` only honours the
        default when the key is absent, which is too narrow.
        '''
        video_details: dict = _as_dict(player_data.get('videoDetails'))
        captions_data: dict = _as_dict(player_data.get('captions'))
        video.default_audio_language = (
            detect_audio_language(player_data)
            or video.default_audio_language
        )
        microformat: dict = _as_dict(
            _as_dict(player_data.get('microformat')).get(
                'playerMicroformatRenderer'
            )
        )

        video.title = (
            video_details.get('title') or video.title
        )
        video.description = (
            video_details.get('shortDescription') or video.description
        )
        video.url = microformat.get('canonicalUrl') or video.url
        video.embed_url = (
            _as_dict(microformat.get('embed')).get('iframeUrl')
            or video.embed_url
        )

        video.duration = _safe_int(video_details.get('lengthSeconds'))

        if microformat.get('category') and not video.category:
            video.category = microformat['category']

        video.published_timestamp = _safe_timestamp(
            microformat.get('publishDate')
        )
        video.uploaded_timestamp = _safe_timestamp(
            microformat.get('uploadDate')
        )

        video.channel_id = (
            video_details.get('channelId') or video.channel_id
        )
        owner_profile_url: str | None = microformat.get('ownerProfileUrl')
        video.channel_url = owner_profile_url or video.channel_url
        video.channel_handle = (
            _channel_handle_from_url(owner_profile_url)
            or video_details.get('author')
            or video.channel_handle
        )
        video.is_live = bool(
            video_details.get('isLiveContent', video.is_live)
        )
        video.was_live = bool(
            video_details.get('isLiveContent', video.was_live)
        )
        if microformat.get('isUnlisted', False):
            video.privacy_status = 'private'
        else:
            video.privacy_status = 'public'

        video.keywords |= set(_as_list(video_details.get('keywords')))
        video.tags |= set(_as_list(video_details.get('tags')))
        video.available_country_codes |= set(
            _as_list(microformat.get('availableCountries'))
        )
        video.is_family_safe = microformat.get(
            'isFamilySafe', video.is_family_safe
        )

        video.view_count = _safe_int(video_details.get('viewCount'))
        video.like_count = _safe_int(microformat.get('likeCount'))
        playability: dict = _as_dict(player_data.get('playabilityStatus'))
        video.age_restricted = (
            playability.get('status') == 'LOGIN_REQUIRED'
        )
        video.is_tv_film_video = video_details.get(
            'isTvFilmVideo', video.is_tv_film_video
        )
        thumbnails_data: list = _as_list(
            _as_dict(video_details.get('thumbnail')).get('thumbnails')
        )
        for thumbnail_data in thumbnails_data:
            if not isinstance(thumbnail_data, dict):
                continue
            thumbnail = YouTubeThumbnail(thumbnail_data)
            # YouTube occasionally returns a thumbnail entry with
            # width/height but no url; without this guard the
            # video gets persisted with ``url: null`` in the
            # output JSON. Mirrors the same guard already present
            # in YouTubeVideo._parse_thumbnails (the yt-dlp/RSS
            # path) which is why the bug only surfaced once
            # innertube became the default backend.
            if not thumbnail.url:
                continue
            label: str = (
                thumbnail.id or f'{thumbnail.width}x{thumbnail.height}'
            )
            if label and label not in video.thumbnails:
                video.thumbnails[label] = thumbnail

        # Have not seen values for chapters in InnerTube output.
        # This is untested
        for chapter_data in video_details.get('chapters') or []:
            chapter = YouTubeVideoChapter(chapter_data)
            video.chapters.append(chapter)

        # Have not seen formats in InnerTube output. This is untested
        for format_data in video_details.get('formats') or []:
            video.formats.add(YouTubeFormat(format_data))

        if captions_data:
            parsed_captions: dict = InnerTubeVideoParser.parse_captions(
                captions_data
            )
            for entry in parsed_captions.get('subtitles', []):
                lang: str = entry.get('language_code', 'unknown')
                video.subtitles[lang] = YouTubeCaption(lang, entry)
            for entry in parsed_captions.get('automatic_captions', []):
                lang = entry.get('language_code', 'unknown')
                video.automatic_captions[lang] = YouTubeCaption(
                    lang, entry,
                )

    @staticmethod
    def parse_captions(captions_data: dict) -> dict[str, list[dict]]:
        '''
        Parse caption / subtitle tracks from the captions dict.

        :param captions_data: the captions dict from a player() response.
        :returns: dict with keys 'subtitles' and 'automatic_captions', each a
                list of {language_code, language_name, url, vss_id} dicts.
        '''
        subtitles: list[dict] = []
        auto_captions: list[dict] = []

        renderer: dict = _as_dict(
            captions_data.get('playerCaptionsTracklistRenderer')
        )
        for track in _as_list(renderer.get('captionTracks')):
            if not isinstance(track, dict):
                continue
            entry: dict[str, any] = {
                'language_code': track.get('languageCode', 'unknown'),
                'language_name': _text(track.get('name')),
                'url': track.get('baseUrl'),
                'vss_id': track.get('vssId'),
            }
            if track.get('kind') == 'asr':
                auto_captions.append(entry)
            else:
                subtitles.append(entry)

        return {
            'subtitles': subtitles,
            'automatic_captions': auto_captions,
        }

    @staticmethod
    def parse_innertube_chapters(player_data: dict
                                 ) -> list[YouTubeVideoChapter]:
        markers_map: list[dict[str, any]] = (
            player_data
            .get('playerOverlays', {})
            .get('playerOverlayRenderer', {})
            .get('decoratedPlayerBarRenderer', {})
            .get('decoratedPlayerBarRenderer', {})
            .get('playerBar', {})
            .get('multiMarkersPlayerBarRenderer', {})
            .get('markersMap', [])
        )

        chapters: list[YouTubeVideoChapter] = []

        for marker in markers_map:
            for chapter in marker.get('value', {}).get('chapters', []):
                r: dict = chapter.get('chapterRenderer', {})
                title_runs: list = r.get('title', {}).get('runs', [])
                title: str = \
                    title_runs[0].get('text', '') if title_runs else ''
                start_ms: int = r.get('timeRangeStartMillis', 0)
                thumbs: list = r.get('thumbnail', {}).get('thumbnails', [])
                best_thumb_url: str = (
                    max(
                        thumbs, key=lambda t: t.get('width', 0), default={}
                    ).get('url')
                )
                if not (title and start_ms):
                    continue

                chapter = YouTubeVideoChapter(
                    {
                        'title': title,
                        'start_time': start_ms/1000,
                        'thumbnail_url': best_thumb_url
                    }
                )
                chapters.append(chapter)

        return chapters

    @staticmethod
    def _extract_like_count(primary: dict) -> int | None:
        '''
        Try multiple known YouTube API paths to extract the like count from
        videoPrimaryInfoRenderer. YouTube reorganises this path frequently.
        '''
        buttons = primary.get(
            'videoActions', {}
        ).get(
            'menuRenderer', {}
        ).get(
            'topLevelButtons', []
        )
        for btn in buttons:
            # Older path: segmentedLikeDislikeButtonRenderer
            like_toggle: str | None = _text(
                btn.get(
                    'segmentedLikeDislikeButtonRenderer', {}
                ).get(
                    'likeButton', {}
                ).get(
                    'toggleButtonRenderer', {}
                ).get(
                    'defaultText'
                )
            )
            if like_toggle:
                count: int | None = _parse_count(like_toggle)
                if count is not None:
                    return count

            # Newer path: segmentedLikeDislikeButtonViewModel
            label: str = btn.get(
                'segmentedLikeDislikeButtonViewModel', {}
            ).get(
                'likeButtonViewModel', {}
            ).get(
                'likeButtonViewModel', {}
            ).get(
                'toggleButtonViewModel', {}
            ).get(
                'toggleButtonViewModel', {}
            ).get(
                'defaultButtonViewModel', {}
            ).get(
                'buttonViewModel', {}
            ).get(
                'accessibilityText', ''
            )
            if label:
                prefix: str = 'like this video along with '
                if label.startswith(prefix):
                    return _parse_count(label[len(prefix):])

        return None

    def _parse_next_data(self, next_data: dict) -> None:
        '''
        Parse the next() API response for supplementary metadata.

        :returns: dict with like_count, comment_count, chapters, categories.
        '''

        self.video.badges = extract_video_badges(next_data)
        self.video.content_disclosure = extract_content_disclosure(next_data)
        self.video.hype_points = extract_hype_points(next_data)

        def _find(contents: list[dict], key: str) -> dict | None:
            '''
            Return the value for key in the first item of contents that has it.
            '''

            for item in contents:
                if key in item:
                    return item[key]
            return None

        contents: dict | None = next_data.get(
            'contents', {}
        ).get(
            'twoColumnWatchNextResults', {}
        ).get(
            'results', {}
        ).get(
            'results', {}
        ).get(
            'contents'
        )
        if not contents:
            return
        primary: dict | None = _find(contents, 'videoPrimaryInfoRenderer')
        if primary:
            self.video.like_count = InnerTubeVideoParser._extract_like_count(
                primary
            )

        secondary = _find(contents, 'videoSecondaryInfoRenderer')
        if secondary:
            owner_renderer: dict = (
                secondary
                .get('owner', {})
                .get('videoOwnerRenderer', {})
            )
            self._apply_owner_renderer(owner_renderer)

            rows = (
                secondary
                .get('metadataRowContainer', {})
                .get('metadataRowContainerRenderer', {})
                .get('rows', [])
            )
            for row in rows:
                r = row.get('metadataRowRenderer', {})
                if 'categor' in (_text(r.get('title')) or '').lower():
                    for content in r.get('contents', []):
                        cat: str | None = _text(content)
                        if cat and not self.video.category:
                            self.video.category = cat
                            break

            # Channel thumbnail lives on the owner renderer of the
            # secondary info block — the same place the web client
            # reads the channel avatar from. Take the largest
            # thumbnail with a real url; the unfiltered list can
            # contain ones without a url, see Bug #1 guard above.
            owner_thumbs: list[dict] = (
                owner_renderer
                .get('thumbnail', {})
                .get('thumbnails', [])
            )
            best: YouTubeThumbnail | None = None
            for t in owner_thumbs:
                if not t.get('url'):
                    continue
                cand = YouTubeThumbnail(t)
                if best is None or (
                    (cand.width or 0) > (best.width or 0)
                ):
                    best = cand
            if best is not None:
                self.video.channel_thumbnail_asset = best
                self.video.channel_thumbnail_url = best.url
        self.video.comment_count = \
            _extract_comment_count(next_data) or self.video.comment_count
        self.video.chapters = InnerTubeVideoParser._parse_chapters_from_next(
            next_data
        )

    def _apply_owner_renderer(self, owner_renderer: dict) -> None:
        '''
        Extract channel identity from the owner block of the
        InnerTube ``next`` response.

        Age-restricted or otherwise partial ``player`` responses can
        omit ``videoDetails.channelId`` and microformat owner URLs, while
        ``next`` still includes the owner renderer used by the watch
        page sidebar.  That renderer is the same source we already use
        for the channel thumbnail.
        '''
        if not owner_renderer:
            return

        endpoint: dict = (
            owner_renderer
            .get('navigationEndpoint', {})
        )
        if not endpoint:
            title_runs: list[dict] = (
                owner_renderer
                .get('title', {})
                .get('runs', [])
            )
            if title_runs:
                endpoint = title_runs[0].get(
                    'navigationEndpoint', {}
                )

        browse_endpoint: dict = endpoint.get(
            'browseEndpoint', {},
        )
        channel_id: str | None = browse_endpoint.get('browseId')
        if channel_id:
            self.video.channel_id = (
                self.video.channel_id or channel_id
            )

        url: str | None = (
            browse_endpoint.get('canonicalBaseUrl')
            or endpoint
            .get('commandMetadata', {})
            .get('webCommandMetadata', {})
            .get('url')
        )
        channel_url: str | None = _youtube_url(url)
        if channel_url:
            self.video.channel_url = (
                self.video.channel_url or channel_url
            )
        handle: str | None = _channel_handle_from_url(channel_url)
        if handle:
            self.video.channel_handle = handle

    @staticmethod
    def _parse_chapters_from_next(next_data: dict) -> list[dict]:
        '''
        Extract chapters from engagementPanels in a next() response.

        :returns: list of {title, time_text, start_seconds} dicts.
        '''
        chapters: list[dict] = []
        for panel in next_data.get('engagementPanels', []):
            renderer = panel.get('engagementPanelSectionListRenderer', {})
            panel_id = renderer.get('panelIdentifier', '')
            if 'chapters' not in panel_id and 'macro-markers' not in panel_id:
                continue
            contents = (
                renderer
                .get('content', {})
                .get('sectionListRenderer', {})
                .get('contents', [])
            )

            for section in contents:
                section_data: list[dict] = section.get(
                    'itemSectionRenderer', {}
                ).get('contents', [])
                for item in section_data:
                    r = item.get('macroMarkersListItemRenderer', {})
                    if not r:
                        continue
                    start_secs = (
                        r.get('onTap', {})
                        .get('watchEndpoint', {})
                        .get('startTimeSeconds', 0)
                    )
                    chapters.append({
                        'title': _text(r.get('title')),
                        'time_text': _text(r.get('timeDescription')),
                        'start_seconds': float(start_secs),
                    })
        return chapters
