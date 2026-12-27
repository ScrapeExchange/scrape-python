#!/usr/bin/env python3

'''
YouTube Video Scrape Tool. Reads bare YouTube video-id request files from a
specified directory, scrapes metadata, and saves enriched records back to disk.
Uploading those records is handled by
``tools/scrape_upload.py``.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import errno
import os
import resource
import sys
import asyncio
import time
from dataclasses import dataclass
from pathlib import Path
import logging

import httpx2 as httpx  # exchange client raises httpx2 exception classes


from prometheus_client import Counter, Gauge

from pydantic import AliasChoices, Field, field_validator
from yt_dlp.YoutubeDL import YoutubeDL

from scrape_exchange.asset_files import (
    AssetSnapshot,
    FileIdentity,
    FileReplacedError,
    asset_lock,
    check_identity,
    install_asset,
    read_snapshot,
)
from scrape_exchange.connectivity import log_failure
from scrape_exchange.file_management import (
    COMPRESSED_JSON_SUFFIX,
    AssetFileManagement,
    MARKED_DIRECTORY,
    LOW_SUBS_SUFFIX,
    UNKNOWN_CHANNEL_SUFFIX,
    VIDEO_MIN_FILE_PREFIX as VIDEO_MIN_PREFIX,
    VIDEO_YTDLP_FILE_PREFIX as VIDEO_YTDLP_PREFIX,
)
from scrape_exchange.content_claim import (
    ContentClaim,
    FileContentClaim,
    NullContentClaim,
    RedisContentClaim,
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
from scrape_exchange.creator_map import (
    CreatorMap,
    RedisCreatorMap,
)
from scrape_exchange.exchange_client import ExchangeClient
from scrape_exchange.proxy_loader import proxy_file_label
from scrape_exchange.redis_client import (
    is_redis_connection_error,
    paced_sleep,
    redis_from_url,
)
from scrape_exchange.util import (
    extract_proxy_ip,
    extract_proxy_port,
    proxy_network_for,
)
from scrape_exchange.worker_id import get_worker_id
from scrape_exchange.watchdog import Watchdog
from scrape_exchange.settings import normalize_log_level
from scrape_exchange.scraper_runner import (
    ScraperRunContext,
    ScraperRunner,
)
from scrape_exchange.scraper_supervisor import (
    split_child_concurrency,
)
from scrape_exchange.rate_limiter import RateLimitWaitExceeded
from scrape_exchange.youtube.youtube_rate_limiter import (
    YouTubeCallType,
    YouTubeRateLimiter,
)
from scrape_exchange.youtube.youtube_channel import YouTubeChannel
from scrape_exchange.youtube.derived_metadata import (
    enrich_video_channel_country,
    increment_channel_category_count,
)
from scrape_exchange.youtube.low_subs_index import LowSubsIndex
from scrape_exchange.youtube.video_age import (
    YouTubeVideoTooOldError,
    mark_too_old,
    raise_if_too_old,
)
from scrape_exchange.youtube.low_subs_recheck import (
    forget_low_subs_released,
    read_low_subs_released,
)
from scrape_exchange.youtube.privacy import (
    ChannelPrivacyRecord,
    VideoPrivacyClass,
    allowed_domains,
    lookup_channel_privacy,
    mask_video,
    video_privacy_class,
)
from scrape_exchange.youtube.youtube_video import YouTubeVideo
from scrape_exchange.youtube.youtube_video import (
    DENO_PATH, PO_TOKEN_URL, YTDLP_CACHE_DIR,
)
from scrape_exchange.youtube.youtube_video_innertube import (
    YouTubeBotDetectionError,
    YouTubeVideoUnavailableError,
    YouTubeVideoUpcomingError,
)
from scrape_exchange.youtube.upcoming import (
    UpcomingPolicy,
    clear_upcoming_count,
    defer_upcoming,
    release_loop,
    scheduled_ts_from_text,
    upcoming_policy_from_settings,
)
from scrape_exchange.backlog_server_queue import (
    BacklogServerVideoScrapeQueue,
)
from scrape_exchange.youtube.settings import YouTubeScraperSettings
from scrape_exchange.video_queue_factory import make_video_scrape_queue
from scrape_exchange.video_scrape_queue import (
    VideoQueueChannelContext,
    VideoScrapeQueue,
    VideoScrapeQueueEntry,
    VideoScrapeQueueSettings,
    VideoState,
)

import redis.asyncio as aioredis
from redis.exceptions import (
    AuthenticationError as RedisAuthenticationError,
    ConnectionError as RedisConnectionError,
    TimeoutError as RedisTimeoutError,
)

# Prometheus metrics — shared declarations live in scraper_metrics to
# avoid duplicate-registration errors when multiple tool modules are
# imported in the same process (e.g. test runners).
from scrape_exchange.youtube.innertube_calls import (
    calls_label, record_call, track_calls,
)
from scrape_exchange.scraper_metrics import (
    METRIC_QUEUE_CONNECTION_ERRORS,
    METRIC_UPLOADS_SKIPPED as METRIC_VIDEOS_ALREADY_UPLOADED,
    METRIC_SCRAPES_COMPLETED,
    METRIC_SCRAPE_FAILURES,
    METRIC_UPLOADED_LOOKUPS,
    observe_scrape,
)
from scrape_exchange.wait_tracking import ScrapeTimer


# Ordered table of yt-dlp error classifications. Each entry is
# ``(reason, [substring, ...])``; the first reason whose substring
# list contains a substring of the *lowercased* error string wins.
# Anything that matches no entry is classified as ``other``.
#
# Every substring MUST already be lowercase — there's an assertion
# below this table to catch a regression. The original branch chain
# in ``_scrape`` had six dead substrings whose case made them
# impossible to match against ``str(exc).lower()``.
_ERROR_PATTERNS: list[tuple[str, list[str]]] = [
    ('rate_limit', [
        'rate-limited by youtube',
        'vpn/proxy detected',
        'youtube blocked',
        'captcha',
        'try again later',
        'the page needs to be reloaded',
        ' 429',
        'http 429',
        '429 too many',
        'expected string or bytes-like object',
    ]),
    ('bot_detection', [
        "confirm you're not a bot",
        'confirm you’re not a bot',
        'confirm you are not a bot',
    ]),
    ('missing_data', [
        'missing microformat data',
    ]),
    ('unavailable', [
        'this video is private',
        'this video has been removed',
        'video is age restricted',
        'sign in to confirm your age',
        "available to this channel's members on level",
        'members-only content',
        'this live event has ended',
        'live stream recording is not available',
        'music premium',
        'video unavailable',
        'video is not available',
        'video available in your country',
        'not available in your country',
        'copyright',
        'inappropriate',
        'uploader',
        'offline.',
    ]),
    ('upcoming', [
        'premieres in',
        'premiere will begin',
        'this live event will begin in',
    ]),
    ('transient', [
        'offline',
        'timed out',
        'sslerror',
        'ssl:',
        'unable to connect to proxy',
    ]),
]

# Guard against future contributors adding an uppercase pattern that
# would silently never match.
for _reason, _patterns in _ERROR_PATTERNS:
    for _pat in _patterns:
        assert _pat == _pat.lower(), (
            f'_ERROR_PATTERNS contains non-lowercase pattern '
            f'{_pat!r} under reason {_reason!r}; the classifier '
            f'compares against str(exc).lower() so an uppercase '
            f'pattern is dead code'
        )


def _classify_yt_dlp_error(error_str: str) -> str:
    '''
    Classify a yt-dlp error message into one of the reason buckets
    used by ``scrape_failures_total``.

    Pure function: no I/O, no metric updates, no logging.
    Returns the matching reason name from :data:`_ERROR_PATTERNS`,
    or ``'other'`` when nothing matches.
    '''

    lowered: str = error_str.lower()
    for reason, patterns in _ERROR_PATTERNS:
        for pattern in patterns:
            if pattern in lowered:
                return reason
    return 'other'


def _is_bind_failure(exc: BaseException) -> bool:
    '''
    True when the exception (or anything in its cause/context chain)
    is an OSError(EADDRNOTAVAIL). Signals the kernel refused a
    local_address bind for a ``local://`` egress entry.
    '''

    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if (
            isinstance(cur, OSError)
            and cur.errno == errno.EADDRNOTAVAIL
        ):
            return True
        cur = cur.__cause__ or cur.__context__
    return False


def _is_redis_unreachable(exc: BaseException) -> bool:
    '''
    True for a Redis connection failure or timeout (but not a
    rejected password). These say nothing about the video: they
    happen while Redis is slow, e.g. during a Dragonfly snapshot,
    so the video must be retried rather than marked failed.

    Deliberately narrower than
    :func:`scrape_exchange.redis_client.is_redis_connection_error`,
    which also matches every ``OSError`` and would turn a failed
    write to disk into an endless retry.
    '''

    if isinstance(exc, RedisAuthenticationError):
        return False
    return isinstance(exc, (RedisConnectionError, RedisTimeoutError))


def _classify_scrape_error(exc: BaseException) -> str:
    '''
    Top-level classifier for video scrape failures. Returns
    ``'bind_failed'`` for an OSError(EADDRNOTAVAIL) anywhere in the
    cause chain (a local:// IP that isn't bound on this host),
    otherwise delegates to :func:`_classify_yt_dlp_error` on the
    message string.
    '''

    if isinstance(exc, YouTubeBotDetectionError):
        return 'bot_detection'
    if isinstance(exc, YouTubeVideoUpcomingError):
        return 'upcoming'
    if isinstance(exc, YouTubeVideoUnavailableError):
        return 'unavailable'
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, ChannelStateUnavailable):
            return 'channel_state'
        current = current.__cause__ or current.__context__
    if _is_bind_failure(exc):
        return 'bind_failed'
    seen = set()
    current = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, httpx.TransportError):
            return 'transient'
        if _is_redis_unreachable(current):
            return 'transient'
        current = current.__cause__ or current.__context__
    return _classify_yt_dlp_error(str(exc))


_TRANSIENT_REASONS: frozenset[str] = frozenset({
    'rate_limit', 'transient', 'bind_failed', 'bot_detection',
    'channel_state',
})
_UNAVAILABLE_REASONS: frozenset[str] = frozenset({
    'unavailable',
})


async def _scrape_to_disk(
    video_id: str,
    *,
    settings: 'VideoSettings',
    proxy: str | None,
    download_client: YoutubeDL | None,
    creator_map_backend: CreatorMap | None = None,
    channel_context: VideoQueueChannelContext | None = None,
    redis: aioredis.Redis | None = None,
    reader: ChannelStateReader | None = None,
    exchange_client: ExchangeClient | None = None,
    exchange_username: str | None = None,
    max_rate_limit_wait: float | None = None,
) -> None:
    '''Single-attempt scrape that raises on any failure.

    Streamlined queue-driven variant of :func:`_scrape_and_save`:
    builds the :class:`YouTubeVideo` via the InnerTube/yt-dlp
    pipeline and writes the output file to
    ``settings.video_data_directory``. Does not manage filesystem
    source files (queue-driven items have no on-disk source).
    Errors propagate so :func:`_scrape_one_queued` can classify
    them.

    ``proxy=None`` selects direct egress: ``YouTubeVideo.scrape``
    receives an empty ``proxies`` list and falls through to the
    rate limiter's ``select_proxy``, which returns ``None`` on
    hosts with no proxies configured (e.g. scraper003).

    Each attempt is observed in ``scrape_duration_seconds``, labelled
    with the YouTube calls it sent (see
    :mod:`scrape_exchange.youtube.innertube_calls`). Rate-limiter and
    backoff waits go to ``scrape_wait_seconds`` instead.
    '''
    api: str = 'ytdlp' if settings.video_use_yt_dlp else 'innertube'
    outcome: str = 'failure'
    timer: ScrapeTimer = ScrapeTimer.start()
    with track_calls() as calls:
        try:
            await _scrape_attempt(
                video_id,
                settings=settings,
                proxy=proxy,
                download_client=download_client,
                creator_map_backend=creator_map_backend,
                channel_context=channel_context,
                redis=redis,
                reader=reader,
                exchange_client=exchange_client,
                exchange_username=exchange_username,
                max_rate_limit_wait=max_rate_limit_wait,
            )
            outcome = 'success'
        except YouTubeVideoTooOldError:
            outcome = 'too_old'
            raise
        finally:
            observe_scrape(
                timer,
                platform='youtube',
                scraper='video_scraper',
                entity='video',
                api=api,
                outcome=outcome,
                innertube_calls=calls_label(calls),
            )


async def _scrape_attempt(
    video_id: str,
    *,
    settings: 'VideoSettings',
    proxy: str | None,
    download_client: YoutubeDL | None,
    creator_map_backend: CreatorMap | None,
    channel_context: VideoQueueChannelContext | None,
    redis: aioredis.Redis | None,
    reader: ChannelStateReader | None,
    exchange_client: ExchangeClient | None,
    exchange_username: str | None,
    max_rate_limit_wait: float | None,
) -> None:
    '''The work of one :func:`_scrape_to_disk` attempt, untimed.'''
    video: YouTubeVideo = await YouTubeVideo.scrape(
        video_id, channel_handle=None,
        channel_thumbnail=None,
        ytdlp_cache_dir=settings.ytdlp_cache_dir,
        download_client=download_client,
        save_dir=None,
        filename_prefix=VIDEO_YTDLP_PREFIX,
        debug=settings.log_level == 'DEBUG',
        proxies=[proxy] if proxy else [],
        with_formats=settings.video_use_yt_dlp,
        max_rate_limit_wait=max_rate_limit_wait,
        video_publish_cutoff=settings.video_publish_cutoff,
    )
    raise_if_too_old(
        video.video_id, video.published_timestamp,
        settings.video_publish_cutoff,
    )
    if channel_context is not None:
        _apply_queue_channel_context(video, channel_context)
    if creator_map_backend is not None:
        await _resolve_video_channel_handle(
            video,
            creator_map_backend=creator_map_backend,
            proxy=proxy,
        )
    await enrich_video_channel_country(
        video,
        redis=redis,
        channel_data_directory=settings.channel_data_directory,
        client=exchange_client,
        username=exchange_username,
    )
    await increment_channel_category_count(
        redis, video.channel_id, video.category,
    )
    output_prefix: str = (
        VIDEO_YTDLP_PREFIX
        if settings.video_use_yt_dlp else VIDEO_MIN_PREFIX
    )
    await video.to_file(
        settings.video_data_directory,
        output_prefix,
        marker_suffix=await _apply_video_privacy_limits(
            video, settings=settings, reader=reader,
        ),
    )


async def _apply_video_privacy_limits(
    video: YouTubeVideo,
    *,
    settings: 'VideoSettings',
    reader: ChannelStateReader | None,
) -> str:
    '''Decide how *video* is saved, from its channel's counts in the
    channel state (never from yt-dlp-only fields, so InnerTube
    and yt-dlp scrapes are treated alike). Returns the marker suffix to
    save it with: ``.unknown_channel`` when the channel is not in the
    queue, ``.low_subs`` when it is tiny, ``''`` otherwise. Masks the
    description of a small channel's video in place.

    A topic channel's videos are always saved unmasked with no marker:
    topic channels are exempt from the privacy limits. A missing
    reader keeps the old "no Redis client" behaviour: unknown channel.
    '''
    record: ChannelPrivacyRecord | None = (
        await lookup_channel_privacy(reader, video.channel_id)
        if reader is not None else None
    )
    privacy: VideoPrivacyClass = video_privacy_class(record, settings)
    if privacy is VideoPrivacyClass.UNKNOWN_CHANNEL:
        VIDEO_PRIVACY_OUTCOMES.labels(outcome='unknown_channel').inc()
        return UNKNOWN_CHANNEL_SUFFIX
    if privacy is VideoPrivacyClass.TOPIC:
        VIDEO_PRIVACY_OUTCOMES.labels(outcome='topic').inc()
        return ''
    if privacy is VideoPrivacyClass.TINY:
        VIDEO_PRIVACY_OUTCOMES.labels(outcome='low_subs').inc()
        return LOW_SUBS_SUFFIX
    if privacy is VideoPrivacyClass.SMALL:
        mask_video(video, allowed_domains(settings))
        VIDEO_PRIVACY_OUTCOMES.labels(outcome='masked').inc()
    else:
        VIDEO_PRIVACY_OUTCOMES.labels(outcome='unmasked').inc()
    return ''


LOW_SUBS_INDEX_FILENAME: str = 'low_subs_index.sqlite'
LOW_SUBS_FILE_SUFFIX: str = f'{COMPRESSED_JSON_SUFFIX}{LOW_SUBS_SUFFIX}'
_VIDEO_FILE_PREFIXES: tuple[str, ...] = (
    VIDEO_MIN_PREFIX, VIDEO_YTDLP_PREFIX,
)
# Directory entries handed to the index per batch.
_RECHECK_BATCH: int = 1000


@dataclass
class VideoRecheckSummary:
    '''Outcome counts of one ``--recheck-low-subs`` video pass.'''

    scanned_new: int = 0
    indexed: int = 0
    released_masked: int = 0
    released_unmasked: int = 0
    still_tiny: int = 0
    unknown_channel: int = 0
    already_exists: int = 0
    errors: int = 0
    channels_released: int = 0

    def line(self, apply: bool) -> str:
        return (
            f'recheck-low-subs-videos: scanned_new={self.scanned_new} '
            f'indexed={self.indexed} '
            f'released_masked={self.released_masked} '
            f'released_unmasked={self.released_unmasked} '
            f'still_tiny={self.still_tiny} '
            f'unknown_channel={self.unknown_channel} '
            f'already_exists={self.already_exists} '
            f'errors={self.errors} '
            f'channels_released={self.channels_released} '
            f'dry_run={str(not apply).lower()}'
        )


def _split_low_subs_name(name: str) -> tuple[str, str] | None:
    '''``(prefix, video_id)`` of a ``.low_subs`` video file name, or
    None for any other name.'''
    if not name.endswith(LOW_SUBS_FILE_SUFFIX):
        return None
    prefix: str
    for prefix in _VIDEO_FILE_PREFIXES:
        if name.startswith(prefix):
            video_id: str = name[len(prefix):-len(LOW_SUBS_FILE_SUFFIX)]
            return (prefix, video_id) if video_id else None
    return None


def _plain_copy_exists(video_dir: str, video_id: str) -> bool:
    '''Whether a regular (uploadable or uploaded) file of *video_id*
    exists. Checked directly rather than through
    AssetFileManagement, whose constructor creates directories.'''
    prefix: str
    directory: str
    for directory in (video_dir, os.path.join(video_dir, 'uploaded')):
        for prefix in _VIDEO_FILE_PREFIXES:
            if os.path.exists(os.path.join(
                directory, f'{prefix}{video_id}{COMPRESSED_JSON_SUFFIX}',
            )):
                return True
    return False


def _same_copy_is_current(
    video_dir: str, filename: str, marker: FileIdentity,
) -> bool:
    '''Whether the regular file *filename* exists and is at least as
    new as the *marker* file.'''
    directory: str
    for directory in (video_dir, os.path.join(video_dir, 'uploaded')):
        try:
            if os.stat(
                os.path.join(directory, filename),
            ).st_mtime_ns >= marker.mtime_ns:
                return True
        except FileNotFoundError:
            continue
    return False


@dataclass
class _LoadedMarker:
    '''One ``.low_subs`` file as it was read.'''

    video: YouTubeVideo
    path: Path
    identity: FileIdentity


class _LowSubsVideoRecheck:
    '''One ``--recheck-low-subs`` video pass over *video_dir*.'''

    def __init__(
        self,
        video_dir: str,
        redis: aioredis.Redis,
        settings: 'VideoSettings',
        index: LowSubsIndex,
        *,
        apply: bool,
        reader: ChannelStateReader | None = None,
    ) -> None:
        self.video_dir: str = video_dir
        self.redis: aioredis.Redis = redis
        self.reader: ChannelStateReader = (
            reader if reader is not None
            else RedisChannelStateReader(redis)
        )
        self.settings: VideoSettings = settings
        self.index: LowSubsIndex = index
        self.apply: bool = apply
        self.summary: VideoRecheckSummary = VideoRecheckSummary()
        self._records: dict[str | None, ChannelPrivacyRecord | None] = {}
        # Channels to release, read before the scan. A new file of one
        # of them is seen by the scan and again by the release step, so
        # those files are remembered; others are not (millions).
        self._released: set[str] = set()
        self._handled: set[str] = set()
        # Channels with a file that was replaced while it was being
        # released: they keep their release signal for the next run.
        self._conflicts: set[str | None] = set()

    async def _record(
        self, channel_id: str | None,
    ) -> ChannelPrivacyRecord | None:
        if channel_id not in self._records:
            self._records[channel_id] = await lookup_channel_privacy(
                self.reader, channel_id,
            )
        return self._records[channel_id]

    async def _load(self, name: str) -> _LoadedMarker | None:
        try:
            path: Path = AssetFileManagement.resolve_path(
                self.video_dir, name,
            )
            snapshot: AssetSnapshot = await asyncio.to_thread(
                read_snapshot, path,
            )
            return _LoadedMarker(
                YouTubeVideo.from_dict(snapshot.decode()),
                path, snapshot.identity,
            )
        except Exception as exc:  # noqa: BLE001 - counted as an error
            self.summary.errors += 1
            logging.warning(
                'low_subs recheck: cannot read video file',
                extra={'video_file': name, 'error': str(exc)},
            )
            return None

    async def _drop_if_copied(
        self, name: str, marker: _LoadedMarker,
    ) -> None:
        '''Delete the marker file if a regular copy with the same
        prefix is at least as new. Any other copy proves nothing about
        this file, so then it stays.

        :raises FileReplacedError: If the marker file was replaced.
        :raises FileNotFoundError: If it is gone.
        '''
        filename: str = name.removesuffix(LOW_SUBS_SUFFIX)
        if await asyncio.to_thread(self._delete_copied, filename, marker):
            self.index.remove([name])

    def _delete_copied(self, filename: str, marker: _LoadedMarker) -> bool:
        # Under one lock, or the regular copy can be rejected and moved
        # away between the check and the delete.
        with asset_lock(marker.path):
            check_identity(marker.path, marker.identity)
            if not _same_copy_is_current(
                self.video_dir, filename, marker.identity,
            ):
                return False
            os.remove(marker.path)
            return True

    def _conflict(self, name: str, channel_id: str | None) -> bool:
        '''Leave a replaced marker file to the next run.'''
        logging.info(
            'low_subs recheck: file was replaced; leaving it for the '
            'next run',
            extra={'video_file': name, 'channel_id': channel_id},
        )
        self.index.remove([name])
        self._handled.discard(name)
        self._conflicts.add(channel_id)
        return False

    async def handle(
        self, name: str, channel_id: str | None,
        marker: _LoadedMarker | None = None,
    ) -> bool:
        '''Release or leave one ``.low_subs`` file. Returns False when
        it could not be read or was replaced in the meantime.'''
        parts: tuple[str, str] | None = _split_low_subs_name(name)
        if parts is None or name in self._handled:
            return True
        if channel_id in self._released:
            self._handled.add(name)
        video_id: str = parts[1]
        try:
            record: ChannelPrivacyRecord | None = await self._record(
                channel_id,
            )
        except ChannelStateUnavailable:
            logging.warning(
                'low_subs recheck: channel state unavailable; '
                'skipping this channel for this run',
                extra={'channel_id': channel_id},
            )
            return True
        privacy: VideoPrivacyClass = video_privacy_class(
            record, self.settings,
        )
        if privacy is VideoPrivacyClass.UNKNOWN_CHANNEL:
            self.summary.unknown_channel += 1
            return True
        if privacy is VideoPrivacyClass.TINY:
            self.summary.still_tiny += 1
            return True
        if _plain_copy_exists(self.video_dir, video_id):
            self.summary.already_exists += 1
            if not self.apply:
                return True
            if marker is None:
                marker = await self._load(name)
                if marker is None:
                    return False
            try:
                await self._drop_if_copied(name, marker)
            except (FileReplacedError, FileNotFoundError):
                return self._conflict(name, channel_id)
            return True
        if marker is None:
            marker = await self._load(name)
            if marker is None:
                return False
        masked: bool = privacy is VideoPrivacyClass.SMALL
        if masked:
            mask_video(marker.video, allowed_domains(self.settings))
        if self.apply:
            try:
                await asyncio.to_thread(
                    install_asset,
                    Path(
                        self.video_dir, name.removesuffix(LOW_SUBS_SUFFIX),
                    ),
                    marker.video.to_dict(),
                    consume=(marker.path, marker.identity),
                )
            except (FileReplacedError, FileNotFoundError):
                return self._conflict(name, channel_id)
            except FileExistsError:
                # A regular copy was written since the check above.
                self.summary.already_exists += 1
                return True
            self.index.remove([name])
        if masked:
            self.summary.released_masked += 1
        else:
            self.summary.released_unmasked += 1
        return True

    async def scan_batch(self, names: list[str]) -> None:
        '''Index the files in *names* not seen before and classify
        them; files already indexed are not opened.'''
        known: set[str] = self.index.mark_seen(names)
        loaded: list[tuple[str, _LoadedMarker]] = []
        name: str
        for name in names:
            if name in known:
                continue
            self.summary.scanned_new += 1
            marker: _LoadedMarker | None = await self._load(name)
            if marker is not None:
                loaded.append((name, marker))
        if not loaded:
            return
        # One transaction per batch, not per file: the first run
        # indexes millions of files.
        self.index.add([
            (name, marker.video.video_id, marker.video.channel_id)
            for name, marker in loaded
        ])
        self.summary.indexed += len(loaded)
        for name, marker in loaded:
            await self.handle(name, marker.video.channel_id, marker)

    async def release_channels(self) -> None:
        '''Release the indexed files of the channels the channel pass
        moved out of ``low_subs``.'''
        channel_id: str
        for channel_id in sorted(self._released):
            self.summary.channels_released += 1
            ok: bool = True
            name: str
            for name in self.index.files_for_channel(channel_id):
                ok = await self.handle(name, channel_id) and ok
            if self.apply and ok and channel_id not in self._conflicts:
                await forget_low_subs_released(self.redis, channel_id)


async def recheck_low_subs_videos(
    video_dir: str,
    redis: aioredis.Redis,
    settings: 'VideoSettings',
    *,
    apply: bool,
    reader: ChannelStateReader | None = None,
) -> VideoRecheckSummary:
    '''Release the ``.low_subs`` videos in *video_dir* whose channel is
    no longer tiny. In dry-run only the local index is written.'''
    index: LowSubsIndex = LowSubsIndex(
        os.path.join(video_dir, LOW_SUBS_INDEX_FILENAME),
    )
    recheck: _LowSubsVideoRecheck = _LowSubsVideoRecheck(
        video_dir, redis, settings, index, apply=apply, reader=reader,
    )
    try:
        recheck._released = await read_low_subs_released(redis)
        index.start_scan()
        batch: list[str] = []
        directory: str
        for directory in (
            video_dir, os.path.join(video_dir, MARKED_DIRECTORY),
        ):
            try:
                entries = os.scandir(directory)
            except FileNotFoundError:
                continue
            with entries:
                entry: os.DirEntry[str]
                for entry in entries:
                    if (
                        _split_low_subs_name(entry.name) is None
                        or not entry.is_file(follow_symlinks=False)
                    ):
                        continue
                    batch.append(entry.name)
                    if len(batch) >= _RECHECK_BATCH:
                        await recheck.scan_batch(batch)
                        batch = []
        await recheck.scan_batch(batch)
        index.prune_unseen()
        await recheck.release_channels()
    finally:
        index.close()
    return recheck.summary


async def _run_video_low_subs_recheck(settings: 'VideoSettings') -> int:
    '''One-shot ``--recheck-low-subs`` video pass; prints a summary
    line. Returns the exit code.'''
    if not settings.redis_dsn or not settings.video_data_directory:
        logging.error(
            '--recheck-low-subs needs REDIS_DSN and '
            'YOUTUBE_VIDEO_DATA_DIR',
        )
        return 2
    if not os.path.isdir(settings.video_data_directory):
        logging.error(
            'YOUTUBE_VIDEO_DATA_DIR is not a directory',
            extra={'video_data_directory': settings.video_data_directory},
        )
        return 2
    redis: aioredis.Redis = redis_from_url(
        settings.redis_dsn,
        component='youtube-video-recheck',
        decode_responses=True,
    )
    try:
        reader: ChannelStateReader = channel_state_reader_from_settings(
            ChannelScrapeQueueSettings(), redis,
        )
        summary: VideoRecheckSummary = await recheck_low_subs_videos(
            settings.video_data_directory, redis, settings,
            apply=settings.recheck_apply,
            reader=reader,
        )
    finally:
        await redis.aclose()
    sys.stdout.write(f'{summary.line(settings.recheck_apply)}\n')
    return 0


def _apply_queue_channel_context(
    video: YouTubeVideo,
    channel_context: VideoQueueChannelContext,
) -> None:
    '''
    Fill missing channel fields from queue metadata. Every field is
    optional; absence must never block the scrape.
    '''
    if channel_context.channel_id and not video.channel_id:
        video.channel_id = channel_context.channel_id
    if channel_context.channel_handle and not video.channel_handle:
        video.channel_handle = channel_context.channel_handle
    if channel_context.channel_url and not video.channel_url:
        video.channel_url = channel_context.channel_url
    if (
        channel_context.channel_is_verified is not None
        and video.channel_is_verified is None
    ):
        video.channel_is_verified = (
            channel_context.channel_is_verified
        )


async def _resolve_video_channel_handle(
    video: YouTubeVideo,
    *,
    creator_map_backend: CreatorMap,
    proxy: str | None,
) -> None:
    '''
    Stamp a canonical channel handle onto a freshly scraped video
    before it is written to disk.

    InnerTube player data can omit ``ownerProfileUrl`` and its
    ``author`` field is a display title, not necessarily the
    canonical ``@handle``.  Prefer the shared channel_id -> handle
    creator map, then resolve via the channel browse endpoint and
    cache the result.
    '''
    if not video.channel_id:
        return

    cached: str | None = await creator_map_backend.get(
        video.channel_id,
    )
    if cached:
        video.channel_handle = cached
        return

    record_call('channel_browse')
    resolved: str | None = await YouTubeChannel.resolve_channel_id(
        video.channel_id,
        proxy=proxy,
    )
    if not resolved:
        return

    video.channel_handle = resolved
    await creator_map_backend.put(video.channel_id, resolved)


def _choose_proxy(candidates: list[str]) -> str | None:
    '''Pick a proxy for one scrape attempt with the rate limiter's
    health-aware chooser: proxies in fleet-wide cooldown (e.g. after
    repeated bot detection) are skipped unless every candidate is.'''
    return YouTubeRateLimiter.get().select_proxy_from(
        YouTubeCallType.PLAYER, candidates,
    )


def _max_rate_limit_wait(settings: 'VideoSettings') -> float | None:
    '''The per-attempt rate-limit wait cap; 0 disables it.'''
    wait: float = float(settings.video_proxy_max_wait_seconds)
    return wait if wait > 0 else None


async def _defer_upcoming_or_give_up(
    exc: BaseException,
    *,
    video_id: str,
    queue: VideoScrapeQueue,
    redis: aioredis.Redis | None,
    settings: 'VideoSettings',
    upcoming_policy: UpcomingPolicy | None,
) -> None:
    '''
    Hand an upcoming scrape failure to the defer path.

    The scheduled start comes from the exception when InnerTube
    raised it, otherwise from the yt-dlp message text. The policy is
    built once per worker, but is built here when a caller (a test or
    an older call path) did not supply one. The outcome returned by
    :func:`~scrape_exchange.youtube.upcoming.defer_upcoming` labels
    the ``VIDEO_QUEUE_OUTCOMES`` counter.
    '''

    now: float = time.time()
    policy: UpcomingPolicy = (
        upcoming_policy
        if upcoming_policy is not None
        else upcoming_policy_from_settings(settings)
    )
    scheduled_ts: int | None
    if isinstance(exc, YouTubeVideoUpcomingError):
        scheduled_ts = exc.scheduled_ts
    else:
        scheduled_ts = scheduled_ts_from_text(str(exc), now)
    outcome: str = await defer_upcoming(
        redis, queue, video_id, scheduled_ts, policy, now,
    )
    VIDEO_QUEUE_OUTCOMES.labels(outcome=outcome).inc()


async def _scrape_one_queued(
    video_id: str,
    *,
    queue: VideoScrapeQueue,
    settings: 'VideoSettings',
    proxies: list[str],
    creator_map_backend: CreatorMap,
    channel_context: VideoQueueChannelContext | None = None,
    redis: aioredis.Redis | None = None,
    reader: ChannelStateReader | None = None,
    upcoming_policy: UpcomingPolicy | None = None,
    exchange_client: ExchangeClient | None = None,
    exchange_username: str | None = None,
) -> None:
    '''Scrape one queued video with the hybrid retry contract.

    - Success: ``queue.complete(video_id)``, then the deferral
      counter is cleared.
    - Transient reasons (rate_limit / transient / bind_failed /
      bot_detection / channel_state) retry up to
      ``video_transient_max_attempts`` with ``bump_attempts``
      between each; exhaustion marks FAILED, except channel_state,
      which returns the video to the queue because an outage of the
      channel state says nothing about the video.
    - An upcoming reason goes through
      :func:`~scrape_exchange.youtube.upcoming.defer_upcoming`:
      the video joins the delayed set and is marked UNAVAILABLE with
      reason ``upcoming``, or is given up on after too many
      deferrals. If Dragonfly is unreachable it is not marked at
      all, so its lease expires and it is retried.
    - Other unavailable reasons mark UNAVAILABLE immediately.
    - Anything else marks FAILED immediately.

    A proxy is selected per attempt when ``proxies`` is non-empty.
    A proxy that triggered bot detection is excluded from subsequent
    attempts until every configured proxy has been tried. An empty
    ``proxies`` list means direct egress (e.g. scraper003) — each
    attempt passes ``proxy=None`` and the inner scrape falls through
    to the rate limiter's ``select_proxy``.
    '''
    # A forced re-scrape (via yt_video_queue.py add/import --force)
    # sets a one-shot ``force`` meta flag. consume_force clears it on
    # read so the force is honoured exactly once and never leaks into
    # a later scrape.
    forced: bool = await queue.consume_force(video_id)
    if isinstance(queue, BacklogServerVideoScrapeQueue):
        # A popped ID is `queued` by definition, so the backlog queue
        # needs no upload lookup: the server drops queued work as soon
        # as the uploader records the upload. The force flag still
        # shows up in the metric.
        if forced:
            METRIC_UPLOADED_LOOKUPS.labels(outcome='forced').inc()
    else:
        is_uploaded: bool
        try:
            is_uploaded = (await queue.uploaded_many([video_id]))[video_id]
        except Exception:
            METRIC_UPLOADED_LOOKUPS.labels(outcome='error').inc()
            raise
        if is_uploaded:
            if not forced:
                METRIC_UPLOADED_LOOKUPS.labels(outcome='hit').inc()
                await queue.complete(video_id)
                await clear_upcoming_count(redis, video_id)
                VIDEO_QUEUE_OUTCOMES.labels(outcome='scraped').inc()
                return
            METRIC_UPLOADED_LOOKUPS.labels(outcome='forced').inc()
        else:
            METRIC_UPLOADED_LOOKUPS.labels(outcome='miss').inc()
    attempts_left: int = (
        settings.video_transient_max_attempts
    )
    bot_blocked_proxies: set[str] = set()
    # Proxies whose token bucket stayed empty past the wait cap.
    # Switching away from them does not use up an attempt, at most
    # once per configured proxy.
    slow_proxies: set[str] = set()
    proxy_switches: int = 0
    last_reason: str = 'other'
    api: str = (
        'ytdlp' if settings.video_use_yt_dlp else 'innertube'
    )
    while attempts_left > 0:
        proxy_candidates: list[str] = [
            candidate for candidate in proxies
            if candidate not in bot_blocked_proxies
            and candidate not in slow_proxies
        ]
        if not proxy_candidates:
            proxy_candidates = proxies
        proxy: str | None = (
            _choose_proxy(proxy_candidates)
            if proxy_candidates else None
        )
        proxy_ip: str = (
            extract_proxy_ip(proxy) if proxy else 'none'
        )
        proxy_port: str = (
            extract_proxy_port(proxy) if proxy else 'none'
        )
        proxy_file: str = proxy_file_label(proxy or '')
        try:
            await _scrape_to_disk(
                video_id,
                settings=settings,
                proxy=proxy,
                download_client=None,
                creator_map_backend=creator_map_backend,
                channel_context=channel_context,
                redis=redis,
                reader=reader,
                exchange_client=exchange_client,
                exchange_username=exchange_username,
                max_rate_limit_wait=_max_rate_limit_wait(settings),
            )
        except YouTubeVideoTooOldError as exc:
            await mark_too_old(
                video_id, exc.published_at, queue=queue, redis=redis,
            )
            await clear_upcoming_count(redis, video_id)
            VIDEO_QUEUE_OUTCOMES.labels(outcome='too_old').inc()
            return
        except RateLimitWaitExceeded as exc:
            proxy_switches += 1
            VIDEO_PROXY_SWITCHES.labels(
                reason='rate_limit_wait',
            ).inc()
            logging.info(
                'Proxy rate-limit wait exceeded; switching proxy',
                extra={
                    'video_id': video_id,
                    'call_type': exc.call_type,
                    'waited': exc.waited,
                    'proxy_ip': proxy_ip,
                    'proxy_port': proxy_port,
                    'proxy_file': proxy_file,
                },
            )
            if proxy is not None:
                slow_proxies.add(proxy)
            if proxy_switches <= len(proxies):
                continue
            # Every proxy has been too slow: back off like any
            # other transient failure and start over.
            last_reason = 'rate_limit_wait'
            slow_proxies.clear()
            proxy_switches = 0
            attempts_left -= 1
            await queue.bump_attempts(
                video_id, last_error=last_reason,
            )
            VIDEO_QUEUE_OUTCOMES.labels(outcome='retried').inc()
            if attempts_left > 0:
                await asyncio.sleep(
                    settings.video_transient_backoff_seconds,
                )
            continue
        except Exception as exc:
            reason: str = _classify_scrape_error(exc)
            last_reason = reason
            logging.debug(
                'YouTube video scrape failed',
                exc_info=exc,
                extra={
                    'video_id': video_id,
                    'reason': reason,
                    'api': api,
                    'worker_id': get_worker_id(),
                    'proxy_ip': proxy_ip,
                    'proxy_port': proxy_port,
                    'proxy_file': proxy_file,
                },
            )
            METRIC_SCRAPE_FAILURES.labels(
                platform='youtube',
                scraper='video_scraper',
                entity='video',
                api=api,
                reason=reason,
                worker_id=get_worker_id(),
                proxy_ip=proxy_ip,
                proxy_port=proxy_port,
                proxy_file=proxy_file,
            ).inc()
            if reason in _TRANSIENT_REASONS:
                if reason == 'bot_detection' and proxy is not None:
                    bot_blocked_proxies.add(proxy)
                attempts_left -= 1
                await queue.bump_attempts(
                    video_id, last_error=reason,
                )
                VIDEO_QUEUE_OUTCOMES.labels(
                    outcome='retried',
                ).inc()
                if attempts_left > 0:
                    await asyncio.sleep(
                        settings
                        .video_transient_backoff_seconds,
                    )
                elif reason == 'channel_state':
                    # The video was not saved (nothing to classify or
                    # upload) and the outage says nothing about it:
                    # never mark it FAILED. Return it to the queue so
                    # it is scraped again later (the Redis queue has
                    # no leases, so leaving it would lose it).
                    logging.warning(
                        'Channel state unavailable; returning the '
                        'video to the queue',
                        extra={'video_id': video_id},
                    )
                    await queue.return_to_queue(video_id)
                    return
                continue
            if reason == 'upcoming':
                await _defer_upcoming_or_give_up(
                    exc,
                    video_id=video_id,
                    queue=queue,
                    redis=redis,
                    settings=settings,
                    upcoming_policy=upcoming_policy,
                )
                return
            if reason in _UNAVAILABLE_REASONS:
                await queue.mark(
                    video_id,
                    state=VideoState.UNAVAILABLE,
                    last_error=reason,
                )
                VIDEO_QUEUE_OUTCOMES.labels(
                    outcome='unavailable',
                ).inc()
                return
            await queue.mark(
                video_id,
                state=VideoState.FAILED,
                last_error=reason,
            )
            VIDEO_QUEUE_OUTCOMES.labels(
                outcome='marked',
            ).inc()
            return
        else:
            await queue.complete(video_id)
            await clear_upcoming_count(redis, video_id)
            METRIC_SCRAPES_COMPLETED.labels(
                platform='youtube',
                scraper='video_scraper',
                entity='video',
                api=api,
                worker_id=get_worker_id(),
                proxy_ip=proxy_ip,
                proxy_port=proxy_port,
                proxy_file=proxy_file,
                channel_status='none',
            ).inc()
            VIDEO_QUEUE_OUTCOMES.labels(
                outcome='scraped',
            ).inc()
            return
    await queue.mark(
        video_id, state=VideoState.FAILED,
        last_error=(
            f'transient retries exhausted: '
            f'{last_reason}'
        ),
    )
    VIDEO_QUEUE_OUTCOMES.labels(outcome='marked').inc()


async def _pop_entries_resilient(
    queue: VideoScrapeQueue,
    settings: 'VideoSettings',
) -> list[VideoScrapeQueueEntry]:
    '''Pop a batch, parking the producer while the queue is unreachable.

    Connection failures (connect refused or timed out, a socket dropped
    by a server restart, a response lost on the wire) are transient:
    the queue holds every ID either way, so nothing is lost by waiting.
    The producer therefore retries with capped exponential backoff
    instead of dying and taking every consumer of this worker with it.

    The sleep is watchdog-paced, so a worker parked in backoff is
    alive by intent rather than looking like a wedge.

    Other errors (protocol mismatch, a reply the client cannot parse, a
    bug here) are not connection failures: they propagate and fail the
    worker, which is what a supervisor restart is for.

    :param queue: the video scrape queue to pop from
    :param settings: the backoff bounds come from here
    :returns: the popped entries, possibly empty when the queue is
        drained
    '''

    failures: int = 0
    while True:
        try:
            entries: list[VideoScrapeQueueEntry] = (
                await queue.pop_entries(settings.video_queue_batch)
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not is_redis_connection_error(exc):
                raise
            failures += 1
            # The exponent is capped: the delay hit the ceiling long
            # before, and float * 2**1024 overflows on a days-long
            # outage.
            delay: float = min(
                settings.video_queue_error_backoff_max_seconds,
                settings.video_queue_error_backoff_seconds
                * (2 ** min(failures - 1, 16)),
            )
            METRIC_QUEUE_CONNECTION_ERRORS.labels(
                platform='youtube',
                scraper='video_scraper',
                operation='pop',
            ).inc()
            logging.warning(
                'Video queue unreachable; parking the producer',
                exc_info=exc,
                extra={
                    'consecutive_failures': failures,
                    'retry_seconds': delay,
                },
            )
            await paced_sleep(delay)
            continue
        if failures:
            logging.info(
                'Video queue reachable again',
                extra={'failed_attempts': failures},
            )
        return entries


async def _queue_driven_loop(
    queue: VideoScrapeQueue,
    settings: 'VideoSettings',
    proxies: list[str],
    concurrency: int,
    creator_map_backend: CreatorMap,
    redis: aioredis.Redis | None = None,
    reader: ChannelStateReader | None = None,
    exchange_client: ExchangeClient | None = None,
    exchange_username: str | None = None,
) -> None:
    '''Streaming producer/consumer loop for the queue-driven
    video scraper.

    One producer task pops batches from Redis into an in-process
    :class:`asyncio.Queue`; ``concurrency`` consumer tasks pull
    from that queue and run :func:`_scrape_one_queued`
    independently. The bounded in-process queue provides natural
    backpressure: when consumers are saturated the producer
    blocks on ``put`` and stops pulling from Redis.

    The producer pops through :func:`_pop_entries_resilient`, so a
    queue backend that is unreachable parks the producer in backoff
    rather than killing the worker.

    The streaming shape was chosen over a batched
    ``asyncio.gather`` because gather waits for the slowest item
    in each batch before popping the next — long-tail latency
    leaves consumer slots idle at the batch boundary. Streaming
    lets fast items recycle their consumer immediately while
    slow items finish in parallel, so steady-state in-flight
    count tracks ``concurrency`` rather than the batch size.

    Cancellation propagates from the surrounding
    ``ScraperRunner``; on cancel every task is cancelled
    cooperatively and any consumer mid-scrape just abandons the
    item (same orphan window as the previous batched gather).
    '''
    if concurrency < 1:
        raise ValueError(
            f'concurrency must be >= 1, got {concurrency!r}',
        )
    # Buffer one batch ahead of the consumers so they never
    # idle on a Redis round-trip, but cap it so a long
    # consumer stall does not leak items out of Redis state
    # for longer than necessary.
    buffer_size: int = max(
        settings.video_queue_batch, concurrency,
    )
    upcoming_policy: UpcomingPolicy = upcoming_policy_from_settings(
        settings,
    )
    inflight: asyncio.Queue[VideoScrapeQueueEntry] = asyncio.Queue(
        maxsize=buffer_size,
    )

    async def producer() -> None:
        while True:
            entries = await _pop_entries_resilient(queue, settings)
            if not entries:
                # Empty queue is "alive but idle", not a hang: keep the
                # watchdog work signal fresh while we poll.
                Watchdog.get().touch_work()
                await asyncio.sleep(
                    settings.video_queue_idle_poll_seconds,
                )
                continue
            for entry in entries:
                # ``put`` blocks when the buffer is full;
                # that's the backpressure path — we stop
                # popping from Redis until consumers drain.
                await inflight.put(entry)

    async def consumer() -> None:
        while True:
            entry = await inflight.get()
            Watchdog.get().touch_work()
            try:
                await _scrape_one_queued(
                    entry.video_id,
                    queue=queue,
                    settings=settings,
                    proxies=proxies,
                    creator_map_backend=creator_map_backend,
                    channel_context=entry.channel,
                    redis=redis,
                    reader=reader,
                    upcoming_policy=upcoming_policy,
                    exchange_client=exchange_client,
                    exchange_username=exchange_username,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if is_redis_connection_error(exc):
                    # complete/mark/TOUCH failed after the client's own
                    # retries. The ID stays leased and returns to the
                    # queue when the lease expires, so it is scraped
                    # again rather than lost; this is an outage of the
                    # queue host, not a bug in the scrape.
                    METRIC_QUEUE_CONNECTION_ERRORS.labels(
                        platform='youtube',
                        scraper='video_scraper',
                        operation='update',
                    ).inc()
                    logging.warning(
                        'Video queue unreachable; leaving the video '
                        'to its lease',
                        exc_info=exc,
                        extra={'video_id': entry.video_id},
                    )
                    continue
                # Defensive: per-video classification +
                # queue-state transitions live inside
                # :func:`_scrape_one_queued`; this catch is
                # a safety net against bugs there so one
                # bad item cannot tear down the consumer.
                log_failure(
                    logging.getLogger(), exc,
                    'Unexpected error scraping video',
                    extra={'video_id': entry.video_id},
                    exc_info=True,
                    level=logging.ERROR,
                )
            finally:
                inflight.task_done()

    tasks: list[asyncio.Task[None]] = [
        asyncio.create_task(
            producer(), name='video-queue-producer',
        ),
        *[
            asyncio.create_task(
                consumer(), name=f'video-queue-consumer-{i}',
            )
            for i in range(concurrency)
        ],
    ]
    if redis is not None:
        tasks.append(
            asyncio.create_task(
                release_loop(redis, queue, upcoming_policy),
                name='video-upcoming-release',
            ),
        )
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def _publish_video_queue_sizes(
    queue: VideoScrapeQueue,
    *,
    interval: float = 30.0,
) -> None:
    '''Periodically refresh :data:`VIDEO_STATE_SIZE` from Redis.

    Mirrors yt_channel_scrape._publish_queue_sizes; should be
    started on the elected ``WORKER_ID == '1'`` worker so the same
    gauges aren't published N times per host. Cancellation
    propagates from :func:`_run_worker`'s try/finally.
    '''
    while True:
        try:
            counts: dict[VideoState, int] = (
                await queue.count_by_state()
            )
            for state, n in counts.items():
                VIDEO_STATE_SIZE.labels(
                    state=state.value,
                ).set(n)
        except Exception:
            logging.warning(
                'video queue metrics publish failed',
                exc_info=True,
            )
        await asyncio.sleep(interval)


def _proxy_network(proxy: str | None) -> str:
    '''
    Derive the proxy_network label (CIDR string, 'other',
    or 'none') from a proxy URL. Wrapping extract_proxy_ip
    catches the rare malformed-URL case so metric emission
    never raises.
    '''
    if not proxy:
        return 'none'
    try:
        return proxy_network_for(extract_proxy_ip(proxy))
    except ValueError:
        return 'other'


# Alias so existing call sites for "has_formats" skips use the same
# underlying counter with reason="has_formats".
METRIC_VIDEOS_SKIPPED_HAS_FORMATS: Counter = METRIC_VIDEOS_ALREADY_UPLOADED


METRIC_RATE_LIMIT_HITS = Counter(
    'rate_limit_hits_total',
    'Number of times a proxy was rate-limited by YouTube',
    ['platform', 'scraper', 'entity', 'api',
     'proxy_ip', 'proxy_port', 'worker_id'],
)

VIDEO_STATE_SIZE: Gauge = Gauge(
    'video_state_size',
    'Number of videos currently in each workflow state.',
    ['state'],
    multiprocess_mode='mostrecent',
)
VIDEO_QUEUE_OUTCOMES: Counter = Counter(
    'video_queue_outcomes_total',
    'Outcomes per scrape attempt.',
    ['outcome'],
)
VIDEO_PRIVACY_OUTCOMES: Counter = Counter(
    'youtube_video_privacy_outcomes_total',
    'Privacy limits applied to scraped videos: unknown_channel and '
    'low_subs (kept on disk, not uploaded), masked or unmasked.',
    ['outcome'],
)
VIDEO_PROXY_SWITCHES: Counter = Counter(
    'video_scrape_proxy_switches_total',
    'Scrape attempts moved to another proxy without using up an '
    'attempt, by reason.',
    ['reason'],
)


class VideoSettings(YouTubeScraperSettings):
    '''
    Tool configuration loaded in priority order:
    CLI flags > environment variables > .env file > built-in defaults.
    '''

    recheck_low_subs: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'VIDEO_RECHECK_LOW_SUBS', 'recheck_low_subs',
        ),
        description=(
            'Run the low_subs video re-check once and exit instead of '
            'scraping. Videos saved as .low_subs whose channel is no '
            'longer below CHANNEL_MIN_SUBSCRIBERS are saved again '
            'without the suffix (masked when the channel is small) so '
            'scrape_upload uploads them. Run it after '
            'yt_channel_scrape.py --recheck-low-subs. The first run '
            'reads every .low_subs file to build an index and takes '
            'long; later runs only open new files. Reports only '
            'unless --recheck-apply is set.'
        ),
    )
    recheck_apply: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'VIDEO_RECHECK_APPLY', 'recheck_apply',
        ),
        description=(
            'With --recheck-low-subs: make the changes. Without it '
            'the re-check only reports what it would do.'
        ),
    )
    video_use_yt_dlp: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'VIDEO_USE_YT_DLP',
            'video_use_yt_dlp',
        ),
        description=(
            'When True, run yt-dlp after the InnerTube pass to '
            'fetch the metadata yt-dlp adds on top: formats, '
            'availability, media_type, aspect_ratio, heatmaps, '
            'embedable, license, default_audio_language. When '
            'False (the default) only the InnerTube pass runs '
            'and those properties are left unset; this trades '
            'completeness for throughput.'
        ),
    )
    deno_path: str = Field(
        default=DENO_PATH,
        validation_alias=AliasChoices('DENO_PATH', 'deno_path'),
        description='Path to the Deno executable used for scraping',
    )
    po_token_url: str = Field(
        default=PO_TOKEN_URL,
        validation_alias=AliasChoices('PO_TOKEN_URL', 'po_token_url'),
        description='URL for the PO token used for authentication',
    )
    ytdlp_cache_dir: str = Field(
        default=YTDLP_CACHE_DIR,
        validation_alias=AliasChoices(
            'YTDLP_CACHE_DIR', 'ytdlp_cache_dir'
        ),
        description=(
            'Directory yt-dlp uses for its on-disk cache (player JS, '
            'signature decryption artefacts, etc.). Created at start '
            'if it does not exist.'
        ),
    )
    max_files: int | None = Field(
        default=None,
        description='Maximum number of files to process in one run'
    )
    metrics_port: int = Field(
        default=9400,
        validation_alias=AliasChoices(
            'VIDEO_METRICS_PORT', 'video_metrics_port'),
        description='Port for the Prometheus metrics HTTP server',
    )
    video_concurrency: int = Field(
        default=3,
        validation_alias=AliasChoices(
            'VIDEO_CONCURRENCY', 'video_concurrency'
        ),
        description=(
            'Number of videos to scrape concurrently inside one '
            'video scraper process. Video-scraper-specific so the '
            'RSS and channel scrapers can keep their own '
            'concurrency settings independent.'
        ),
    )
    video_log_level: str = Field(
        default='INFO',
        validation_alias=AliasChoices(
            'VIDEO_LOG_LEVEL', 'video_log_level',
            'LOG_LEVEL', 'log_level',
        ),
        description=(
            'Logging level for the video scraper '
            '(DEBUG, INFO, WARNING, ERROR, CRITICAL). Honours '
            'VIDEO_LOG_LEVEL first so this scraper can be dialled '
            'up independently of the RSS and channel scrapers; '
            'falls back to LOG_LEVEL when the scraper-specific '
            'var is unset.'
        ),
    )
    video_log_file: str = Field(
        default='/dev/stdout',
        validation_alias=AliasChoices(
            'VIDEO_LOG_FILE', 'video_log_file',
            'LOG_FILE', 'log_file',
        ),
        description=(
            'Log file path for the video scraper. Honours '
            'VIDEO_LOG_FILE first so each scraper can write to '
            'its own file; falls back to LOG_FILE when the '
            'scraper-specific var is unset.'
        ),
    )

    @field_validator('video_log_level', mode='before')
    @classmethod
    def _normalize_video_log_level(cls, v: str) -> str:
        return normalize_log_level(v)
    video_queue_batch: int = Field(
        default=50,
        validation_alias=AliasChoices(
            'VIDEO_QUEUE_BATCH', 'video_queue_batch',
        ),
        description=(
            'Number of video ids the worker pops from the Redis '
            'video scrape queue per batch.'
        ),
    )
    video_queue_idle_poll_seconds: float = Field(
        default=2.0,
        validation_alias=AliasChoices(
            'VIDEO_QUEUE_IDLE_POLL_SECONDS',
            'video_queue_idle_poll_seconds',
        ),
        description=(
            'Seconds the worker sleeps between empty-queue polls '
            'before retrying pop().'
        ),
    )
    video_queue_error_backoff_seconds: float = Field(
        default=5.0,
        gt=0,
        validation_alias=AliasChoices(
            'VIDEO_QUEUE_ERROR_BACKOFF_SECONDS',
            'video_queue_error_backoff_seconds',
        ),
        description=(
            'First delay (seconds) before the producer retries a pop '
            'that failed with a connection error after the client '
            'exhausted its own retries. Doubles per consecutive '
            'failure up to VIDEO_QUEUE_ERROR_BACKOFF_MAX_SECONDS; the '
            'worker keeps retrying rather than exiting, since the '
            'queue holds every ID either way.'
        ),
    )
    video_queue_error_backoff_max_seconds: float = Field(
        default=60.0,
        gt=0,
        validation_alias=AliasChoices(
            'VIDEO_QUEUE_ERROR_BACKOFF_MAX_SECONDS',
            'video_queue_error_backoff_max_seconds',
        ),
        description=(
            'Ceiling (seconds) on the producer connection-error '
            'backoff. Must stay well under the 180s watchdog '
            'work-signal timeout; the sleep is paced and pulses the '
            'work signal, so the cap is about detection lag, not '
            'liveness.'
        ),
    )
    video_transient_max_attempts: int = Field(
        default=3,
        validation_alias=AliasChoices(
            'VIDEO_TRANSIENT_MAX_ATTEMPTS',
            'video_transient_max_attempts',
        ),
        description=(
            'Maximum number of attempts for a video that hits a '
            'transient failure before it is marked FAILED.'
        ),
    )
    video_proxy_max_wait_seconds: float = Field(
        default=15.0, ge=0,
        validation_alias=AliasChoices(
            'VIDEO_PROXY_MAX_WAIT_SECONDS',
            'video_proxy_max_wait_seconds',
        ),
        description=(
            'Longest a scrape attempt waits for a rate-limit token on '
            'its proxy before switching to another proxy; 0 waits '
            'indefinitely. Keeps workers from queueing behind a '
            'proxy whose bucket stays empty, e.g. one that YouTube '
            'keeps bot-blocking.'
        ),
    )
    video_transient_backoff_seconds: int = Field(
        default=30,
        validation_alias=AliasChoices(
            'VIDEO_TRANSIENT_BACKOFF_SECONDS',
            'video_transient_backoff_seconds',
        ),
        description=(
            'Seconds the worker waits before retrying a video '
            'that hit a transient failure.'
        ),
    )
    video_upcoming_rescrape_delay_seconds: int = Field(
        default=86400,
        ge=0,
        validation_alias=AliasChoices(
            'VIDEO_UPCOMING_RESCRAPE_DELAY_SECONDS',
            'video_upcoming_rescrape_delay_seconds',
        ),
        description=(
            'How long (seconds) to wait after a premiere or live '
            'stream is scheduled to start before scraping it again. '
            'The default (86400, one day) gives the broadcast time to '
            'finish and the recording to settle. The video is not '
            'scraped before this, and it is not lost in the meantime.'
        ),
    )
    video_upcoming_unknown_retry_seconds: int = Field(
        default=604800,
        ge=1,
        validation_alias=AliasChoices(
            'VIDEO_UPCOMING_UNKNOWN_RETRY_SECONDS',
            'video_upcoming_unknown_retry_seconds',
        ),
        description=(
            'How long (seconds) to wait before retrying an upcoming '
            'video whose scheduled start time YouTube did not give '
            'us. The default (604800, seven days) avoids retrying '
            'the same video every few minutes.'
        ),
    )
    video_upcoming_max_deferrals: int = Field(
        default=5,
        ge=1,
        validation_alias=AliasChoices(
            'VIDEO_UPCOMING_MAX_DEFERRALS',
            'video_upcoming_max_deferrals',
        ),
        description=(
            'How many times one video may be deferred before the '
            'scraper gives up and marks it unavailable. Stops a video '
            'that is perpetually "about to start" from being deferred '
            'forever.'
        ),
    )
    video_upcoming_release_interval_seconds: int = Field(
        default=60,
        ge=1,
        validation_alias=AliasChoices(
            'VIDEO_UPCOMING_RELEASE_INTERVAL_SECONDS',
            'video_upcoming_release_interval_seconds',
        ),
        description=(
            'How often (seconds) each video scraper checks the '
            'deferred set for upcoming videos that are now due to be '
            'scraped again. The default is one minute; each check '
            'adds up to 15 seconds of jitter so workers do not all '
            'check at once.'
        ),
    )
    video_num_processes: int = Field(
        default=1,
        validation_alias=AliasChoices(
            'VIDEO_NUM_PROCESSES', 'video_num_processes'
        ),
        description=(
            'Number of child video scraper processes to spawn. '
            'When > 1 the invocation becomes a supervisor that '
            'splits the proxy pool into N disjoint chunks and '
            'spawns one child per chunk. Each child runs with '
            'VIDEO_NUM_PROCESSES=1, gets its own METRICS_PORT '
            '(base + worker_instance, with the base reserved for '
            'the supervisor and worker_instance starting at 1) '
            'and log file, if specified. Use this to bypass the '
            'GIL and the default ThreadPoolExecutor cap, both of '
            'which limit how many yt-dlp extract_info calls can '
            'run in parallel inside a single Python process.'
        ),
    )


def _build_video_rate_limiter(
    s: 'VideoSettings',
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


def main() -> None:
    '''
    Top-level entry point. Reads settings and
    dispatches to either the shared supervisor
    (when ``video_num_processes > 1``) or the
    in-process scraper worker.
    '''

    settings: VideoSettings = VideoSettings()
    if settings.recheck_low_subs:
        sys.exit(asyncio.run(_run_video_low_subs_recheck(settings)))
    os.makedirs(
        settings.ytdlp_cache_dir, exist_ok=True,
    )

    runner: ScraperRunner = ScraperRunner(
        settings=settings,
        scraper_label='video',
        platform='youtube',
        num_processes=settings.video_num_processes,
        concurrency=split_child_concurrency(
            settings.video_concurrency,
            len(settings.proxies),
            settings.video_num_processes,
        ),
        metrics_port=settings.metrics_port,
        log_file=settings.video_log_file,
        log_level=settings.video_log_level,
        rate_limiter_factory=_build_video_rate_limiter,
        client_required=False,
        # Each child gets a disjoint slice of the proxies. With the
        # full pool in every child, the one-consumer-per-proxy floor
        # in _run_worker ran len(proxies) tasks per child (about
        # 1 GB RSS each), whatever VIDEO_CONCURRENCY said.
        split_proxy_pool=True,
    )
    sys.exit(runner.run_sync(_run_worker))


async def _run_worker(
    ctx: ScraperRunContext,
) -> None:
    '''
    Run a single in-process scraper worker (the leaf of the
    supervisor tree). Spawns ``settings.video_concurrency`` async
    workers that share the proxy pool round-robin.
    '''

    settings: VideoSettings = ctx.settings

    # Raise the open-file soft limit to the hard limit so
    # high-concurrency scraping does not hit EMFILE on
    # output writes (video-min-*.json.br.tmp etc.) and
    # silently drop scraped data. Default container soft
    # limit is 1024; the hard limit is typically 524288.
    # Matches yt_channel_scrape.py.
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

    video_fm: AssetFileManagement = (
        AssetFileManagement(
            settings.video_data_directory,
        )
    )
    logging.info(
        'Starting YouTube video scrape tool',
        extra={'settings': settings.model_dump()},
    )

    claim: ContentClaim
    if settings.redis_dsn:
        claim = RedisContentClaim(
            settings.redis_dsn,
            platform='youtube',
        )
    elif settings.video_num_processes > 1:
        claim = FileContentClaim(
            settings.video_data_directory,
        )
        await claim.cleanup_stale()
    else:
        claim = NullContentClaim()

    # The video scraper now consumes from the Redis-backed video
    # scrape queue (see ADR + Phase 4 plan). Subsequent tasks wire
    # the queue into the main loop; the queue is constructed here
    # so settings and lifetime are owned by _run_worker.
    video_queue: VideoScrapeQueue | None = None
    if settings.redis_dsn:
        video_queue_redis: aioredis.Redis = redis_from_url(
            settings.redis_dsn,
            component='youtube-video-queue',
            decode_responses=True,
        )
        video_queue_settings: VideoScrapeQueueSettings = (
            VideoScrapeQueueSettings(
                video_queue_batch=(
                    settings.video_queue_batch
                ),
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
        video_queue = make_video_scrape_queue(
            platform='youtube',
            redis=video_queue_redis,
            settings=video_queue_settings,
            component='youtube-video-queue',
        )

    if video_queue is None:
        raise RuntimeError(
            'redis_dsn is required: the video scraper now '
            'consumes from the Redis-backed video scrape queue '
            'and has no filesystem fallback. Set REDIS_DSN in '
            '.env.',
        )
    creator_map_backend: CreatorMap = RedisCreatorMap(
        settings.redis_dsn,
        platform='youtube',
    )
    channel_reader: ChannelStateReader = channel_state_reader_from_settings(
        ChannelScrapeQueueSettings(), video_queue_redis,
    )
    # ``claim`` and ``video_fm`` constructed above remain in place
    # for startup-side effects: the claim constructor seeds local
    # state when needed, and AssetFileManagement ensures the data
    # directory exists.
    del claim, video_fm

    # Per-host singleton: only WORKER_ID '1' publishes queue-size
    # gauges so the same labels aren't written N times per scrape
    # interval. Supervisor children start at '1' (see
    # worker-id-1-is-primary memory).
    publisher_task: asyncio.Task[None] | None = None
    if get_worker_id() == '1':
        publisher_task = asyncio.create_task(
            _publish_video_queue_sizes(video_queue),
        )
    # Streaming concurrency: one consumer per proxy when the
    # configured per-process concurrency is lower, so the
    # streaming loop saturates the proxy pool. Mirrors the
    # ``concurrency`` value passed to ``ScraperRunner`` and
    # published as ``scraper_concurrency``.
    streaming_concurrency: int = max(
        settings.video_concurrency,
        len(settings.proxies),
        1,
    )
    try:
        await _queue_driven_loop(
            video_queue,
            settings,
            list(settings.proxies),
            streaming_concurrency,
            creator_map_backend,
            video_queue_redis,
            channel_reader,
            ctx.client,
            (
                ctx.client.authenticated_username
                if ctx.client is not None else None
            ),
        )
    finally:
        try:
            await video_queue.flush()
        except Exception:
            logging.exception('Flushing video backlog deletes failed')
        if publisher_task is not None:
            publisher_task.cancel()
            try:
                await publisher_task
            except (asyncio.CancelledError, Exception):
                pass


if __name__ == '__main__':
    main()
