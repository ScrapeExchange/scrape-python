'''
Model a Youtube video

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import os
import re
import random
import shutil
import tempfile
from pathlib import Path

from enum import Enum
from typing import Self
from random import randrange
from logging import Logger
from logging import getLogger
from datetime import date, datetime
from datetime import timezone
import aiofiles
from dateutil import parser as dateutil_parser

import asyncio
from asyncio import sleep

import orjson
import untangle
from innertube import InnerTube

from prometheus_client import Gauge

from scrape_exchange.worker_id import get_worker_id

from yt_dlp import YoutubeDL
from yt_dlp.utils import DownloadError

# Intentionally no ``from .youtube_channel import YouTubeChannel`` at
# module scope: youtube_channel.py imports YouTubeVideo at its top
# level, so a top-level import the other way forms a cycle that
# breaks ``tools/yt_rss_scrape.py`` (which loads youtube_channel
# before youtube_video).  If a callable here ever needs a YouTubeChannel
# class attribute, do the import lazily inside the function body.

from ..asset_files import install_asset
from ..brotli import brotli_read_async
from ..file_management import AssetFileManagement, atomic_write_bytes
from ..util import convert_number_string

from .youtube_format import YouTubeFormat
from .youtube_caption import YouTubeCaption
from .youtube_client import AsyncYouTubeClient
from .youtube_thumbnail import YouTubeThumbnail
from .youtube_videochapter import YouTubeVideoChapter
from .youtube_rate_limiter import YouTubeRateLimiter, YouTubeCallType
from .youtube_video_innertube import InnerTubeVideoParser
from .video_age import DEFAULT_VIDEO_PUBLISH_CUTOFF, raise_if_too_old
from .youtube_video_badges import BadgeYoutubeIE
from .innertube_calls import record_call

_LOGGER: Logger = getLogger(__name__)

DENO_PATH: str = os.environ.get('HOME', '') + '/.deno/bin/deno'
PO_TOKEN_URL: str = 'http://localhost:4416'
YTDLP_CACHE_DIR: str = '/var/tmp/yt_dlp_cache'

# Number of yt-dlp ``extract_info`` calls currently running in the
# default ThreadPoolExecutor, labelled by proxy.  Used to detect
# thread-pool starvation: if this gauge stays pinned at the executor
# size while ``scrapes_completed_total`` rate is low, the
# scraper is bottlenecked by the executor (or the GIL) rather than by
# the rate limiter or YouTube.
METRIC_EXTRACT_INFO_ACTIVE: Gauge = Gauge(
    'extract_info_active',
    'Number of yt-dlp extract_info calls currently running in '
    'the thread pool, labelled by proxy.',
    ['platform', 'scraper', 'entity', 'api', 'proxy', 'worker_id'],
    multiprocess_mode='livemostrecent',
)


def _resolve_deno_path(configured_path: str) -> str:
    '''Resolve an executable Deno path inside the current runtime.'''

    expanded_path: str = os.path.expanduser(
        os.path.expandvars(configured_path),
    )
    if (
        expanded_path
        and os.path.isfile(expanded_path)
        and os.access(expanded_path, os.X_OK)
    ):
        return expanded_path

    path_executable: str | None = shutil.which('deno')
    if path_executable:
        return path_executable

    raise ValueError(
        f'Deno executable not found: DENO_PATH={configured_path!r} '
        'is not executable and deno is not available on PATH'
    )


class YouTubeMediaType(str, Enum):
    VIDEO = 'video'
    SHORT = 'short'
    PLAYLIST = 'playlist'
    CHANNEL = 'channel'
    LIVE = 'live'
    MOVIE = 'movie'


class YouTubeVideo:
    VIDEO_URL: str = 'https://www.youtube.com/watch?v={video_id}'
    EMBED_URL: str = 'https://www.youtube.com/embed/{video_id}'

    def __init__(self,
                 video_id: str | None = None,
                 channel_handle: str | None = None,
                 channel_thumbnail: YouTubeThumbnail | None = None,
                 browse_client: AsyncYouTubeClient | None = None,
                 download_client: YoutubeDL | None = None) -> None:

        # Consent cookies needed for YouTubeClient and yt-dlp
        self.browse_client: AsyncYouTubeClient | None = browse_client
        self.download_client: YoutubeDL | None = download_client

        self.video_id: str | None = video_id
        self.title: str | None = None
        self.long_title: str | None = None
        self.description: str | None = None

        # Info about the channel
        self.channel_id: str | None = None
        self.channel_handle = channel_handle
        self.channel_url: str | None = None
        self.channel_country: str | None = None
        self.channel_is_verified: bool | None = None
        self.channel_follower_count: int | None = None
        self.channel_thumbnail_url: str | None = \
            channel_thumbnail.url if channel_thumbnail else None
        self.channel_thumbnail_asset: YouTubeThumbnail | None = \
            channel_thumbnail

        self.created_timestamp: datetime = datetime.now(tz=timezone.utc)
        self.uploaded_timestamp: datetime | None = None
        self.published_timestamp: datetime | None = None
        self.availability: str | None = None
        self.available_country_codes: set[str] = set()

        self.view_count: int | None = None
        self.like_count: int | None = None
        self.dislike_count: int | None = None
        self.comment_count: int | None = None

        self.url: str | None = None
        self.embed_url: str | None = None
        self.thumbnails: dict[str, YouTubeThumbnail] = {}

        self.is_live: bool = False
        self.was_live: bool = False
        self.media_type: YouTubeMediaType | None = None
        self.embedable: bool | None = None

        self.age_limit: int = 0
        self.age_restricted: bool = False
        self.is_family_safe: bool | None = None
        self.is_tv_film_video: bool = False
        self.aspect_ratio: float = 0.0

        # Duration of the video in seconds
        self.duration: int | None = None

        self.chapters: list[YouTubeVideoChapter] = []
        self.subtitles: dict[str, YouTubeCaption] = {}
        self.automatic_captions: dict[str, YouTubeCaption] = {}
        self.heatmaps: list[dict[str, float]] = []

        # Transcript from YouTube's transcript panel (not the caption
        # tracks). Segments are {'start_time': seconds, 'text': str},
        # chapters are {'start_time': seconds, 'title': str}. Both stay
        # empty when YouTube has no transcript for the video.
        self.transcript: list[dict[str, int | str]] = []
        self.transcript_chapters: list[dict[str, int | str]] = []
        # Language code of the caption track that the transcript comes
        # from, None if unknown
        self.transcript_language: str | None = None

        # Data for the Byoda table with assets
        self.license: str | None = None

        # This is the default profile. If we ingest the asset from
        # YouTube then this will be overwritten with info about the
        # YouTube formats
        self.formats: dict[str, YouTubeFormat] = {}

        self.locale: str | None = None
        self.default_audio_language: str | None = None

        self.tags: set[str] = set()
        self.annotations: set[str] = set()
        self.badges: list[dict[str, str]] = []
        self.content_disclosure: dict[str, str] | None = None
        self.hype_points: int | None = None
        self.category: str | None = None
        self.keywords: set[str] = set()
        self.privacy_status: str = 'public'

    def __eq__(self, other: Self) -> bool:
        if not isinstance(other, YouTubeVideo):
            return False

        same: bool = (
            self.video_id == other.video_id
            and self.title == other.title
            and self.long_title == other.long_title
            and self.description == other.description
            and self.channel_id == other.channel_id
            and self.channel_handle == other.channel_handle
            and self.channel_url == other.channel_url
            and self.channel_country == other.channel_country
            and self.channel_is_verified == other.channel_is_verified
            and self.channel_thumbnail_url == other.channel_thumbnail_url
            and self.created_timestamp == other.created_timestamp
            and self.uploaded_timestamp == other.uploaded_timestamp
            and self.published_timestamp == other.published_timestamp
            and self.availability == other.availability
            and self.available_country_codes == other.available_country_codes
            and self.url == other.url
            and self.embed_url == other.embed_url
            and self.media_type == other.media_type
            and self.embedable == other.embedable
            and self.age_limit == other.age_limit
            and self.age_restricted == other.age_restricted
            and self.is_family_safe == other.is_family_safe
            and self.is_tv_film_video == other.is_tv_film_video
            and self.aspect_ratio == other.aspect_ratio
            and self.duration == other.duration
            and self.license == other.license
            and self.category == other.category
            and self.default_audio_language == other.default_audio_language
            and self.privacy_status == other.privacy_status
            and self.badges == other.badges
            and self.content_disclosure == other.content_disclosure
            and self.hype_points == other.hype_points
        )
        if not same:
            return False

        if self.thumbnails != other.thumbnails:
            return False

        if self.subtitles != other.subtitles:
            return False
        if self.automatic_captions != other.automatic_captions:
            return False
        if self.chapters != other.chapters:
            return False
        if self.transcript != other.transcript:
            return False
        if self.transcript_chapters != other.transcript_chapters:
            return False
        if self.transcript_language != other.transcript_language:
            return False

        if len(self.formats) != len(other.formats):
            return False

        for key in self.formats:
            if key not in other.formats:
                return False
            if self.formats[key] != other.formats[key]:
                return False

        return True

    def to_dict(self) -> dict[str, any]:
        '''
        Returns a dict representation of the video
        '''

        data: dict[str, any] = {
            'video_id': self.video_id,
            'title': self.title,
            'long_title': self.long_title,
            'description': self.description,
            'channel_id': self.channel_id,
            'channel_handle': self.channel_handle,
            'channel_url': self.channel_url,
            'channel_country': self.channel_country,
            'channel_is_verified': self.channel_is_verified,
            'channel_follower_count': self.channel_follower_count,
            'availability': self.availability,
            'view_count': self.view_count,
            'like_count': self.like_count,
            'dislike_count': self.dislike_count,
            'comment_count': self.comment_count,
            'available_country_codes': list(self.available_country_codes),
            'url': self.url or (
                self.VIDEO_URL.format(video_id=self.video_id)
                if self.video_id else None
            ),
            'is_live': self.is_live,
            'was_live': self.was_live,
            'media_type': self.media_type.value if self.media_type else None,
            'embedable': self.embedable,
            'age_limit': self.age_limit,
            'age_restricted': self.age_restricted,
            'is_family_safe': self.is_family_safe,
            'is_tv_film_video': self.is_tv_film_video,
            'aspect_ratio': self.aspect_ratio,
            'duration': self.duration,
            'heatmaps': self.heatmaps or [],
            'license': self.license,
            'locale': self.locale,
            'default_audio_language': self.default_audio_language,
            'tags': list(self.tags),
            'annotations': list(self.annotations),
            'badges': [dict(badge) for badge in self.badges],
            'content_disclosure': (
                dict(self.content_disclosure)
                if self.content_disclosure else None
            ),
            'hype_points': self.hype_points,
            'keywords': list(self.keywords),
            'category': self.category,
            'privacy_status': self.privacy_status
        }

        if self.embed_url:
            data['embed_url'] = self.embed_url
        else:
            data['embed_url'] = self.EMBED_URL.format(video_id=self.video_id)

        if self.channel_thumbnail_asset:
            data['channel_thumbnail'] = self.channel_thumbnail_asset.to_dict()

        if self.created_timestamp:
            data['created_timestamp'] = self.created_timestamp.isoformat()

        if self.uploaded_timestamp:
            data['uploaded_timestamp'] = self.uploaded_timestamp.isoformat()

        if self.published_timestamp:
            data['published_timestamp'] = self.published_timestamp.isoformat()

        if self.thumbnails:
            data['thumbnails'] = {
                label: thumb.to_dict()
                for label, thumb in self.thumbnails.items()
            }

        if self.subtitles:
            data['subtitles'] = {
                lang: subtitle.to_dict()
                for lang, subtitle in self.subtitles.items()
            }
        if self.automatic_captions:
            data['automatic_captions'] = {
                lang: caption.to_dict()
                for lang, caption in self.automatic_captions.items()
            }

        if self.transcript:
            data['transcript'] = [
                dict(segment) for segment in self.transcript
            ]
        if self.transcript_language:
            data['transcript_language'] = self.transcript_language
        if self.transcript_chapters:
            data['transcript_chapters'] = [
                dict(chapter) for chapter in self.transcript_chapters
            ]

        if self.formats:
            data['formats'] = {
                format_id: fmt.to_dict()
                for format_id, fmt in self.formats.items()
            }

        if self.chapters:
            data['chapters'] = [
                chapter.to_dict() for chapter in self.chapters
            ]

        return data

    @staticmethod
    def from_dict(data: dict[str, any]) -> Self:
        '''
        Factory for YouTubeVideo, parses data provided by to_dict
        '''

        video = YouTubeVideo(
            video_id=data.get('video_id'),
            channel_handle=data.get('channel_handle'),
            channel_thumbnail=YouTubeThumbnail.from_dict(
                data['channel_thumbnail']
            ) if data.get('channel_thumbnail') else None
        )

        video.title = data.get('title')
        video.long_title = data.get('long_title')
        video.description = data.get('description')
        video.channel_id = data.get('channel_id')
        video.channel_url = data.get('channel_url')
        video.channel_country = data.get('channel_country')
        video.channel_is_verified = data.get('channel_is_verified')
        video.channel_follower_count = data.get('channel_follower_count')
        video.availability = data.get('availability')
        video.available_country_codes = set(
            data.get('available_country_codes', [])
        )
        video.view_count = data.get('view_count')
        video.like_count = data.get('like_count')
        video.dislike_count = data.get('dislike_count')
        video.comment_count = data.get('comment_count')
        video.url = data.get('url')
        video.embed_url = data.get('embed_url')
        video.is_live = data.get('is_live', False)
        video.was_live = data.get('was_live', False)
        media_type: str | None = data.get('media_type')
        video.media_type = YouTubeMediaType(media_type) if media_type else None
        video.embedable = data.get('embedable')
        video.age_limit = data.get('age_limit', 0)
        video.age_restricted = data.get('age_restricted', False)
        video.is_family_safe = data.get('is_family_safe')
        video.aspect_ratio = float(data.get('aspect_ratio', 0))
        video.duration = data.get('duration')
        video.heatmaps = data.get('heatmaps', [])
        video.license = data.get('license')
        video.locale = data.get('locale')
        video.default_audio_language = data.get('default_audio_language')
        video.category = data.get('category')
        video.tags = set(data.get('tags', []))
        video.annotations = set(data.get('annotations', []))
        video.badges = [dict(badge) for badge in data.get('badges', [])]
        video.content_disclosure = data.get('content_disclosure') or None
        video.hype_points = data.get('hype_points')
        video.keywords = set(data.get('keywords', []))
        video.privacy_status = data.get('privacy_status', 'public')
        if isinstance(video.privacy_status, bool):
            video.privacy_status = 'public' \
                if video.privacy_status else 'private'

        if 'created_timestamp' in data:
            try:
                video.created_timestamp = dateutil_parser.parse(
                    data['created_timestamp']
                )
            except (ValueError, TypeError):
                pass

        if 'uploaded_timestamp' in data:
            try:
                video.uploaded_timestamp = dateutil_parser.parse(
                    data['uploaded_timestamp']
                )
            except (ValueError, TypeError):
                pass

        if 'published_timestamp' in data:
            try:
                video.published_timestamp = dateutil_parser.parse(
                    data['published_timestamp']
                )
            except (ValueError, TypeError):
                pass

        video.thumbnails = {
            label: YouTubeThumbnail.from_dict(thumb_data)
            for label, thumb_data in data.get('thumbnails', {}).items()
        }

        video.subtitles = {
            lang: YouTubeCaption.from_dict(subtitle_data)
            for lang, subtitle_data in data.get('subtitles', {}).items()
        }

        video.automatic_captions = {
            lang: YouTubeCaption.from_dict(caption_data)
            for lang, caption_data
            in data.get('automatic_captions', {}).items()
        }

        video.transcript = [
            dict(segment) for segment in data.get('transcript') or []
        ]
        video.transcript_chapters = [
            dict(chapter)
            for chapter in data.get('transcript_chapters') or []
        ]
        video.transcript_language = data.get('transcript_language') or None

        video.formats = {
            format_id: YouTubeFormat.from_dict(fmt_data)
            for format_id, fmt_data in data.get('formats', {}).items()
        }

        video.chapters = [
            YouTubeVideoChapter.from_dict(chapter_data)
            for chapter_data in data.get('chapters', [])
        ]

        return video

    @staticmethod
    def from_yt_dlp(info: dict) -> Self:
        '''
        Factory for YouTubeVideo from a yt-dlp ``info_dict``
        (the payload of a ``yt-dlp --write-info-json`` file or
        the value returned by
        ``yt_dlp.YoutubeDL.extract_info(...)`` on a single
        video URL). Mirrors the field-by-field assignment
        performed inside :meth:`_scrape_video` so callers can
        reuse the same mapping logic from offline imports
        without going through the rate limiter, executor, or
        network layer.

        Does not validate the resulting record against the
        JSON schema — callers that need validation should call
        :meth:`to_dict` on the returned video and validate the
        dict themselves.

        :raises ValueError: if *info* lacks a string ``id``.
        '''
        video_id = info.get('id')
        if not isinstance(video_id, str) or not video_id:
            raise ValueError(
                "yt-dlp info_dict missing required 'id'"
            )
        channel_handle: str | None = (
            YouTubeVideo._yt_dlp_channel_handle(info)
        )
        video: Self = YouTubeVideo(
            video_id=video_id,
            channel_handle=channel_handle,
        )

        video.url = info.get('webpage_url') or video.url
        video.channel_id = info.get('channel_id')
        video.channel_url = info.get('channel_url')
        video.channel_is_verified = info.get(
            'channel_is_verified',
        )
        video.channel_follower_count = info.get(
            'channel_follower_count',
        )
        video.embedable = info.get('playable_in_embed', True)
        video.media_type = YouTubeVideo._yt_dlp_media_type(
            info.get('media_type'),
        )
        video.description = info.get('description')
        video.badges = [dict(badge) for badge in info.get('badges', [])]
        video.content_disclosure = info.get('content_disclosure') or None
        video.hype_points = info.get('hype_points')
        video.title = info.get('title')
        video.long_title = info.get('fulltitle')
        video.view_count = info.get('view_count')
        video.like_count = info.get('like_count')
        video.comment_count = info.get('comment_count')
        video.is_live = bool(info.get('is_live', False))
        video.was_live = bool(info.get('was_live', False))
        video.availability = info.get('availability')
        video.duration = info.get('duration')
        video.tags = set(info.get('tags', []) or [])
        cats: list = info.get('categories', []) or []
        if cats:
            video.category = cats[0]
        video.default_audio_language = info.get('language')
        video.age_limit = info.get('age_limit', 0)
        video.heatmaps = info.get('heatmap', []) or []
        video.aspect_ratio = float(
            info.get('aspect_ratio') or 0,
        )

        YouTubeVideo._yt_dlp_collect_captions(
            video.automatic_captions,
            info.get('automatic_captions'),
        )
        YouTubeVideo._yt_dlp_collect_captions(
            video.subtitles, info.get('subtitles'),
        )
        YouTubeVideo._yt_dlp_set_timestamps(video, info)

        video.thumbnails = YouTubeVideo._parse_thumbnails(
            None, info.get('thumbnails') or [],
        )
        for chapter_data in info.get('chapters') or []:
            video.chapters.append(
                YouTubeVideoChapter(chapter_data),
            )
        video.formats = YouTubeVideo._parse_formats(
            info.get('formats') or [],
        )
        return video

    @staticmethod
    def _yt_dlp_channel_handle(info: dict) -> str | None:
        '''
        Return the canonical handle from a yt-dlp info dict when it
        is available.

        ``channel`` is often a display title and can be empty.  yt-dlp's
        ``uploader_id`` is the closest field to YouTube's ``@handle``.
        '''
        uploader_id: object = info.get('uploader_id')
        if isinstance(uploader_id, str):
            handle: str = uploader_id.strip().lstrip('@')
            if handle:
                return handle

        channel_url: object = info.get('channel_url')
        if isinstance(channel_url, str) and '/@' in channel_url:
            handle = channel_url.split('/@', 1)[1].split('/', 1)[0]
            handle = handle.split('?', 1)[0].split('#', 1)[0].strip()
            if handle:
                return handle

        channel: object = info.get('channel')
        if isinstance(channel, str):
            handle = channel.strip().lstrip('@')
            if handle:
                return handle

        return None

    @staticmethod
    def _yt_dlp_media_type(
        raw: object,
    ) -> 'YouTubeMediaType | None':
        if not isinstance(raw, str) or not raw:
            return None
        try:
            return YouTubeMediaType(raw.lower())
        except (KeyError, ValueError):
            return None

    @staticmethod
    def _yt_dlp_collect_captions(
        target: dict[str, YouTubeCaption],
        src: dict | None,
    ) -> None:
        '''yt-dlp groups captions per language as a list of
        dicts; collapse to one caption per language (last
        wins).'''
        if not isinstance(src, dict):
            return
        for language_code, captions in src.items():
            if not isinstance(captions, list):
                continue
            for caption in captions:
                target[language_code] = YouTubeCaption(
                    language_code, caption,
                )

    @staticmethod
    def _yt_dlp_set_timestamps(
        video: 'YouTubeVideo', info: dict,
    ) -> None:
        '''yt-dlp does not differentiate created / uploaded /
        published timestamps. Use ``upload_date`` (YYYYMMDD)
        if present, else fall back to ``timestamp`` (epoch).
        ``created_timestamp`` is left at the constructor
        default since yt-dlp does not emit a creation time.'''
        upload_date = info.get('upload_date')
        if isinstance(upload_date, str) and upload_date:
            try:
                ts: datetime = dateutil_parser.parse(
                    upload_date,
                )
                video.published_timestamp = ts
                video.uploaded_timestamp = ts
                return
            except (ValueError, TypeError):
                pass
        epoch = info.get('timestamp')
        if isinstance(epoch, (int, float)):
            ts = datetime.fromtimestamp(epoch, tz=timezone.utc)
            video.published_timestamp = ts
            video.uploaded_timestamp = ts

    @staticmethod
    def from_rss_entry(entry: untangle.Element, channel_handle: str) -> Self:
        '''
        Factory for YouTubeVideo, populates the subset of fields available
        from a YouTube channel RSS feed entry. Fields not present in the
        RSS feed are left at their constructor defaults.

        We currently do not try to detect shorts from the RSS feed:
        'entry.link._attributes=
            {
                'rel': 'alternate',
                'href': 'https://www.youtube.com/shorts/QrAZfXiuF9E'
            }
        We're not using that because we don't have an is_short property in
        YouTubeVideo

        :param entry: An untangle Element for a single <entry> in a YouTube
            channel RSS feed (https://www.youtube.com/feeds/videos.xml).
        :param channel_handle: Canonical channel handle to stamp onto the
            YouTubeVideo. Callers must resolve this from an authoritative
            source (e.g. the creator map); it is never derived from the
            RSS entry's ``<author><name>``.
        :returns: A YouTubeVideo instance with RSS-available fields set.
        :raises: AttributeError if the entry is missing the mandatory
            yt:videoId or title elements.
        '''

        video = YouTubeVideo(video_id=entry.yt_videoId.cdata)
        video.title = entry.title.cdata
        video.url = YouTubeVideo.VIDEO_URL.format(video_id=video.video_id)
        video.embed_url = YouTubeVideo.EMBED_URL.format(
            video_id=video.video_id
        )

        try:
            video.channel_id = entry.yt_channelId.cdata
        except AttributeError:
            pass

        video.channel_handle = channel_handle

        try:
            video.channel_url = entry.author.uri.cdata
        except AttributeError:
            # Lazy import: a top-level import would close the
            # youtube_channel ↔ youtube_video cycle.
            from scrape_exchange.youtube.youtube_channel import (
                YouTubeChannel,
            )
            video.channel_url = YouTubeChannel.CHANNEL_URL_WITH_AT.format(
                channel_handle=channel_handle
            )

        try:
            video.published_timestamp = dateutil_parser.parse(
                entry.published.cdata
            )
        except (ValueError, AttributeError):
            pass

        try:
            video.uploaded_timestamp = dateutil_parser.parse(
                entry.updated.cdata
            )
        except (ValueError, AttributeError):
            pass

        try:
            video.description = entry.media_group.media_description.cdata
        except AttributeError:
            pass

        try:
            view_str: str = (
                entry.media_group.media_community.media_statistics['views']
            )
            video.view_count = int(view_str)
        except (AttributeError, KeyError, ValueError):
            pass

        try:
            thumb_data: dict = {
                'url': entry.media_group.media_thumbnail['url']
            }
            try:
                thumb_data['width'] = int(
                    entry.media_group.media_thumbnail['width']
                )
                thumb_data['height'] = int(
                    entry.media_group.media_thumbnail['height']
                )
            except (KeyError, ValueError, TypeError):
                pass
            video.thumbnails = YouTubeVideo._parse_thumbnails(
                None, [thumb_data]
            )
        except (AttributeError, KeyError):
            pass

        return video

    async def update(self, browse_client: AsyncYouTubeClient | None = None,
                     delay: float = 1.0) -> None:
        '''
        Update the video metadata by scraping the video page. This can
        be used to update fields that may have changed since the initial
        scrape, such as view count, like count or thumbnails. This method does
        not update the formats, chapters, or captions - for that you would
        need to call scrape() again.

        Calling this function too frequently may lead to rate limiting or
        CAPTCHAs, so a delay is included between the request and the scrape.
        The default delay is 1 second, but it can be increased if you are
        making frequent calls to update() on many videos.

        :returns: (none)
        :raises: ValueError, RuntimeError
        '''

        if not self.video_id:
            raise ValueError('Cannot update video without video_id')

        if not browse_client:
            if not self.browse_client:
                raise ValueError('No browse client available')
            browse_client = self.browse_client

        if not self.url:
            self.url: str = self.VIDEO_URL.format(video_id=self.video_id)

        if not self.embed_url:
            self.embed_url = self.EMBED_URL.format(video_id=self.video_id)

        try:
            html_content: str | None = await browse_client.get(
                self.url, delay=delay
            )
        except ValueError:
            _LOGGER.warning(
                'Video page not found for video',
                extra={'video_id': self.video_id, 'url': self.url}
            )
            raise

        if html_content is None:
            raise RuntimeError(f'Failed to retrieve video page for {self.url}')

        player_response: dict[str, any] = self._extract_player_response(
            html_content
        )

        self._parse_video_html(player_response)

    @staticmethod
    async def scrape(
        video_id: str, channel_handle: str | None,
        channel_thumbnail: YouTubeThumbnail | None,
        deno_path: str = DENO_PATH, po_token_url: str = PO_TOKEN_URL,
        ytdlp_cache_dir: str = YTDLP_CACHE_DIR,
        download_client: YoutubeDL | None = None,
        debug: bool = False, save_dir: str | None = None,
        filename_prefix: str = '', with_formats: bool = True,
        proxies: list[str] = [],
        max_rate_limit_wait: float | None = None,
        video_publish_cutoff: date = DEFAULT_VIDEO_PUBLISH_CUTOFF,
    ) -> Self | None:
        '''
        Collects data about a video using InnerTube API and optionally yt-dlp
        for format extraction.

        :param video_id: YouTube video ID
        :param channel_handle: Name of the channel that we are scraping the
        video for
        :param channel_thumbnail: Thumbnail for the creator of the video
        page
        '''

        if not proxies:
            proxy: str | None = YouTubeRateLimiter.get().select_proxy(
                YouTubeCallType.PLAYER
            )
        else:
            proxy = random.choice(proxies)

        instantiated_download_client: bool = False
        if with_formats and not download_client:
            download_client = YouTubeVideo._setup_download_client(
                deno_path, po_token_url, ytdlp_cache_dir, debug, proxy=proxy,
            )
            instantiated_download_client = True

        self: YouTubeVideo = YouTubeVideo(
            video_id=video_id,
            channel_handle=channel_handle,
            channel_thumbnail=channel_thumbnail,
            download_client=download_client,
        )

        try:
            await self.from_innertube(
                proxy=proxy, max_rate_limit_wait=max_rate_limit_wait,
                video_publish_cutoff=video_publish_cutoff,
            )
            raise_if_too_old(
                self.video_id, self.published_timestamp, video_publish_cutoff,
            )

            if with_formats:
                record_call('ytdlp')
                await self._scrape_video(proxy=proxy)
                raise_if_too_old(
                    self.video_id, self.published_timestamp,
                    video_publish_cutoff,
                )

            if save_dir:
                await self.to_file(save_dir, filename_prefix)
        finally:
            if instantiated_download_client:
                download_client.close()

        return self

    async def to_file(self, save_dir: str, filename_prefix: str = '',
                      overwrite: bool = True, compressed: bool = True,
                      marker_suffix: str = '') -> str:
        '''
        Saves the video metadata to a JSON file in the specified directory.

        :param save_dir: Directory to save the JSON file in
        :param marker_suffix: appended after ``.json[.br]``, e.g.
            ``.low_subs``, to keep the file in marked/ without uploading it
        :returns: The path of the written file
        :raises FileExistsError: If the file exists and *overwrite* is
            not set
        '''

        if not self.video_id:
            raise ValueError('Cannot save video without video_id')

        filename: str = YouTubeVideo.get_filepath(
            self.video_id, save_dir, filename_prefix, compressed
        ) + marker_suffix
        filename = str(AssetFileManagement.storage_path(
            save_dir, os.path.basename(filename),
        ))
        if marker_suffix:
            os.makedirs(os.path.dirname(filename), exist_ok=True)

        if compressed:
            await asyncio.to_thread(
                install_asset, Path(filename), self.to_dict(),
                create_only=not overwrite,
            )
        else:
            if not overwrite and os.path.exists(filename):
                raise FileExistsError(f'File {filename} already exists')
            data: bytes = orjson.dumps(
                self.to_dict(), option=orjson.OPT_INDENT_2,
            )
            await atomic_write_bytes(filename, data)

        return filename

    @staticmethod
    async def from_file(video_id: str, load_dir: str,
                        filename_prefix: str = '',
                        compressed: bool = True) -> Self:
        '''
        Loads video metadata from a JSON file in the specified directory.

        :param load_dir: Directory to load the JSON file from
        :returns: A YouTubeVideo instance with data loaded from the file
        :raises: FileNotFoundError if the file does not exist
        '''

        filename: str = YouTubeVideo.get_filepath(
            video_id, load_dir, filename_prefix, compressed
        )

        if compressed:
            video_data: dict[str, any] = await brotli_read_async(filename)
        else:
            async with aiofiles.open(filename, 'rb') as f:
                data: bytes = await f.read()
            video_data = orjson.loads(data)
        return YouTubeVideo.from_dict(video_data)

    @staticmethod
    def get_filepath(video_id: str, save_dir: str, filename_prefix: str = '',
                     compressed: bool = True) -> str:
        '''
        Get the file path for the video metadata JSON file in the specified
        directory.

        :param save_dir: Directory to save the JSON file in
        :returns: File path for the JSON file
        :raises: ValueError if video_id is not set
        '''

        if not video_id:
            raise ValueError('Cannot get file path for video without video_id')

        filename: str = f'{save_dir}/{filename_prefix}{video_id}.json'
        if compressed:
            filename += '.br'

        return filename

    @staticmethod
    def _setup_download_client(
        deno_path: str, po_token_url: str,
        ytdlp_cache_dir: str = YTDLP_CACHE_DIR,
        debug: bool = False, proxy: str | None = None,
        cookie_file: str | None = None
    ) -> YoutubeDL:
        '''
        Set up the yt-dlp download client with appropriate options for
        scraping YouTube videos, including consent cookies and Deno for
        JavaScript execution.

        :param deno_path: the path to the Deno executable for JavaScript
        execution
        :param po_token_url: the URL to fetch PO tokens for YouTube scraping
        :param debug: whether to enable debug logging
        :param proxy: optional proxy URL for yt-dlp requests
        :returns: configured YoutubeDL instance
        :raises: ValueError if required parameters are missing
        '''

        if not po_token_url:
            raise ValueError('po_token_url is required if no download_client')

        resolved_deno_path: str = _resolve_deno_path(deno_path)

        _LOGGER.debug(
            'Using deno and po-token-url',
            extra={
                'deno_path': resolved_deno_path,
                'po_token_url': po_token_url,
            }
        )

        from .youtube_client import CONSENT_COOKIES
        with tempfile.NamedTemporaryFile(mode='w') as temp_file:
            temp_file.write('# Netscape HTTP Cookie File\n')
            for name, value in CONSENT_COOKIES.items():
                temp_file.write(
                    f'.youtube.com\tTRUE\t/\tFALSE\t0\t{name}\t{value}\n'
                )
            temp_file.flush()
            cookie_file_path: str = temp_file.name
            ytdlp_opts: dict = {
                'quiet': not debug,
                'verbose': debug,
                'logger': _LOGGER,
                'noprogress': True,
                'no_color': True,
                'format': 'all',
                'proxy': proxy,
                'cookiefile': cookie_file_path,
                'cachedir': ytdlp_cache_dir,
                'js_runtimes': {
                    'deno': {'path': resolved_deno_path},
                },
                'extractor_args': {
                    'youtube': {
                        'youtubepot-bgutilhttp:base_url': po_token_url
                    }
                },
                'remote_components': ['ejs:github']
            }
            if cookie_file:
                ytdlp_opts['cookiefile'] = cookie_file

            download_client = YoutubeDL(ytdlp_opts)
            download_client.add_info_extractor(BadgeYoutubeIE())
        return download_client

    def _extract_initial_data(self, html_content: str) -> dict:
        '''
        Extract ytInitialData from the HTML page

        :param html_content: HTML content of the video page
        :returns: dict with player response data
        :raises: ByodaValueError if data could not be extracted
        '''

        patterns: list[str] = [
            r'ytInitialData\s*=\s*({.*?});',
            r'window\["ytInitialData"\] = ({.*?});',
        ]

        for pattern in patterns:
            match: re.Match[str] | None = re.search(
                pattern, html_content, re.DOTALL
            )
            if match:
                try:
                    json_str: str = match.group(1).replace("\\'", "'")
                    return orjson.loads(json_str)
                except orjson.JSONDecodeError:
                    continue

        raise ValueError(
            f'Could not extract initial data from video page from {self.url}'
        )

    def _extract_player_response(self, html_content: str) -> dict:
        '''
        Extract ytInitialPlayerResponse from the HTML page

        :param html_content: HTML content of the video page
        :returns: dict with player response data
        :raises: ByodaValueError if data could not be extracted
        '''
        patterns: list[str] = [
            r'ytInitialPlayerResponse\s*=\s*({.*?});',
            r'var ytInitialPlayerResponse = ({.*?});',
        ]

        for pattern in patterns:
            match: re.Match[str] | None = re.search(
                pattern, html_content, re.DOTALL
            )
            if match:
                try:
                    json_str: str = match.group(1)
                    json_str = json_str.replace("\\'", "'")
                    return orjson.loads(json_str)
                except orjson.JSONDecodeError:
                    continue

        raise ValueError(
            f'Could not extract player response data from {self.url}'
        )

    def _parse_video_html(self, player_response: dict) -> None:
        '''
        Parse the metadata scraped from a YouTube video page

        :param initial_data:
        :param player_response:
        :returns: (none)
        :raises: (none)
        '''

        # Basic info from player response
        video_details: dict[str, any] = player_response.get('videoDetails', {})
        microformat: dict[str, any] = player_response.get(
            'microformat', {}
        ).get(
            'playerMicroformatRenderer'
        )
        if not video_details or not microformat:
            _LOGGER.debug(
                'Missing microformat data for video',
                extra={'video_id': self.video_id}
            )

            status: str = player_response.get(
                'playabilityStatus', {}
            ).get('status')
            if status == 'LOGIN_REQUIRED':
                raise RuntimeError('YouTube blocked the client')

            raise ValueError('Missing microformat data for video')

        # Video ID and URLs. These will be changed later if the video is a
        # short
        self.url = self.VIDEO_URL.format(video_id=self.video_id)
        self.embed_url = self.EMBED_URL.format(video_id=self.video_id)

        self.title = video_details.get('title')
        self.description = video_details.get('shortDescription')

        try:
            self.duration = int(
                microformat.get(
                    'lengthSeconds', video_details.get('lengthSeconds')
                )
            )
        except ValueError:
            pass

        self.view_count = convert_number_string(
            video_details.get('viewCount', 0)
        )

        if microformat.get('publishDate'):
            self.published_timestamp = dateutil_parser.parse(
                microformat['publishDate']
            )

        if microformat.get('uploadDate'):
            self.uploaded_timestamp = dateutil_parser.parse(
                microformat['uploadDate']
            )

        # YouTube puts the category in the microformat, not in videoDetails
        category: str | list[str] | None = (
            microformat.get('category') or video_details.get('category')
        )
        if category and not self.category:
            if isinstance(category, str):
                self.category = category
            elif isinstance(category, list) and category:
                self.category = category[0]

        # TODO: does this ever get a value?
        self.default_audio_language = microformat.get(
            'defaultAudioLanguage'
        )

        self.is_family_safe = microformat.get('isFamilySafe', False)

        if not self.privacy_status:
            self.privacy_status = microformat.get('privacyStatus', 'public')
            if isinstance(self.privacy_status, bool) and self.privacy_status:
                self.privacy_status = 'private'
            else:
                self.privacy_status = 'public'

        self.is_live = video_details.get(
            'isLive', video_details.get('isLiveContent', False)
        )

        self.keywords = self.keywords | set(video_details.get('keywords', []))

        self.thumbnails = self.thumbnails | YouTubeVideo._parse_thumbnails(
            None, video_details.get('thumbnail', {}).get('thumbnails', []) +
            microformat.get('thumbnail', {}).get('thumbnails', [])
        )

        self.age_restricted = self._check_age_restriction(
            player_response.get('playabilityStatus', {})
        )

        self.embedable = \
            microformat.get('embed', {}).get('iframeUrl') is not None

        if microformat.get('hasYpcMetadata'):
            self.license = 'youtube'

    @staticmethod
    def _parse_thumbnails(label: str | None,
                          thumbnail_data: list[dict[str, str | int]]
                          ) -> dict[str, YouTubeThumbnail]:
        '''
        Parse thumbnail URLs without downloading
        '''

        thumbnails: dict[str, YouTubeThumbnail] = {}
        thumb_list: list[YouTubeThumbnail] = []
        for thumbnail_d in thumbnail_data or []:
            thumbnail = YouTubeThumbnail(thumbnail_d)
            if thumbnail.url:
                # We only want to store thumbnails for which
                # we know the size and have a URL
                thumb_list.append(thumbnail)
            else:
                _LOGGER.debug(
                    'Not importing thumbnail without size or URL',
                    extra={
                        'size': thumbnail.size,
                        'url': thumbnail.url,
                    }
                )

        if not thumb_list:
            return {}

        # Sort by width and assign to standard sizes
        thumb_list = sorted(
            thumb_list, key=lambda x: (int(x.preference or 0), x.width or 0)
        )

        seen_urls: set[str] = set()

        thumb: YouTubeThumbnail
        for thumb in thumb_list:
            if thumb.url in seen_urls:
                continue
            seen_urls.add(thumb.url)

            if not label:
                if thumb.id:
                    label = thumb.id
                else:
                    label = f'{thumb.width}x{thumb.height}'

            if label not in thumbnails:
                thumbnails[label] = thumb

            label = None

        return thumbnails

    def _check_age_restriction(self, playability: dict) -> bool:
        '''
        Check if video is age-restricted

        :param playability: playabilityStatus section from the player response
        :returns: True if the video is age-restricted, False otherwise
        '''

        reason: str = playability.get('reason', '')
        if 'age' in reason.lower() or 'sign in' in reason.lower():
            return True

        # Check for age gate
        if playability.get('status') == 'LOGIN_REQUIRED':
            return True

        return False

    async def _scrape_video(self, proxy: str | None = None) -> None:
        '''
        Collects data about a video by scraping the webpage with YT-DLP.

        :param proxy: proxy to acquire the rate-limit token for; when None
            the limiter auto-selects from the registered pool.
        :returns: (none)
        :raises: (none)
        '''

        if not self.download_client:
            raise RuntimeError(
                'No download_client available for scraping video'
            )

        limiter: YouTubeRateLimiter = (
            YouTubeRateLimiter.get()
        )
        proxy = await limiter.acquire(
            YouTubeCallType.PLAYER, proxy=proxy,
        )
        cookie_file: str | None = (
            limiter.get_cookie_file_cached(proxy)
        )
        self.download_client.params['proxy'] = proxy
        if cookie_file:
            self.download_client.params['cookiefile'] = cookie_file

        try:
            _LOGGER.debug(
                'Scraping YouTube video', extra={'video_id': self.video_id}
            )
            loop: asyncio.AbstractEventLoop = asyncio.get_event_loop()
            proxy_label: str = proxy or 'none'
            wid: str = get_worker_id()
            METRIC_EXTRACT_INFO_ACTIVE.labels(
                platform='youtube',
                scraper='video_scraper',
                entity='video',
                api='ytdlp',
                proxy=proxy_label,
                worker_id=wid,
            ).inc()
            try:
                video_info: dict[str, any] = (
                    await loop.run_in_executor(
                        None,
                        lambda: self.download_client.extract_info(
                            self.url, download=False
                        ),
                    )
                )
            finally:
                METRIC_EXTRACT_INFO_ACTIVE.labels(
                    platform='youtube',
                    scraper='video_scraper',
                    entity='video',
                    api='ytdlp',
                    proxy=proxy_label,
                    worker_id=wid,
                ).dec()
            if video_info:
                _LOGGER.debug(
                    'Collected info for video',
                    extra={'video_id': self.video_id}
                )
            else:
                sleepy_time: int = randrange(10, 30)
                await sleep(sleepy_time)
                raise RuntimeError(
                    f'Video scrape failed, no info returned: {self.video_id}'
                )
        except DownloadError as exc:
            sleepy_time: int = randrange(2, 5)
            await sleep(sleepy_time)
            raise RuntimeError(
                f'Failed to extract info for video: {self.video_id}: '
                f'{exc}, sleeping'
            ) from exc
        except Exception as exc:
            sleepy_time: int = randrange(10, 30)
            await sleep(sleepy_time)
            raise RuntimeError(
                f'Failed to extract info for video: {self.video_id}: '
                f'{exc}, sleeping'
            ) from exc

        self.channel_id = video_info.get('channel_id')
        self.channel_handle: str | None = (
            self.channel_handle
            or YouTubeVideo._yt_dlp_channel_handle(video_info)
        )
        self.channel_url: str = video_info.get('channel_url')
        self.channel_is_verified: bool = video_info.get('channel_is_verified')
        self.channel_follower_count: int = video_info.get(
            'channel_follower_count'
        )
        self.embedable = video_info.get('playable_in_embed', True)
        try:
            self.media_type = YouTubeMediaType(
                video_info.get('media_type', '').lower()
            )
        except (KeyError, ValueError):
            self.media_type = None

        self.description = video_info.get('description')
        self.badges = [dict(badge) for badge in video_info.get('badges', [])]
        self.content_disclosure = (
            video_info.get('content_disclosure') or None
        )
        self.hype_points = video_info.get('hype_points')
        self.title = video_info.get('title')
        self.view_count = video_info.get('view_count')
        self.like_count = video_info.get('like_count')
        self.comment_count = video_info.get(
            'comment_count'
        )
        self.long_title = self.long_title or video_info.get('fulltitle')
        self.is_live = self.is_live or video_info.get('is_live')
        self.was_live = self.was_live or video_info.get('was_live')
        self.availability = video_info.get('availability')
        self.duration = self.duration or video_info.get('duration')
        self.tags = self.tags | set(video_info.get('tags', []))
        if not self.category:
            yt_dlp_categories: list[str] = video_info.get(
                'categories', [],
            ) or []
            if yt_dlp_categories:
                self.category = yt_dlp_categories[0]
        self.default_audio_language = video_info.get('language')
        self.age_limit = self.age_limit or video_info.get('age_limit', 0)
        self.heatmaps = video_info.get('heatmap', [])
        self.aspect_ratio: float = float(video_info.get('aspect_ratio') or 0)

        for language_code, captions in video_info.get(
                'automatic_captions', {}).items():
            for caption in captions:
                caption = YouTubeCaption(language_code, caption)
                self.automatic_captions[language_code] = caption

        for language_code, captions in video_info.get(
                'subtitles', {}).items():
            for caption in captions:
                caption = YouTubeCaption(language_code, caption)
                self.subtitles[language_code] = caption

        # Upload time can precede public publication by years. Preserve
        # PLAYER's publishDate; use an explicit release date only when
        # PLAYER did not supply it, never upload_date as a substitute.
        if self.published_timestamp is None and video_info.get('release_date'):
            self.published_timestamp = dateutil_parser.parse(
                video_info['release_date'],
            )

        self.thumbnails = YouTubeVideo._parse_thumbnails(
            None, video_info.get('thumbnails') or []
        )

        for chapter_data in video_info.get('chapters') or []:
            chapter = YouTubeVideoChapter(chapter_data)
            self.chapters.append(chapter)

        self.formats = self._parse_formats(video_info['formats'])

        _LOGGER.debug(
            'Parsed all available data for video',
            extra={'video_id': self.video_id}
        )

    @staticmethod
    def _parse_formats(profile_info: list[dict[str, any]]
                       ) -> dict[str, YouTubeFormat]:

        formats: dict[str, YouTubeFormat] = {}
        for format_data in profile_info or []:
            yt_format: YouTubeFormat = YouTubeFormat.from_dict(format_data)
            formats[yt_format.format_id] = yt_format

        return formats

    async def from_innertube(self, innertube: InnerTube | None = None,
                             proxy: str | None = None,
                             max_rate_limit_wait: float | None = None,
                             video_publish_cutoff: date = (
                                 DEFAULT_VIDEO_PUBLISH_CUTOFF
                             ),
                             ) -> None:
        await InnerTubeVideoParser.scrape(
            self, innertube, proxy=proxy,
            max_rate_limit_wait=max_rate_limit_wait,
            video_publish_cutoff=video_publish_cutoff,
        )

    def classify(self) -> str | None:
        '''
        Classify this video by how completely it has been scraped.

        Mirrors the on-disk filename convention used by the video
        scraper:

        * ``'video-dlp'`` — every ``video-min`` field below is
          populated *and* one or more entries exist in
          :attr:`formats` (yt-dlp has enriched the record on top
          of the InnerTube pass).
        * ``'video-min'`` — every field that
          ``YouTubeVideo.scrape(with_formats=False)`` produces on
          a public, available video is populated:

            - ``title`` (non-empty)
            - at least one entry in ``thumbnails``
            - ``channel_handle`` or ``channel_id`` (either is fine)
            - ``view_count`` is not None
            - ``like_count`` is not None
            - ``url`` (non-empty)
            - ``embed_url`` (non-empty)
            - ``description`` (non-empty)
            - at least one entry in ``keywords``
            - at least one entry in ``tags``

        * ``None`` — any required field above is missing; the
          instance is below the ``video-min`` bar.
        '''
        if not self.title:
            return None
        if not self.thumbnails:
            return None
        if not (self.channel_handle or self.channel_id):
            return None
        if self.view_count is None or self.like_count is None:
            return None
        if not self.url or not self.embed_url:
            return None
        if not self.description:
            return None
        if not self.keywords:
            return None
        if not self.tags:
            return None
        if self.formats:
            return 'video-dlp'
        return 'video-min'
