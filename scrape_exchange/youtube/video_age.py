'''Publication-age policy shared by scraping and uploading.'''

import time
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

import orjson
from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings

if TYPE_CHECKING:
    import redis.asyncio as aioredis

    from scrape_exchange.video_scrape_queue import VideoScrapeQueue


DEFAULT_VIDEO_PUBLISH_CUTOFF: date = date(1970, 1, 1)
TOO_OLD_KEY: str = 'youtube:video:too_old'


class YouTubeVideoAgeSettings(BaseSettings):
    '''Shared date setting for YouTube scraping and asset uploads.'''

    video_publish_cutoff: date = Field(
        default=DEFAULT_VIDEO_PUBLISH_CUTOFF,
        validation_alias=AliasChoices(
            'YOUTUBE_VIDEO_PUBLISH_CUTOFF', 'video_publish_cutoff',
        ),
        description=(
            'Exclude videos published before this UTC date (YYYY-MM-DD).'
        ),
    )


class YouTubeVideoTooOldError(Exception):
    '''The known YouTube publication time precedes the storage cutoff.'''

    def __init__(self, video_id: str, published_at: datetime) -> None:
        self.video_id: str = video_id
        self.published_at: datetime = published_at
        super().__init__(f'too_old: {video_id} published {published_at}')


class TooOldPersistenceError(RuntimeError):
    '''The old video's exclusion could not be completed; retry later.'''


class VideoAgeConfigurationError(ValueError):
    '''The age policy cannot record exclusions with this configuration.'''


def is_too_old(
    published_at: datetime | date | None,
    cutoff: date = DEFAULT_VIDEO_PUBLISH_CUTOFF,
) -> bool:
    '''Compare UTC publication times or dates; None remains eligible.'''
    if (
        isinstance(published_at, date)
        and not isinstance(published_at, datetime)
    ):
        return published_at < cutoff
    if not isinstance(published_at, datetime):
        return False
    if published_at.tzinfo is None:
        published_at = published_at.replace(tzinfo=UTC)
    boundary: datetime = datetime(
        cutoff.year, cutoff.month, cutoff.day, tzinfo=UTC,
    )
    return published_at < boundary


def raise_if_too_old(
    video_id: str, published_at: datetime | None,
    cutoff: date = DEFAULT_VIDEO_PUBLISH_CUTOFF,
) -> None:
    '''Stop further scraping once an old publication date is known.'''
    if published_at is not None and is_too_old(published_at, cutoff):
        raise YouTubeVideoTooOldError(video_id, published_at)


async def mark_too_old(
    video_id: str, published_at: datetime, *,
    queue: VideoScrapeQueue, redis: aioredis.Redis | None,
) -> None:
    '''Persist the Dragonfly tombstone and terminal queue state first.

    The Redis queue already writes the tombstone itself. Backlog-server
    users also retain a compact record in the scraper Redis/Dragonfly.
    Failures propagate so callers never delete a file before persistence.
    The cross-service writes are not atomic: a Redis tombstone may remain
    after backlog-server fails. Retry both writes; do not roll back a row
    another producer might have successfully recorded in the meantime.
    '''
    from scrape_exchange.video_scrape_queue import (
        RedisVideoScrapeQueue,
        VideoState,
    )

    # Publication dates are policy inputs, not retained audit metadata.
    # Both backends keep the same compact timestamp-only tombstone.
    del published_at
    try:
        if not isinstance(queue, RedisVideoScrapeQueue):
            if redis is None:
                raise TooOldPersistenceError(
                    'Redis is required to record too_old videos',
                )
            await redis.hset(TOO_OLD_KEY, video_id, orjson.dumps({
                'ts': int(time.time()),
            }))
        await queue.mark(video_id, state=VideoState.TOO_OLD,
                         last_error='too_old')
    except Exception as exc:
        raise TooOldPersistenceError(
            f'Could not persist too_old state for {video_id}',
        ) from exc
