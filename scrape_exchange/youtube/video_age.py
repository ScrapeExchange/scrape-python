'''Publication-age policy shared by scraping and uploading.'''

from datetime import UTC, date, datetime
from typing import TYPE_CHECKING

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


def publication_year(published_at: datetime | date) -> int:
    '''UTC publication year; naive datetimes are already UTC.'''
    if isinstance(published_at, datetime):
        if published_at.tzinfo is None:
            return published_at.year
        return published_at.astimezone(UTC).year
    return published_at.year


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
    '''Record the terminal queue state with the UTC publication year.

    The Redis backend keeps its own Dragonfly tombstone; backlog-server
    stores too_old and its year in its meta byte and needs no Dragonfly
    record. Failures propagate so callers never delete a file before
    persistence.
    '''
    from scrape_exchange.video_scrape_queue import VideoState

    try:
        await queue.mark(
            video_id, state=VideoState.TOO_OLD, last_error='too_old',
            published_year=publication_year(published_at),
        )
    except Exception as exc:
        raise TooOldPersistenceError(
            f'Could not persist too_old state for {video_id}',
        ) from exc
