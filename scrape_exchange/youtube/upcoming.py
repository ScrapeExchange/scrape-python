'''
Detect upcoming YouTube premieres and scheduled live streams, and
work out when they are due to start.

An upcoming video answers InnerTube with a non-OK playability status
(``LIVE_STREAM_OFFLINE``) while still carrying full video details.
The old unavailable check only rejected non-OK responses without a
title, so an upcoming video was saved as a near-empty record and
never scraped again. This module recognises those responses, and
extracts the scheduled start time from the offline slate, the
microformat, or the human-readable reason, so the scraper can
rescrape the video once it has aired.
'''

import logging
import re

from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

from scrape_exchange.video_scrape_queue import VideoState

from .youtube_video_innertube import (
    YouTubeVideoUpcomingError,
    _as_dict,
    _normalise_status,
)

if TYPE_CHECKING:
    import redis.asyncio as aioredis

    from scrape_exchange.video_scrape_queue import VideoScrapeQueue
    from tools.yt_video_scrape import VideoSettings

# Dragonfly keys for the delayed set and the per-video deferral
# counter. The sorted set's score is the epoch second the video is
# due to be rescraped; the hash counts how often each video has been
# deferred.
UPCOMING_KEY: str = 'youtube:video:upcoming'
UPCOMING_COUNT_KEY: str = 'youtube:video:upcoming:count'

# Reason texts of an offline premiere or scheduled live stream. Both
# are compared against the lowercased, stripped reason.
_PREMIERE_REASON_PREFIX: str = 'premieres'
_LIVE_REASON_PREFIX: str = 'this live event will begin'

# 'Premieres in 90 days', 'This live event will begin in 3 hours.',
# 'This live event will begin in 1 minute.'
_RELATIVE_TS_PATTERN: re.Pattern[str] = re.compile(
    r'\bin\s+(\d+)\s+(minute|hour|day)s?\b'
)

_UNIT_SECONDS: dict[str, int] = {
    'minute': 60,
    'hour': 3600,
    'day': 86400,
}

# Reason texts that mean "about to start".
_SOON_MARKERS: tuple[str, ...] = (
    'a few moments',
    'shortly',
)


def _reason_text(playability: dict[str, Any]) -> str:
    '''The lowercased, stripped ``reason`` of a playability status.'''

    raw_reason: Any = playability.get('reason')
    if not isinstance(raw_reason, str):
        return ''
    return raw_reason.strip().lower()


def is_upcoming(player_data: dict[str, Any]) -> bool:
    '''
    True when the PLAYER response describes a video that has not
    aired yet: either ``videoDetails.isUpcoming`` is set, or the
    playability status is ``live_stream_offline`` with a reason that
    says a premiere or a scheduled live stream is still to come.
    '''

    details: dict[str, Any] = _as_dict(
        player_data.get('videoDetails')
    )
    if details.get('isUpcoming') is True:
        return True
    playability: dict[str, Any] = _as_dict(
        player_data.get('playabilityStatus')
    )
    status: str = _normalise_status(playability.get('status'))
    if status != 'live_stream_offline':
        return False
    reason: str = _reason_text(playability)
    return reason.startswith(
        _PREMIERE_REASON_PREFIX,
    ) or reason.startswith(_LIVE_REASON_PREFIX)


def scheduled_ts_from_text(text: str, now: float) -> int | None:
    '''
    Parse a scheduled start time out of a playability reason.

    ``in N minutes/hours/days`` is measured from *now*. ``a few
    moments`` and ``shortly`` mean *now*. Anything else gives
    ``None``.
    '''

    lowered: str = text.strip().lower()
    match: re.Match[str] | None = _RELATIVE_TS_PATTERN.search(lowered)
    if match is not None:
        count: int = int(match.group(1))
        unit: str = match.group(2)
        return int(now) + count * _UNIT_SECONDS[unit]
    for marker in _SOON_MARKERS:
        if marker in lowered:
            return int(now)
    return None


def _scheduled_ts_from_offline_slate(
    player_data: dict[str, Any],
) -> int | None:
    '''
    The scheduled start time from the offline slate, as epoch
    seconds. It is a string of epoch seconds in every captured
    response.
    '''

    playability: dict[str, Any] = _as_dict(
        player_data.get('playabilityStatus')
    )
    live: dict[str, Any] = _as_dict(
        playability.get('liveStreamability')
    )
    live_renderer: dict[str, Any] = _as_dict(
        live.get('liveStreamabilityRenderer')
    )
    slate: dict[str, Any] = _as_dict(live_renderer.get('offlineSlate'))
    slate_renderer: dict[str, Any] = _as_dict(
        slate.get('liveStreamOfflineSlateRenderer')
    )
    raw_ts: Any = slate_renderer.get('scheduledStartTime')
    if isinstance(raw_ts, bool):
        return None
    if isinstance(raw_ts, (int, float)):
        return int(raw_ts)
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        return None
    try:
        return int(float(raw_ts.strip()))
    except ValueError:
        return None


def _scheduled_ts_from_microformat(
    player_data: dict[str, Any],
) -> int | None:
    '''
    The scheduled start time from
    ``microformat.playerMicroformatRenderer.liveBroadcastDetails``,
    an ISO 8601 string. The production player client returns no
    microformat, so this is a fallback only.
    '''

    microformat: dict[str, Any] = _as_dict(
        player_data.get('microformat')
    )
    microformat_renderer: dict[str, Any] = _as_dict(
        microformat.get('playerMicroformatRenderer')
    )
    broadcast: dict[str, Any] = _as_dict(
        microformat_renderer.get('liveBroadcastDetails')
    )
    raw_ts: Any = broadcast.get('startTimestamp')
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        return None
    try:
        parsed: datetime = datetime.fromisoformat(raw_ts.strip())
    except ValueError:
        return None
    return int(parsed.timestamp())


def scheduled_ts_from_player(
    player_data: dict[str, Any], now: float,
) -> int | None:
    '''
    The scheduled start time of an upcoming video, in epoch seconds.

    Tries the offline slate first, then the microformat, then the
    textual reason relative to *now*. Returns ``None`` when none of
    them carries a usable time.
    '''

    slate_ts: int | None = _scheduled_ts_from_offline_slate(player_data)
    if slate_ts is not None:
        return slate_ts
    microformat_ts: int | None = _scheduled_ts_from_microformat(
        player_data,
    )
    if microformat_ts is not None:
        return microformat_ts
    playability: dict[str, Any] = _as_dict(
        player_data.get('playabilityStatus')
    )
    raw_reason: Any = playability.get('reason')
    if not isinstance(raw_reason, str):
        return None
    return scheduled_ts_from_text(raw_reason, now)


def raise_if_upcoming(
    video_id: str, player_data: dict[str, Any], now: float,
) -> None:
    '''
    Raise :class:`YouTubeVideoUpcomingError` when the PLAYER
    response describes a video that has not aired yet, otherwise
    return.

    :class:`YouTubeVideoUpcomingError` lives in
    :mod:`.youtube_video_innertube` and is imported from there to
    avoid an import cycle.
    '''

    if not is_upcoming(player_data):
        return
    scheduled_ts: int | None = scheduled_ts_from_player(player_data, now)
    raise YouTubeVideoUpcomingError(video_id, scheduled_ts)


@dataclass(frozen=True)
class UpcomingPolicy:
    '''
    Timings for rescraping upcoming videos.

    ``rescrape_delay_s`` is how long after the scheduled start the
    video is due; ``unknown_retry_s`` is used when the start time is
    unknown; ``max_deferrals`` caps how often one video may be
    deferred before it is marked unavailable; ``release_interval_s``
    is how often the release loop runs; ``claim_window_s`` and
    ``batch`` size the release loop's atomic claim.
    '''

    rescrape_delay_s: int
    unknown_retry_s: int
    max_deferrals: int
    release_interval_s: int
    claim_window_s: int = 600
    batch: int = 1000


def upcoming_policy_from_settings(
    settings: 'VideoSettings',
) -> UpcomingPolicy:
    '''Build the policy from the operator's ``VideoSettings``.'''

    return UpcomingPolicy(
        rescrape_delay_s=int(
            settings.video_upcoming_rescrape_delay_seconds
        ),
        unknown_retry_s=int(
            settings.video_upcoming_unknown_retry_seconds
        ),
        max_deferrals=int(settings.video_upcoming_max_deferrals),
        release_interval_s=int(
            settings.video_upcoming_release_interval_seconds
        ),
    )


def due_ts(
    scheduled_ts: int | None,
    now: float,
    policy: UpcomingPolicy,
) -> int:
    '''
    The epoch second an upcoming video should be rescraped.

    A known scheduled start is delayed by ``rescrape_delay_s`` so
    the stream has finished. An unknown start is retried after
    ``unknown_retry_s`` from *now*.
    '''

    if scheduled_ts is not None:
        return int(scheduled_ts) + policy.rescrape_delay_s
    return int(now) + policy.unknown_retry_s


async def _roll_back_deferral_count(
    redis: 'aioredis.Redis',
    video_id: str,
) -> None:
    '''
    Best-effort undo of a deferral count bump after a failed ZADD.

    A count that reaches zero is deleted so an absent field stays
    absent. Errors are logged and swallowed: the video is not marked
    in any case, so its lease expires and it is retried.
    '''

    try:
        remaining: int = int(
            await redis.hincrby(UPCOMING_COUNT_KEY, video_id, -1)
        )
        if remaining <= 0:
            await redis.hdel(UPCOMING_COUNT_KEY, video_id)
    except Exception:
        logging.warning(
            'Failed to roll back the upcoming deferral count',
            exc_info=True,
            extra={'video_id': video_id},
        )


async def defer_upcoming(
    redis: 'aioredis.Redis | None',
    queue: 'VideoScrapeQueue',
    video_id: str,
    scheduled_ts: int | None,
    policy: UpcomingPolicy,
    now: float,
) -> str:
    '''
    Defer an upcoming video into the Dragonfly delayed set.

    The steps run in the order the design fixes, so a crash at any
    point is recoverable:

    1. bump the deferral count; over the cap, delete it, mark the
       video UNAVAILABLE with reason ``unavailable``, and give up;
    2. add the video to the delayed set at its due time;
    3. only once the ZADD succeeded, mark the video UNAVAILABLE with
       reason ``upcoming``, which releases its lease.

    If there is no Redis client, or either Redis command fails, the
    video is not marked: its lease expires, the queue offers it
    again, and nothing is lost.

    :returns: ``'upcoming'``, ``'upcoming_gave_up'`` or
        ``'upcoming_defer_failed'``.
    '''

    if redis is None:
        logging.warning(
            'No Redis client; leaving upcoming video to its lease',
            extra={'video_id': video_id},
        )
        return 'upcoming_defer_failed'

    due: int = due_ts(scheduled_ts, now, policy)
    try:
        count: int = int(
            await redis.hincrby(UPCOMING_COUNT_KEY, video_id, 1)
        )
    except Exception:
        logging.warning(
            'Failed to bump the upcoming deferral count; leaving the '
            'video to its lease',
            exc_info=True,
            extra={'video_id': video_id},
        )
        return 'upcoming_defer_failed'

    if count > policy.max_deferrals:
        try:
            await redis.hdel(UPCOMING_COUNT_KEY, video_id)
        except Exception:
            logging.warning(
                'Failed to delete the upcoming deferral count',
                exc_info=True,
                extra={'video_id': video_id},
            )
        await queue.mark(
            video_id,
            state=VideoState.UNAVAILABLE,
            last_error='unavailable',
        )
        return 'upcoming_gave_up'

    try:
        await redis.zadd(UPCOMING_KEY, {video_id: due})
    except Exception:
        await _roll_back_deferral_count(redis, video_id)
        logging.warning(
            'Failed to defer upcoming video; leaving it to its lease',
            exc_info=True,
            extra={'video_id': video_id, 'due': due},
        )
        return 'upcoming_defer_failed'

    await queue.mark(
        video_id,
        state=VideoState.UNAVAILABLE,
        last_error='upcoming',
    )
    return 'upcoming'


async def clear_upcoming_count(
    redis: 'aioredis.Redis | None',
    video_id: str,
) -> None:
    '''
    Drop a video's deferral count, e.g. once it has been scraped.

    Redis errors are swallowed and logged: the count is only
    diagnostic, so a failure must not fail the scrape.
    '''

    if redis is None:
        return
    try:
        await redis.hdel(UPCOMING_COUNT_KEY, video_id)
    except Exception:
        logging.warning(
            'Failed to clear the upcoming deferral count',
            exc_info=True,
            extra={'video_id': video_id},
        )
