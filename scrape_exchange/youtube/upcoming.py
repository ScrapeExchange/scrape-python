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

import re

from datetime import datetime

from typing import Any

from .youtube_video_innertube import (
    YouTubeVideoUpcomingError,
    _as_dict,
    _normalise_status,
)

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
