'''
Unit tests for upcoming-video detection and scheduled-time parsing.

An upcoming premiere or a scheduled live stream comes back from
InnerTube with ``playabilityStatus.status = LIVE_STREAM_OFFLINE`` but
with a title, so the old ``_raise_if_unavailable`` let it through and
the scraper saved a near-empty record that was never revisited. These
tests pin the detection rules and the three sources of the scheduled
start time.
'''

import json
import unittest

from pathlib import Path
from typing import Any

from scrape_exchange.youtube.upcoming import (
    is_upcoming,
    raise_if_upcoming,
    scheduled_ts_from_player,
    scheduled_ts_from_text,
)
from scrape_exchange.youtube.youtube_video_innertube import (
    YouTubeVideoUpcomingError,
)
from tools.yt_video_scrape import _classify_scrape_error


_COLLATERAL_DIR: Path = Path(__file__).resolve().parent.parent / 'collateral'


def _load_collateral(name: str) -> dict[str, Any]:
    path: Path = _COLLATERAL_DIR / name
    with path.open(encoding='utf-8') as handle:
        data: Any = json.load(handle)
    assert isinstance(data, dict)
    return data


_NOW: float = 1_000_000.0


class TestIsUpcoming(unittest.TestCase):

    def test_is_upcoming_premiere_collateral(self) -> None:
        player_data: dict[str, Any] = _load_collateral(
            'player_upcoming_premiere.json'
        )
        self.assertTrue(is_upcoming(player_data))

    def test_is_upcoming_live_collateral(self) -> None:
        player_data: dict[str, Any] = _load_collateral(
            'player_upcoming_live.json'
        )
        self.assertTrue(is_upcoming(player_data))

    def test_is_upcoming_false_for_ok_status(self) -> None:
        player_data: dict[str, Any] = {
            'playabilityStatus': {'status': 'OK'},
        }
        self.assertFalse(is_upcoming(player_data))

    def test_is_upcoming_flag_only(self) -> None:
        player_data: dict[str, Any] = {
            'videoDetails': {'isUpcoming': True},
            'playabilityStatus': {'status': 'OK'},
        }
        self.assertTrue(is_upcoming(player_data))

    def test_is_upcoming_offline_premiere_reason(self) -> None:
        player_data: dict[str, Any] = {
            'playabilityStatus': {
                'status': 'LIVE_STREAM_OFFLINE',
                'reason': 'Premieres in 90 days',
            },
        }
        self.assertTrue(is_upcoming(player_data))

    def test_is_upcoming_offline_live_reason(self) -> None:
        player_data: dict[str, Any] = {
            'playabilityStatus': {
                'status': 'LIVE_STREAM_OFFLINE',
                'reason': 'This live event will begin in 3 days.',
            },
        }
        self.assertTrue(is_upcoming(player_data))

    def test_is_upcoming_offline_other_reason(self) -> None:
        player_data: dict[str, Any] = {
            'playabilityStatus': {
                'status': 'LIVE_STREAM_OFFLINE',
                'reason': 'This live event has ended.',
            },
        }
        self.assertFalse(is_upcoming(player_data))


class TestScheduledTsFromPlayer(unittest.TestCase):

    def test_scheduled_ts_from_player_collateral(self) -> None:
        premiere: dict[str, Any] = _load_collateral(
            'player_upcoming_premiere.json'
        )
        live: dict[str, Any] = _load_collateral(
            'player_upcoming_live.json'
        )
        self.assertEqual(
            scheduled_ts_from_player(premiere, _NOW), 1796945400,
        )
        self.assertEqual(
            scheduled_ts_from_player(live, _NOW), 1796173200,
        )

    def test_scheduled_ts_prefers_offline_slate(self) -> None:
        player_data: dict[str, Any] = {
            'playabilityStatus': {
                'status': 'LIVE_STREAM_OFFLINE',
                'liveStreamability': {
                    'liveStreamabilityRenderer': {
                        'offlineSlate': {
                            'liveStreamOfflineSlateRenderer': {
                                'scheduledStartTime': '1796945400',
                            },
                        },
                    },
                },
            },
            'microformat': {
                'playerMicroformatRenderer': {
                    'liveBroadcastDetails': {
                        'startTimestamp': '2026-12-01T15:00:00+00:00',
                    },
                },
            },
        }
        self.assertEqual(
            scheduled_ts_from_player(player_data, _NOW), 1796945400,
        )

    def test_scheduled_ts_falls_back_to_microformat(self) -> None:
        player_data: dict[str, Any] = {
            'playabilityStatus': {'status': 'LIVE_STREAM_OFFLINE'},
            'microformat': {
                'playerMicroformatRenderer': {
                    'liveBroadcastDetails': {
                        'startTimestamp': '2026-12-01T15:00:00+00:00',
                    },
                },
            },
        }
        self.assertEqual(
            scheduled_ts_from_player(player_data, _NOW), 1796137200,
        )


class TestScheduledTsFromText(unittest.TestCase):

    def test_scheduled_ts_from_text(self) -> None:
        cases: list[tuple[str, int | None]] = [
            ('Premieres in 90 days', _NOW + 90 * 86400),
            ('This live event will begin in 3 hours.', _NOW + 3 * 3600),
            ('This live event will begin in 1 minute.', _NOW + 60),
            (
                'This live event will begin in a few moments.',
                1_000_000,
            ),
            ('Premiere will begin shortly', 1_000_000),
            ('Video unavailable', None),
        ]
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(
                    scheduled_ts_from_text(text, _NOW), expected,
                )


class TestRaiseIfUpcoming(unittest.TestCase):

    def test_raise_if_upcoming_premiere(self) -> None:
        player_data: dict[str, Any] = _load_collateral(
            'player_upcoming_premiere.json'
        )
        with self.assertRaises(YouTubeVideoUpcomingError) as raised:
            raise_if_upcoming('x', player_data, _NOW)
        error: YouTubeVideoUpcomingError = raised.exception
        self.assertEqual(error.video_id, 'x')
        self.assertEqual(error.scheduled_ts, 1796945400)

    def test_raise_if_upcoming_returns_none_for_ok(self) -> None:
        player_data: dict[str, Any] = {
            'playabilityStatus': {'status': 'OK'},
        }
        self.assertIsNone(raise_if_upcoming('x', player_data, _NOW))


class TestClassifyUpcoming(unittest.TestCase):

    def test_classify_scrape_error_upcoming(self) -> None:
        error: YouTubeVideoUpcomingError = YouTubeVideoUpcomingError(
            'x', 5,
        )
        self.assertEqual(_classify_scrape_error(error), 'upcoming')

    def test_classify_yt_dlp_upcoming_and_ended(self) -> None:
        cases: list[tuple[str, str]] = [
            ('This live event will begin in 3 days.', 'upcoming'),
            ('Premieres in 2 hours', 'upcoming'),
            ('This live event has ended.', 'unavailable'),
            (
                'live stream recording is not available',
                'unavailable',
            ),
        ]
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(
                    _classify_scrape_error(Exception(text)), expected,
                )


if __name__ == '__main__':
    unittest.main()
