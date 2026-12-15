'''Tests for the temporary YouTube rescrape subscriber floor helpers.'''

import os
import unittest
from unittest import mock

from scrape_exchange.youtube.rescrape import (
    below_rescrape_floor,
    historical_subscribers,
    needs_migration_check,
)
from scrape_exchange.youtube.settings import YouTubeScraperSettings


def _settings(env: dict[str, str]) -> YouTubeScraperSettings:
    with mock.patch.dict(os.environ, env, clear=True):
        return YouTubeScraperSettings(
            _env_file=None,
            _cli_parse_args=[],
        )


class TestRescrapeSettings(unittest.TestCase):
    '''Both settings accept absent, zero and positive values and reject
    negative and malformed values.'''

    def test_defaults(self) -> None:
        settings: YouTubeScraperSettings = _settings({})
        self.assertEqual(settings.youtube_rescrape_min_subscribers, 0)
        self.assertEqual(
            settings.youtube_rescrape_unknown_retry_seconds, 900,
        )

    def test_env_aliases(self) -> None:
        settings: YouTubeScraperSettings = _settings({
            'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS': '100000',
            'YOUTUBE_RESCRAPE_UNKNOWN_RETRY_SECONDS': '120',
        })
        self.assertEqual(settings.youtube_rescrape_min_subscribers, 100000)
        self.assertEqual(
            settings.youtube_rescrape_unknown_retry_seconds, 120,
        )
        field_settings: YouTubeScraperSettings = _settings({
            'youtube_rescrape_min_subscribers': '55',
            'youtube_rescrape_unknown_retry_seconds': '60',
        })
        self.assertEqual(field_settings.youtube_rescrape_min_subscribers, 55)
        self.assertEqual(
            field_settings.youtube_rescrape_unknown_retry_seconds, 60,
        )

    def test_zero_and_negative_and_malformed(self) -> None:
        self.assertEqual(
            _settings({
                'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS': '0',
                'YOUTUBE_RESCRAPE_UNKNOWN_RETRY_SECONDS': '1',
            }).youtube_rescrape_min_subscribers,
            0,
        )
        for env in (
            {'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS': '-1'},
            {'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS': 'bad'},
            {'YOUTUBE_RESCRAPE_UNKNOWN_RETRY_SECONDS': '0'},
            {'YOUTUBE_RESCRAPE_UNKNOWN_RETRY_SECONDS': '-5'},
            {'YOUTUBE_RESCRAPE_UNKNOWN_RETRY_SECONDS': 'bad'},
        ):
            with self.subTest(env=env):
                with self.assertRaises(Exception):
                    _settings(env)


class TestFloorBoundary(unittest.TestCase):

    def test_floor_boundary(self) -> None:
        self.assertEqual(
            [
                below_rescrape_floor(n, 100000)
                for n in (None, -1, 0, 1, 99999, 100000, 100001)
            ],
            [False, False, False, True, True, False, False],
        )
        self.assertFalse(below_rescrape_floor(1, 0))
        self.assertFalse(below_rescrape_floor(1, -1))

    def test_threshold_change(self) -> None:
        self.assertTrue(below_rescrape_floor(99999, 100000))
        self.assertFalse(below_rescrape_floor(99999, 50000))


class TestFirstAttemptWins(unittest.TestCase):

    def test_first_attempt_wins(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            subscriber_count='55',
            last_attempt_at='123',
        )
        self.assertEqual(historical_subscribers(meta), 55)
        self.assertTrue(needs_migration_check(meta, floor=100000))
        for value in ('0', '-1', '', 'bad'):
            self.assertIsNone(
                historical_subscribers(
                    dict(meta, successful_scrapes=value),
                ),
            )
            self.assertFalse(
                needs_migration_check(
                    dict(meta, successful_scrapes=value), floor=100000,
                ),
            )

    def test_new_id_ignores_small_discovery_estimate(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled', subscriber_count='55',
        )
        self.assertIsNone(historical_subscribers(meta))
        self.assertFalse(needs_migration_check(meta, floor=100000))

    def test_missing_state_is_not_history(self) -> None:
        meta: dict[str, str] = dict(
            subscriber_count='55',
            successful_scrapes='1',
            last_attempt_at='123',
        )
        self.assertIsNone(historical_subscribers(meta))
        self.assertFalse(needs_migration_check(meta, floor=100000))

    def test_legacy_record_with_attempt(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            subscriber_count='55',
            last_attempt_at='123',
        )
        self.assertEqual(historical_subscribers(meta), 55)
        bad_attempt: dict[str, str] = dict(
            state='scheduled',
            subscriber_count='55',
            last_attempt_at='bad',
        )
        self.assertIsNone(historical_subscribers(bad_attempt))

    def test_missing_hidden_negative_malformed_and_zero(self) -> None:
        base: dict[str, str] = dict(
            state='scheduled', successful_scrapes='2',
        )
        for count in (None, '', '0', '-1', 'bad'):
            meta: dict[str, str] = dict(base)
            if count is not None:
                meta['subscriber_count'] = count
            self.assertIsNone(
                historical_subscribers(meta), msg=str(count),
            )
            self.assertFalse(
                needs_migration_check(meta, floor=100000),
                msg=str(count),
            )

    def test_hidden_channel_with_previous_count(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            successful_scrapes='2',
            subscriber_count='55',
            subscriber_count_not_public='123',
        )
        self.assertEqual(historical_subscribers(meta), 55)
        self.assertTrue(needs_migration_check(meta, floor=100000))

    def test_threshold_boundary(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            successful_scrapes='2',
            subscriber_count='100000',
        )
        self.assertEqual(historical_subscribers(meta), 100000)
        self.assertFalse(needs_migration_check(meta, floor=100000))
        self.assertTrue(needs_migration_check(meta, floor=100001))

    def test_topic_with_measured_count(self) -> None:
        meta: dict[str, str] = dict(
            state='scheduled',
            successful_scrapes='1',
            subscriber_count='55',
            topic='1',
        )
        self.assertTrue(needs_migration_check(meta, floor=100000))


class TestParkedHistory(unittest.TestCase):

    def test_parked_requires_allow_flag(self) -> None:
        meta: dict[str, str] = dict(
            state='low_subs',
            successful_scrapes='1',
            subscriber_count='55',
        )
        self.assertIsNone(historical_subscribers(meta))
        self.assertEqual(
            historical_subscribers(meta, allow_parked=True), 55,
        )
        self.assertTrue(
            needs_migration_check(
                meta, floor=100000, allow_parked=True,
            ),
        )
        self.assertFalse(
            needs_migration_check(meta, floor=100000),
        )

    def test_other_terminal_state_is_not_parked_history(self) -> None:
        meta: dict[str, str] = dict(
            state='not_found',
            successful_scrapes='1',
            subscriber_count='55',
        )
        self.assertIsNone(historical_subscribers(meta, allow_parked=True))


if __name__ == '__main__':
    unittest.main()
