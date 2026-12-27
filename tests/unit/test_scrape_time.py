'''Unit tests for scrape_exchange.scrape_time.'''

import unittest
from datetime import UTC, datetime, timedelta, timezone

from scrape_exchange.scrape_time import parse_scraped_at, to_version


class TestParseScrapedAt(unittest.TestCase):

    def test_accepts_times_with_a_zone(self) -> None:
        expected: datetime = datetime(2026, 5, 1, 10, 0, tzinfo=UTC)
        value: object
        for value in (
            '2026-05-01T10:00:00Z', '2026-05-01T12:00:00+02:00',
            expected, expected.astimezone(timezone(timedelta(hours=5))),
        ):
            with self.subTest(value=value):
                self.assertEqual(parse_scraped_at(value), expected)

    def test_rejects_unusable_values(self) -> None:
        value: object
        for value in (
            '2026-05-01T10:00:00', datetime(2026, 5, 1),
            '2019-12-31T23:59:59Z', '0001-01-01T00:00:00+14:00',
            '', None, 5, 'yesterday', {},
        ):
            with self.subTest(value=value):
                self.assertIsNone(parse_scraped_at(value))


class TestToVersion(unittest.TestCase):

    def test_keeps_microseconds(self) -> None:
        first: datetime = datetime(
            2026, 5, 1, 10, 0, 0, 123456, tzinfo=UTC,
        )
        self.assertEqual(to_version(first), 1777629600123456)
        self.assertEqual(
            to_version(first + timedelta(microseconds=1)),
            to_version(first) + 1,
        )


if __name__ == '__main__':
    unittest.main()
