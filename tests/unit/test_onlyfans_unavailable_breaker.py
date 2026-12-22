'''Unit tests for the OnlyFans mass-removal circuit breaker.'''

import logging
import unittest

from scrape_exchange.onlyfans.unavailable_breaker import UnavailableBreaker


def make_breaker() -> UnavailableBreaker:
    return UnavailableBreaker(
        window=200, min_samples=50, threshold=0.2, overall_threshold=0.8,
        worker_id='test',
    )


def known(breaker: UnavailableBreaker, unavailable: bool, times: int) -> None:
    for _ in range(times):
        breaker.record(previously_scraped=True, unavailable=unavailable)


def new(breaker: UnavailableBreaker, unavailable: bool, times: int) -> None:
    for _ in range(times):
        breaker.record(previously_scraped=False, unavailable=unavailable)


class TestUnavailableBreaker(unittest.TestCase):
    def test_closed_below_min_samples(self) -> None:
        breaker: UnavailableBreaker = make_breaker()
        known(breaker, True, 49)
        self.assertFalse(breaker.is_open)

    def test_known_trigger_opens_above_threshold(self) -> None:
        breaker: UnavailableBreaker = make_breaker()
        known(breaker, False, 39)
        known(breaker, True, 11)
        self.assertTrue(breaker.is_open)

    def test_known_trigger_is_strict(self) -> None:
        breaker: UnavailableBreaker = make_breaker()
        known(breaker, False, 40)
        known(breaker, True, 10)
        self.assertFalse(breaker.is_open)

    def test_never_scraped_404s_do_not_feed_known_trigger(self) -> None:
        breaker: UnavailableBreaker = make_breaker()
        known(breaker, False, 40)
        new(breaker, True, 60)
        self.assertFalse(breaker.is_open)

    def test_overall_trigger_catches_outage_masked_by_imports(self) -> None:
        breaker: UnavailableBreaker = make_breaker()
        new(breaker, True, 180)
        known(breaker, True, 20)
        self.assertTrue(breaker.is_open)

    def test_overall_trigger_is_strict(self) -> None:
        breaker: UnavailableBreaker = make_breaker()
        new(breaker, False, 10)
        new(breaker, True, 40)
        self.assertFalse(breaker.is_open)

    def test_closes_when_share_drops(self) -> None:
        breaker: UnavailableBreaker = make_breaker()
        new(breaker, True, 50)
        self.assertTrue(breaker.is_open)
        known(breaker, False, 200)
        self.assertFalse(breaker.is_open)

    def test_logs_once_per_transition(self) -> None:
        breaker: UnavailableBreaker = make_breaker()
        with self.assertLogs(
            'scrape_exchange.onlyfans.unavailable_breaker', logging.WARNING,
        ) as logs:
            new(breaker, True, 60)
            known(breaker, False, 200)
            known(breaker, False, 10)
        levels: list[str] = [record.levelname for record in logs.records]
        self.assertEqual(levels, ['ERROR', 'WARNING'])
        self.assertEqual(logs.records[0].trigger, 'overall')


if __name__ == '__main__':
    unittest.main()
