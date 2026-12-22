'''Unit tests for the shared creator retry-jitter helpers.'''

import random
import unittest

from scrape_exchange.retry_jitter import delay_after, jittered_retry_delay


class TestRetryJitter(unittest.TestCase):
    def test_two_sided_bounds(self) -> None:
        rng: random.Random = random.Random(1)
        values: list[float] = [
            jittered_retry_delay(100, 0.25, rng) for _ in range(1000)
        ]
        self.assertTrue(all(75 <= value <= 125 for value in values))
        self.assertLess(min(values), 90)
        self.assertGreater(max(values), 110)

    def test_two_sided_zero_fraction_returns_base(self) -> None:
        self.assertEqual(jittered_retry_delay(300, 0), 300.0)

    def test_two_sided_negative_base_clamps_to_zero(self) -> None:
        self.assertEqual(jittered_retry_delay(-5, 0.25), 0.0)

    def test_delay_after_always_later_than_base(self) -> None:
        rng: random.Random = random.Random(2)
        values: list[float] = [
            delay_after(300, 0.25, rng) for _ in range(1000)
        ]
        self.assertTrue(all(301 <= value <= 375 for value in values))

    def test_delay_after_zero_fraction_adds_one_second(self) -> None:
        self.assertEqual(delay_after(300, 0), 301.0)

    def test_seeded_rng_is_deterministic(self) -> None:
        self.assertEqual(
            jittered_retry_delay(300, 0.25, random.Random(7)),
            jittered_retry_delay(300, 0.25, random.Random(7)),
        )
        self.assertEqual(
            delay_after(300, 0.25, random.Random(7)),
            delay_after(300, 0.25, random.Random(7)),
        )


if __name__ == '__main__':
    unittest.main()
