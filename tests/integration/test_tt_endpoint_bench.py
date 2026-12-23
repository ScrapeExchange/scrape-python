'''
Integration test: run the endpoint benchmark live in http mode on
three creator seeds through the configured proxies.

Skipped unless TIKTOK_LIVE_INTEGRATION=1. Reads PROXIES (or
PROXY_FILES) and BENCH_CREATOR_SEEDS (at least three usernames,
comma-separated) from the environment.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import os
import unittest

from tools.tt_endpoint_bench import BenchSettings, run_bench


def _gated() -> bool:
    return os.environ.get(
        'TIKTOK_LIVE_INTEGRATION', '0',
    ) == '1'


@unittest.skipUnless(
    _gated(),
    'set TIKTOK_LIVE_INTEGRATION=1, PROXIES and '
    'BENCH_CREATOR_SEEDS to run',
)
class TestEndpointBenchLive(unittest.TestCase):

    def test_http_run_reports_stats(self) -> None:
        settings: BenchSettings = BenchSettings(
            bench_min_seeds=3, bench_modes='http',
        )
        self.assertGreaterEqual(len(settings.creator_seed_list), 3)
        seeds: list[str] = settings.creator_seed_list[:3]
        object.__setattr__(
            settings, 'bench_creator_seeds', ','.join(seeds),
        )
        stats = asyncio.run(run_bench(settings))
        self.assertTrue(stats)
        accounted: int = sum(
            s.usable + s.valid_empty + s.unavailable + s.failed
            for s in stats
        )
        self.assertEqual(accounted, 3)


if __name__ == '__main__':
    unittest.main()
