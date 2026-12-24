'''
Unit tests for tools/tt_endpoint_bench.py using a fake fetcher.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import json
import sys
import unittest
from unittest import mock

from tools.tt_endpoint_bench import (
    BenchSettings,
    EmptyBodyError,
    FetchResult,
    MissingVideoListError,
    classify_attempt,
    derive_user_detail,
    load_settings,
    format_table,
    run_cohort,
    summarize,
)

PROXIES: list[str] = [
    'http://user:secret@127.0.0.1:8001',
    'http://user:secret@127.0.0.2:8002',
]
COUNTRIES: dict[str, str] = {'127.0.0.1': 'NL'}


def _run(seeds, script, **kw):
    '''Run a cohort where script[seed] is a list of outcomes
    (FetchResult or Exception), consumed one per attempt.'''
    calls: dict[str, int] = {}

    async def fetch(proxy: str, seed: str) -> FetchResult:
        idx: int = calls.get(seed, 0)
        calls[seed] = idx + 1
        step = script[seed][min(idx, len(script[seed]) - 1)]
        if isinstance(step, Exception):
            raise step
        return step

    return asyncio.run(run_cohort(
        endpoint=kw.get('endpoint', 'creator'), mode='http',
        seeds=seeds,
        fetch=fetch, proxies=PROXIES, countries=COUNTRIES,
        max_attempts=kw.get('max_attempts', 4),
        min_seeds=kw.get('min_seeds', 1),
    )), calls


class TestClassify(unittest.TestCase):

    def test_usable(self) -> None:
        self.assertEqual(
            classify_attempt(FetchResult(100, 5), None), 'usable',
        )

    def test_valid_empty(self) -> None:
        self.assertEqual(
            classify_attempt(FetchResult(100, 0), None),
            'valid_empty',
        )

    def test_empty_body_is_soft_block(self) -> None:
        self.assertEqual(
            classify_attempt(FetchResult(0, 0), None), 'soft_block',
        )
        self.assertEqual(
            classify_attempt(None, EmptyBodyError('x')), 'soft_block',
        )

    def test_unavailable(self) -> None:
        self.assertEqual(
            classify_attempt(None, RuntimeError('user not found')),
            'unavailable',
        )

    def test_rate_limit_and_other(self) -> None:
        self.assertEqual(
            classify_attempt(None, RuntimeError('http 429')),
            'rate_limit',
        )
        self.assertEqual(
            classify_attempt(None, RuntimeError('zzz')), 'other',
        )


class TestCreatorEndpoints(unittest.TestCase):

    def test_zero_video_creator_http_is_usable_user_detail(
        self,
    ) -> None:
        self.assertEqual(
            classify_attempt(
                FetchResult(500, 1, reported_videos=0), None,
                'user_detail',
            ),
            'usable',
        )

    def test_user_videos_classification(self) -> None:
        self.assertEqual(classify_attempt(
            FetchResult(5, 3, 'parsed', 3), None, 'user_videos',
        ), 'usable')
        self.assertEqual(classify_attempt(
            FetchResult(5, 0, 'parsed', 0), None, 'user_videos',
        ), 'valid_empty')
        self.assertEqual(classify_attempt(
            FetchResult(5, 0, 'parsed', 9, True), None,
            'user_videos',
        ), 'valid_empty')
        self.assertEqual(classify_attempt(
            FetchResult(5, 0, 'parsed', 9), None, 'user_videos',
        ), 'soft_block')

    def test_browser_zero_refs_with_videos_is_failure(self) -> None:
        records, calls = _run(
            ['a'],
            {'a': [FetchResult(5, 0, 'parsed', 9)]},
            endpoint='user_videos', max_attempts=2,
        )
        self.assertEqual(calls['a'], 2)
        self.assertEqual(records[0].outcome, 'failed')
        stats = summarize('user_videos', 'browser', records)[0]
        self.assertEqual(stats.failed, 1)
        self.assertEqual(stats.valid_empty, 0)
        # The profile itself parsed, so user_detail is still usable.
        detail = summarize(
            'user_detail', 'browser', derive_user_detail(records),
        )[0]
        self.assertEqual(detail.usable, 1)

    def test_missing_list_error_keeps_profile_ok(self) -> None:
        records, _ = _run(
            ['a'], {'a': [MissingVideoListError('x')]},
            endpoint='user_videos', max_attempts=1,
        )
        self.assertEqual(records[0].outcome, 'failed')
        self.assertTrue(records[0].profile_ok)

    def test_bytes_kinds_not_mixed(self) -> None:
        records, _ = _run(
            ['a'], {'a': [FetchResult(40, 1, 'parsed')]},
        )
        stats = summarize('creator', 'http', records)[0]
        self.assertEqual(stats.mean_parsed_bytes, 40.0)
        self.assertIsNone(stats.mean_body_bytes)


class TestRunCohort(unittest.TestCase):

    def test_unavailable_not_failure_no_retry(self) -> None:
        records, calls = _run(
            ['a'], {'a': [RuntimeError('user not found')]},
        )
        self.assertEqual(calls['a'], 1)
        self.assertEqual(records[0].outcome, 'unavailable')
        stats = summarize('creator', 'http', records)[0]
        self.assertEqual(stats.unavailable, 1)
        self.assertEqual(stats.failed, 0)
        self.assertEqual(stats.usable, 0)

    def test_valid_empty_is_not_failure(self) -> None:
        records, _ = _run(['a'], {'a': [FetchResult(500, 0)]})
        stats = summarize('creator', 'http', records)[0]
        self.assertEqual(stats.valid_empty, 1)
        self.assertEqual(stats.failed, 0)

    def test_duplicates_counted_once(self) -> None:
        records, calls = _run(
            ['a', 'b', 'a'],
            {'a': [FetchResult(10, 1)], 'b': [FetchResult(10, 1)]},
        )
        self.assertEqual(calls['a'], 1)
        stats = summarize('creator', 'http', records)
        self.assertEqual(sum(x.usable for x in stats), 2)
        self.assertEqual(sum(x.duplicates for x in stats), 1)
        self.assertEqual(sum(x.calls for x in stats), 2)

    def test_retry_then_success(self) -> None:
        records, calls = _run(
            ['a'],
            {'a': [RuntimeError('http 429'), EmptyBodyError('e'),
                   FetchResult(200, 3)]},
        )
        self.assertEqual(calls['a'], 3)
        self.assertEqual(records[0].outcome, 'usable')
        stats = summarize('creator', 'http', records)[0]
        self.assertEqual(stats.mean_attempts, 3.0)
        self.assertEqual(stats.calls, 3)
        self.assertEqual(stats.requests_per_usable, 3.0)

    def test_exhausted_attempts_is_failure(self) -> None:
        records, calls = _run(
            ['a'], {'a': [RuntimeError('http 429')]},
            max_attempts=2,
        )
        self.assertEqual(calls['a'], 2)
        self.assertEqual(records[0].outcome, 'failed')

    def test_other_error_not_retried(self) -> None:
        records, calls = _run(['a'], {'a': [RuntimeError('zzz')]})
        self.assertEqual(calls['a'], 1)
        self.assertEqual(records[0].outcome, 'failed')

    def test_last_reason_recorded_per_seed(self) -> None:
        records, _ = _run(
            ['a', 'b', 'c'],
            {'a': [RuntimeError('http 429')],
             'b': [RuntimeError('http 429'), FetchResult(10, 1)],
             'c': [FetchResult(10, 1)]},
            max_attempts=2,
        )
        self.assertEqual(records[0].outcome, 'failed')
        self.assertEqual(records[0].last_reason, 'rate_limit')
        self.assertEqual(records[1].outcome, 'usable')
        self.assertEqual(records[1].last_reason, 'rate_limit')
        self.assertIsNone(records[2].last_reason)

    def test_reason_breakdown_counts_failed_seeds(self) -> None:
        # One attempt each: seeds 0 and 2 use the NL proxy.
        records, _ = _run(
            ['a', 'b', 'c', 'd'],
            {'a': [RuntimeError('http 429')],
             'b': [RuntimeError('zzz')],
             'c': [RuntimeError('zzz')],
             'd': [FetchResult(10, 1)]},
            max_attempts=1,
        )
        stats = {
            s.proxy_country: s
            for s in summarize('creator', 'http', records)
        }
        self.assertEqual(
            stats['NL'].reasons, {'other': 1, 'rate_limit': 1},
        )
        self.assertEqual(stats['unknown'].reasons, {'other': 1})
        dumped: list[dict] = json.loads(json.dumps(
            [s.as_dict() for s in stats.values()],
        ))
        self.assertIn('reasons', dumped[0])
        table: str = format_table(list(stats.values()))
        self.assertIn('reasons', table.splitlines()[0])
        self.assertIn('other:1,rate_limit:1', table)

    def test_reason_breakdown_empty_without_failures(self) -> None:
        records, _ = _run(['a'], {'a': [FetchResult(10, 1)]})
        stats = summarize('creator', 'http', records)[0]
        self.assertEqual(stats.reasons, {})
        self.assertTrue(format_table([stats]).splitlines()[1].endswith(
            '-',
        ))

    def test_min_seeds_enforced(self) -> None:
        with self.assertRaises(ValueError):
            _run(['a'], {'a': [FetchResult(1, 1)]}, min_seeds=2)

    def test_min_seeds_counts_unique(self) -> None:
        with self.assertRaises(ValueError):
            _run(
                ['a', 'a'], {'a': [FetchResult(1, 1)]}, min_seeds=2,
            )

    def test_country_grouping_and_no_proxy_leak(self) -> None:
        records, _ = _run(
            ['a', 'b'],
            {'a': [FetchResult(10, 1)], 'b': [FetchResult(30, 1)]},
        )
        stats = summarize('creator', 'http', records)
        self.assertEqual(
            sorted(s.proxy_country for s in stats),
            ['NL', 'unknown'],
        )
        text: str = format_table(stats) + json.dumps(
            [s.as_dict() for s in stats],
        )
        self.assertNotIn('secret', text)
        self.assertNotIn('8001', text)

    def test_p95_and_mean_bytes(self) -> None:
        seeds: list[str] = [f's{i}' for i in range(4)]
        script = {s: [FetchResult(100 * (i + 1), 1)]
                  for i, s in enumerate(seeds)}
        # all on one country: use a single proxy
        async def go():
            async def fetch(proxy, seed):
                return script[seed][0]
            return await run_cohort(
                endpoint='video', mode='detail', seeds=seeds,
                fetch=fetch, proxies=PROXIES[:1],
                countries=COUNTRIES, max_attempts=4, min_seeds=1,
            )
        stats = summarize('video', 'detail', asyncio.run(go()))[0]
        self.assertEqual(stats.mean_body_bytes, 250.0)
        self.assertEqual(stats.p95_attempts, 1.0)


class TestSettings(unittest.TestCase):

    def setUp(self) -> None:
        # The settings CLI source would parse unittest's argv.
        patcher = mock.patch.object(sys, 'argv', ['tt_endpoint_bench'])
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_defaults(self) -> None:
        s: BenchSettings = BenchSettings(
            _env_file=None, bench_creator_seeds='a,b',
        )
        self.assertEqual(s.bench_min_seeds, 20)
        self.assertEqual(s.bench_max_attempts, 4)
        self.assertEqual(
            s.bench_mode_list, ['http', 'browser', 'video'],
        )
        self.assertEqual(s.creator_seed_list, ['a', 'b'])

    def test_settings_carry_creator_scraper_fields(self) -> None:
        # Browser mode hands these settings to the creator scraper's
        # _scrape_one, which reads creator-only fields.
        s: BenchSettings = BenchSettings(_env_file=None)
        self.assertIsInstance(s.creator_video_ref_count, int)
        self.assertIsInstance(s.creator_playlist_ref_count, int)

    def test_bad_proxy_file_exits_2(self) -> None:
        env = {'PROXY_FILES': '/nonexistent/none.lst'}
        with mock.patch.dict('os.environ', env), \
                mock.patch('sys.stderr') as err:
            with self.assertRaises(SystemExit) as ctx:
                load_settings()
        self.assertEqual(ctx.exception.code, 2)
        written: str = ''.join(
            c.args[0] for c in err.write.call_args_list
        )
        self.assertIn('PROXY_FILES', written)
        self.assertNotIn('Traceback', written)

    def test_countries_parse(self) -> None:
        s: BenchSettings = BenchSettings(
            _env_file=None,
            bench_proxy_countries='127.0.0.1=NL, 127.0.0.2=DE',
        )
        self.assertEqual(
            s.proxy_country_map,
            {'127.0.0.1': 'NL', '127.0.0.2': 'DE'},
        )


if __name__ == '__main__':
    unittest.main()
