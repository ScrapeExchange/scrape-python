'''Unit tests for TikTok attempts per claimed item.'''

import json
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from prometheus_client import REGISTRY

from scrape_exchange.creator_queue import MissResult
from scrape_exchange.tiktok.tiktok_response_validation import (
    ResponseOutcome,
    TikTokResponseValidationError,
)
from tests.unit.test_tt_attempt_trail import _PROXY
from tests.unit.test_tt_creator_scrape import _settings as _creator_settings
from tests.unit.test_tt_video_rate_limit_defer import (
    VIDEO_ID,
    _pool,
    _queue,
    _settings,
)
from tests.unit.test_tt_video_scrape import _payload
from tools import tt_creator_scrape as creator_tool
from tools import tt_video_scrape as video_tool


class TestAttemptsMetric(unittest.IsolatedAsyncioTestCase):

    @contextmanager
    def _expect_observation(
        self, entity: str, outcome: str, attempts: int,
    ) -> Iterator[None]:
        outcomes: tuple[str, ...] = (
            'success', 'failed', 'deferred', 'returned', 'unavailable', 'error',
        )
        samples: tuple[str, ...] = (
            'tiktok_attempts_per_item_sum',
            'tiktok_attempts_per_item_count',
        )

        def read() -> dict[tuple[str, str], float]:
            values: dict[tuple[str, str], float] = {}
            label: str
            sample: str
            for label in outcomes:
                labels: dict[str, str] = {
                    'platform': 'tiktok',
                    'scraper': f'tiktok_{entity}',
                    'entity': entity,
                    'outcome': label,
                }
                for sample in samples:
                    values[label, sample] = (
                        REGISTRY.get_sample_value(sample, labels) or 0
                    )
            return values

        before: dict[tuple[str, str], float] = read()
        yield
        after: dict[tuple[str, str], float] = read()
        self.assertEqual(
            {key: after[key] - before[key] for key in before},
            dict.fromkeys(before, 0) | {
                (outcome, samples[0]): attempts,
                (outcome, samples[1]): 1,
            },
        )

    async def _run_video(
        self,
        reasons: list[str],
        *,
        succeeds: bool = False,
        has_leases: bool = False,
        hold_in_redis: bool = False,
        queue: MagicMock | None = None,
    ) -> None:
        responses: list[RuntimeError | dict] = [
            RuntimeError('scrape error') for _ in reasons
        ]
        if succeeds:
            responses.append(_payload())
        if queue is None:
            queue = _queue(has_leases)
        fm: MagicMock = MagicMock(write_file=AsyncMock())
        deferrer: video_tool.RateLimitDeferrer | None = (
            video_tool.RateLimitDeferrer(queue, 1800)
            if hold_in_redis else None
        )
        with patch.object(
            video_tool, '_fetch_video_payload', side_effect=responses,
        ), patch.object(
            video_tool, 'classify_tiktok_error', side_effect=reasons,
        ):
            await video_tool._scrape_one_queued(
                VIDEO_ID, queue=queue, settings=_settings(), pool=_pool(),
                proxy=_PROXY, fm=fm, deferrer=deferrer,
            )

    async def test_success_after_two_attempts_observes_two(self) -> None:
        with self._expect_observation('video', 'success', 2):
            await self._run_video(['transient'], succeeds=True)

    async def test_exhausted_transient_observes_failed(self) -> None:
        with self._expect_observation('video', 'failed', 3):
            await self._run_video(['transient'] * 3)

    async def test_non_transient_observes_failed(self) -> None:
        with self._expect_observation('video', 'failed', 1):
            await self._run_video(['other'])

    async def test_rate_limit_deferral_observes_deferred(self) -> None:
        has_leases: bool
        hold_in_redis: bool
        for has_leases, hold_in_redis in (
            (True, False), (False, True), (False, False),
        ):
            with self.subTest(
                has_leases=has_leases, hold_in_redis=hold_in_redis,
            ), self._expect_observation('video', 'deferred', 2):
                await self._run_video(
                    ['transient', 'rate_limit'],
                    has_leases=has_leases, hold_in_redis=hold_in_redis,
                )

    async def test_local_return_observes_returned(self) -> None:
        with self._expect_observation('video', 'returned', 3):
            await self._run_video(['local'] * 3)

    async def test_unavailable_observes_unavailable(self) -> None:
        with self._expect_observation('video', 'unavailable', 2):
            await self._run_video(['transient', 'unavailable'])

    async def test_complete_raising_observes_error_once(self) -> None:
        queue: MagicMock = _queue(False)
        error: RuntimeError = RuntimeError('complete failed')
        queue.complete.side_effect = error
        with self._expect_observation('video', 'error', 1):
            with self.assertRaises(RuntimeError) as raised:
                await self._run_video([], succeeds=True, queue=queue)
            self.assertIs(raised.exception, error)

    async def test_bump_attempts_raising_observes_error_once(self) -> None:
        queue: MagicMock = _queue(False)
        error: RuntimeError = RuntimeError('bump_attempts failed')
        queue.bump_attempts.side_effect = error
        with self._expect_observation('video', 'error', 1):
            with self.assertRaises(RuntimeError) as raised:
                await self._run_video(['transient'], queue=queue)
            self.assertIs(raised.exception, error)

    async def test_mark_failed_raising_observes_error_once(self) -> None:
        queue: MagicMock = _queue(False)
        error: RuntimeError = RuntimeError('mark failed')
        queue.mark.side_effect = error
        with self._expect_observation('video', 'error', 1):
            with self.assertRaises(RuntimeError) as raised:
                await self._run_video(['other'], queue=queue)
            self.assertIs(raised.exception, error)

    async def _run_creator(
        self, *, min_subs: int = 0, reason: str | None = None,
    ) -> str | None:
        creator: MagicMock = MagicMock(username='charli', follower_count=42)
        fetcher: MagicMock = MagicMock(scrape=AsyncMock(return_value=creator))
        if reason is not None:
            fetcher.scrape.side_effect = TikTokResponseValidationError(
                'scrape error', outcome=ResponseOutcome.FINAL,
                endpoint='user_detail',
            )
        queue: MagicMock = MagicMock(
            release=AsyncMock(), update_tier=AsyncMock(),
            park_low_subs=AsyncMock(), forget_unavailable=AsyncMock(),
            record_unavailable=AsyncMock(return_value=MissResult(
                availability='soft_unavailable', count=1,
                delay_seconds=86400.0,
            )),
        )
        fm: MagicMock = MagicMock(write_file=AsyncMock())
        maps: MagicMock = MagicMock()
        maps.user_id_to_username.put = AsyncMock()
        maps.username_to_user_id.put = AsyncMock()
        with patch.object(
            creator_tool, 'classify_tiktok_error', return_value=reason,
        ):
            return await creator_tool._process_creator(
                'charli', _PROXY, fetcher, queue, None, fm,
                _creator_settings(min_subs=min_subs), '0', 'localhost', maps,
            )

    async def test_creator_success_observes_one(self) -> None:
        min_subs: int
        for min_subs in (0, 100):
            with self.subTest(min_subs=min_subs), self._expect_observation(
                'creator', 'success', 1,
            ):
                self.assertIsNone(await self._run_creator(min_subs=min_subs))

    async def test_creator_unavailable_observes_unavailable(self) -> None:
        with self._expect_observation('creator', 'unavailable', 1):
            self.assertEqual(
                await self._run_creator(reason='unavailable'), 'unavailable',
            )

    async def test_creator_other_reason_observes_failed(self) -> None:
        with self._expect_observation('creator', 'failed', 1):
            self.assertEqual(await self._run_creator(reason='other'), 'other')

    async def test_creator_handle_failure_raising_observes_error_once(
        self,
    ) -> None:
        error: RuntimeError = RuntimeError('failure handling failed')
        with patch.object(creator_tool, '_handle_failure', side_effect=error):
            with self._expect_observation('creator', 'error', 1):
                with self.assertRaises(RuntimeError) as raised:
                    await self._run_creator(reason='other')
                self.assertIs(raised.exception, error)


class TestAttemptsDashboard(unittest.TestCase):

    def test_grafana_dashboard_is_valid_json_and_has_new_panels(self) -> None:
        root: Path = Path(__file__).resolve().parents[2]
        path: Path = root / 'files' / 'grafana-scraper.json'
        dashboard: dict = json.loads(path.read_text(encoding='utf-8'))
        panels: dict = dashboard['spec']['elements']
        title: str
        metric: str
        for title, metric in (
            ('TikTok API success ratio by endpoint', 'tiktok_api_call_total'),
            ('TikTok attempts per item (p50/p95)',
             'tiktok_attempts_per_item_bucket'),
        ):
            with self.subTest(title=title):
                matches: list[dict] = [
                    panel['spec'] for panel in panels.values()
                    if panel['spec']['title'] == title
                ]
                self.assertEqual(len(matches), 1)
                queries: list[dict] = matches[0]['data']['spec']['queries']
                self.assertTrue(queries)
                query: dict
                for query in queries:
                    expr: str = query['spec']['query']['spec']['expr']
                    self.assertIn(metric, expr)

    def test_grafana_new_panels_are_not_stacked(self) -> None:
        root: Path = Path(__file__).resolve().parents[2]
        path: Path = root / 'files' / 'grafana-scraper.json'
        dashboard: dict = json.loads(path.read_text(encoding='utf-8'))
        panels: dict = dashboard['spec']['elements']
        panel_id: str
        for panel_id in ('panel-26', 'panel-27'):
            with self.subTest(panel_id=panel_id):
                viz: dict = panels[panel_id]['spec']['vizConfig']['spec']
                defaults: dict = viz['fieldConfig']['defaults']
                self.assertEqual(defaults['custom']['stacking']['mode'], 'none')
