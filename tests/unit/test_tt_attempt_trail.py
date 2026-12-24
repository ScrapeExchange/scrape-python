'''Unit tests for TikTok queue attempt failure logging.'''

import logging
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.video_scrape_queue import VideoState
from tests.unit.test_tt_video_rate_limit_defer import (
    VIDEO_ID,
    _pool,
    _queue,
    _settings,
)
from tests.unit.test_tt_video_scrape import _payload
from tools import tt_video_scrape as tool

_LOGGER_NAME: str = 'tools.tt_video_scrape'
_PROXY: str = 'http://test-user:test-password@localhost:8080'
_EXHAUSTED: str = 'TikTok video attempts exhausted'


class TestAttemptTrail(unittest.IsolatedAsyncioTestCase):

    async def _run(
        self,
        queue: MagicMock,
        reasons: list[str],
        *,
        succeeds: bool = False,
        defer_enabled: bool = False,
        deferrer: tool.RateLimitDeferrer | None = None,
        video_ref: str = VIDEO_ID,
    ) -> None:
        responses: list[RuntimeError | dict] = [
            RuntimeError(f'response body via {_PROXY}') for _ in reasons
        ]
        if succeeds:
            responses.append(_payload())
        fm: MagicMock = MagicMock(write_file=AsyncMock())
        with patch.object(
            tool, '_fetch_video_payload', side_effect=responses,
        ), patch.object(
            tool, 'classify_tiktok_error', side_effect=reasons,
        ):
            await tool._scrape_one_queued(
                video_ref,
                queue=queue,
                settings=_settings(enabled=defer_enabled),
                pool=_pool(),
                proxy=_PROXY,
                fm=fm,
                deferrer=deferrer,
            )

    def _assert_record(
        self, records: list[logging.LogRecord], message: str,
    ) -> logging.LogRecord:
        self.assertEqual(len(records), 1)
        record: logging.LogRecord = records[0]
        self.assertEqual(record.levelno, logging.WARNING)
        self.assertEqual(record.getMessage(), message)
        self.assertEqual(record.video_id, VIDEO_ID)
        self.assertIsNone(record.exc_info)
        return record

    async def test_three_transient_failures_log_one_record_with_three_entries(
        self,
    ) -> None:
        queue: MagicMock = _queue(False)
        with self.assertLogs(_LOGGER_NAME, level='WARNING') as logs:
            await self._run(queue, ['transient'] * 3)
        record: logging.LogRecord = self._assert_record(
            logs.records, _EXHAUSTED,
        )
        self.assertEqual(len(record.attempt_failures), 3)
        queue.mark.assert_awaited_once_with(
            VIDEO_ID,
            state=VideoState.FAILED,
            last_error='transient retries exhausted: transient',
        )

    async def test_trail_entries_carry_attempt_proxy_label_and_reason(
        self,
    ) -> None:
        queue: MagicMock = _queue(False)
        video_ref: str = tool.VIDEO_PAGE_URL_TEMPLATE.format(
            video_id=VIDEO_ID,
        )
        with self.assertLogs(_LOGGER_NAME, level='WARNING') as logs:
            await self._run(queue, ['auth', 'signing'], video_ref=video_ref)
        record: logging.LogRecord = self._assert_record(
            logs.records, _EXHAUSTED,
        )
        self.assertEqual(
            record.attempt_failures,
            [[1, 'localhost', 'auth'], [2, 'localhost', 'signing']],
        )
        queue.mark.assert_awaited_once_with(
            video_ref, state=VideoState.FAILED, last_error='signing',
        )

    async def test_success_after_failure_logs_no_warning(self) -> None:
        queue: MagicMock = _queue(False)
        with self.assertNoLogs(_LOGGER_NAME, level='WARNING'):
            await self._run(queue, ['transient'], succeeds=True)
        queue.complete.assert_awaited_once_with(VIDEO_ID)

    async def test_unavailable_logs_no_warning(self) -> None:
        queue: MagicMock = _queue(False)
        with self.assertNoLogs(_LOGGER_NAME, level='WARNING'):
            await self._run(queue, ['transient', 'unavailable'])
        queue.mark.assert_awaited_once_with(
            VIDEO_ID, state=VideoState.UNAVAILABLE, last_error='unavailable',
        )

    async def test_rate_limit_deferral_logs_trail(self) -> None:
        has_leases: bool
        hold_in_redis: bool
        for has_leases, hold_in_redis in (
            (True, False), (False, True), (False, False),
        ):
            with self.subTest(
                has_leases=has_leases, hold_in_redis=hold_in_redis,
            ):
                queue: MagicMock = _queue(has_leases)
                deferrer: tool.RateLimitDeferrer | None = (
                    tool.RateLimitDeferrer(queue, 1800)
                    if hold_in_redis else None
                )
                with self.assertLogs(_LOGGER_NAME, level='WARNING') as logs:
                    await self._run(
                        queue, ['transient', 'rate_limit'],
                        defer_enabled=True, deferrer=deferrer,
                    )
                record: logging.LogRecord = self._assert_record(
                    logs.records, 'TikTok video deferred after rate limit',
                )
                self.assertEqual(
                    record.attempt_failures,
                    [[1, 'localhost', 'transient'],
                     [2, 'localhost', 'rate_limit']],
                )
                queue.mark.assert_not_awaited()
                if has_leases or hold_in_redis:
                    queue.return_to_queue.assert_not_awaited()
                else:
                    queue.return_to_queue.assert_awaited_once_with(VIDEO_ID)
                if deferrer is not None:
                    self.assertEqual(deferrer.held(), 1)

    async def test_local_return_logs_trail(self) -> None:
        queue: MagicMock = _queue(False)
        with self.assertLogs(_LOGGER_NAME, level='WARNING') as logs:
            await self._run(queue, ['local'] * 3)
        record: logging.LogRecord = self._assert_record(
            logs.records, 'TikTok video returned after local failures',
        )
        self.assertEqual(
            record.attempt_failures,
            [[1, 'localhost', 'local'], [2, 'localhost', 'local'],
             [3, 'localhost', 'local']],
        )
        queue.return_to_queue.assert_awaited_once_with(VIDEO_ID)
        queue.mark.assert_not_awaited()

    async def test_connectivity_only_exhaustion_logs_at_debug(self) -> None:
        queue: MagicMock = _queue(False)
        fm: MagicMock = MagicMock(write_file=AsyncMock())
        with patch.object(
            tool, '_fetch_video_payload',
            side_effect=[ConnectionResetError('reset')] * 3,
        ), self.assertLogs(_LOGGER_NAME, level='DEBUG') as logs:
            await tool._scrape_one_queued(
                VIDEO_ID, queue=queue, settings=_settings(enabled=False),
                pool=_pool(), proxy=_PROXY, fm=fm,
            )
        exhausted: list[logging.LogRecord] = [
            record for record in logs.records
            if record.getMessage() == _EXHAUSTED
        ]
        self.assertEqual(len(exhausted), 1)
        self.assertEqual(exhausted[0].levelno, logging.DEBUG)

    async def test_trail_has_no_proxy_url(self) -> None:
        queue: MagicMock = _queue(False)
        with self.assertLogs(_LOGGER_NAME, level='WARNING') as logs:
            await self._run(queue, ['other'])
        record: logging.LogRecord = self._assert_record(
            logs.records, _EXHAUSTED,
        )
        fields: str = repr(vars(record))
        self.assertNotIn(_PROXY, fields)
        self.assertNotIn('test-user', fields)
        self.assertNotIn('test-password', fields)
        self.assertNotIn('localhost:8080', fields)
        self.assertNotIn('response body', fields)


if __name__ == '__main__':
    unittest.main()
