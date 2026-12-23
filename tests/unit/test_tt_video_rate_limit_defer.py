'''
Unit tests for deferring rate-limited TikTok videos to any worker.
'''

import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.backlog_server_queue import (
    BacklogServerVideoScrapeQueue,
)
from scrape_exchange.video_scrape_queue import (
    RedisVideoScrapeQueue,
    VideoScrapeQueue,
)
from tools import tt_video_scrape as tool

VIDEO_ID: str = '7000000000000000001'


class _FakeSessionCtx:
    async def __aenter__(self) -> object:
        return MagicMock()

    async def __aexit__(self, *exc: object) -> bool:
        return False


def _settings(enabled: bool = True, **overrides: object) -> MagicMock:
    settings: MagicMock = MagicMock()
    settings.video_transient_max_attempts = overrides.get(
        'video_transient_max_attempts', 3,
    )
    settings.video_transient_backoff_seconds = 0
    settings.video_rate_limit_defer_enabled = enabled
    settings.video_rate_limit_defer_seconds = 1800
    return settings


def _queue(has_leases: bool) -> MagicMock:
    queue: MagicMock = MagicMock()
    queue.has_leases = has_leases
    queue.complete = AsyncMock()
    queue.mark = AsyncMock()
    queue.bump_attempts = AsyncMock(return_value=1)
    queue.return_to_queue = AsyncMock()
    return queue


def _pool() -> MagicMock:
    pool: MagicMock = MagicMock()
    pool.session_for = MagicMock(return_value=_FakeSessionCtx())
    return pool


async def _run(
    queue: MagicMock,
    settings: MagicMock,
    reason: str,
    deferrer: tool.RateLimitDeferrer | None = None,
) -> None:
    with patch.object(
        tool, '_fetch_video_payload', side_effect=RuntimeError('x'),
    ), patch.object(
        tool, 'classify_tiktok_error', return_value=reason,
    ):
        await tool._scrape_one_queued(
            VIDEO_ID,
            queue=queue,
            settings=settings,
            pool=_pool(),
            proxy='http://p:8080',
            fm=MagicMock(),
            deferrer=deferrer,
        )


class TestQueueBackends(unittest.TestCase):

    def test_has_leases_flags(self) -> None:
        self.assertFalse(VideoScrapeQueue.has_leases)
        self.assertFalse(RedisVideoScrapeQueue.has_leases)
        self.assertTrue(BacklogServerVideoScrapeQueue.has_leases)


class TestRateLimitDefer(unittest.IsolatedAsyncioTestCase):

    async def test_rate_limit_backlog_leaves_lease_untouched(
        self,
    ) -> None:
        queue: MagicMock = _queue(True)
        with patch.object(
            tool.asyncio, 'sleep', new=AsyncMock(),
        ) as sleep:
            await _run(queue, _settings(), 'rate_limit')
        queue.mark.assert_not_awaited()
        queue.complete.assert_not_awaited()
        queue.bump_attempts.assert_not_awaited()
        queue.return_to_queue.assert_not_awaited()
        sleep.assert_not_awaited()

    async def test_rate_limit_redis_returns_after_delay(self) -> None:
        queue: MagicMock = _queue(False)
        now: list[float] = [1000.0]
        deferrer: tool.RateLimitDeferrer = tool.RateLimitDeferrer(
            queue, 1800, clock=lambda: now[0],
        )
        await _run(queue, _settings(), 'rate_limit', deferrer)
        queue.bump_attempts.assert_not_awaited()
        queue.mark.assert_not_awaited()
        self.assertEqual(deferrer.held(), 1)
        await deferrer.release_due()
        queue.return_to_queue.assert_not_awaited()
        now[0] += 1800 * 1.3
        await deferrer.release_due()
        queue.return_to_queue.assert_awaited_once_with(VIDEO_ID)
        self.assertEqual(deferrer.held(), 0)

    async def test_transient_still_retries_in_place(self) -> None:
        queue: MagicMock = _queue(True)
        deferrer: tool.RateLimitDeferrer = tool.RateLimitDeferrer(
            queue, 1800,
        )
        await _run(queue, _settings(), 'transient', deferrer)
        self.assertEqual(queue.bump_attempts.await_count, 3)
        self.assertEqual(deferrer.held(), 0)

    async def test_rate_limit_never_marks_failed(self) -> None:
        for has_leases in (True, False):
            queue: MagicMock = _queue(has_leases)
            deferrer: tool.RateLimitDeferrer = tool.RateLimitDeferrer(
                queue, 1800,
            )
            await _run(queue, _settings(), 'rate_limit', deferrer)
            queue.mark.assert_not_awaited()

    async def test_disabled_keeps_in_place_retry(self) -> None:
        queue: MagicMock = _queue(True)
        await _run(queue, _settings(enabled=False), 'rate_limit')
        self.assertEqual(queue.bump_attempts.await_count, 3)
        queue.mark.assert_awaited_once()

    async def test_deferral_counter_by_backend(self) -> None:
        with patch.object(
            tool, 'METRIC_VIDEO_RATE_LIMIT_DEFERRALS',
        ) as metric:
            await _run(_queue(True), _settings(), 'rate_limit')
            metric.labels.assert_called_with(backend='backlog')
            deferrer = tool.RateLimitDeferrer(_queue(False), 1800)
            await _run(
                _queue(False), _settings(), 'rate_limit', deferrer,
            )
            metric.labels.assert_called_with(backend='redis')

    async def test_redis_deferred_heap_drained_on_shutdown(
        self,
    ) -> None:
        queue: MagicMock = _queue(False)
        deferrer: tool.RateLimitDeferrer = tool.RateLimitDeferrer(
            queue, 1800,
        )
        deferrer.defer('a')
        deferrer.defer('b')
        await deferrer.drain()
        returned: set[str] = {
            c.args[0] for c in queue.return_to_queue.await_args_list
        }
        self.assertEqual(returned, {'a', 'b'})
        self.assertEqual(deferrer.held(), 0)

    async def test_drain_survives_return_errors(self) -> None:
        queue: MagicMock = _queue(False)
        queue.return_to_queue = AsyncMock(
            side_effect=[RuntimeError('x'), None],
        )
        deferrer: tool.RateLimitDeferrer = tool.RateLimitDeferrer(
            queue, 1800,
        )
        deferrer.defer('a')
        deferrer.defer('b')
        await deferrer.drain()
        self.assertEqual(queue.return_to_queue.await_count, 2)


if __name__ == '__main__':
    unittest.main()
