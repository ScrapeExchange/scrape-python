'''Tests for _scrape_one_queued's retry contract.'''

import logging
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.backlog_server_queue import (
    BacklogServerVideoScrapeQueue,
)
from scrape_exchange.scraper_metrics import METRIC_UPLOADED_LOOKUPS
from scrape_exchange.video_scrape_queue import (
    VideoScrapeQueueSettings,
    VideoState,
)
from tests.unit.test_backlog_server_queue import FakeRedis
from scrape_exchange.creator_map import InMemoryCreatorMap
from scrape_exchange.youtube.youtube_video_innertube import (
    YouTubeBotDetectionError,
)


def _mock_settings() -> MagicMock:
    s: MagicMock = MagicMock()
    s.video_transient_max_attempts = 3
    s.video_transient_backoff_seconds = 0
    s.video_proxy_max_wait_seconds = 15.0
    return s


def _queue(is_uploaded: bool = False) -> AsyncMock:
    '''A Redis-backed queue double: the uploaded lookup answers
    *is_uploaded* and consume_force defaults to False.'''
    queue: AsyncMock = AsyncMock()
    queue.uploaded_many.side_effect = (
        lambda ids: {video_id: is_uploaded for video_id in ids}
    )
    return queue


def _mock_uploaded(is_uploaded: bool = False) -> AsyncMock:
    uploaded: AsyncMock = AsyncMock()
    uploaded.contains.return_value = is_uploaded
    return uploaded


def _metric(outcome: str) -> float:
    return METRIC_UPLOADED_LOOKUPS.labels(outcome=outcome)._value.get()


def _backlog_queue(
    replies: list[object] | None = None,
) -> tuple[BacklogServerVideoScrapeQueue, FakeRedis]:
    '''A real backlog queue over the recording fake client.'''
    fake: FakeRedis = FakeRedis(replies)  # type: ignore[arg-type]
    queue: BacklogServerVideoScrapeQueue = (
        BacklogServerVideoScrapeQueue(
            fake,  # type: ignore[arg-type]
            VideoScrapeQueueSettings(_env_file=None),
            supports_uploaded=True,
        )
    )
    return queue, fake


def _creator_map() -> InMemoryCreatorMap:
    return InMemoryCreatorMap()


class TestScrapeOneQueued(
    unittest.IsolatedAsyncioTestCase,
):

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_failure_log_has_context_without_proxy_url(
        self,
        mock_scrape: AsyncMock,
    ) -> None:
        mock_scrape.side_effect = RuntimeError('unexpected failure')
        queue: AsyncMock = _queue()
        settings: MagicMock = _mock_settings()
        settings.video_transient_max_attempts = 1
        settings.video_use_yt_dlp = False
        proxy: str = 'http://user:secret@localhost:8080'
        from tools.yt_video_scrape import _scrape_one_queued

        with self.assertLogs(level='DEBUG') as logs:
            await _scrape_one_queued(
                'video-123',
                queue=queue,
                settings=settings,
                proxies=[proxy],
                creator_map_backend=_creator_map(),
            )

        records: list[logging.LogRecord] = [
            record for record in logs.records
            if record.getMessage() == 'YouTube video scrape failed'
        ]
        self.assertEqual(len(records), 1)
        record: logging.LogRecord = records[0]
        self.assertEqual(record.levelno, logging.DEBUG)
        self.assertEqual(getattr(record, 'video_id'), 'video-123')
        self.assertEqual(getattr(record, 'reason'), 'other')
        self.assertEqual(getattr(record, 'api'), 'innertube')
        self.assertTrue(getattr(record, 'worker_id'))
        self.assertEqual(getattr(record, 'proxy_ip'), 'localhost')
        self.assertEqual(getattr(record, 'proxy_port'), '8080')
        self.assertNotIn(proxy, record.getMessage())
        self.assertNotIn('secret', record.getMessage())
        self.assertFalse(hasattr(record, 'proxy'))
        self.assertIsNotNone(record.exc_info)

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_success_calls_complete(
        self, mock_scrape: AsyncMock,
    ) -> None:
        mock_scrape.return_value = None
        queue: AsyncMock = _queue()
        from tools.yt_video_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=['http://test-proxy:8080'],
            creator_map_backend=_creator_map(),
        )
        queue.complete.assert_awaited_once_with('aaa')
        queue.mark.assert_not_called()

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_unavailable_marks(
        self, mock_scrape: AsyncMock,
    ) -> None:
        mock_scrape.side_effect = RuntimeError(
            'this video is private',
        )
        queue: AsyncMock = _queue()
        from tools.yt_video_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=['http://test-proxy:8080'],
            creator_map_backend=_creator_map(),
        )
        queue.mark.assert_awaited_once()
        kwargs: dict = queue.mark.await_args.kwargs
        self.assertEqual(
            kwargs['state'],
            VideoState.UNAVAILABLE,
        )

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_transient_retries_then_failed(
        self, mock_scrape: AsyncMock,
    ) -> None:
        mock_scrape.side_effect = [
            RuntimeError(' 429 '),
            RuntimeError(' 429 '),
            RuntimeError(' 429 '),
        ]
        queue: AsyncMock = _queue()
        from tools.yt_video_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=['http://test-proxy:8080'],
            creator_map_backend=_creator_map(),
        )
        self.assertEqual(
            mock_scrape.await_count, 3,
        )
        self.assertEqual(
            queue.bump_attempts.await_count, 3,
        )
        queue.mark.assert_awaited_once()
        kwargs: dict = queue.mark.await_args.kwargs
        self.assertEqual(
            kwargs['state'], VideoState.FAILED,
        )

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_transient_then_success(
        self, mock_scrape: AsyncMock,
    ) -> None:
        mock_scrape.side_effect = [
            RuntimeError(' 429 '),
            RuntimeError(' 429 '),
            None,
        ]
        queue: AsyncMock = _queue()
        from tools.yt_video_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=['http://test-proxy:8080'],
            creator_map_backend=_creator_map(),
        )
        self.assertEqual(
            mock_scrape.await_count, 3,
        )
        self.assertEqual(
            queue.bump_attempts.await_count, 2,
        )
        queue.complete.assert_awaited_once_with('aaa')
        queue.mark.assert_not_called()

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_bot_detection_retries_with_different_proxy(
        self, mock_scrape: AsyncMock,
    ) -> None:
        mock_scrape.side_effect = [
            YouTubeBotDetectionError('bot challenge'),
            None,
        ]
        queue: AsyncMock = _queue()
        first_proxy: str = 'http://localhost:8080'
        second_proxy: str = 'http://scrape.exchange:8080'
        selections: list[list[str]] = []

        def choose(candidates: list[str]) -> str:
            selections.append(candidates.copy())
            return candidates[0]

        from tools.yt_video_scrape import _scrape_one_queued
        with patch(
            'tools.yt_video_scrape._choose_proxy',
            side_effect=choose,
        ):
            await _scrape_one_queued(
                'aaa',
                queue=queue,
                settings=_mock_settings(),
                proxies=[first_proxy, second_proxy],
                creator_map_backend=_creator_map(),
            )

        self.assertEqual(
            selections,
            [
                [first_proxy, second_proxy],
                [second_proxy],
            ],
        )
        self.assertEqual(mock_scrape.await_count, 2)
        self.assertEqual(
            mock_scrape.await_args_list[0].kwargs['proxy'],
            first_proxy,
        )
        self.assertEqual(
            mock_scrape.await_args_list[1].kwargs['proxy'],
            second_proxy,
        )
        queue.bump_attempts.assert_awaited_once_with(
            'aaa', last_error='bot_detection',
        )
        queue.complete.assert_awaited_once_with('aaa')
        queue.mark.assert_not_called()

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_rate_limit_wait_switches_proxy_for_free(
        self, mock_scrape: AsyncMock,
    ) -> None:
        '''A proxy whose bucket stays empty past the wait cap is
        avoided for this video without using up an attempt.'''
        from scrape_exchange.rate_limiter import RateLimitWaitExceeded
        slow: str = 'http://localhost:8080'
        fast: str = 'http://scrape.exchange:8080'
        mock_scrape.side_effect = [
            RateLimitWaitExceeded('player', slow, 15.0, 15.0),
            None,
        ]
        queue: AsyncMock = _queue()
        selections: list[list[str]] = []

        def choose(candidates: list[str]) -> str:
            selections.append(candidates.copy())
            return candidates[0]

        from tools.yt_video_scrape import _scrape_one_queued
        with patch(
            'tools.yt_video_scrape._choose_proxy', side_effect=choose,
        ):
            await _scrape_one_queued(
                'aaa', queue=queue, settings=_mock_settings(),
                proxies=[slow, fast],
                creator_map_backend=_creator_map(),
            )
        self.assertEqual(selections, [[slow, fast], [fast]])
        self.assertEqual(
            mock_scrape.await_args_list[0].kwargs['max_rate_limit_wait'],
            15.0,
        )
        queue.bump_attempts.assert_not_awaited()
        queue.complete.assert_awaited_once_with('aaa')

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_every_proxy_too_slow_counts_as_attempt(
        self, mock_scrape: AsyncMock,
    ) -> None:
        from scrape_exchange.rate_limiter import RateLimitWaitExceeded
        proxies: list[str] = [
            'http://localhost:8080', 'http://scrape.exchange:8080',
        ]
        mock_scrape.side_effect = RateLimitWaitExceeded(
            'player', None, 15.0, 15.0,
        )
        queue: AsyncMock = _queue()
        from tools.yt_video_scrape import _scrape_one_queued
        with patch(
            'tools.yt_video_scrape._choose_proxy',
            side_effect=lambda c: c[0],
        ):
            await _scrape_one_queued(
                'aaa', queue=queue, settings=_mock_settings(),
                proxies=proxies,
                creator_map_backend=_creator_map(),
            )
        # 3 attempts, each after trying every proxy once more.
        self.assertEqual(mock_scrape.await_count, 3 * 3)
        self.assertEqual(queue.bump_attempts.await_count, 3)
        queue.bump_attempts.assert_awaited_with(
            'aaa', last_error='rate_limit_wait',
        )
        queue.mark.assert_awaited_once()
        self.assertEqual(
            queue.mark.await_args.kwargs['state'], VideoState.FAILED,
        )

    async def test_zero_max_wait_disables_cap(self) -> None:
        from tools.yt_video_scrape import _max_rate_limit_wait
        settings: MagicMock = _mock_settings()
        self.assertEqual(_max_rate_limit_wait(settings), 15.0)
        settings.video_proxy_max_wait_seconds = 0
        self.assertIsNone(_max_rate_limit_wait(settings))

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_unknown_reason_marks_failed(
        self, mock_scrape: AsyncMock,
    ) -> None:
        mock_scrape.side_effect = RuntimeError(
            'totally weird error string',
        )
        queue: AsyncMock = _queue()
        from tools.yt_video_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=['http://test-proxy:8080'],
            creator_map_backend=_creator_map(),
        )
        queue.mark.assert_awaited_once()
        kwargs: dict = queue.mark.await_args.kwargs
        self.assertEqual(
            kwargs['state'], VideoState.FAILED,
        )

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_short_circuits_when_uploaded(
        self, mock_scrape: AsyncMock,
    ) -> None:
        queue: AsyncMock = _queue(True)
        # Not forced: the uploaded skip applies.
        queue.consume_force.return_value = False
        from tools.yt_video_scrape import _scrape_one_queued
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=[],
            creator_map_backend=_creator_map(),
        )
        queue.consume_force.assert_awaited_once_with('aaa')
        queue.complete.assert_awaited_once_with('aaa')
        mock_scrape.assert_not_awaited()

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_forced_uploaded_is_scraped(
        self, mock_scrape: AsyncMock,
    ) -> None:
        queue: AsyncMock = _queue(True)
        # Forced: bypass the uploaded skip and scrape anyway.
        queue.consume_force.return_value = True
        from tools.yt_video_scrape import _scrape_one_queued
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=[],
            creator_map_backend=_creator_map(),
        )
        queue.consume_force.assert_awaited_once_with('aaa')
        mock_scrape.assert_awaited_once()
        # Successful scrape still completes the item.
        queue.complete.assert_awaited_once_with('aaa')

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_proceeds_when_not_uploaded(
        self, mock_scrape: AsyncMock,
    ) -> None:
        queue: AsyncMock = _queue()
        from tools.yt_video_scrape import _scrape_one_queued
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=[],
            creator_map_backend=_creator_map(),
        )
        mock_scrape.assert_awaited_once()


    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_backlog_queue_does_no_upload_lookup(
        self, mock_scrape: AsyncMock,
    ) -> None:
        queue, fake = _backlog_queue()
        hit: float = _metric('hit')
        miss: float = _metric('miss')
        from tools.yt_video_scrape import _scrape_one_queued
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=[],
            creator_map_backend=_creator_map(),
        )
        self.assertEqual(
            [call for call in fake.calls if call[0] == 'BACKLOG.STATE'],
            [],
        )
        mock_scrape.assert_awaited_once()
        self.assertEqual(_metric('hit') - hit, 0)
        self.assertEqual(_metric('miss') - miss, 0)

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_backlog_forced_entry_counts_forced(
        self, mock_scrape: AsyncMock,
    ) -> None:
        queue, _ = _backlog_queue([[['aaa', 1]]])
        entries = await queue.pop_entries(1)
        self.assertEqual(entries[0].video_id, 'aaa')
        before: float = _metric('forced')
        from tools.yt_video_scrape import _scrape_one_queued
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=[],
            creator_map_backend=_creator_map(),
        )
        mock_scrape.assert_awaited_once()
        self.assertEqual(_metric('forced') - before, 1)

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_redis_queue_skips_uploaded_video(
        self, mock_scrape: AsyncMock,
    ) -> None:
        queue: AsyncMock = _queue(True)
        queue.consume_force.return_value = False
        before: float = _metric('hit')
        from tools.yt_video_scrape import _scrape_one_queued
        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=[],
            creator_map_backend=_creator_map(),
        )
        queue.complete.assert_awaited_once_with('aaa')
        mock_scrape.assert_not_awaited()
        self.assertEqual(_metric('hit') - before, 1)


if __name__ == '__main__':
    unittest.main()
