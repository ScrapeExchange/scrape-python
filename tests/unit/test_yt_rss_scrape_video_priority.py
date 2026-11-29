'''Tests for the RSS scraper's video scrape request handoff.'''

import importlib.util
import os
import sys
import unittest
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock


def _load_yt_rss_scrape() -> ModuleType:
    for _key in ('yt_rss_scrape', 'tools.yt_rss_scrape'):
        cached: ModuleType | None = sys.modules.get(_key)
        if cached is not None:
            return cached
    tool_path: Path = (
        Path(__file__).resolve().parents[2]
        / 'tools'
        / 'yt_rss_scrape.py'
    )
    spec = importlib.util.spec_from_file_location(
        'yt_rss_scrape',
        tool_path,
    )
    module: ModuleType = (
        importlib.util.module_from_spec(spec)
    )
    sys.modules['yt_rss_scrape'] = module
    sys.modules['tools.yt_rss_scrape'] = module
    spec.loader.exec_module(module)
    return module


class TestQueueVideoForScrape(
    unittest.IsolatedAsyncioTestCase,
):
    '''``_queue_video_for_scrape`` enqueues the video id onto the
    Redis-backed video scrape queue.'''

    async def asyncSetUp(self) -> None:
        self.module: ModuleType = _load_yt_rss_scrape()
        os.environ.pop('RSS_PRIORITY_ENQUEUE', None)

    def _video(self, video_id: str) -> mock.MagicMock:
        v: mock.AsyncMock = mock.AsyncMock()
        v.video_id = video_id
        v.from_innertube = mock.AsyncMock()
        v.to_file = mock.AsyncMock()
        return v

    def _queue(self) -> mock.AsyncMock:
        q: mock.AsyncMock = mock.AsyncMock()
        q.enqueue = mock.AsyncMock()
        return q

    async def test_enqueues_video_id_with_rss_source(
        self,
    ) -> None:
        video = self._video('vid_a')
        queue: mock.AsyncMock = self._queue()
        result: str | None = (
            await self.module._queue_video_for_scrape(
                video,
                channel_handle='hh',
                video_queue=queue,
            )
        )
        self.assertEqual(result, 'vid_a')
        queue.enqueue.assert_awaited_once_with(
            'vid_a',
            source='rss',
            channel_id=None,
            channel_handle='hh',
            channel_url=None,
            channel_is_verified=None,
            priority=False,
        )
        video.from_innertube.assert_not_awaited()
        video.to_file.assert_not_awaited()

    async def test_returns_none_when_enqueue_raises(
        self,
    ) -> None:
        video = self._video('vid_b')
        queue: mock.AsyncMock = self._queue()
        queue.enqueue.side_effect = RuntimeError('redis down')
        result: str | None = (
            await self.module._queue_video_for_scrape(
                video,
                channel_handle='hh',
                video_queue=queue,
            )
        )
        self.assertIsNone(result)
        queue.enqueue.assert_awaited_once()
        video.from_innertube.assert_not_awaited()
        video.to_file.assert_not_awaited()

    def _new_count(self) -> float:
        return self.module.METRIC_SCRAPE_QUEUE_ENQUEUES.labels(
            platform='youtube', scraper='rss_scraper',
            entity='video', source='rss',
        )._value.get()

    async def test_counts_newly_queued_video(self) -> None:
        queue: mock.AsyncMock = self._queue()
        queue.enqueue.return_value = True
        before: float = self._new_count()
        await self.module._queue_video_for_scrape(
            self._video('vid_c'), channel_handle='hh',
            video_queue=queue,
        )
        self.assertEqual(self._new_count(), before + 1)

    async def test_does_not_count_known_video(self) -> None:
        queue: mock.AsyncMock = self._queue()
        queue.enqueue.return_value = False
        before: float = self._new_count()
        result: str | None = (
            await self.module._queue_video_for_scrape(
                self._video('vid_d'), channel_handle='hh',
                video_queue=queue,
            )
        )
        self.assertEqual(result, 'vid_d')
        self.assertEqual(self._new_count(), before)

    async def test_does_not_count_failed_enqueue(self) -> None:
        queue: mock.AsyncMock = self._queue()
        queue.enqueue.side_effect = RuntimeError('backlog down')
        before: float = self._new_count()
        await self.module._queue_video_for_scrape(
            self._video('vid_e'), channel_handle='hh',
            video_queue=queue,
        )
        self.assertEqual(self._new_count(), before)

    def _settings(self) -> Any:
        return self.module.RssSettings(
            _env_file=None, _cli_parse_args=[],
        )

    async def test_rss_enqueue_passes_priority_true(self) -> None:
        settings: Any = self._settings()
        self.assertTrue(settings.rss_priority_enqueue)
        queue: mock.AsyncMock = self._queue()
        await self.module._queue_video_for_scrape(
            self._video('vid_p'), channel_handle='hh',
            video_queue=queue,
            priority=settings.rss_priority_enqueue,
        )
        kwargs: dict[str, object] = queue.enqueue.await_args.kwargs
        self.assertIs(kwargs['priority'], True)

    async def test_rss_enqueue_priority_disabled(self) -> None:
        os.environ['RSS_PRIORITY_ENQUEUE'] = 'false'
        try:
            settings: Any = self._settings()
        finally:
            os.environ.pop('RSS_PRIORITY_ENQUEUE', None)
        self.assertFalse(settings.rss_priority_enqueue)
        queue: mock.AsyncMock = self._queue()
        await self.module._queue_video_for_scrape(
            self._video('vid_q'), channel_handle='hh',
            video_queue=queue,
            priority=settings.rss_priority_enqueue,
        )
        kwargs: dict[str, object] = queue.enqueue.await_args.kwargs
        self.assertIs(kwargs['priority'], False)


if __name__ == '__main__':
    unittest.main()
