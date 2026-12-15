'''Unit tests for the channel scraper lease heartbeat and back-off.'''

import asyncio
import time
import unittest
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.backlog_channel_queue import (
    ChannelServerUnavailable,
    ChannelStoreFull,
)

from tools import yt_channel_scrape as scraper

CHANNEL_ID: str = 'UC1'


def _queue() -> MagicMock:
    queue: MagicMock = MagicMock()
    queue.touch = AsyncMock(return_value=True)
    queue.pop_scheduled = AsyncMock(return_value=[])
    queue.requeue_interrupted = AsyncMock(return_value=True)
    queue.update_tier = AsyncMock(return_value=True)
    queue.mark_soft_unavailable = AsyncMock()
    return queue


def _settings() -> Any:
    settings: Any = MagicMock()
    settings.channel_queue_idle_poll_seconds = 0.01
    settings.youtube_rescrape_min_subscribers = 0
    settings.youtube_rescrape_unknown_retry_seconds = 900
    return settings


class LeaseHeartbeatTest(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        patcher = patch.object(scraper, 'Watchdog')
        self.watchdog = patcher.start()
        self.watchdog.get.return_value = MagicMock()
        self.addCleanup(patcher.stop)

    async def test_touch_every_300s_during_listing(self) -> None:
        self.assertEqual(scraper.LEASE_HEARTBEAT_SECONDS, 300.0)
        queue = _queue()
        delays: list[float] = []
        real_sleep = asyncio.sleep

        async def fake_sleep(delay: float) -> None:
            delays.append(delay)
            await real_sleep(0.02)

        async def listing() -> None:
            await real_sleep(0.12)

        with patch.object(scraper.asyncio, 'sleep', fake_sleep):
            async with scraper._lease_heartbeat(
                queue, CHANNEL_ID, interval=0.02,
            ):
                await listing()

        self.assertGreaterEqual(queue.touch.await_count, 2)
        self.assertTrue(all(delay == 0.02 for delay in delays))
        queue.touch.assert_awaited_with(CHANNEL_ID)

    async def test_heartbeat_stops_when_the_listing_ends(self) -> None:
        queue = _queue()

        async def instant() -> None:
            return None

        async with scraper._lease_heartbeat(
            queue, CHANNEL_ID, interval=0.01,
        ):
            await instant()
        count: int = queue.touch.await_count
        await asyncio.sleep(0.05)
        self.assertEqual(queue.touch.await_count, count)


class StoreFullBackoffTest(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        patcher = patch.object(scraper, 'Watchdog')
        self.watchdog = patcher.start()
        self.watchdog.get.return_value = MagicMock()
        self.addCleanup(patcher.stop)

    async def test_store_full_backs_off(self) -> None:
        queue = _queue()
        queue.pop_scheduled.side_effect = ChannelStoreFull(2.5)
        shutdown: asyncio.Event = asyncio.Event()
        delays: list[float] = []

        async def fake_sleep(delay: float) -> None:
            delays.append(delay)
            shutdown.set()

        outcome: MagicMock = MagicMock()
        sleep_gauge: MagicMock = MagicMock()
        with (
            patch.object(scraper.asyncio, 'sleep', fake_sleep),
            patch.object(scraper, 'CHANNEL_SCRAPE_OUTCOMES', outcome),
            patch.object(scraper, 'METRIC_WORKER_SLEEP_SECONDS',
                         sleep_gauge),
        ):
            await scraper._scrape_scheduled_worker(
                worker_index=0,
                queue=queue,
                settings=_settings(),
                fm=MagicMock(),
                creator_map_backend=AsyncMock(),
                http_client=MagicMock(),
                shutdown_event=shutdown,
                active_started_at={},
                record_completed=MagicMock(),
            )

        self.assertEqual(delays, [2.5])
        sleep_gauge.labels.assert_called_with(
            platform='youtube', scraper='channel_scraper',
            worker_id='0',
        )
        set_calls: list[Any] = [
            call.args[0] for call in sleep_gauge.labels().set.call_args_list
        ]
        self.assertIn(2.5, set_calls)
        self.assertEqual(set_calls[-1], 0)
        outcome.labels.assert_any_call(outcome='store_full')

    async def test_completion_retried_on_store_full_up_to_one_hour(
        self,
    ) -> None:
        queue = _queue()
        queue.update_tier.side_effect = ChannelStoreFull(600.0)
        delays: list[float] = []
        clock: list[float] = [1000.0]

        async def fake_sleep(delay: float) -> None:
            delays.append(delay)
            clock[0] += delay

        outcome: MagicMock = MagicMock()
        with (
            patch.object(scraper.asyncio, 'sleep', fake_sleep),
            patch.object(scraper.time, 'monotonic',
                         lambda: clock[0]),
            patch.object(scraper, 'CHANNEL_SCRAPE_OUTCOMES', outcome),
        ):
            committed, abandoned = await scraper._complete_scrape(
                queue, CHANNEL_ID, worker_index=0,
                sub_count=10, now=time.time(), progress=None,
            )

        self.assertTrue(abandoned)
        self.assertIsNone(committed)
        self.assertEqual(delays, [600.0] * 6)
        self.assertEqual(queue.update_tier.await_count, 7)
        outcome.labels.assert_any_call(outcome='store_full')

    async def test_completion_not_retried_on_disconnect(self) -> None:
        queue = _queue()
        queue.update_tier.side_effect = ChannelServerUnavailable(
            'connection reset',
        )
        delays: list[float] = []
        outcome: MagicMock = MagicMock()

        async def fake_sleep(delay: float) -> None:
            delays.append(delay)

        with (
            patch.object(scraper.asyncio, 'sleep', fake_sleep),
            patch.object(scraper, 'CHANNEL_SCRAPE_OUTCOMES', outcome),
        ):
            committed, abandoned = await scraper._complete_scrape(
                queue, CHANNEL_ID, worker_index=0,
                sub_count=10, now=time.time(), progress=None,
            )

        self.assertTrue(abandoned)
        self.assertIsNone(committed)
        self.assertEqual(delays, [])
        self.assertEqual(queue.update_tier.await_count, 1)
        outcome.labels.assert_any_call(outcome='server_unavailable')

    async def test_worker_continues_when_recording_failure_fails(self) -> None:
        queue: MagicMock = _queue()
        next_channel_id: str = 'UC2'
        queue.pop_scheduled.side_effect = [[CHANNEL_ID], [next_channel_id]]
        queue.mark_soft_unavailable.side_effect = ChannelServerUnavailable(
            'connection reset',
        )
        shutdown: asyncio.Event = asyncio.Event()
        active: dict[str, float] = {}
        completed: MagicMock = MagicMock()

        async def scrape_one(channel_id: str, **kwargs: Any) -> None:
            if channel_id == CHANNEL_ID:
                raise ConnectionError('video backlog unavailable')
            shutdown.set()

        with (
            patch.object(scraper, '_scrape_one_queued', side_effect=scrape_one)
            as scrape,
            self.assertLogs(level='WARNING'),
        ):
            await scraper._scrape_scheduled_worker(
                worker_index=0,
                queue=queue,
                settings=_settings(),
                fm=MagicMock(),
                creator_map_backend=AsyncMock(),
                http_client=MagicMock(),
                shutdown_event=shutdown,
                active_started_at=active,
                record_completed=completed,
            )

        queue.mark_soft_unavailable.assert_awaited_once_with(
            CHANNEL_ID, last_error='video backlog unavailable',
        )
        self.assertEqual(scrape.await_count, 2)
        self.assertEqual(scrape.await_args.args, (next_channel_id,))
        self.assertEqual(completed.call_count, 2)
        self.assertEqual(active, {})


class ShutdownRequeueTest(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        patcher = patch.object(scraper, 'Watchdog')
        self.watchdog = patcher.start()
        self.watchdog.get.return_value = MagicMock()
        self.addCleanup(patcher.stop)

    async def test_shutdown_requeues_interrupted(self) -> None:
        started: asyncio.Event = asyncio.Event()

        async def scrape_one(channel_id: str, **kwargs: Any) -> None:
            started.set()
            await asyncio.Event().wait()

        queue = _queue()
        queue.pop_scheduled.return_value = [CHANNEL_ID]
        with patch.object(
            scraper, '_scrape_one_queued', side_effect=scrape_one,
        ):
            task: asyncio.Task[None] = asyncio.create_task(
                scraper._scrape_scheduled_worker(
                    worker_index=0,
                    queue=queue,
                    settings=_settings(),
                    fm=MagicMock(),
                    creator_map_backend=AsyncMock(),
                    http_client=MagicMock(),
                    shutdown_event=asyncio.Event(),
                    active_started_at={},
                    record_completed=MagicMock(),
                ),
            )
            await started.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        queue.requeue_interrupted.assert_awaited_once()
        self.assertEqual(
            queue.requeue_interrupted.await_args.args, (CHANNEL_ID,),
        )
        queue.mark_soft_unavailable.assert_not_awaited()
