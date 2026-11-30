'''
Unit tests for deferring upcoming videos and the defer-path order.

An upcoming premiere or scheduled live stream is pushed into a
delayed Dragonfly sorted set and only then marked UNAVAILABLE, so a
crash at any point leaves the video recoverable. If Dragonfly is
unreachable the video is never marked and its lease expires, which
puts it back in the queue for a later retry.
'''

import unittest

from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis

from redis.exceptions import ConnectionError as RedisConnectionError

from scrape_exchange.video_scrape_queue import VideoState
from scrape_exchange.youtube.upcoming import (
    UPCOMING_COUNT_KEY,
    UPCOMING_KEY,
    UpcomingPolicy,
    clear_upcoming_count,
    defer_upcoming,
    due_ts,
    upcoming_policy_from_settings,
)
from scrape_exchange.youtube.youtube_video_innertube import (
    YouTubeVideoUpcomingError,
)
from tools.yt_video_scrape import (
    VIDEO_QUEUE_OUTCOMES,
    VideoSettings,
    _scrape_one_queued,
)


_POLICY: UpcomingPolicy = UpcomingPolicy(
    rescrape_delay_s=86400,
    unknown_retry_s=604800,
    max_deferrals=5,
    release_interval_s=60,
)


class _RecordingQueue:
    '''A queue double that records mark() calls and the sorted-set
    score at the moment mark() runs.'''

    def __init__(
        self, redis: fakeredis.aioredis.FakeRedis | None = None,
    ) -> None:
        self.calls: list[dict[str, Any]] = []
        self.redis: fakeredis.aioredis.FakeRedis | None = redis

    async def mark(
        self,
        video_id: str,
        *,
        state: VideoState,
        last_error: str | None = None,
        note: str | None = None,
    ) -> None:
        score: Any = None
        if self.redis is not None:
            score = await self.redis.zscore(UPCOMING_KEY, video_id)
        self.calls.append({
            'video_id': video_id,
            'state': state,
            'last_error': last_error,
            'score': score,
            'note': note,
        })


def _fake_redis() -> fakeredis.aioredis.FakeRedis:
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


def _mock_settings() -> MagicMock:
    settings: MagicMock = MagicMock()
    settings.video_transient_max_attempts = 3
    settings.video_transient_backoff_seconds = 0
    settings.video_proxy_max_wait_seconds = 15.0
    settings.video_use_yt_dlp = False
    settings.video_upcoming_rescrape_delay_seconds = 86400
    settings.video_upcoming_unknown_retry_seconds = 604800
    settings.video_upcoming_max_deferrals = 5
    settings.video_upcoming_release_interval_seconds = 60
    return settings


def _outcome_count(outcome: str) -> float:
    return VIDEO_QUEUE_OUTCOMES.labels(outcome=outcome)._value.get()


class TestDueTs(unittest.TestCase):

    def test_due_ts_known(self) -> None:
        self.assertEqual(
            due_ts(1_000_000, 2_000_000.0, _POLICY),
            1_000_000 + 86400,
        )

    def test_due_ts_unknown(self) -> None:
        self.assertEqual(
            due_ts(None, 2_000_000.0, _POLICY),
            2_000_000 + 604800,
        )


class TestDeferUpcoming(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_defer_adds_then_marks(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        queue: _RecordingQueue = _RecordingQueue(redis)
        outcome: str = await defer_upcoming(
            redis, queue, 'aaa', 1_000_000, _POLICY, 2_000_000.0,
        )
        self.assertEqual(outcome, 'upcoming')
        score: Any = await redis.zscore(UPCOMING_KEY, 'aaa')
        self.assertEqual(float(score), 1_000_000 + 86400)
        count: Any = await redis.hget(UPCOMING_COUNT_KEY, 'aaa')
        self.assertEqual(int(count), 1)
        self.assertEqual(len(queue.calls), 1)
        mark: dict[str, Any] = queue.calls[0]
        self.assertEqual(mark['state'], VideoState.UNAVAILABLE)
        self.assertEqual(mark['last_error'], 'upcoming')
        # The score seen inside mark() proves the ZADD came first.
        self.assertEqual(float(mark['score']), 1_000_000 + 86400)

    async def test_defer_gives_up_after_max(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.hset(UPCOMING_COUNT_KEY, 'aaa', 5)
        queue: _RecordingQueue = _RecordingQueue(redis)
        outcome: str = await defer_upcoming(
            redis, queue, 'aaa', 1_000_000, _POLICY, 2_000_000.0,
        )
        self.assertEqual(outcome, 'upcoming_gave_up')
        self.assertIsNone(await redis.hget(UPCOMING_COUNT_KEY, 'aaa'))
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'aaa'))
        self.assertEqual(len(queue.calls), 1)
        self.assertEqual(
            queue.calls[0]['last_error'], 'unavailable',
        )
        self.assertEqual(
            queue.calls[0]['state'], VideoState.UNAVAILABLE,
        )

    async def test_defer_redis_none_does_not_mark(self) -> None:
        queue: _RecordingQueue = _RecordingQueue()
        outcome: str = await defer_upcoming(
            None, queue, 'aaa', 1_000_000, _POLICY, 2_000_000.0,
        )
        self.assertEqual(outcome, 'upcoming_defer_failed')
        self.assertEqual(queue.calls, [])

    async def test_defer_zadd_error_rolls_back_count(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        queue: _RecordingQueue = _RecordingQueue(redis)
        failure: RedisConnectionError = (
            RedisConnectionError('down')
        )
        with patch.object(
            redis, 'zadd', new=AsyncMock(side_effect=failure),
        ):
            outcome: str = await defer_upcoming(
                redis, queue, 'aaa', 1_000_000, _POLICY,
                2_000_000.0,
            )
        self.assertEqual(outcome, 'upcoming_defer_failed')
        self.assertEqual(queue.calls, [])
        self.assertIsNone(await redis.hget(UPCOMING_COUNT_KEY, 'aaa'))
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'aaa'))

    async def test_defer_hincrby_error_does_not_mark(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        queue: _RecordingQueue = _RecordingQueue(redis)
        failure: RedisConnectionError = (
            RedisConnectionError('down')
        )
        with patch.object(
            redis, 'hincrby', new=AsyncMock(side_effect=failure),
        ):
            outcome: str = await defer_upcoming(
                redis, queue, 'aaa', 1_000_000, _POLICY,
                2_000_000.0,
            )
        self.assertEqual(outcome, 'upcoming_defer_failed')
        self.assertEqual(queue.calls, [])
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'aaa'))
        self.assertIsNone(await redis.hget(UPCOMING_COUNT_KEY, 'aaa'))


class TestPolicyFromSettings(unittest.TestCase):

    def test_policy_reads_settings(self) -> None:
        settings: MagicMock = _mock_settings()
        policy: UpcomingPolicy = upcoming_policy_from_settings(settings)
        self.assertEqual(policy.rescrape_delay_s, 86400)
        self.assertEqual(policy.unknown_retry_s, 604800)
        self.assertEqual(policy.max_deferrals, 5)
        self.assertEqual(policy.release_interval_s, 60)
        self.assertEqual(policy.claim_window_s, 600)
        self.assertEqual(policy.batch, 1000)

    def test_settings_defaults(self) -> None:
        settings: VideoSettings = VideoSettings(
            _env_file=None, _cli_parse_args=False,
        )
        self.assertEqual(
            settings.video_upcoming_rescrape_delay_seconds, 86400,
        )
        self.assertEqual(
            settings.video_upcoming_unknown_retry_seconds, 604800,
        )
        self.assertEqual(settings.video_upcoming_max_deferrals, 5)
        self.assertEqual(
            settings.video_upcoming_release_interval_seconds, 60,
        )


class TestClearUpcomingCount(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_clear_removes_field(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.hset(UPCOMING_COUNT_KEY, 'aaa', 2)
        await clear_upcoming_count(redis, 'aaa')
        self.assertIsNone(await redis.hget(UPCOMING_COUNT_KEY, 'aaa'))

    async def test_clear_swallows_redis_error(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        failure: RedisConnectionError = (
            RedisConnectionError('down')
        )
        with patch.object(
            redis, 'hdel', new=AsyncMock(side_effect=failure),
        ):
            await clear_upcoming_count(redis, 'aaa')

    async def test_clear_none_is_a_noop(self) -> None:
        await clear_upcoming_count(None, 'aaa')


class TestScrapeOneQueuedUpcoming(
    unittest.IsolatedAsyncioTestCase,
):

    @patch(
        'tools.yt_video_scrape.defer_upcoming',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_scrape_one_queued_upcoming_calls_defer(
        self,
        mock_scrape: AsyncMock,
        mock_defer: AsyncMock,
    ) -> None:
        mock_scrape.side_effect = YouTubeVideoUpcomingError('aaa', 1234)
        mock_defer.return_value = 'upcoming'
        queue: AsyncMock = AsyncMock()
        queue.consume_force.return_value = False
        queue.uploaded_many.side_effect = (
            lambda ids: {video_id: False for video_id in ids}
        )
        settings: MagicMock = _mock_settings()
        before: float = _outcome_count('upcoming')

        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=settings,
            proxies=[],
            creator_map_backend=MagicMock(),
            redis=None,
            upcoming_policy=_POLICY,
        )

        mock_defer.assert_awaited_once()
        call_args: tuple[Any, ...] = mock_defer.await_args.args
        self.assertEqual(call_args[2], 'aaa')
        self.assertEqual(call_args[3], 1234)
        self.assertEqual(call_args[4], _POLICY)
        self.assertEqual(_outcome_count('upcoming') - before, 1)
        queue.mark.assert_not_awaited()
        queue.bump_attempts.assert_not_awaited()
        queue.complete.assert_not_awaited()

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_complete_clears_upcoming_count(
        self, mock_scrape: AsyncMock,
    ) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.hset(UPCOMING_COUNT_KEY, 'aaa', 2)
        queue: AsyncMock = AsyncMock()
        queue.consume_force.return_value = False
        queue.uploaded_many.side_effect = (
            lambda ids: {video_id: False for video_id in ids}
        )
        mock_scrape.return_value = None

        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=[],
            creator_map_backend=MagicMock(),
            redis=redis,
            upcoming_policy=_POLICY,
        )

        queue.complete.assert_awaited_once_with('aaa')
        self.assertIsNone(await redis.hget(UPCOMING_COUNT_KEY, 'aaa'))

    @patch(
        'tools.yt_video_scrape._scrape_to_disk',
        new_callable=AsyncMock,
    )
    async def test_already_uploaded_clears_upcoming_count(
        self, mock_scrape: AsyncMock,
    ) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.hset(UPCOMING_COUNT_KEY, 'aaa', 2)
        queue: AsyncMock = AsyncMock()
        queue.consume_force.return_value = False
        queue.uploaded_many.side_effect = (
            lambda ids: {video_id: True for video_id in ids}
        )

        await _scrape_one_queued(
            'aaa',
            queue=queue,
            settings=_mock_settings(),
            proxies=[],
            creator_map_backend=MagicMock(),
            redis=redis,
            upcoming_policy=_POLICY,
        )

        mock_scrape.assert_not_awaited()
        queue.complete.assert_awaited_once_with('aaa')
        self.assertIsNone(await redis.hget(UPCOMING_COUNT_KEY, 'aaa'))


if __name__ == '__main__':
    unittest.main()
