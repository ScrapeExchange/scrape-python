'''
Unit tests for releasing due upcoming videos into the priority lane.

The release loop claims due members of the delayed sorted set with
one atomic Lua script, then reconciles each claimed video with the
queue. A transport error mid-release must leave the member claimed
for the claim window, never unclaimed and never lost.
'''

import asyncio
import unittest
from typing import Any
from unittest.mock import AsyncMock, patch

import fakeredis
import fakeredis.aioredis
from redis.exceptions import ConnectionError as RedisConnectionError

from scrape_exchange.youtube.upcoming import (
    CLAIM_LUA,
    UPCOMING_COUNT_KEY,
    UPCOMING_KEY,
    ReleaseStats,
    UpcomingPolicy,
    release_due,
    release_loop,
)

_POLICY: UpcomingPolicy = UpcomingPolicy(
    rescrape_delay_s=86400,
    unknown_retry_s=604800,
    max_deferrals=5,
    release_interval_s=60,
)

_NOW: float = 2_000_000.0


def _fake_redis() -> fakeredis.aioredis.FakeRedis:
    return fakeredis.aioredis.FakeRedis(decode_responses=True)


class _ScriptedQueue:
    '''A queue double with scripted state names and unmark results.'''

    def __init__(
        self,
        states: dict[str, str | None],
        *,
        unmark_result: bool = True,
        unmark_error: Exception | None = None,
    ) -> None:
        self.states: dict[str, str | None] = states
        self.unmark_result: bool = unmark_result
        self.unmark_error: Exception | None = unmark_error
        self.unmark_calls: list[dict[str, Any]] = []
        self.state_batches: list[list[str]] = []

    async def get_state_names(
        self, video_ids: list[str],
    ) -> dict[str, str | None]:
        ids: list[str] = list(video_ids)
        self.state_batches.append(ids)
        return {video_id: self.states.get(video_id) for video_id in ids}

    async def unmark(
        self, video_id: str, *, priority: bool = False,
    ) -> bool:
        self.unmark_calls.append({
            'video_id': video_id,
            'priority': priority,
        })
        if self.unmark_error is not None:
            raise self.unmark_error
        return self.unmark_result


async def _claim(
    redis: fakeredis.aioredis.FakeRedis,
    now: float,
    claim_until: float,
    limit: int = 1000,
) -> list[str]:
    result: list[str] = await redis.eval(
        CLAIM_LUA,
        1,
        UPCOMING_KEY,
        str(now),
        str(claim_until),
        str(limit),
    )
    return result


class TestClaimScript(unittest.IsolatedAsyncioTestCase):

    async def test_claim_only_due_members(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(
            UPCOMING_KEY, {'due': _NOW - 1, 'later': _NOW + 100},
        )

        claimed: list[str] = await _claim(redis, _NOW, _NOW + 600)

        self.assertEqual(claimed, ['due'])
        due_score: Any = await redis.zscore(UPCOMING_KEY, 'due')
        later_score: Any = await redis.zscore(UPCOMING_KEY, 'later')
        self.assertEqual(float(due_score), _NOW + 600)
        self.assertEqual(float(later_score), _NOW + 100)

    async def test_claim_script_is_single_step(self) -> None:
        server: fakeredis.FakeServer = fakeredis.FakeServer()
        writer: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(
                server=server, decode_responses=True,
            )
        )
        first: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(
                server=server, decode_responses=True,
            )
        )
        second: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(
                server=server, decode_responses=True,
            )
        )
        members: dict[str, float] = {
            f'v{i}': _NOW - 1 for i in range(10)
        }
        await writer.zadd(UPCOMING_KEY, members)

        results: list[list[str]] = await asyncio.gather(
            _claim(first, _NOW, _NOW + 600),
            _claim(second, _NOW, _NOW + 600),
        )
        left: list[str] = results[0]
        right: list[str] = results[1]

        self.assertEqual(set(left).intersection(right), set())
        self.assertEqual(set(left) | set(right), set(members))
        for video_id in members:
            score: Any = await writer.zscore(UPCOMING_KEY, video_id)
            self.assertEqual(float(score), _NOW + 600)


class TestReleaseDue(unittest.IsolatedAsyncioTestCase):

    async def test_release_unavailable_requeues_and_removes(
        self,
    ) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(UPCOMING_KEY, {'aaa': _NOW - 1})
        queue = _ScriptedQueue({'aaa': 'unavailable'})

        stats: ReleaseStats = await release_due(
            redis, queue, _POLICY, _NOW,
        )

        self.assertEqual(stats.released, 1)
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'aaa'))
        self.assertEqual(
            queue.unmark_calls,
            [{'video_id': 'aaa', 'priority': True}],
        )

    async def test_release_unmark_false_removes(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(UPCOMING_KEY, {'aaa': _NOW - 1})
        queue = _ScriptedQueue(
            {'aaa': 'unavailable'}, unmark_result=False,
        )

        stats: ReleaseStats = await release_due(
            redis, queue, _POLICY, _NOW,
        )

        self.assertEqual(stats.already_queued, 1)
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'aaa'))

    async def test_release_queued_state_removes_without_unmark(
        self,
    ) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(UPCOMING_KEY, {'aaa': _NOW - 1})
        queue = _ScriptedQueue({'aaa': 'queued'})

        stats: ReleaseStats = await release_due(
            redis, queue, _POLICY, _NOW,
        )

        self.assertEqual(stats.already_queued, 1)
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'aaa'))
        self.assertEqual(queue.unmark_calls, [])

    async def test_release_uploaded_removes_and_clears_count(
        self,
    ) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(
            UPCOMING_KEY, {'aaa': _NOW - 1, 'bbb': _NOW - 1},
        )
        await redis.hset(
            UPCOMING_COUNT_KEY, mapping={'aaa': 2, 'bbb': 3},
        )
        queue = _ScriptedQueue({'aaa': 'uploaded', 'bbb': 'scraped'})

        stats: ReleaseStats = await release_due(
            redis, queue, _POLICY, _NOW,
        )

        self.assertEqual(stats.done, 2)
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'aaa'))
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'bbb'))
        self.assertIsNone(await redis.hget(UPCOMING_COUNT_KEY, 'aaa'))
        self.assertIsNone(await redis.hget(UPCOMING_COUNT_KEY, 'bbb'))
        self.assertEqual(queue.unmark_calls, [])

    async def test_release_failed_state_requeues(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(UPCOMING_KEY, {'aaa': _NOW - 1})
        queue = _ScriptedQueue({'aaa': 'failed'})

        stats: ReleaseStats = await release_due(
            redis, queue, _POLICY, _NOW,
        )

        self.assertEqual(stats.released, 1)
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'aaa'))
        self.assertEqual(
            queue.unmark_calls,
            [{'video_id': 'aaa', 'priority': True}],
        )

    async def test_release_unknown_state_removes(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(UPCOMING_KEY, {'aaa': _NOW - 1})
        queue = _ScriptedQueue({'aaa': None})

        stats: ReleaseStats = await release_due(
            redis, queue, _POLICY, _NOW,
        )

        self.assertEqual(stats.unknown, 1)
        self.assertIsNone(await redis.zscore(UPCOMING_KEY, 'aaa'))
        self.assertEqual(queue.unmark_calls, [])

    async def test_release_transport_error_keeps_claim(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(UPCOMING_KEY, {'aaa': _NOW - 1})
        failure: RedisConnectionError = RedisConnectionError('down')
        queue = _ScriptedQueue(
            {'aaa': 'unavailable'}, unmark_error=failure,
        )

        stats: ReleaseStats = await release_due(
            redis, queue, _POLICY, _NOW,
        )

        self.assertEqual(stats.errors, 1)
        score: Any = await redis.zscore(UPCOMING_KEY, 'aaa')
        self.assertEqual(float(score), _NOW + 600)

        again: ReleaseStats = await release_due(
            redis, queue, _POLICY, _NOW + 601,
        )

        self.assertEqual(again.errors, 1)
        self.assertEqual(
            queue.state_batches,
            [['aaa'], ['aaa']],
        )

    async def test_release_due_uses_claim_script(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(UPCOMING_KEY, {'aaa': _NOW - 1})
        queue = _ScriptedQueue({'aaa': 'queued'})
        no_range: AsyncMock = AsyncMock()
        calls: list[tuple[Any, ...]] = []
        original_eval: Any = redis.eval

        async def recording_eval(*args: Any) -> Any:
            calls.append(args)
            return await original_eval(*args)

        with patch.object(
            redis, 'eval', new=recording_eval,
        ), patch.object(
            redis, 'zrangebyscore', new=no_range,
        ):
            await release_due(redis, queue, _POLICY, _NOW)

        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0], CLAIM_LUA)
        self.assertEqual(calls[0][1], 1)
        self.assertEqual(calls[0][2], UPCOMING_KEY)
        no_range.assert_not_awaited()


class TestReleaseLoop(unittest.IsolatedAsyncioTestCase):

    async def test_release_loop_survives_and_cancels(self) -> None:
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        queue = _ScriptedQueue({})
        failure: RedisConnectionError = RedisConnectionError('down')
        calls: list[int] = []

        async def flaky_release_due(*args: Any) -> ReleaseStats:
            calls.append(len(calls))
            if len(calls) == 1:
                raise failure
            raise asyncio.CancelledError()

        with patch(
            'scrape_exchange.youtube.upcoming.release_due',
            new=flaky_release_due,
        ), patch(
            'scrape_exchange.youtube.upcoming.asyncio.sleep',
            new=AsyncMock(),
        ), self.assertRaises(asyncio.CancelledError):
            await release_loop(redis, queue, _POLICY)

        self.assertEqual(len(calls), 2)


class TestReleaseMetrics(unittest.IsolatedAsyncioTestCase):
    '''The release metrics live in the library, so the scraper running
    as ``__main__`` never has to be imported a second time.'''

    async def test_release_publishes_metrics(self) -> None:
        from scrape_exchange.scraper_metrics import (
            METRIC_VIDEO_UPCOMING_CLAIM_LAG,
            METRIC_VIDEO_UPCOMING_DEFERRED,
            METRIC_VIDEO_UPCOMING_RELEASED,
        )
        redis: fakeredis.aioredis.FakeRedis = _fake_redis()
        await redis.zadd(UPCOMING_KEY, {
            'due': _NOW - 1, 'later1': _NOW + 100,
            'later2': _NOW + 200,
        })
        queue: _ScriptedQueue = _ScriptedQueue({'due': 'queued'})
        before: float = METRIC_VIDEO_UPCOMING_RELEASED.labels(
            result='already_queued',
        )._value.get()

        await release_due(redis, queue, _POLICY, _NOW)

        self.assertEqual(
            METRIC_VIDEO_UPCOMING_DEFERRED._value.get(), 2,
        )
        self.assertEqual(
            METRIC_VIDEO_UPCOMING_RELEASED.labels(
                result='already_queued',
            )._value.get(),
            before + 1,
        )
        self.assertEqual(
            METRIC_VIDEO_UPCOMING_CLAIM_LAG._value.get(), 0.0,
        )

    def test_upcoming_does_not_import_the_scraper_tool(self) -> None:
        '''Importing ``tools.yt_video_scrape`` from the library would
        load a second copy of the running script and register its
        Prometheus metrics twice.'''
        import subprocess
        import sys
        code: str = (
            'import asyncio, sys\n'
            'import fakeredis.aioredis\n'
            'from scrape_exchange.youtube import upcoming as u\n'
            'r = fakeredis.aioredis.FakeRedis(decode_responses=True)\n'
            'asyncio.run(u._publish_release_metrics(\n'
            '    r, u.ReleaseStats(released=1), 0.0))\n'
            "assert 'tools.yt_video_scrape' not in sys.modules\n"
        )
        result: subprocess.CompletedProcess[str] = subprocess.run(
            [sys.executable, '-c', code],
            capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
