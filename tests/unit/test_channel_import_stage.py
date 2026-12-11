'''Unit tests for the channel import stage retry runner.'''

import asyncio
import math
import random
import unittest
from collections.abc import Awaitable, Callable

from redis.exceptions import (
    AuthenticationError,
    BusyLoadingError,
    NoScriptError,
    ResponseError,
)
from redis.exceptions import (
    ConnectionError as RedisConnectionError,
)

from scrape_exchange.channel_import_stage import (
    StageAbandoned,
    StageExhausted,
    StagePolicy,
    is_retryable_stage_error,
    run_stage,
)


class _RecordingPool:
    '''Connection-pool double counting disconnect() calls.'''

    def __init__(self) -> None:
        self.calls: int = 0

    async def disconnect(self) -> None:
        self.calls += 1


class _FakeRedis:
    '''Minimal redis double exposing a recording connection pool.'''

    def __init__(self) -> None:
        self.connection_pool = _RecordingPool()


class _Clock:
    '''Callable fake monotonic clock with a settable time.'''

    def __init__(self) -> None:
        self.now: float = 0.0

    def __call__(self) -> float:
        return self.now


def _failing_attempt(
    error: Exception,
    calls: list[int],
) -> Callable[[], Awaitable[str]]:
    '''An attempt that records the call and raises *error*.'''

    async def attempt() -> str:
        calls.append(1)
        raise error

    return attempt


class RunStageTests(unittest.IsolatedAsyncioTestCase):
    '''Retry, backoff and abandonment semantics of run_stage.'''

    def _policy(
        self,
        attempt_timeout: float,
        retry_window: float,
        backoff_cap: float = 30.0,
    ) -> StagePolicy:
        '''Build a policy with explicit per-test timeouts.'''
        return StagePolicy(
            attempt_timeout=attempt_timeout,
            retry_window=retry_window,
            backoff_base=1.0,
            backoff_cap=backoff_cap,
        )

    async def test_success_first_try(self) -> None:
        '''A first-try success never retries or disconnects.'''
        redis: _FakeRedis = _FakeRedis()
        retries: list[tuple[str, BaseException]] = []

        async def attempt() -> str:
            return 'ok'

        result: str = await run_stage(
            'import',
            attempt,
            redis=redis,  # type: ignore[arg-type]
            policy=self._policy(1.0, 5.0),
            on_retry=lambda stage, error: retries.append((stage, error)),
        )
        self.assertEqual(result, 'ok')
        self.assertEqual(redis.connection_pool.calls, 0)
        self.assertEqual(retries, [])

    async def test_timeout_retried_then_succeeds(self) -> None:
        '''A timed-out attempt is retried after a real backoff.'''
        redis: _FakeRedis = _FakeRedis()
        calls: list[str] = []

        async def attempt() -> str:
            calls.append('call')
            if len(calls) == 1:
                await asyncio.sleep(0.2)
                return 'never'
            return 'ok'

        result: str = await run_stage(
            'import',
            attempt,
            redis=redis,  # type: ignore[arg-type]
            policy=self._policy(0.02, 5.0),
        )
        self.assertEqual(result, 'ok')
        self.assertEqual(len(calls), 2)
        self.assertEqual(redis.connection_pool.calls, 1)

    async def test_disconnect_after_each_failure(self) -> None:
        '''Every failed attempt disconnects the pool exactly once.'''
        redis: _FakeRedis = _FakeRedis()
        clock: _Clock = _Clock()
        calls: list[int] = []

        async def attempt() -> str:
            calls.append(1)
            raise RedisConnectionError('down')

        async def fake_sleep(delay: float) -> None:
            clock.now += delay

        with self.assertRaises(StageExhausted):
            await run_stage(
                'import',
                attempt,
                redis=redis,  # type: ignore[arg-type]
                policy=self._policy(1.0, 3.0),
                sleep=fake_sleep,
                clock=clock,
            )
        self.assertGreaterEqual(len(calls), 2)
        self.assertEqual(redis.connection_pool.calls, len(calls))

    async def test_fatal_error_not_retried(self) -> None:
        '''WRONGTYPE and auth failures re-raise without a retry.'''
        fatal_errors: tuple[Exception, ...] = (
            ResponseError('WRONGTYPE wrong kind'),
            AuthenticationError('bad auth'),
        )
        for error in fatal_errors:
            with self.subTest(error=type(error).__name__):
                redis: _FakeRedis = _FakeRedis()
                calls: list[int] = []

                with self.assertRaises(type(error)):
                    await run_stage(
                        'import',
                        _failing_attempt(error, calls),
                        redis=redis,  # type: ignore[arg-type]
                        policy=self._policy(30.0, 600.0),
                    )
                self.assertEqual(len(calls), 1)
                self.assertEqual(redis.connection_pool.calls, 0)

    async def test_noscript_retried(self) -> None:
        '''A flushed script cache is retried, not treated as fatal.'''
        redis: _FakeRedis = _FakeRedis()
        calls: list[int] = []

        async def attempt() -> str:
            calls.append(1)
            if len(calls) == 1:
                raise NoScriptError('NOSCRIPT')
            return 'ok'

        result: str = await run_stage(
            'import',
            attempt,
            redis=redis,  # type: ignore[arg-type]
            policy=self._policy(1.0, 5.0),
            sleep=_noop_sleep,
        )
        self.assertEqual(result, 'ok')
        self.assertEqual(len(calls), 2)
        self.assertEqual(redis.connection_pool.calls, 1)

    async def test_backoff_capped_and_jittered(self) -> None:
        '''Delays follow the seeded jittered exponential schedule.'''
        redis: _FakeRedis = _FakeRedis()
        clock: _Clock = _Clock()
        delays: list[float] = []
        calls: list[int] = []

        async def attempt() -> str:
            calls.append(1)
            if len(calls) < 8:
                raise RedisConnectionError('down')
            return 'ok'

        async def fake_sleep(delay: float) -> None:
            delays.append(delay)
            clock.now += delay

        result: str = await run_stage(
            'import',
            attempt,
            redis=redis,  # type: ignore[arg-type]
            policy=self._policy(1.0, 10**6, backoff_cap=4.0),
            sleep=fake_sleep,
            clock=clock,
            rng=random.Random(12345),
        )
        self.assertEqual(result, 'ok')
        ref_rng: random.Random = random.Random(12345)
        expected: list[float] = [
            min(4.0, 1.0 * 2**index) * ref_rng.uniform(0.5, 1.0)
            for index in range(7)
        ]
        self.assertEqual(len(delays), len(expected))
        for delay, expected_delay in zip(delays, expected):
            self.assertTrue(
                math.isclose(delay, expected_delay, rel_tol=1e-9)
            )
        for delay in delays:
            self.assertLessEqual(delay, 4.0)
            self.assertGreaterEqual(delay, 0.5)
        self.assertTrue(
            any(
                delay < min(4.0, 2**index)
                for index, delay in enumerate(delays)
            ),
            'jitter is missing from the backoff sequence',
        )

    async def test_exhausts_after_retry_window(self) -> None:
        '''Retries stop once the next delay would exceed the window.'''
        redis: _FakeRedis = _FakeRedis()
        clock: _Clock = _Clock()

        async def attempt() -> str:
            raise RedisConnectionError('down')

        async def fake_sleep(delay: float) -> None:
            clock.now += delay

        with self.assertRaises(StageExhausted) as ctx:
            await run_stage(
                'import',
                attempt,
                redis=redis,  # type: ignore[arg-type]
                policy=self._policy(1.0, 5.0),
                sleep=fake_sleep,
                clock=clock,
            )
        self.assertEqual(ctx.exception.stage, 'import')
        self.assertIsInstance(
            ctx.exception.last_error, RedisConnectionError
        )
        self.assertLessEqual(clock.now, 5.0)

    async def test_survives_loading_longer_than_one_attempt(self) -> None:
        '''Persistent LOADING outlives whole attempt timeouts.'''
        redis: _FakeRedis = _FakeRedis()
        clock: _Clock = _Clock()
        calls: list[int] = []

        async def attempt() -> str:
            calls.append(1)
            clock.now += 30.0
            if len(calls) < 4:
                raise BusyLoadingError('LOADING')
            return 'recovered'

        async def fake_sleep(delay: float) -> None:
            clock.now += delay

        result: str = await run_stage(
            'import',
            attempt,
            redis=redis,  # type: ignore[arg-type]
            policy=self._policy(30.0, 600.0),
            sleep=fake_sleep,
            clock=clock,
        )
        self.assertEqual(result, 'recovered')
        self.assertGreater(clock.now, 90.0)

    async def test_stop_requested_abandons_after_failed_attempt(self) -> None:
        '''A stop request after a failure abandons the stage.'''
        redis: _FakeRedis = _FakeRedis()
        calls: list[int] = []

        async def attempt() -> str:
            calls.append(1)
            raise RedisConnectionError('down')

        with self.assertRaises(StageAbandoned) as ctx:
            await run_stage(
                'import',
                attempt,
                redis=redis,  # type: ignore[arg-type]
                policy=self._policy(1.0, 5.0),
                should_stop=lambda: True,
            )
        self.assertEqual(ctx.exception.stage, 'import')
        self.assertEqual(len(calls), 1)
        self.assertEqual(redis.connection_pool.calls, 1)

    def test_retryable_classification(self) -> None:
        '''Transient errors retry; permanent ones do not.'''
        self.assertTrue(is_retryable_stage_error(TimeoutError()))
        self.assertTrue(is_retryable_stage_error(BusyLoadingError('l')))
        self.assertTrue(is_retryable_stage_error(NoScriptError('n')))
        self.assertTrue(
            is_retryable_stage_error(RedisConnectionError('c'))
        )
        self.assertFalse(
            is_retryable_stage_error(ResponseError('WRONGTYPE x'))
        )
        self.assertFalse(
            is_retryable_stage_error(AuthenticationError('a'))
        )


async def _noop_sleep(delay: float) -> None:
    '''Sleep callback that returns immediately.'''
