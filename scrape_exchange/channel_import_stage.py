'''Retry runner for one stage of the channel import.

Each stage attempt runs under a timeout; retryable failures are
retried with exponential backoff and jitter across a retry window,
and the pool is disconnected after every failure because a
timed-out pipeline can leave unread replies on its connection.
'''

import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import redis.asyncio as aioredis
from redis.exceptions import BusyLoadingError, NoScriptError

from scrape_exchange.redis_client import (
    is_redis_busy_script_error,
    is_redis_connection_error,
)


@dataclass(frozen=True)
class StagePolicy:
    '''Timeouts and backoff for one stage of the import.'''

    attempt_timeout: float
    retry_window: float
    backoff_base: float = 1.0
    backoff_cap: float = 30.0


class StageAbandoned(Exception):
    '''Raised when a stop request arrives after a failed attempt.'''

    def __init__(self, stage: str) -> None:
        super().__init__(f'stage {stage!r} abandoned on stop request')
        self.stage: str = stage


class StageExhausted(Exception):
    '''Raised when the retry window is used up.'''

    def __init__(self, stage: str, last_error: BaseException) -> None:
        super().__init__(
            f'stage {stage!r} exhausted its retry window: {last_error!r}'
        )
        self.stage: str = stage
        self.last_error: BaseException = last_error


def is_retryable_stage_error(error: BaseException) -> bool:
    '''True for failures a retry can plausibly clear.

    Timeouts, connection drops, LOADING, a busy Lua script and a
    flushed script cache are transient; a WRONGTYPE reply or an
    authentication failure is not, so it is re-raised at once.
    '''
    if isinstance(error, asyncio.TimeoutError):
        return True
    if isinstance(error, BusyLoadingError):
        return True
    if isinstance(error, NoScriptError):
        return True
    if is_redis_connection_error(error):
        return True
    return is_redis_busy_script_error(error)


async def run_stage[T](
    stage: str,
    attempt: Callable[[], Awaitable[T]],
    *,
    redis: aioredis.Redis | None,
    policy: StagePolicy,
    on_retry: Callable[[str, BaseException], None] | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    clock: Callable[[], float] = time.monotonic,
    rng: random.Random | None = None,
    should_stop: Callable[[], bool] = lambda: False,
) -> T:
    '''Run one stage with a per-attempt timeout and jittered retries.

    ``redis`` may be None for a backend with no Redis pool of its
    own; the pool is then left alone.

    Retryable failures disconnect the pool before the backoff sleep,
    because a timed-out pipeline may still have replies queued on its
    connection. A stop request after a failure raises StageAbandoned
    instead of retrying, so a caught Ctrl-C gives up a stalled batch
    after at most one attempt timeout.
    '''
    random_source: random.Random = rng or random.Random()
    started: float = clock()
    failures: int = 0
    while True:
        try:
            return await asyncio.wait_for(
                attempt(), timeout=policy.attempt_timeout,
            )
        except asyncio.CancelledError:
            if redis is not None:
                await redis.connection_pool.disconnect()
            raise
        except Exception as error:
            if not is_retryable_stage_error(error):
                raise
            if redis is not None:
                await redis.connection_pool.disconnect()
            if should_stop():
                raise StageAbandoned(stage) from error
            if on_retry is not None:
                on_retry(stage, error)
            delay: float = min(
                policy.backoff_cap,
                policy.backoff_base * 2 ** failures,
            ) * random_source.uniform(0.5, 1.0)
            if clock() - started + delay > policy.retry_window:
                raise StageExhausted(stage, error) from error
            await sleep(delay)
            failures += 1
