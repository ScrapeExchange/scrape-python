'''Benchmark the sequential and batched channel import paths.

Runs only against ``redis://localhost:6379/1`` and refuses any other
DSN: it deletes every ``youtube:channel:*`` key and every inventory
key of that database before each scenario.

Usage::

    PYTHONPATH=. uv run python \
        tests/integration/channel_import_benchmark.py
    PYTHONPATH=. uv run python \
        tests/integration/channel_import_benchmark.py \
        --records 100000 --rss-pair

``PYTHONPATH=.`` is required: run by path, Python puts the script's
own directory first and would import the installed ``scrape_exchange``
instead of this worktree. The ``tests/integration`` package refuses to
import without ``RUN_INTEGRATION=1``, so the module form
(``-m tests.integration...``) needs that variable set.

This is a script, not a test module: it defines no ``Test*`` class,
so ``unittest discover`` does not collect it.
'''

import argparse
import asyncio
import os
import resource
import sys
import tempfile
import time
from argparse import Namespace
from collections.abc import Iterable, Iterator
from typing import Any

import redis.asyncio as aioredis

from scrape_exchange.channel_import_runner import (
    ImportOptions,
    StopFlag,
    run_id_import,
)
from scrape_exchange.channel_import_stage import StagePolicy
from scrape_exchange.channel_scrape_queue import (
    INVENTORY_KEYS,
    ChannelScrapeQueueSettings,
    RedisChannelScrapeQueue,
)
from tools.yt_channel_queue import cmd_add

ALLOWED_DSN: str = 'redis://localhost:6379/1'
_DSN_VAR: str = 'CHANNEL_IMPORT_BENCH_DSN'
_SCENARIOS: tuple[str, ...] = ('all_new', 'all_known', 'half')
_TIER0: str = 'youtube:channel:queue:scheduled:0'


def _dsn() -> str:
    '''The benchmark DSN; anything but the local db 1 is refused.'''
    dsn: str = os.environ.get(_DSN_VAR, ALLOWED_DSN)
    if dsn != ALLOWED_DSN:
        sys.stderr.write(
            f'refusing DSN {dsn!r}: this script deletes keys and only '
            f'runs against {ALLOWED_DSN}\n'
        )
        raise SystemExit(2)
    return dsn


def _iter_ids(count: int) -> Iterator[str]:
    '''*count* distinct 24-character channel IDs, one at a time.'''
    n: int
    for n in range(count):
        yield f'UC{n:022d}'


def _ids(count: int) -> list[str]:
    '''*count* distinct 24-character channel IDs.'''
    return list(_iter_ids(count))


def _write(path: str, ids: Iterable[str]) -> None:
    with open(path, 'w', encoding='utf-8') as handle:
        handle.writelines(f'{cid}\n' for cid in ids)


async def _clear(redis: aioredis.Redis) -> None:
    '''Delete the queue namespace and the inventory keys.'''
    key: str
    async for key in redis.scan_iter(match='youtube:channel:*'):
        await redis.delete(key)
    inventory: str
    for inventory, _kind in INVENTORY_KEYS:
        await redis.delete(inventory)


async def _seed(
    queue: RedisChannelScrapeQueue, ids: list[str],
) -> None:
    '''Admit *ids* so a known-channel scenario starts from them.'''
    step: int = 1000
    start: int
    for start in range(0, len(ids), step):
        await queue.enqueue_new_many(
            ids[start:start + step], source='bench', priority=False,
        )


def _command_stats(
    raw: dict[str, Any],
) -> tuple[int, float]:
    '''Total calls and their mean usec_per_call from INFO commandstats.'''
    calls: int = 0
    weighted: float = 0.0
    name: str
    value: Any
    for name, value in raw.items():
        if not name.startswith('cmdstat_'):
            continue
        parts: dict[str, str] = _stat_fields(value)
        count: int = int(parts.get('calls', '0'))
        per_call: float = float(parts.get('usec_per_call', '0'))
        calls += count
        weighted += per_call * count
    mean: float = weighted / calls if calls else 0.0
    return calls, mean


async def _run_new(
    queue: RedisChannelScrapeQueue,
    path: str,
) -> float:
    '''Run the batched import over *path*; return elapsed seconds.'''
    options: ImportOptions = ImportOptions(
        known_scope='queue',
        source='bench',
        priority=False,
        max_records=1000,
        max_bytes=1_048_576,
        max_line_bytes=65536,
        policy=StagePolicy(60.0, 600.0),
        progress_interval=60.0,
    )
    started: float = time.monotonic()
    with open(path, 'rb') as stream:  # noqa: ASYNC230 - benchmark
        await run_id_import(
            stream,
            queue,
            options=options,
            stop=StopFlag(),
            checkpoint=None,
            state=None,
            progress=sys.stderr,
        )
    return time.monotonic() - started


async def _run_old(
    redis: aioredis.Redis,
    queue: RedisChannelScrapeQueue,
    path: str,
) -> float:
    '''Run the sequential add path over *path*; return elapsed seconds.'''
    ns: Namespace = Namespace(
        keys=[], priority=False, source='bench',
        file=None, ids_only=False, known_scope=None,
        checkpoint=None, resume=False,
    )
    started: float = time.monotonic()
    with open(  # noqa: ASYNC230 - benchmark
        path, encoding='utf-8',
    ) as handle:
        original = sys.stdin
        sys.stdin = handle
        try:
            await cmd_add(ns, queue, redis)
        finally:
            sys.stdin = original
    return time.monotonic() - started


async def _scenario(
    redis: aioredis.Redis,
    queue: RedisChannelScrapeQueue,
    name: str,
    count: int,
    path: str,
) -> None:
    '''Run both paths for one scenario and print their numbers.'''
    known: int = count if name == 'all_known' else 0
    if name == 'half':
        known = count // 2
    if known:
        await _seed(queue, _ids(count)[:known])
    before_raw: dict[str, Any] = await redis.info('commandstats')
    old_seconds: float = await _run_old(redis, queue, path)
    mid_raw: dict[str, Any] = await redis.info('commandstats')
    new_seconds: float = await _run_new(queue, path)
    after_raw: dict[str, Any] = await redis.info('commandstats')
    old_calls: int
    old_mean: float
    old_calls, old_mean = _command_stats(
        _delta(before_raw, mid_raw),
    )
    new_calls: int
    new_mean: float
    new_calls, new_mean = _command_stats(
        _delta(mid_raw, after_raw),
    )
    rss: int = resource.getrusage(
        resource.RUSAGE_SELF,
    ).ru_maxrss
    sys.stdout.write(
        f'{name:9s} n={count:>8d}  '
        f'old {count / old_seconds:>10.0f} rec/s '
        f'({old_calls / count:5.2f} cmd/id, {old_mean:6.1f} us/cmd)  '
        f'new {count / new_seconds:>10.0f} rec/s '
        f'({new_calls / count:5.2f} cmd/id, {new_mean:6.1f} us/cmd)  '
        f'max rss {rss / 1024:.1f} MiB\n'
    )


def _stat_fields(value: Any) -> dict[str, str]:
    '''Fields of one commandstats entry.

    redis-py parses ``INFO commandstats`` entries into dicts; a raw
    ``calls=..,usec=..`` string is accepted too.
    '''
    if isinstance(value, dict):
        return {str(key): str(item) for key, item in value.items()}
    return dict(
        piece.split('=', 1)
        for piece in str(value or '').split(',')
        if '=' in piece
    )


def _delta(
    before: dict[str, Any], after: dict[str, Any],
) -> dict[str, Any]:
    '''Per-commandstats string with calls and usec replaced by deltas.'''
    out: dict[str, Any] = {}
    name: str
    value: Any
    for name, value in after.items():
        if not name.startswith('cmdstat_'):
            continue
        parts: dict[str, str] = _stat_fields(value)
        old: dict[str, str] = _stat_fields(before.get(name))
        calls: int = int(parts.get('calls', '0')) - int(
            old.get('calls', '0'),
        )
        usec: int = int(parts.get('usec', '0')) - int(
            old.get('usec', '0'),
        )
        per_call: float = usec / calls if calls else 0.0
        out[name] = (
            f'calls={calls},usec={usec},usec_per_call={per_call:.2f}'
        )
    return out


async def _measure_rss(
    redis: aioredis.Redis,
    queue: RedisChannelScrapeQueue,
    count: int,
) -> int:
    '''Run the new path for *count* fresh IDs; return max RSS in KiB.'''
    await _clear(redis)
    with tempfile.TemporaryDirectory() as directory:
        path: str = os.path.join(directory, 'ids.txt')
        # Streamed, so the ID list does not count towards the
        # runner's RSS.
        _write(path, _iter_ids(count))
        await _run_new(queue, path)
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss


async def main(argv: list[str]) -> int:
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description='Benchmark the channel import paths on db 1.',
    )
    parser.add_argument('--records', type=int, default=100_000)
    parser.add_argument(
        '--rss-pair',
        action='store_true',
        help='also measure max RSS for 1M and 10M new IDs',
    )
    args: argparse.Namespace = parser.parse_args(argv)
    redis: aioredis.Redis = aioredis.from_url(
        _dsn(), decode_responses=True,
    )
    queue: RedisChannelScrapeQueue = RedisChannelScrapeQueue(
        redis, ChannelScrapeQueueSettings(channel_reschedule_jitter=0.0),
    )
    count: int = int(args.records)
    ids: list[str] = _ids(count)
    with tempfile.TemporaryDirectory() as directory:
        path: str = os.path.join(directory, 'ids.txt')
        _write(path, ids)
        name: str
        for name in _SCENARIOS:
            await _clear(redis)
            await _scenario(redis, queue, name, count, path)
    if args.rss_pair:
        small: int = await _measure_rss(redis, queue, 1_000_000)
        large: int = await _measure_rss(redis, queue, 10_000_000)
        sys.stdout.write(
            f'rss 1M {small / 1024:.1f} MiB, '
            f'10M {large / 1024:.1f} MiB, '
            f'growth {(large - small) / 1024:.1f} MiB\n'
        )
    await _clear(redis)
    await redis.aclose()
    return 0


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main(sys.argv[1:])))