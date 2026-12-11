'''Integration tests for channel import queue fixes.

Requires a live Redis at redis://localhost:6379/1. Clears the
``youtube:channel:*`` namespace before and after each test.
'''

import asyncio
import os
import tempfile
import time
import unittest
from typing import Any
from unittest.mock import patch

import redis.asyncio as aioredis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from scrape_exchange.channel_import_checkpoint import (
    CheckpointStore,
    backend_digest,
    file_identity,
    new_state,
)
from scrape_exchange.channel_import_runner import (
    ImportOptions,
    StopFlag,
    run_id_import,
)
from scrape_exchange.channel_import_stage import StagePolicy, run_stage
from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeProgress,
    ChannelScrapeQueueSettings,
    ChannelState,
    RedisChannelScrapeQueue,
)

REDIS_DSN: str = 'redis://localhost:6379/1'


def _cid(n: int) -> str:
    return f'UC{n:022d}'


def _handle(n: int) -> str:
    return f'chan{n}'


class _StallingProxy:
    '''TCP proxy to redis that drops replies on its first connection.'''

    def __init__(self) -> None:
        self.connections: int = 0
        self.port: int = 0
        self._server: asyncio.AbstractServer | None = None

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle, '127.0.0.1', 0,
        )
        sockets = self._server.sockets
        assert sockets is not None
        self.port = sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _handle(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        self.connections += 1
        stall: bool = self.connections == 1
        upstream_r, upstream_w = await asyncio.open_connection(
            '127.0.0.1', 6379,
        )

        async def client_to_upstream() -> None:
            while True:
                chunk: bytes = await reader.read(65536)
                if not chunk:
                    return
                upstream_w.write(chunk)
                await upstream_w.drain()

        async def upstream_to_client() -> None:
            while True:
                chunk = await upstream_r.read(65536)
                if not chunk:
                    return
                if stall:
                    continue
                writer.write(chunk)
                await writer.drain()

        tasks: set[asyncio.Task[None]] = {
            asyncio.create_task(client_to_upstream()),
            asyncio.create_task(upstream_to_client()),
        }
        _, pending = await asyncio.wait(
            tasks, return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        upstream_w.close()
        writer.close()


class TestChannelImportRedisIntegration(
    unittest.IsolatedAsyncioTestCase,
):

    async def asyncSetUp(self) -> None:
        self.redis: aioredis.Redis = aioredis.from_url(
            REDIS_DSN, decode_responses=True,
        )
        await self._clear()
        self.settings: ChannelScrapeQueueSettings = (
            ChannelScrapeQueueSettings(channel_reschedule_jitter=0.0)
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(self.redis, self.settings)
        )

    async def asyncTearDown(self) -> None:
        await self._clear()
        await self.redis.aclose()

    async def _clear(self) -> None:
        async for key in self.redis.scan_iter(
            match='youtube:channel:*',
        ):
            await self.redis.delete(key)

    async def test_heal_after_partial_admission(self) -> None:
        channel_id: str = 'UCintegheal0000000000000'
        member: str = f'i:{channel_id}'
        # A partial admission left the member scheduled but stateless.
        await self.redis.zadd(
            'youtube:channel:queue:scheduled:0', {member: 0.0},
        )
        popped: list[str] = await self.queue.pop_scheduled(
            1, now=time.time(),
        )
        self.assertEqual(popped, [channel_id])
        meta_key: str = f'youtube:channel:meta:{member}'
        self.assertEqual(await self.redis.exists(meta_key), 0)
        progress: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(
                channel_id, existing=False,
            )
        )
        meta: dict[str, str] = await self.redis.hgetall(meta_key)
        self.assertEqual(meta.get('state'), 'scheduled')
        self.assertEqual(meta.get('channel_id'), channel_id)
        self.assertRegex(
            meta.get('created_at', ''), r'^[0-9]+$',
        )
        committed: bool | None = await self.queue.update_tier(
            channel_id,
            sub_count=10,
            now=1234.0,
            progress=progress,
            full_scrape=True,
            topic=False,
        )
        self.assertTrue(committed)
        scores: list[float | None] = [
            await self.redis.zscore(
                f'youtube:channel:queue:scheduled:{tier}',
                member,
            )
            for tier in range(
                len(self.settings.channel_priority_queues.split(',')),
            )
        ]
        scheduled: list[float] = [
            score for score in scores if score is not None
        ]
        self.assertEqual(len(scheduled), 1)

    async def test_promote_does_not_revive_terminal(self) -> None:
        channel_id: str = 'UCintegpromote0000000000'
        member: str = f'i:{channel_id}'
        handle_meta: str = 'youtube:channel:meta:h:foo'
        await self.redis.hset(
            f'youtube:channel:meta:{member}',
            mapping={'state': 'removed'},
        )
        await self.redis.hset(
            'youtube:channel:removed', member, '1',
        )
        await self.queue.enqueue_unresolved('foo', source='cli')
        outcome: str = await self.queue.promote_to_scheduled(
            'foo', channel_id,
        )
        self.assertEqual(outcome, 'existing')
        meta: dict[str, str] = await self.redis.hgetall(
            f'youtube:channel:meta:{member}',
        )
        self.assertEqual(meta.get('state'), 'removed')
        scores: list[float | None] = [
            await self.redis.zscore(
                f'youtube:channel:queue:scheduled:{tier}',
                member,
            )
            for tier in range(5)
        ]
        self.assertEqual(scores, [None] * 5)
        self.assertEqual(await self.redis.exists(handle_meta), 0)

    async def test_concurrent_admission_schedules_once(self) -> None:
        ids: list[str] = [_cid(n) for n in range(500)]
        other_redis: aioredis.Redis = aioredis.from_url(
            REDIS_DSN, decode_responses=True,
        )
        other_queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(other_redis, self.settings)
        )
        try:
            results: tuple[dict[str, str], dict[str, str]] = (
                await asyncio.gather(
                    self.queue.enqueue_new_many(
                        ids, source='cli', priority=False,
                    ),
                    other_queue.enqueue_new_many(
                        ids, source='cli', priority=False,
                    ),
                )
            )
        finally:
            await other_redis.aclose()
        new_count: int = sum(
            1
            for outcomes in results
            for outcome in outcomes.values()
            if outcome == 'new'
        )
        self.assertEqual(new_count, 500)
        for channel_id in ids:
            member: str = f'i:{channel_id}'
            memberships: int = 0
            for tier in range(5):
                score: float | None = await self.redis.zscore(
                    f'youtube:channel:queue:scheduled:{tier}',
                    member,
                )
                if score is not None:
                    memberships += 1
            self.assertEqual(memberships, 1)

    async def test_admission_interleaved_with_mark_and_promote(
        self,
    ) -> None:
        # 150 calls run at once, more than the default pool's 100
        # connections, which raises instead of waiting. A blocking
        # pool makes the excess wait for a free connection while the
        # calls still interleave.
        blocking: aioredis.Redis = aioredis.Redis(
            connection_pool=aioredis.BlockingConnectionPool.from_url(
                REDIS_DSN, decode_responses=True, max_connections=50,
            ),
        )
        queue: RedisChannelScrapeQueue = RedisChannelScrapeQueue(
            blocking, self.settings,
        )
        coros: list[Any] = []
        for n in range(50):
            channel_id: str = _cid(n)
            handle: str = _handle(n)
            await queue.enqueue_unresolved(
                handle, source='cli',
            )
            coros.append(
                queue.enqueue_new_many(
                    [channel_id], source='cli', priority=False,
                ),
            )
            coros.append(
                queue.mark(
                    f'i:{channel_id}', state=ChannelState.REMOVED,
                ),
            )
            coros.append(
                queue.promote_to_scheduled(handle, channel_id),
            )
        try:
            await asyncio.gather(*coros)
        finally:
            await blocking.aclose()
        for n in range(50):
            channel_id = _cid(n)
            member = f'i:{channel_id}'
            tier_count: int = 0
            for tier in range(5):
                score: float | None = await self.redis.zscore(
                    f'youtube:channel:queue:scheduled:{tier}',
                    member,
                )
                if score is not None:
                    tier_count += 1
            self.assertLessEqual(tier_count, 1)
            meta: dict[str, str] = await self.redis.hgetall(
                f'youtube:channel:meta:i:{channel_id}',
            )
            if meta.get('state') == 'removed':
                self.assertEqual(tier_count, 0)

    async def test_cold_script_cache_at_call(self) -> None:
        await self.redis.execute_command('SCRIPT', 'FLUSH')
        channel_id: str = _cid(0)
        outcomes: dict[str, str] = await self.queue.enqueue_new_many(
            [channel_id], source='cli', priority=False,
        )
        self.assertEqual(outcomes, {channel_id: 'new'})
        score: float | None = await self.redis.zscore(
            'youtube:channel:queue:scheduled:0',
            f'i:{channel_id}',
        )
        self.assertIsNotNone(score)

    async def test_wrong_type_meta_live(self) -> None:
        channel_id: str = _cid(1)
        await self.redis.set(
            f'youtube:channel:meta:i:{channel_id}', 'oops',
        )
        with self.assertRaises(ResponseError):
            await self.queue.enqueue_new_many(
                [channel_id], source='cli', priority=False,
            )
        score: float | None = await self.redis.zscore(
            'youtube:channel:queue:scheduled:0',
            f'i:{channel_id}',
        )
        self.assertIsNone(score)

    async def test_flush_between_load_and_execute_replays(self) -> None:
        '''A SCRIPT FLUSH between queue and execute is replayed.'''
        channel_id: str = _cid(7)
        member: str = f'i:{channel_id}'
        tiers: list[str] = self.queue._k_all_scheduled()
        keys: list[str] = self.queue._admit_keys(member, tiers)
        args: list[str] = [
            member, channel_id, '0', 'cli', '0',
            ChannelState.SCHEDULED.value,
            str(len(tiers)),
        ]
        other: aioredis.Redis = aioredis.from_url(
            REDIS_DSN, decode_responses=True,
        )
        attempts: list[int] = []
        original_load = aioredis.client.Pipeline.load_scripts

        async def maybe_noop(pipe: Any) -> None:
            if len(attempts) > 1:
                await original_load(pipe)

        async def attempt() -> list[Any]:
            attempts.append(1)
            async with self.redis.pipeline(transaction=False) as pipe:
                await self.queue._admit_script(
                    keys=keys, args=args, client=pipe,
                )
                if len(attempts) == 1:
                    await other.execute_command('SCRIPT', 'FLUSH')
                return await pipe.execute(raise_on_error=True)

        try:
            with patch.object(
                aioredis.client.Pipeline,
                'load_scripts',
                maybe_noop,
            ):
                outcomes: list[Any] = await run_stage(
                    'admit',
                    attempt,
                    redis=self.redis,
                    policy=StagePolicy(5.0, 30.0),
                    sleep=lambda delay: asyncio.sleep(0),
                )
        finally:
            await other.aclose()
        self.assertEqual(len(attempts), 2)
        self.assertEqual(outcomes, ['new'])
        memberships: int = 0
        for tier in range(5):
            score: float | None = await self.redis.zscore(
                f'youtube:channel:queue:scheduled:{tier}', member,
            )
            if score is not None:
                memberships += 1
        self.assertEqual(memberships, 1)

    async def test_timeout_then_next_stage_reads_correct_replies(self) -> None:
        '''A stalled pipeline times out; the next stage reads
        its own replies.'''
        proxy = _StallingProxy()
        await proxy.start()
        client: aioredis.Redis = aioredis.from_url(
            f'redis://127.0.0.1:{proxy.port}/1',
            decode_responses=True,
            max_connections=1,
        )
        queue: RedisChannelScrapeQueue = RedisChannelScrapeQueue(
            client, self.settings,
        )
        ids: list[str] = [_cid(n) for n in range(10)]
        try:
            hits: set[str] = await run_stage(
                'precheck',
                lambda: queue.precheck_inventories(ids),
                redis=client,
                policy=StagePolicy(0.3, 20.0),
                sleep=lambda delay: asyncio.sleep(0),
            )
            self.assertEqual(hits, set())
            self.assertGreaterEqual(proxy.connections, 2)
            outcomes: dict[str, str] = await queue.enqueue_new_many(
                ids, source='cli', priority=False,
            )
        finally:
            await client.aclose()
            await proxy.stop()
        self.assertEqual(outcomes, {cid: 'new' for cid in ids})

    async def test_resume_end_to_end(self) -> None:
        '''A failed run resumes from its checkpoint and finishes.'''
        total: int = 5000
        ids: list[str] = [f'UC{n:022d}' for n in range(total)]
        with tempfile.TemporaryDirectory() as directory:
            path: str = f'{directory}/in.txt'
            with open(  # noqa: ASYNC230 - test fixture
                path, 'w', encoding='utf-8',
            ) as handle:
                handle.write('\n'.join(ids) + '\n')
            checkpoint_path: str = f'{directory}/cp.json'
            store: CheckpointStore = CheckpointStore(checkpoint_path)
            store.acquire(resume=False)
            fd: int = os.open(path, os.O_RDONLY)
            state = new_state(
                file_identity(fd, path),
                known_scope='queue',
                source='cli',
                priority=False,
                backend_digest=backend_digest(
                    self.queue._redis, 'youtube:channel',
                ),
            )
            options = ImportOptions(
                known_scope='queue',
                source='cli',
                priority=False,
                max_records=500,
                max_bytes=4 * 10 ** 6,
                max_line_bytes=65536,
                policy=StagePolicy(10.0, 0.5),
                progress_interval=10 ** 6,
            )
            original = self.queue.enqueue_new_many
            calls: list[int] = []

            async def flaky(
                channel_ids: list[str], **kwargs: Any,
            ) -> dict[str, str]:
                calls.append(1)
                if len(calls) > 4:
                    raise RedisConnectionError('proxy died')
                return await original(channel_ids, **kwargs)

            self.queue.enqueue_new_many = flaky  # type: ignore[method-assign]
            try:
                first = await run_id_import(
                    os.fdopen(fd, 'rb'),
                    self.queue,
                    options=options,
                    stop=StopFlag(),
                    checkpoint=store,
                    state=state,
                )
                self.assertEqual(first.exit_status, 1)
                self.assertFalse(first.completed)
                store.release()
                resumed_store: CheckpointStore = CheckpointStore(
                    checkpoint_path,
                )
                resumed = resumed_store.acquire(resume=True)
                self.assertEqual(resumed.next_line, 4 * 500 + 1)
                self.queue.enqueue_new_many = (  # type: ignore[method-assign]
                    original
                )
                fd2: int = os.open(path, os.O_RDONLY)
                second = await run_id_import(
                    os.fdopen(fd2, 'rb'),
                    self.queue,
                    options=options,
                    stop=StopFlag(),
                    checkpoint=resumed_store,
                    state=resumed,
                )
                resumed_store.release()
            finally:
                self.queue.enqueue_new_many = (  # type: ignore[method-assign]
                    original
                )
                store.release()
        self.assertEqual(second.exit_status, 0)
        self.assertTrue(second.completed)
        self.assertEqual(
            sum(first.classifications.values())
            + sum(second.classifications.values()),
            total,
        )
        self.assertEqual(second.classifications.get('new'), total - 2000)
        for channel_id in ids:
            member: str = f'i:{channel_id}'
            memberships: int = 0
            for tier in range(5):
                score: float | None = await self.redis.zscore(
                    f'youtube:channel:queue:scheduled:{tier}', member,
                )
                if score is not None:
                    memberships += 1
            self.assertEqual(memberships, 1)
        listing_before: dict[str, str] = await self.redis.hgetall(
            'youtube:channel:listing_counts',
        )
        await self.queue.recount_listing(*[f'i:{cid}' for cid in ids])
        listing_after: dict[str, str] = await self.redis.hgetall(
            'youtube:channel:listing_counts',
        )
        self.assertEqual(listing_before, listing_after)
