'''Unit tests for the resumable batched channel import runner.

Each test drives :func:`run_id_import` against a fakeredis-backed
channel queue in a temporary directory and checks the documented
contract: per-batch checkpointing, stop handling, classification
counters, bounded memory and a progress line without channel IDs.
'''

import asyncio
import gc
import io
import os
import tempfile
import unittest
import weakref
from collections.abc import Sequence
from unittest.mock import patch

import fakeredis.aioredis
from redis.exceptions import ResponseError

from scrape_exchange.channel_import_checkpoint import (
    CheckpointError,
    CheckpointSaveError,
    CheckpointState,
    CheckpointStore,
    backend_digest,
    file_identity,
    new_state,
)
from scrape_exchange.channel_import_reader import iter_batches
from scrape_exchange.channel_import_runner import (
    ImportOptions,
    ImportResult,
    StopFlag,
    run_id_import,
)
from scrape_exchange.channel_import_stage import (
    StageAbandoned,
    StagePolicy,
)
from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueueSettings,
    RedisChannelScrapeQueue,
)

_ID_LEN: int = 24
_LINE_LEN: int = _ID_LEN + 1


class _CountingPool:
    '''Fake connection pool counting disconnect calls.'''

    def __init__(self) -> None:
        self.disconnects: int = 0

    async def disconnect(self) -> None:
        self.disconnects += 1


class _StalledRedis:
    '''Fake redis handle exposing only a counting pool.'''

    def __init__(self) -> None:
        self.connection_pool: _CountingPool = _CountingPool()


class _StalledQueue:
    '''Queue double whose admit stage never finishes.'''

    def __init__(self) -> None:
        self._redis: _StalledRedis = _StalledRedis()
        self.recount_calls: list[tuple[str, ...]] = []

    def admission_request_bytes(self, channel_id: str) -> int:
        return 900

    async def enqueue_new_many(
        self,
        channel_ids: Sequence[str],
        *,
        source: str,
        priority: bool,
    ) -> dict[str, str]:
        await asyncio.sleep(10.0)
        return {}

    async def recount_listing(self, *members: str) -> None:
        self.recount_calls.append(members)

    async def precheck_inventories(
        self,
        channel_ids: Sequence[str],
    ) -> set[str]:
        return set()


class RunImportTests(unittest.IsolatedAsyncioTestCase):
    '''Shared fixture: fakeredis queue, temp dir and helpers.'''

    async def asyncSetUp(self) -> None:
        self.tmp: tempfile.TemporaryDirectory[str] = (
            tempfile.TemporaryDirectory()
        )
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.queue = RedisChannelScrapeQueue(
            self.redis,
            ChannelScrapeQueueSettings(
                channel_reschedule_jitter=0.0,
            ),
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()
        self.tmp.cleanup()

    def _ids(self, count: int) -> list[str]:
        return ['UC' + f'{n:02d}' + 'A' * 20 for n in range(count)]

    def _write(self, text: str) -> str:
        path: str = os.path.join(self.tmp.name, 'in.txt')
        with open(path, 'w', encoding='utf-8') as handle:
            handle.write(text)
        return path

    def _stream(self, path: str) -> io.BufferedReader:
        stream: io.BufferedReader = os.fdopen(
            os.open(path, os.O_RDONLY), 'rb',
        )
        return stream

    def _options(self, **overrides: object) -> ImportOptions:
        options: ImportOptions = ImportOptions(
            known_scope='queue',
            source='cli',
            priority=False,
            max_records=2,
            max_bytes=10**6,
            max_line_bytes=65536,
            policy=StagePolicy(5.0, 30.0),
            progress_interval=10**6,
        )
        name: str
        value: object
        for name, value in overrides.items():
            setattr(options, name, value)
        return options

    def _state(self, path: str, fd: int) -> CheckpointState:
        return new_state(
            file_identity(fd, path),
            known_scope='queue',
            source='cli',
            priority=False,
            backend_digest=backend_digest(
                self.queue._redis, 'youtube:channel',
            ),
        )

    async def _tier_count(self, channel_id: str) -> int:
        member: str = f'i:{channel_id}'
        count: int = 0
        for tier in range(5):
            key: str = f'youtube:channel:queue:scheduled:{tier}'
            score: float | None = await self.queue._redis.zscore(
                key, member,
            )
            if score is not None:
                count += 1
        return count

    async def test_import_admits_and_completes(self) -> None:
        '''Three IDs: all new, checkpoint completed at file end.'''
        ids: list[str] = self._ids(3)
        path: str = self._write('\n'.join(ids))
        ckpt: str = os.path.join(self.tmp.name, 'ckpt.json')
        store: CheckpointStore = CheckpointStore(ckpt)
        store.acquire(resume=False)
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )
        result: ImportResult = await run_id_import(
            stream,
            self.queue,
            options=self._options(),
            stop=StopFlag(),
            checkpoint=store,
            state=state,
        )
        stream.close()
        self.assertEqual(result.exit_status, 0)
        self.assertTrue(result.completed)
        self.assertFalse(result.interrupted)
        self.assertEqual(result.classifications, {'new': 3})
        self.assertEqual(result.stats['lines'], 3)
        channel_id: str
        for channel_id in ids:
            self.assertEqual(await self._tier_count(channel_id), 1)
        store.release()
        fresh: CheckpointStore = CheckpointStore(ckpt)
        resumed: CheckpointState = fresh.acquire(resume=True)
        fresh.release()
        self.assertTrue(resumed.completed)
        self.assertEqual(
            resumed.next_offset, os.path.getsize(path),
        )

    async def test_only_skips_and_invalid_completes_with_status_3(
        self,
    ) -> None:
        '''Invalid records complete the run with status 3.'''
        ids: list[str] = self._ids(1)
        path: str = self._write(
            f'# comment\n\nbad\n{ids[0]}\n',
        )
        stream: io.BufferedReader = self._stream(path)
        result: ImportResult = await run_id_import(
            stream,
            self.queue,
            options=self._options(),
            stop=StopFlag(),
            checkpoint=None,
            state=None,
        )
        stream.close()
        self.assertEqual(result.exit_status, 3)
        self.assertEqual(result.stats['invalid'], 1)
        self.assertEqual(result.classifications, {'new': 1})
        self.assertTrue(result.completed)

    async def test_only_skips_status_0_when_no_invalid(self) -> None:
        '''A comment and a blank line give a clean status 0.'''
        path: str = self._write('# comment\n\n')
        stream: io.BufferedReader = self._stream(path)
        result: ImportResult = await run_id_import(
            stream,
            self.queue,
            options=self._options(),
            stop=StopFlag(),
            checkpoint=None,
            state=None,
        )
        stream.close()
        self.assertEqual(result.exit_status, 0)
        self.assertEqual(result.classifications, {})
        self.assertEqual(result.stats['lines'], 2)
        self.assertTrue(result.completed)

    async def test_replay_after_crash_before_save(self) -> None:
        '''A save crash propagates; the rerun replays that batch.'''
        ids: list[str] = self._ids(6)
        path: str = self._write('\n'.join(ids) + '\n')
        ckpt: str = os.path.join(self.tmp.name, 'ckpt.json')
        store: CheckpointStore = CheckpointStore(ckpt)
        store.acquire(resume=False)
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )
        calls: list[int] = []
        real_save = store.save

        def flaky_save(state_arg: CheckpointState) -> None:
            calls.append(1)
            if len(calls) == 2:
                raise CheckpointSaveError('simulated crash')
            real_save(state_arg)

        with patch.object(
            store, 'save', new=flaky_save,
        ), self.assertRaises(CheckpointSaveError):
            await run_id_import(
                    stream,
                    self.queue,
                    options=self._options(),
                    stop=StopFlag(),
                    checkpoint=store,
                    state=state,
                )
        stream.close()
        store.release()
        fresh: CheckpointStore = CheckpointStore(ckpt)
        resumed: CheckpointState = fresh.acquire(resume=True)
        self.assertEqual(resumed.next_offset, 2 * _LINE_LEN)
        stream2: io.BufferedReader = self._stream(path)
        result2: ImportResult = await run_id_import(
            stream2,
            self.queue,
            options=self._options(),
            stop=StopFlag(),
            checkpoint=fresh,
            state=resumed,
        )
        stream2.close()
        self.assertEqual(result2.exit_status, 0)
        self.assertTrue(result2.completed)
        self.assertEqual(
            result2.classifications, {'scheduled': 2, 'new': 2},
        )
        channel_id: str
        for channel_id in ids:
            self.assertEqual(await self._tier_count(channel_id), 1)
        fresh.release()

    async def test_recount_failure_replayed(self) -> None:
        '''A recount failure keeps the prior checkpoint and is
        replayed by the next run.'''
        ids: list[str] = self._ids(6)
        path: str = self._write('\n'.join(ids) + '\n')
        ckpt: str = os.path.join(self.tmp.name, 'ckpt.json')
        store: CheckpointStore = CheckpointStore(ckpt)
        store.acquire(resume=False)
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )
        calls: list[int] = []
        real_recount = self.queue.recount_listing

        async def flaky_recount(
            *members: str,
        ) -> None:
            calls.append(1)
            if len(calls) == 2:
                raise ResponseError('ERR boom')
            await real_recount(*members)

        with patch.object(
            self.queue, 'recount_listing', new=flaky_recount,
        ):
            result1: ImportResult = await run_id_import(
                stream,
                self.queue,
                options=self._options(),
                stop=StopFlag(),
                checkpoint=store,
                state=state,
            )
        stream.close()
        self.assertEqual(result1.exit_status, 1)
        self.assertFalse(result1.completed)
        store.release()
        fresh: CheckpointStore = CheckpointStore(ckpt)
        resumed: CheckpointState = fresh.acquire(resume=True)
        self.assertEqual(resumed.next_line, 3)
        stream2: io.BufferedReader = self._stream(path)
        result2: ImportResult = await run_id_import(
            stream2,
            self.queue,
            options=self._options(),
            stop=StopFlag(),
            checkpoint=fresh,
            state=resumed,
        )
        stream2.close()
        self.assertEqual(result2.exit_status, 0)
        self.assertEqual(
            result2.classifications, {'scheduled': 2, 'new': 2},
        )
        fresh.release()

    async def test_recount_covers_precheck_hits(self) -> None:
        '''Recount sees every batch member, precheck hits included.'''
        ids: list[str] = self._ids(3)
        hits: list[str] = ids[:2]
        for channel_id in hits:
            await self.redis.hset(
                'rss:youtube:creators', channel_id, '1',
            )
        path: str = self._write('\n'.join(ids) + '\n')
        stream: io.BufferedReader = self._stream(path)
        calls: list[list[str]] = []
        real_recount = self.queue.recount_listing

        async def spy_recount(*members: str) -> None:
            calls.append(list(members))
            await real_recount(*members)

        with patch.object(
            self.queue, 'recount_listing', new=spy_recount,
        ):
            result: ImportResult = await run_id_import(
                stream,
                self.queue,
                options=self._options(
                    max_records=3, known_scope='inventories',
                ),
                stop=StopFlag(),
                checkpoint=None,
                state=None,
            )
        stream.close()
        self.assertEqual(result.exit_status, 0)
        expected: set[str] = {f'i:{cid}' for cid in ids}
        self.assertTrue(calls)
        members: list[str]
        for members in calls:
            self.assertEqual(set(members), expected)
        self.assertEqual(
            result.classifications,
            {'known_inventory': 2, 'new': 1},
        )
        for channel_id in hits:
            recorded: list[str]
            for recorded in calls:
                self.assertIn(f'i:{channel_id}', recorded)

    async def test_stop_finishes_batch_and_saves(self) -> None:
        '''A pre-set stop lets the first batch finish, then 130.'''
        ids: list[str] = self._ids(6)
        path: str = self._write('\n'.join(ids) + '\n')
        ckpt: str = os.path.join(self.tmp.name, 'ckpt.json')
        store: CheckpointStore = CheckpointStore(ckpt)
        store.acquire(resume=False)
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )
        stop: StopFlag = StopFlag(requested=True)
        result: ImportResult = await run_id_import(
            stream,
            self.queue,
            options=self._options(),
            stop=stop,
            checkpoint=store,
            state=state,
        )
        stream.close()
        self.assertEqual(result.exit_status, 130)
        self.assertTrue(result.interrupted)
        self.assertFalse(result.completed)
        self.assertEqual(result.classifications, {'new': 2})
        store.release()
        fresh: CheckpointStore = CheckpointStore(ckpt)
        resumed: CheckpointState = fresh.acquire(resume=True)
        fresh.release()
        self.assertEqual(resumed.next_offset, 2 * _LINE_LEN)

    async def test_stop_during_stalled_stage_keeps_prior_checkpoint(
        self,
    ) -> None:
        '''Stop during a stalled stage: one attempt timeout and a
        StageAbandoned, no checkpoint write for that batch.'''
        ids: list[str] = self._ids(6)
        path: str = self._write('\n'.join(ids) + '\n')
        ckpt: str = os.path.join(self.tmp.name, 'ckpt.json')
        store: CheckpointStore = CheckpointStore(ckpt)
        store.acquire(resume=False)
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )
        state.abandoned_signal: type[BaseException] = StageAbandoned
        store.save(state)
        queue: _StalledQueue = _StalledQueue()
        stop: StopFlag = StopFlag(requested=True)
        result: ImportResult = await run_id_import(
            stream,
            queue,
            options=self._options(
                policy=StagePolicy(
                    attempt_timeout=0.05, retry_window=5.0,
                ),
            ),
            stop=stop,
            checkpoint=store,
            state=state,
            redis=queue._redis,  # type: ignore[arg-type]
        )
        stream.close()
        self.assertEqual(result.exit_status, 130)
        self.assertTrue(result.interrupted)
        self.assertEqual(queue.recount_calls, [])
        self.assertGreaterEqual(
            queue._redis.connection_pool.disconnects, 1,
        )
        store.release()
        fresh: CheckpointStore = CheckpointStore(ckpt)
        resumed: CheckpointState = fresh.acquire(resume=True)
        fresh.release()
        self.assertEqual(resumed.next_offset, 0)

    async def test_input_changed_mid_run_raises(self) -> None:
        '''Growing the input after a save aborts with CheckpointError.'''
        ids: list[str] = self._ids(2)
        path: str = self._write(ids[0] + '\n')
        ckpt: str = os.path.join(self.tmp.name, 'ckpt.json')
        store: CheckpointStore = CheckpointStore(ckpt)
        store.acquire(resume=False)
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )
        real_save = store.save

        def save_and_grow(state_arg: CheckpointState) -> None:
            real_save(state_arg)
            with open(path, 'a', encoding='utf-8') as handle:
                handle.write(ids[1] + '\n')

        with patch.object(
            store, 'save', new=save_and_grow,
        ), self.assertRaises(CheckpointError):
            await run_id_import(
                    stream,
                    self.queue,
                    options=self._options(max_records=1),
                    stop=StopFlag(),
                    checkpoint=store,
                    state=state,
                )
        stream.close()
        store.release()

    async def test_resume_of_completed_checkpoint_status_3_with_invalid(
        self,
    ) -> None:
        '''A completed checkpoint with invalids resumes as status 3.'''
        ids: list[str] = self._ids(1)
        path: str = self._write(ids[0] + '\n')
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )
        stream.close()
        state.completed = True
        state.stats['invalid'] = 2
        stream = self._stream(path)
        result: ImportResult = await run_id_import(
            stream,
            self.queue,
            options=self._options(),
            stop=StopFlag(),
            checkpoint=None,
            state=state,
        )
        stream.close()
        self.assertEqual(result.exit_status, 3)
        self.assertTrue(result.completed)
        self.assertEqual(await self._tier_count(ids[0]), 0)

    async def test_resume_of_completed_checkpoint_status_0_when_clean(
        self,
    ) -> None:
        '''A clean completed checkpoint resumes as status 0.'''
        ids: list[str] = self._ids(1)
        path: str = self._write(ids[0] + '\n')
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )
        stream.close()
        state.completed = True
        state.stats['invalid'] = 0
        stream = self._stream(path)
        result: ImportResult = await run_id_import(
            stream,
            self.queue,
            options=self._options(),
            stop=StopFlag(),
            checkpoint=None,
            state=state,
        )
        stream.close()
        self.assertEqual(result.exit_status, 0)
        self.assertTrue(result.completed)
        self.assertEqual(await self._tier_count(ids[0]), 0)

    async def test_fatal_stage_error_returns_1_without_save(
        self,
    ) -> None:
        '''A fatal admit error exits 1 and leaves no checkpoint.'''
        ids: list[str] = self._ids(2)
        path: str = self._write('\n'.join(ids) + '\n')
        ckpt: str = os.path.join(self.tmp.name, 'ckpt.json')
        store: CheckpointStore = CheckpointStore(ckpt)
        store.acquire(resume=False)
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )

        async def fatal_enqueue_new_many(
            channel_ids: Sequence[str],
            *,
            source: str,
            priority: bool,
        ) -> dict[str, str]:
            raise ResponseError('ERR fatal')

        with patch.object(
            self.queue,
            'enqueue_new_many',
            new=fatal_enqueue_new_many,
        ):
            result: ImportResult = await run_id_import(
                stream,
                self.queue,
                options=self._options(),
                stop=StopFlag(),
                checkpoint=store,
                state=state,
            )
        stream.close()
        self.assertEqual(result.exit_status, 1)
        self.assertFalse(result.completed)
        self.assertFalse(os.path.exists(ckpt))
        store.release()

    async def test_duplicates_counted_once_per_extra_record(
        self,
    ) -> None:
        '''One repeated ID counts as a duplicate, once.'''
        ids: list[str] = self._ids(2)
        path: str = self._write(
            f'{ids[0]}\n{ids[0]}\n{ids[1]}',
        )
        stream: io.BufferedReader = self._stream(path)
        result: ImportResult = await run_id_import(
            stream,
            self.queue,
            options=self._options(max_records=10),
            stop=StopFlag(),
            checkpoint=None,
            state=None,
        )
        stream.close()
        self.assertEqual(
            result.classifications,
            {'new': 2, 'duplicate_in_batch': 1},
        )
        self.assertEqual(result.stats['lines'], 3)
        self.assertEqual(sum(result.classifications.values()), 3)

    async def test_bounded_memory_shape(self) -> None:
        '''Batches do not pile up: at most two stay alive.'''
        total: int = 50000
        ids: list[str] = [
            f'UC{n:022d}' for n in range(total)
        ]
        path: str = self._write('\n'.join(ids))
        stream: io.BufferedReader = self._stream(path)
        refs: list[weakref.ref] = []
        peak: list[int] = [0]

        def wrapping_iter(
            records,
            *,
            max_records: int,
            max_bytes: int,
            request_bytes,
        ):
            batches = original(
                records,
                max_records=max_records,
                max_bytes=max_bytes,
                request_bytes=request_bytes,
            )
            for made, batch in enumerate(batches, start=1):
                refs.append(weakref.ref(batch))
                if made % 10 == 0:
                    gc.collect()
                    live: int = sum(
                        1 for ref in refs if ref() is not None
                    )
                    peak[0] = max(peak[0], live)
                yield batch

        original = iter_batches
        with patch(
            'scrape_exchange.channel_import_runner'
            '.iter_batches',
            side_effect=wrapping_iter,
        ):
            result: ImportResult = await run_id_import(
                stream,
                self.queue,
                options=self._options(max_records=1000),
                stop=StopFlag(),
                checkpoint=None,
                state=None,
            )
        stream.close()
        self.assertEqual(result.exit_status, 0)
        self.assertEqual(result.stats['lines'], total)
        self.assertGreaterEqual(peak[0], 1)
        self.assertLessEqual(peak[0], 2)

    async def test_progress_has_no_ids(self) -> None:
        '''Progress lines repeat and never name a channel ID.'''
        ids: list[str] = self._ids(3)
        path: str = self._write('\n'.join(ids))
        stream: io.BufferedReader = self._stream(path)
        sink: io.StringIO = io.StringIO()
        result: ImportResult = await run_id_import(
            stream,
            self.queue,
            options=self._options(progress_interval=0.0),
            stop=StopFlag(),
            checkpoint=None,
            state=None,
            progress=sink,
        )
        stream.close()
        self.assertEqual(result.exit_status, 0)
        text: str = sink.getvalue()
        self.assertGreaterEqual(text.count('import:'), 2)
        channel_id: str
        for channel_id in ids:
            self.assertNotIn(channel_id, text)

    async def test_progress_reports_committed_position(self) -> None:
        '''The last progress line names the committed line number.'''
        ids: list[str] = self._ids(3)
        path: str = self._write('\n'.join(ids))
        ckpt: str = os.path.join(self.tmp.name, 'ckpt.json')
        store: CheckpointStore = CheckpointStore(ckpt)
        store.acquire(resume=False)
        stream: io.BufferedReader = self._stream(path)
        state: CheckpointState = self._state(
            path, stream.fileno(),
        )
        sink: io.StringIO = io.StringIO()
        result: ImportResult = await run_id_import(
            stream,
            self.queue,
            options=self._options(progress_interval=0.0),
            stop=StopFlag(),
            checkpoint=store,
            state=state,
            progress=sink,
        )
        stream.close()
        store.release()
        self.assertEqual(result.exit_status, 0)
        lines: list[str] = [
            line for line in sink.getvalue().splitlines() if line
        ]
        self.assertTrue(lines)
        last: str = lines[-1]
        self.assertIn('committed', last)
        self.assertIn(f'line {state.next_line}', last)


if __name__ == '__main__':
    unittest.main()
