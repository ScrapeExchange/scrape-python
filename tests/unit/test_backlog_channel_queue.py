'''Tests for the channel-server-backed channel scrape queue.

The fake server records every ``execute_command`` call and answers
with canned replies in the wire formats of
``backlog-server/channel-server/src/commands.rs`` and ``scan.rs``.
The embedded Redis queue runs on fakeredis.
'''

import asyncio
import inspect
import json
import unittest
from io import StringIO
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis

from scrape_exchange.backlog_channel_queue import (
    COMMAND_IS_READ,
    READ_COMMANDS,
    RETRY_SAFE_WRITES,
    WRITE_COMMANDS,
    BacklogChannelScrapeQueue,
    ChannelServerUnavailable,
    ChannelStoreFull,
)
from scrape_exchange.channel_scrape_queue import (
    LISTING_RESUME_MAX_BYTES,
    ChannelScrapeProgress,
    ChannelScrapeQueue,
    ChannelScrapeQueueSettings,
    ChannelState,
    DelayedReleaseUnsupported,
    RedisChannelScrapeQueue,
    channel_queue_from_settings,
)


INDEX: int = 0


def _cid(char: str = 'a') -> str:
    '''A valid 24-character channel ID.'''
    return f'UC{char * 21}A'


CID: str = _cid('a')
OTHER_ID: str = _cid('b')
THIRD_ID: str = _cid('c')
HANDLE_MEMBER: str = 'h:someone'


class FakeServer:
    '''Records ``execute_command`` calls and returns canned replies.'''

    def __init__(self, replies: list[Any] | None = None) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.replies: list[Any] = list(replies or [])

    async def execute_command(self, *args: Any) -> Any:
        self.calls.append(args)
        if not self.replies:
            raise AssertionError(f'unexpected command {args[0]}')
        reply: Any = self.replies.pop(0)
        if isinstance(reply, BaseException):
            raise reply
        return reply


def _settings() -> ChannelScrapeQueueSettings:
    return ChannelScrapeQueueSettings(
        channel_priority_queues='7:1000000,365:0',
        channel_reschedule_jitter=0.0,
    )


class _Base(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.settings: ChannelScrapeQueueSettings = _settings()
        self.server: FakeServer = FakeServer()
        self.queue: BacklogChannelScrapeQueue = (
            BacklogChannelScrapeQueue(
                self.server, self.redis, self.settings,
            )
        )

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()


class TestInstantiation(unittest.TestCase):

    def test_instantiates_with_every_abstract_method(self) -> None:
        self.assertFalse(inspect.isabstract(BacklogChannelScrapeQueue))
        name: str
        for name in ChannelScrapeQueue.__abstractmethods__:
            self.assertTrue(
                hasattr(BacklogChannelScrapeQueue, name),
                f'{name} is missing',
            )
        self.assertEqual(BacklogChannelScrapeQueue.backend, 'server')
        self.assertIn('CHANNEL.GETSTATE', READ_COMMANDS)
        self.assertIn('CHANNEL.MARK', WRITE_COMMANDS)
        self.assertFalse(COMMAND_IS_READ['CHANNEL.MARK'])
        self.assertEqual(
            READ_COMMANDS | WRITE_COMMANDS,
            frozenset(COMMAND_IS_READ),
        )


class TestCommandTable(_Base):

    async def test_every_i_method_sends_its_command(self) -> None:
        async def pop_scheduled() -> None:
            await self._with_reply(
                [0, [[CID, 0, 7]]],
                self.queue.pop_scheduled(1, now=0.0),
            )

        async def iter_parked() -> None:
            await self._with_reply(
                ['0', []],
                self._collect(self.queue.iter_parked(
                    ChannelState.LOW_SUBS,
                )),
            )

        async def iter_scheduled() -> None:
            await self._with_reply(
                ['0', []],
                self._collect(self.queue.iter_scheduled(0)),
            )

        async def top_parked() -> None:
            await self._with_reply(
                [],
                self.queue.top_parked(
                    ChannelState.LOW_SUBS, 5, checked_before=0.0,
                ),
            )

        async def promote() -> None:
            await self._with_reply(
                1,
                self.queue.promote_to_scheduled('someone', CID),
            )

        async def update_tier() -> None:
            await self._with_reply(
                'OK',
                self.queue.update_tier(
                    CID, sub_count=5, now=0.0,
                ),
            )

        async def progress() -> None:
            await self._with_reply(
                [1, 11],
                self.queue.get_scrape_progress(CID, existing=False),
            )

        async def retry_missing() -> None:
            await self._with_reply(
                [1, -1, 0],
                self.queue.retry_missing_subscriber_count(
                    channel_id=CID, now=0.0,
                ),
            )

        async def backoff() -> None:
            await self._with_reply(
                1,
                self.queue.requeue_with_backoff(
                    CID, seconds=10, now=0.0,
                ),
            )

        async def mark() -> None:
            await self._with_reply(
                'OK',
                self.queue.mark(
                    f'i:{CID}', state=ChannelState.REMOVED,
                ),
            )

        async def mark_soft() -> None:
            await self._with_reply(
                'OK',
                self.queue.mark_soft_unavailable(
                    CID, last_error=None,
                ),
            )

        async def mark_partial() -> None:
            await self._with_reply(
                1,
                self.queue.mark_partial(
                    CID, last_error=None, now=0.0,
                ),
            )

        async def release() -> None:
            self.queue._tokens[CID] = 7
            await self._with_reply(
                1,
                self.queue.requeue_interrupted(CID, now=0.0),
            )

        async def not_found() -> None:
            await self._with_reply(
                0,
                self.queue.mark_not_found_confirmed(
                    f'i:{CID}', last_error=None,
                ),
            )

        async def unmark() -> None:
            await self._with_reply(
                'OK',
                self.queue.unmark(f'i:{CID}'),
            )

        async def force() -> None:
            await self._with_reply(
                'OK',
                self.queue.force_rescrape(
                    f'i:{CID}', mode='full',
                ),
            )

        async def clear_force() -> None:
            await self._with_reply(
                'OK',
                self.queue.clear_force_rescrape(f'i:{CID}'),
            )

        async def reap() -> None:
            await self._with_reply(
                2,
                self.queue.reap_soft_unavailable(now=0.0),
            )

        async def get_state() -> None:
            await self._with_reply(
                'scheduled',
                self.queue.get_state(f'i:{CID}'),
            )

        async def in_state() -> None:
            await self._with_reply(
                'scheduled',
                self.queue.in_state(
                    f'i:{CID}', ChannelState.SCHEDULED,
                ),
            )

        async def get_meta() -> None:
            await self._with_reply(
                {}, self.queue.get_meta(f'i:{CID}'),
            )

        async def set_meta() -> None:
            await self._with_reply(
                'OK',
                self.queue.set_meta(f'i:{CID}', name='x'),
            )

        async def delete_meta() -> None:
            await self._with_reply(
                'OK',
                self.queue.delete_meta(f'i:{CID}', 'name'),
            )

        async def update_parked() -> None:
            await self._with_reply(
                1,
                self.queue.update_parked_record(
                    f'i:{CID}', ChannelState.LOW_SUBS,
                    {'checked_at': 1},
                ),
            )

        async def counts_state() -> None:
            await self._with_reply(
                {}, self.queue.count_by_state(),
            )

        async def counts_tier() -> None:
            await self._with_reply(
                {}, self.queue.count_by_tier(),
            )

        async def counts_listing() -> None:
            await self._with_reply(
                {}, self.queue.count_listing(),
            )

        async def search() -> None:
            self.server.replies.extend([
                ['0', []], ['0', []], ['0', []],
            ])
            await self.queue.search_meta('*')

        cases: list[tuple[Any, str]] = [
            (self.enqueue_scheduled, 'CHANNEL.ENQUEUE'),
            (self.enqueue_new, 'CHANNEL.ENQUEUE'),
            (pop_scheduled, 'CHANNEL.POP'),
            (promote, 'CHANNEL.PROMOTE'),
            (update_tier, 'CHANNEL.UPDATETIER'),
            (progress, 'CHANNEL.PROGRESS'),
            (retry_missing, 'CHANNEL.RETRYMISSING'),
            (backoff, 'CHANNEL.BACKOFF'),
            (mark, 'CHANNEL.MARK'),
            (mark_soft, 'CHANNEL.MARKSOFT'),
            (mark_partial, 'CHANNEL.MARKPARTIAL'),
            (release, 'CHANNEL.RELEASE'),
            (not_found, 'CHANNEL.NOTFOUNDCONFIRMED'),
            (unmark, 'CHANNEL.UNMARK'),
            (force, 'CHANNEL.FORCE'),
            (clear_force, 'CHANNEL.CLEARFORCE'),
            (reap, 'CHANNEL.REAPSOFT'),
            (get_state, 'CHANNEL.GETSTATE'),
            (in_state, 'CHANNEL.GETSTATE'),
            (get_meta, 'CHANNEL.GETMETA'),
            (set_meta, 'CHANNEL.SETMETA'),
            (delete_meta, 'CHANNEL.DELMETA'),
            (iter_parked, 'CHANNEL.ITERSTATE'),
            (iter_scheduled, 'CHANNEL.ITERSTATE'),
            (top_parked, 'CHANNEL.TOPSTATE'),
            (update_parked, 'CHANNEL.UPDATEPARKED'),
            (counts_state, 'CHANNEL.COUNTS'),
            (counts_tier, 'CHANNEL.COUNTS'),
            (counts_listing, 'CHANNEL.COUNTS'),
            (search, 'CHANNEL.SEARCHMETA'),
        ]
        call: Any
        expected: str
        for call, expected in cases:
            self.server = FakeServer()
            self.queue._server = self.server
            self.queue._tokens.clear()
            await call()
            commands: list[str] = [
                str(item[0]) for item in self.server.calls
            ]
            self.assertIn(expected, commands, expected)
            if expected not in ('CHANNEL.COUNTS',):
                self.assertEqual(
                    commands[0], expected,
                    f'{call.__name__} sent {commands}',
                )

    async def _with_reply(
        self, reply: Any, awaitable: Any,
    ) -> None:
        self.server.replies.append(reply)
        await awaitable

    @staticmethod
    async def _collect(iterator: Any) -> list[Any]:
        return [item async for item in iterator]

    async def enqueue_scheduled(self) -> None:
        await self._with_reply(
            1, self.queue.enqueue_scheduled(CID, source='x'),
        )

    async def enqueue_new(self) -> None:
        await self._with_reply(
            'known', self.queue.enqueue_new(CID, source='x'),
        )


class TestHMembers(_Base):

    async def test_every_h_method_reaches_embedded_redis(self) -> None:
        await self.queue.enqueue_unresolved(
            'someone', source='cli',
        )
        await self.queue.mark(
            HANDLE_MEMBER, state=ChannelState.REMOVED,
        )
        await self.queue.mark_not_found_confirmed(
            HANDLE_MEMBER, last_error=None,
        )
        await self.queue.unmark(HANDLE_MEMBER)
        await self.queue.force_rescrape(
            HANDLE_MEMBER, mode='full',
        )
        await self.queue.clear_force_rescrape(HANDLE_MEMBER)
        await self.queue.get_state(HANDLE_MEMBER)
        await self.queue.in_state(
            HANDLE_MEMBER, ChannelState.PENDING_RESOLUTION,
        )
        await self.queue.get_meta(HANDLE_MEMBER)
        await self.queue.set_meta(HANDLE_MEMBER, name='x')
        await self.queue.delete_meta(HANDLE_MEMBER, 'name')
        await self.queue.update_parked_record(
            HANDLE_MEMBER, ChannelState.LOW_SUBS, {},
        )
        await self.queue.members_present(
            [HANDLE_MEMBER], active_only=True,
        )
        await self.queue.get_meta_fields(
            [HANDLE_MEMBER], ['state'],
        )
        self.assertEqual(self.server.calls, [])

    async def test_members_present_and_get_meta_fields_split(
        self,
    ) -> None:
        await self._seed_h_channels()
        self.server.replies.extend([
            [['scheduled'], None],
            [['scheduled', 'x'], None],
        ])
        members: list[str] = [
            f'i:{CID}', f'i:{OTHER_ID}', HANDLE_MEMBER,
        ]
        present: set[str] = await self.queue.members_present(members)
        self.assertEqual(
            present, {f'i:{CID}', HANDLE_MEMBER},
        )
        fields: dict[str, dict[str, str | None]] = (
            await self.queue.get_meta_fields(
                members, ['state', 'name'],
            )
        )
        self.assertEqual(
            fields[f'i:{CID}'],
            {'state': 'scheduled', 'name': 'x'},
        )
        self.assertEqual(
            fields[f'i:{OTHER_ID}'],
            {'state': None, 'name': None},
        )
        self.assertEqual(
            fields[HANDLE_MEMBER],
            {'state': 'scheduled', 'name': None},
        )

    async def _seed_h_channels(self) -> None:
        await self.redis.zadd(
            'youtube:channel:queue:unresolved',
            {HANDLE_MEMBER: 1.0},
        )
        await self.redis.hset(
            'youtube:channel:meta:h:someone',
            mapping={
                'state': ChannelState.SCHEDULED.value,
                'handle': 'someone',
            },
        )


class TestPromote(_Base):

    async def test_promote_carries_fields_and_deletes_redis(
        self,
    ) -> None:
        await self.queue.enqueue_unresolved(
            'someone', source='importer',
        )
        self.server.replies.append(1)
        await self.queue.promote_to_scheduled('someone', CID)
        self.assertEqual(self.server.calls[0][0], 'CHANNEL.PROMOTE')
        self.assertEqual(self.server.calls[0][1], CID)
        carried: dict[str, Any] = json.loads(
            self.server.calls[0][3],
        )
        self.assertEqual(carried['source'], 'importer')
        self.assertEqual(carried['handle'], 'someone')
        self.assertNotIn('state', carried)
        self.assertFalse(await self.redis.exists(
            'youtube:channel:meta:h:someone',
        ))
        self.assertEqual(
            await self.redis.zcard(
                'youtube:channel:queue:unresolved',
            ),
            0,
        )

    async def test_promote_duplicate_skipped(self) -> None:
        await self.queue.enqueue_unresolved(
            'someone', source='importer',
        )
        self.server.replies.extend([1, 0])
        await self.queue.promote_to_scheduled('someone', CID)
        # Simulate a crash that left the old key behind after PROMOTE.
        await self.queue.enqueue_unresolved(
            'someone', source='importer',
        )
        await self.queue.promote_to_scheduled('someone', CID)
        self.assertEqual(len(self.server.calls), 2)
        self.assertEqual(
            self.server.calls[0][1], self.server.calls[1][1],
        )
        self.assertFalse(await self.redis.exists(
            'youtube:channel:meta:h:someone',
        ))
        self.assertEqual(
            await self.redis.zcard(
                'youtube:channel:queue:unresolved',
            ),
            0,
        )


class TestCounts(_Base):

    async def test_counts_merge_server_and_h_members(self) -> None:
        await self.redis.hset(
            'youtube:channel:low_subs',
            HANDLE_MEMBER,
            '{}',
        )
        await self.redis.zadd(
            'youtube:channel:queue:unresolved',
            {'h:other': 1.0},
        )
        self.server.replies.append({
            'state:not_found': 2,
            'state:scheduled': 5,
            'tier:0': 3,
            'tier:1': 2,
            'listing:0:never_scraped': 1,
        })
        counts: dict[ChannelState, int] = (
            await self.queue.count_by_state()
        )
        self.assertEqual(counts[ChannelState.SCHEDULED], 5)
        self.assertEqual(counts[ChannelState.NOT_FOUND], 2)
        self.assertEqual(counts[ChannelState.PENDING_RESOLUTION], 1)
        self.assertEqual(counts[ChannelState.LOW_SUBS], 1)
        self.assertEqual(counts[ChannelState.REMOVED], 0)

    async def test_count_by_tier_and_listing(self) -> None:
        reply: dict[str, int] = {
            'tier:0': 3,
            'tier:1': 2,
            'listing:0:never_scraped': 1,
        }
        self.server.replies.extend([reply, reply])
        self.assertEqual(
            await self.queue.count_by_tier(),
            {0: 3, 1: 2},
        )
        self.assertEqual(
            await self.queue.count_listing(),
            {(0, 'never_scraped'): 1},
        )


class TestUpdateTier(_Base):

    async def test_progress_sends_the_complete_scrape_arguments(
        self,
    ) -> None:
        self.server.replies.append([1, 604800, -1, 0])
        progress: ChannelScrapeProgress = ChannelScrapeProgress(
            successful_scrapes=3,
            next_full_scrape=11,
        )
        result: bool | None = await self.queue.update_tier(
            CID,
            sub_count=2_000_000,
            now=1_000_000.0,
            progress=progress,
        )
        self.assertTrue(result)
        self.assertEqual(self.server.calls[0], (
            'CHANNEL.UPDATETIER',
            CID,
            '3',
            '4',
            '11',
            '0',
            '604800',
            '86400',
            '1',
            '31536000',
            '1',
            '0',
            '0',
            '1',
        ))


class TestErrors(_Base):

    async def test_busy_raises_store_full(self) -> None:
        self.server.replies.append(
            RuntimeError('-BUSY store full'),
        )
        with self.assertRaises(ChannelStoreFull) as raised:
            await self.queue.mark(
                f'i:{CID}', state=ChannelState.REMOVED,
            )
        self.assertEqual(raised.exception.retry_after, 1.0)
        self.assertEqual(len(self.server.calls), 1)

    async def test_pop_retry_after_raises_store_full(self) -> None:
        self.server.replies.append([30, []])
        with self.assertRaises(ChannelStoreFull) as raised:
            await self.queue.pop_scheduled(1, now=0.0)
        self.assertEqual(raised.exception.retry_after, 30.0)

    async def test_pop_tokens_used_by_touch_and_release(
        self,
    ) -> None:
        self.server.replies.extend([
            [0, [[CID, 0, 7]]],
            1,
            1,
        ])
        popped: list[str] = await self.queue.pop_scheduled(
            1, now=0.0,
        )
        self.assertEqual(popped, [CID])
        self.assertTrue(await self.queue.touch(CID))
        self.assertTrue(
            await self.queue.requeue_interrupted(CID, now=0.0),
        )
        self.assertEqual(self.server.calls[1][1:], (CID, '7'))
        self.assertEqual(self.server.calls[2][1:], (CID, '7'))
        self.assertFalse(await self.queue.touch(CID))
        self.assertEqual(len(self.server.calls), 3)

    async def test_mutating_command_not_retried_on_disconnect(
        self,
    ) -> None:
        self.server.replies.append(ConnectionError('down'))
        with self.assertRaises(ChannelServerUnavailable):
            await self.queue.mark(
                f'i:{CID}', state=ChannelState.REMOVED,
            )
        self.assertEqual(len(self.server.calls), 1)

    async def test_read_retried_on_disconnect(self) -> None:
        self.server.replies.extend([
            ConnectionError('down'), ConnectionError('down'),
            ConnectionError('down'), ConnectionError('down'),
        ])
        with patch(
            'scrape_exchange.backlog_channel_queue.asyncio.sleep',
            new=AsyncMock(),
        ):
            with self.assertRaises(ChannelServerUnavailable):
                await self.queue.get_state(f'i:{CID}')
        self.assertEqual(len(self.server.calls), 4)

    def test_only_enqueue_is_a_retry_safe_write(self) -> None:
        self.assertEqual(RETRY_SAFE_WRITES, {'CHANNEL.ENQUEUE'})
        self.assertLessEqual(RETRY_SAFE_WRITES, WRITE_COMMANDS)

    async def test_enqueue_scheduled_retried_on_timeout(self) -> None:
        self.server.replies.extend([TimeoutError(), 1])
        with patch(
            'scrape_exchange.backlog_channel_queue.asyncio.sleep',
            new=AsyncMock(),
        ):
            queued: bool = await self.queue.enqueue_scheduled(
                CID, source='cli',
            )
        self.assertTrue(queued)
        self.assertEqual(len(self.server.calls), 2)
        self.assertEqual(self.server.calls[0], self.server.calls[1])

    async def test_enqueue_new_retried_on_disconnect(self) -> None:
        self.server.replies.extend([ConnectionError('down'), 'known'])
        with patch(
            'scrape_exchange.backlog_channel_queue.asyncio.sleep',
            new=AsyncMock(),
        ):
            reply: str = await self.queue.enqueue_new(
                CID, source='cli',
            )
        # The first attempt may have landed: the retry then finds the
        # channel known, which still means it is queued.
        self.assertEqual(reply, 'known')
        self.assertEqual(len(self.server.calls), 2)

    async def test_enqueue_gives_up_after_retries(self) -> None:
        self.server.replies.extend([TimeoutError()] * 4)
        with patch(
            'scrape_exchange.backlog_channel_queue.asyncio.sleep',
            new=AsyncMock(),
        ):
            with self.assertRaises(ChannelServerUnavailable):
                await self.queue.enqueue_scheduled(
                    CID, source='cli',
                )
        self.assertEqual(len(self.server.calls), 4)

    async def test_enqueue_err_is_not_retried(self) -> None:
        self.server.replies.append(RuntimeError('-ERR bad tier'))
        with self.assertRaises(RuntimeError):
            await self.queue.enqueue_scheduled(CID, source='cli')
        self.assertEqual(len(self.server.calls), 1)

    async def test_enqueue_store_full_is_not_retried(self) -> None:
        self.server.replies.append(RuntimeError('-BUSY store full'))
        with self.assertRaises(ChannelStoreFull):
            await self.queue.enqueue_scheduled(CID, source='cli')
        self.assertEqual(len(self.server.calls), 1)

    async def test_read_err_is_not_retried(self) -> None:
        self.server.replies.append(
            RuntimeError('-ERR bad field'),
        )
        with self.assertRaises(RuntimeError):
            await self.queue.get_state(f'i:{CID}')
        self.assertEqual(len(self.server.calls), 1)


class TestDelayedRelease(_Base):

    async def _pop(self) -> None:
        self.server.replies.append([0, [[CID, 0, 7]]])
        popped: list[str] = await self.queue.pop_scheduled(1, now=0.0)
        self.assertEqual(popped, [CID])

    async def test_defer_sends_token_and_delay(self) -> None:
        await self._pop()
        self.server.replies.append(1)
        self.assertTrue(
            await self.queue.defer_scheduled(CID, delay_seconds=86400),
        )
        self.assertEqual(
            self.server.calls[-1],
            ('CHANNEL.RELEASE', CID, '7', '86400'),
        )
        # The local token is gone, so a second deferral is a no-op.
        self.assertFalse(
            await self.queue.defer_scheduled(CID, delay_seconds=900),
        )
        self.assertEqual(len(self.server.calls), 2)

    async def test_no_token_returns_false(self) -> None:
        self.assertFalse(
            await self.queue.defer_scheduled(CID, delay_seconds=900),
        )
        self.assertEqual(self.server.calls, [])

    async def test_cancellation_drops_matching_token(self) -> None:
        await self._pop()
        self.server.replies.append(asyncio.CancelledError())
        task: asyncio.Task[bool] = asyncio.create_task(
            self.queue.defer_scheduled(CID, delay_seconds=900),
        )
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(
            await self.queue.defer_scheduled(CID, delay_seconds=900),
        )
        self.assertEqual(len(self.server.calls), 2)

    async def test_protocol_mismatch_raises_unsupported(self) -> None:
        await self._pop()
        self.server.replies.append(
            RuntimeError(
                'ERR CHANNEL.RELEASE expects 2 arguments, got 3',
            ),
        )
        with self.assertRaises(DelayedReleaseUnsupported):
            await self.queue.defer_scheduled(CID, delay_seconds=900)
        self.assertFalse(
            await self.queue.defer_scheduled(CID, delay_seconds=900),
        )

    async def test_require_delayed_release_accepts_integer_one(self) -> None:
        self.server.replies.append({'delayed_release': 1, 'records': 0})
        await self.queue.require_delayed_release()

    async def test_require_delayed_release_rejects_missing_or_bad(
        self,
    ) -> None:
        for reply in ({}, {'delayed_release': '1'},
                      {'delayed_release': 2}, {'delayed_release': True}):
            with self.subTest(reply=reply):
                self.server.replies.append(reply)
                with self.assertRaises(DelayedReleaseUnsupported):
                    await self.queue.require_delayed_release()

    async def test_require_delayed_release_rejects_unreadable(self) -> None:
        self.server.replies.extend(
            [ConnectionError('down')] * 4,
        )
        with patch(
            'scrape_exchange.backlog_channel_queue.asyncio.sleep',
            new=AsyncMock(),
        ):
            with self.assertRaises(DelayedReleaseUnsupported):
                await self.queue.require_delayed_release()


class TestValidation(_Base):

    async def test_rejects_malformed_channel_ids(self) -> None:
        malformed: list[str] = [
            f'UC{"a" * 21}x',
            f'UC{"a" * 20}A',
            f'UC{"a" * 22}A',
            f'uc{"a" * 21}A',
            f'UC{"a" * 21}A ',
        ]
        bad: str
        for bad in malformed:
            with self.assertRaises(ValueError) as raised:
                await self.queue.mark(
                    f'i:{bad}', state=ChannelState.REMOVED,
                )
            self.assertIn(bad, str(raised.exception))
            self.assertIsNone(
                await self.queue.get_state(f'i:{bad}'),
            )
            self.assertEqual(
                await self.queue.get_meta(f'i:{bad}'), {},
            )
            self.assertFalse(
                await self.queue.in_state(
                    f'i:{bad}', ChannelState.SCHEDULED,
                ),
            )
            fields: dict[str, dict[str, str | None]] = (
                await self.queue.get_meta_fields(
                    [f'i:{bad}'], ['state'],
                )
            )
            self.assertEqual(
                fields[f'i:{bad}'], {'state': None},
            )
            self.assertEqual(
                await self.queue.members_present([f'i:{bad}']),
                set(),
            )
        self.assertEqual(self.server.calls, [])
        with self.assertRaises(ValueError):
            await self.queue.enqueue_scheduled(bad, source='x')


class TestMetaAndSearch(_Base):

    async def test_get_meta_returns_python_field_names(
        self,
    ) -> None:
        self.server.replies.append({
            'state': 'low_subs',
            'parked_subscriber_count': '5',
            'parked_video_count': '6',
            'parked_view_count': '7',
            'checked_at': '9',
        })
        meta: dict[str, str] = await self.queue.get_meta(f'i:{CID}')
        self.assertEqual(meta['subscriber_count'], '5')
        self.assertEqual(meta['video_count'], '6')
        self.assertEqual(meta['view_count'], '7')
        self.assertNotIn('parked_subscriber_count', meta)
        self.assertEqual(meta['checked_at'], '9')

    async def test_set_meta_drops_an_oversized_listing_resume(self) -> None:
        self.server.replies.append('OK')
        await self.queue.set_meta(
            f'i:{CID}',
            listing_resume='x' * (LISTING_RESUME_MAX_BYTES + 1),
            note='kept',
        )
        args: tuple[Any, ...] = self.server.calls[0]
        self.assertNotIn('listing_resume', args)
        self.assertIn('kept', args)
        self.assertEqual(args[0], 'CHANNEL.SETMETA')

    async def test_set_meta_keeps_a_token_at_the_cap(self) -> None:
        self.server.replies.append('OK')
        token: str = 'x' * LISTING_RESUME_MAX_BYTES
        await self.queue.set_meta(f'i:{CID}', listing_resume=token)
        args: tuple[Any, ...] = self.server.calls[0]
        self.assertIn('listing_resume', args)
        self.assertIn(token, args)

    async def test_mark_omits_derived_and_empty_extras(self) -> None:
        self.server.replies.append('OK')
        await self.queue.mark(
            f'i:{CID}',
            state=ChannelState.REMOVED,
            extra={
                'channel_id': CID,
                'subscriber_count': '',
                'video_count': '5',
            },
        )
        extras: dict[str, Any] = json.loads(
            self.server.calls[0][5],
        )
        self.assertEqual(extras, {'video_count': '5'})

    async def test_search_meta_merges_server_and_redis(self) -> None:
        await self.redis.hset(
            'youtube:channel:meta:h:someone',
            mapping={'handle': 'someone'},
        )
        self.server.replies.extend([
            ['0', [CID]],
            ['0', [CID]],
            ['0', []],
        ])
        found: list[str] = await self.queue.search_meta('*')
        self.assertEqual(found, [f'i:{CID}', HANDLE_MEMBER])
        self.assertEqual(len(self.server.calls), 3)


class TestIterators(_Base):

    async def test_iter_parked_pages_with_page_size(self) -> None:
        self.server.replies.extend([
            ['10:abc', [[CID, {
                'parked_subscriber_count': '5',
            }]]],
            ['0', [[OTHER_ID, {'checked_at': '2'}]]],
        ])
        pairs: list[tuple[str, dict[str, Any]]] = [
            pair async for pair in self.queue.iter_parked(
                ChannelState.LOW_SUBS, page_size=2,
            )
        ]
        self.assertEqual(
            pairs,
            [
                (f'i:{CID}', {'subscriber_count': '5'}),
                (f'i:{OTHER_ID}', {'checked_at': '2'}),
            ],
        )
        self.assertEqual(self.server.calls[0][1:], (
            'low_subs', '0', '2',
        ))
        self.assertEqual(self.server.calls[1][1:], (
            'low_subs', '10:abc', '2',
        ))


class TestFactory(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )

    async def asyncTearDown(self) -> None:
        await self.redis.aclose()

    async def test_factory_picks_backend(self) -> None:
        redis_settings: ChannelScrapeQueueSettings = (
            ChannelScrapeQueueSettings(
                channel_queue_backend='redis',
            )
        )
        redis_queue: ChannelScrapeQueue = channel_queue_from_settings(
            redis_settings, self.redis,
        )
        self.assertIsInstance(
            redis_queue, RedisChannelScrapeQueue,
        )
        server_settings: ChannelScrapeQueueSettings = (
            ChannelScrapeQueueSettings(
                channel_queue_backend='server',
                channel_server_dsn='redis://localhost:6391/0',
            )
        )
        fake_server: FakeServer = FakeServer()
        with patch(
            'scrape_exchange.channel_state_reader.'
            'channel_server_client_from_settings',
            return_value=fake_server,
        ):
            server_queue: ChannelScrapeQueue = (
                channel_queue_from_settings(
                    server_settings, self.redis,
                )
            )
        self.assertIsInstance(
            server_queue, BacklogChannelScrapeQueue,
        )
        self.assertIs(server_queue._server, fake_server)
        with self.assertRaises(ValueError) as raised:
            channel_queue_from_settings(
                ChannelScrapeQueueSettings(
                    channel_queue_backend='server',
                ),
                self.redis,
            )
        self.assertIn('CHANNEL_SERVER_DSN', str(raised.exception))


class TestToolRefusal(unittest.IsolatedAsyncioTestCase):

    async def test_channel_queue_tool_refuses_redis_only_commands(
        self,
    ) -> None:
        import tools.yt_channel_queue as cli

        cases: list[tuple[str, list[str]]] = [
            ('backfill-rss', ['backfill-rss']),
            ('retier', ['retier']),
            ('export', ['export', 'scheduled']),
            ('export-rss', ['export-rss', 'creators']),
        ]
        command: str
        argv: list[str]
        for command, argv in cases:
            redis: AsyncMock = AsyncMock()
            err: StringIO = StringIO()
            with (
                patch.object(cli, 'redis_from_url') as from_url,
                patch.object(
                    cli,
                    'channel_queue_from_settings',
                    return_value=MagicMock(),
                ),
                patch('sys.stderr', err),
            ):
                from_url.return_value = redis
                rc: int = await cli.main_async(argv)
            self.assertEqual(rc, 2)
            self.assertIn(
                f'{command} needs CHANNEL_QUEUE_BACKEND=redis',
                err.getvalue(),
            )


if __name__ == '__main__':
    unittest.main()
