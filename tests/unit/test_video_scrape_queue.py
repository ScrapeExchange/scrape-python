'''Unit tests for scrape_exchange.video_scrape_queue.'''

import json
import time
import unittest
from typing import Any

import fakeredis.aioredis

from scrape_exchange.video_scrape_queue import (
    TERMINAL_META_TTL_SECONDS,
    RedisVideoScrapeQueue,
    VideoScrapeQueue,
    VideoScrapeQueueEntry,
    VideoScrapeQueueSettings,
    VideoState,
)


class TestVideoStateEnum(unittest.TestCase):

    def test_enum_values_are_lower_snake(self) -> None:
        self.assertEqual(
            VideoState.QUEUED.value, 'queued',
        )
        self.assertEqual(
            VideoState.UNAVAILABLE.value, 'unavailable',
        )
        self.assertEqual(
            VideoState.FAILED.value, 'failed',
        )
        self.assertEqual(
            VideoState.REMOVED.value, 'removed',
        )

    def test_terminal_states_set(self) -> None:
        terminal: frozenset[VideoState] = (
            VideoState.terminal_states()
        )
        self.assertIn(VideoState.UNAVAILABLE, terminal)
        self.assertIn(VideoState.FAILED, terminal)
        self.assertIn(VideoState.REMOVED, terminal)
        self.assertNotIn(VideoState.QUEUED, terminal)


class TestVideoScrapeQueueSettings(unittest.TestCase):

    def test_defaults(self) -> None:
        s: VideoScrapeQueueSettings = (
            VideoScrapeQueueSettings()
        )
        self.assertEqual(s.video_queue_batch, 50)
        self.assertEqual(
            s.video_queue_idle_poll_seconds, 2.0,
        )
        self.assertEqual(
            s.video_transient_max_attempts, 3,
        )
        self.assertEqual(
            s.video_transient_backoff_seconds, 30,
        )


class _RedisQueueTestBase(
    unittest.IsolatedAsyncioTestCase,
):

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(
                decode_responses=True,
            )
        )
        self.settings: VideoScrapeQueueSettings = (
            VideoScrapeQueueSettings()
        )
        self.queue: RedisVideoScrapeQueue = (
            RedisVideoScrapeQueue(
                self.redis, self.settings,
            )
        )

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()


class TestKeyPrefixes(_RedisQueueTestBase):

    async def test_inherits_abc(self) -> None:
        self.assertIsInstance(
            self.queue, VideoScrapeQueue,
        )

    async def test_key_helpers(self) -> None:
        self.assertEqual(
            self.queue._k_queue(),
            'youtube:video:queue',
        )
        self.assertEqual(
            self.queue._k_meta('dQw4w9WgXcQ'),
            'youtube:video:meta:dQw4w9WgXcQ',
        )
        self.assertEqual(
            self.queue._k_state(VideoState.UNAVAILABLE),
            'youtube:video:unavailable',
        )
        self.assertEqual(
            self.queue._k_state(VideoState.FAILED),
            'youtube:video:failed',
        )
        self.assertEqual(
            self.queue._k_state(VideoState.REMOVED),
            'youtube:video:removed',
        )

    async def test_platform_scopes_keys(self) -> None:
        tiktok_queue: RedisVideoScrapeQueue = (
            RedisVideoScrapeQueue(
                self.redis, self.settings, platform='tiktok',
            )
        )
        await self.queue.enqueue('dQw4w9WgXcQ', source='yt')
        await tiktok_queue.enqueue(
            '7000000000000000001', source='tt',
        )
        self.assertEqual(
            await self.redis.zcard('youtube:video:queue'), 1,
        )
        self.assertEqual(
            await self.redis.zcard('tiktok:video:queue'), 1,
        )
        meta: dict[str, str] = await tiktok_queue.get_meta(
            '7000000000000000001',
        )
        self.assertEqual(meta['source'], 'tt')
        bucket: str = tiktok_queue._k_qmeta('7000000000000000001')
        self.assertTrue(bucket.startswith('tiktok:video:qmeta:'))
        self.assertEqual(
            await self.redis.hget(bucket, '7000000000000000001'),
            'tt|||',
        )


class TestEnqueue(_RedisQueueTestBase):

    async def test_creates_zset_entry_with_now_score(
        self,
    ) -> None:
        # Enqueue uses int(time.time()) as the score
        # so capture the lower bound as an integer to
        # avoid sub-second comparison failures.
        before: int = int(time.time())
        added: bool = await self.queue.enqueue(
            'dQw4w9WgXcQ', source='rss',
        )
        self.assertTrue(added)
        score: float | None = await self.redis.zscore(
            'youtube:video:queue', 'dQw4w9WgXcQ',
        )
        self.assertIsNotNone(score)
        assert score is not None
        self.assertGreaterEqual(score, before)

    async def test_idempotent(self) -> None:
        added_first: bool = await self.queue.enqueue(
            'dQw4w9WgXcQ', source='rss',
        )
        added_second: bool = await self.queue.enqueue(
            'dQw4w9WgXcQ', source='cli',
        )
        self.assertTrue(added_first)
        self.assertFalse(added_second)
        size: int = await self.redis.zcard(
            'youtube:video:queue',
        )
        self.assertEqual(size, 1)
        meta: dict[str, str] = await self.queue.get_meta(
            'dQw4w9WgXcQ',
        )
        self.assertEqual(meta['source'], 'rss')

    async def test_writes_meta(self) -> None:
        await self.queue.enqueue(
            'dQw4w9WgXcQ', source='rss',
        )
        meta: dict[str, str] = await self.queue.get_meta(
            'dQw4w9WgXcQ',
        )
        self.assertEqual(meta.get('source'), 'rss')
        self.assertEqual(meta.get('state'), 'queued')
        self.assertIn('created_at', meta)
        # No per-video meta key for a plain queued video.
        self.assertEqual(
            await self.redis.exists(
                'youtube:video:meta:dQw4w9WgXcQ',
            ),
            0,
        )

    async def test_writes_optional_channel_context(
        self,
    ) -> None:
        await self.queue.enqueue(
            'dQw4w9WgXcQ',
            source='rss',
            channel_id='UC1234567890abcdefghij',
            channel_handle='SomeHandle',
            channel_url='https://www.youtube.com/@SomeHandle',
            channel_is_verified=True,
        )
        meta: dict[str, str] = await self.queue.get_meta(
            'dQw4w9WgXcQ',
        )

        self.assertEqual(
            meta['channel_id'], 'UC1234567890abcdefghij',
        )
        self.assertEqual(meta['channel_handle'], 'SomeHandle')
        # channel_url is derivable and deliberately not stored.
        self.assertNotIn('channel_url', meta)
        self.assertEqual(meta['channel_is_verified'], '1')

    async def test_omits_missing_channel_context(self) -> None:
        await self.queue.enqueue(
            'dQw4w9WgXcQ', source='rss',
        )
        meta: dict[str, str] = await self.queue.get_meta(
            'dQw4w9WgXcQ',
        )

        self.assertNotIn('channel_id', meta)
        self.assertNotIn('channel_handle', meta)
        self.assertNotIn('channel_url', meta)
        self.assertNotIn('channel_is_verified', meta)

    async def test_state_not_overwritten_on_re_enqueue(
        self,
    ) -> None:
        await self.redis.hset(
            'youtube:video:meta:dQw4w9WgXcQ',
            mapping={
                'source': 'rss', 'state': 'failed',
            },
        )
        added: bool = await self.queue.enqueue(
            'dQw4w9WgXcQ', source='rss',
        )
        self.assertFalse(added)
        state: str | None = await self.redis.hget(
            'youtube:video:meta:dQw4w9WgXcQ', 'state',
        )
        self.assertEqual(state, 'failed')
        # Additionally: re-enqueue must NOT add to
        # the queue when meta state is terminal.
        size: int = await self.redis.zcard(
            'youtube:video:queue',
        )
        self.assertEqual(size, 0)

    async def test_re_enqueue_after_terminal_skipped(
        self,
    ) -> None:
        '''Once a video is in a terminal state, a
        producer's enqueue() must not re-add it to
        the ZSET. The operator (or the scraper) is
        the only path back to QUEUED, via unmark()
        or the CLI rescrape command.'''
        await self.queue.enqueue(
            'dQw4w9WgXcQ', source='rss',
        )
        await self.queue.mark(
            'dQw4w9WgXcQ',
            state=VideoState.FAILED,
        )
        # Producer tries again.
        added: bool = await self.queue.enqueue(
            'dQw4w9WgXcQ', source='rss',
        )
        self.assertFalse(added)
        # Must NOT be in the queue.
        score: float | None = await self.redis.zscore(
            'youtube:video:queue', 'dQw4w9WgXcQ',
        )
        self.assertIsNone(score)
        # Must still be in the terminal HASH.
        record: str | None = await self.redis.hget(
            'youtube:video:failed', 'dQw4w9WgXcQ',
        )
        self.assertIsNotNone(record)
        # The state must remain terminal.
        self.assertEqual(
            await self.queue.get_state('dQw4w9WgXcQ'),
            VideoState.FAILED,
        )

    async def test_empty_video_id_raises(self) -> None:
        with self.assertRaises(ValueError):
            await self.queue.enqueue(
                '', source='rss',
            )


class TestEnqueueManyRedisOnly(_RedisQueueTestBase):

    async def test_falls_back_to_per_id_enqueue(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        added: int = await self.queue.enqueue_many(
            ['aaa', 'bbb', 'ccc'], source='channel', channel_id='UCx',
        )
        self.assertEqual(added, 2)
        self.assertEqual(
            sorted(await self.redis.zrange('youtube:video:queue', 0, -1)),
            ['aaa', 'bbb', 'ccc'],
        )


class TestPop(_RedisQueueTestBase):

    async def test_returns_oldest_first(self) -> None:
        await self.redis.zadd(
            'youtube:video:queue',
            {'aaa': 100.0, 'bbb': 200.0, 'ccc': 50.0},
        )
        popped: list[str] = await self.queue.pop(2)
        self.assertEqual(popped, ['ccc', 'aaa'])

    async def test_removes_from_queue(self) -> None:
        await self.redis.zadd(
            'youtube:video:queue', {'aaa': 100.0},
        )
        await self.queue.pop(1)
        size: int = await self.redis.zcard(
            'youtube:video:queue',
        )
        self.assertEqual(size, 0)

    async def test_empty_queue_returns_empty_list(
        self,
    ) -> None:
        popped: list[str] = await self.queue.pop(10)
        self.assertEqual(popped, [])

    async def test_respects_batch_limit(self) -> None:
        await self.redis.zadd(
            'youtube:video:queue',
            {f'v{i:010}': float(i) for i in range(5)},
        )
        popped: list[str] = await self.queue.pop(3)
        self.assertEqual(len(popped), 3)

    async def test_pop_entries_returns_channel_context(
        self,
    ) -> None:
        await self.queue.enqueue(
            'dQw4w9WgXcQ',
            source='rss',
            channel_id='UC1234567890abcdefghij',
            channel_handle='SomeHandle',
            channel_url='https://www.youtube.com/@SomeHandle',
            channel_is_verified=False,
        )

        entries: list[VideoScrapeQueueEntry] = (
            await self.queue.pop_entries(10)
        )

        self.assertEqual(len(entries), 1)
        entry: VideoScrapeQueueEntry = entries[0]
        self.assertEqual(entry.video_id, 'dQw4w9WgXcQ')
        self.assertEqual(
            entry.channel.channel_id, 'UC1234567890abcdefghij',
        )
        self.assertEqual(entry.channel.channel_handle, 'SomeHandle')
        self.assertIsNone(entry.channel.channel_url)
        self.assertFalse(entry.channel.channel_is_verified)


class TestReturnToQueue(_RedisQueueTestBase):
    '''The Redis queue has no leases: a popped video given up without
    a verdict must be re-added, or it is lost.'''

    async def test_popped_video_is_popped_again(self) -> None:
        await self.queue.enqueue('dQw4w9WgXcQ', source='yt')
        self.assertEqual(await self.queue.pop(1), ['dQw4w9WgXcQ'])
        self.assertEqual(await self.queue.pop(1), [])
        await self.queue.return_to_queue('dQw4w9WgXcQ')
        self.assertEqual(await self.queue.pop(1), ['dQw4w9WgXcQ'])

    async def test_completed_video_is_not_revived(self) -> None:
        await self.queue.enqueue('dQw4w9WgXcQ', source='yt')
        await self.queue.pop(1)
        await self.queue.complete('dQw4w9WgXcQ')
        await self.queue.return_to_queue('dQw4w9WgXcQ')
        self.assertEqual(await self.queue.pop(1), [])


class TestComplete(_RedisQueueTestBase):

    async def test_complete_removes_queue_and_meta(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.complete('aaa')
        in_queue: float | None = await self.redis.zscore(
            'youtube:video:queue', 'aaa',
        )
        self.assertIsNone(in_queue)
        meta_exists: int = await self.redis.exists(
            'youtube:video:meta:aaa',
        )
        self.assertEqual(meta_exists, 0)
        self.assertIsNone(
            await self.redis.hget(self.queue._k_qmeta('aaa'), 'aaa'),
        )
        self.assertIsNone(await self.queue.get_state('aaa'))

    async def test_complete_no_terminal_hash_entry(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.complete('aaa')
        for state in (
            'unavailable', 'failed', 'removed',
        ):
            in_state: str | None = await self.redis.hget(
                f'youtube:video:{state}', 'aaa',
            )
            self.assertIsNone(in_state)

    async def test_complete_clears_terminal_entries(
        self,
    ) -> None:
        '''If a video is in a terminal HASH when
        complete() is called (e.g. race between a
        late-arriving mark and a successful
        scrape), complete must clean up so the
        operator never sees both states.'''
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark(
            'aaa', state=VideoState.FAILED,
        )
        await self.queue.complete('aaa')
        for state in (
            'unavailable', 'failed', 'removed',
        ):
            v: str | None = await self.redis.hget(
                f'youtube:video:{state}', 'aaa',
            )
            self.assertIsNone(v)


class TestMark(_RedisQueueTestBase):

    async def test_mark_unavailable(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark(
            'aaa', state=VideoState.UNAVAILABLE,
            last_error='private',
        )
        in_queue: float | None = await self.redis.zscore(
            'youtube:video:queue', 'aaa',
        )
        self.assertIsNone(in_queue)
        record: str | None = await self.redis.hget(
            'youtube:video:unavailable', 'aaa',
        )
        self.assertIsNotNone(record)
        self.assertEqual(
            await self.queue.get_state('aaa'),
            VideoState.UNAVAILABLE,
        )
        # The bucket entry is gone; no meta hash is created.
        self.assertIsNone(
            await self.redis.hget(self.queue._k_qmeta('aaa'), 'aaa'),
        )
        self.assertEqual(
            await self.redis.exists('youtube:video:meta:aaa'), 0,
        )

    async def test_mark_preserves_channel_context(self) -> None:
        await self.queue.enqueue(
            'aaa',
            source='rss',
            channel_id='UC1234567890abcdefghij',
            channel_handle='SomeHandle',
            channel_url='https://www.youtube.com/@SomeHandle',
            channel_is_verified=True,
        )
        await self.queue.mark(
            'aaa',
            state=VideoState.FAILED,
            last_error='private',
        )
        raw: str | None = await self.redis.hget(
            'youtube:video:failed', 'aaa',
        )
        self.assertIsNotNone(raw)
        assert raw is not None
        record: dict[str, Any] = json.loads(raw)

        self.assertEqual(
            record['channel_id'], 'UC1234567890abcdefghij',
        )
        self.assertEqual(record['channel_handle'], 'SomeHandle')
        self.assertNotIn('channel_url', record)
        self.assertEqual(record['channel_is_verified'], '1')

    async def test_mark_records_fields(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark(
            'aaa', state=VideoState.FAILED,
            last_error='timeout',
            note='manual',
        )
        raw: str | None = await self.redis.hget(
            'youtube:video:failed', 'aaa',
        )
        assert raw is not None
        record: dict[str, Any] = json.loads(raw)
        self.assertEqual(
            record['last_error'], 'timeout',
        )
        self.assertEqual(record['note'], 'manual')
        self.assertEqual(record['source'], 'rss')
        self.assertIn('ts', record)

    async def test_rejects_non_terminal_state(
        self,
    ) -> None:
        with self.assertRaises(ValueError):
            await self.queue.mark(
                'aaa', state=VideoState.QUEUED,
            )

    async def test_terminal_transition_clears_old(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark(
            'aaa', state=VideoState.FAILED,
        )
        await self.queue.mark(
            'aaa', state=VideoState.UNAVAILABLE,
        )
        failed: str | None = await self.redis.hget(
            'youtube:video:failed', 'aaa',
        )
        unavail: str | None = await self.redis.hget(
            'youtube:video:unavailable', 'aaa',
        )
        self.assertIsNone(failed)
        self.assertIsNotNone(unavail)


class TestGetStates(_RedisQueueTestBase):

    async def test_get_states_batched(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.enqueue('bbb', source='rss')
        await self.queue.mark('bbb', state=VideoState.FAILED)
        states: dict = await self.queue.get_states(
            ['aaa', 'bbb', 'ccc'],
        )
        self.assertEqual(states['aaa'], VideoState.QUEUED)
        self.assertEqual(states['bbb'], VideoState.FAILED)
        self.assertIsNone(states['ccc'])

    async def test_get_states_empty(self) -> None:
        self.assertEqual(await self.queue.get_states([]), {})

    async def test_state_names_are_the_enum_values(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark('bbb', state=VideoState.FAILED)
        names: dict[str, str | None] = await self.queue.get_state_names(
            ['aaa', 'bbb', 'ccc'],
        )
        # Redis forgets a completed video, so it cannot report
        # 'scraped'; a known id is still named by its queue state.
        self.assertEqual(
            names, {'aaa': 'queued', 'bbb': 'failed', 'ccc': None},
        )
        await self.queue.complete('aaa')
        done: dict[str, str | None] = await self.queue.get_state_names(
            ['aaa'],
        )
        self.assertEqual(done, {'aaa': None})


class TestTerminalMetaTtl(_RedisQueueTestBase):
    '''Terminal marks arm a TTL on the meta hash; reviving the
    record (unmark / force_enqueue) must clear it again.'''

    async def test_mark_arms_meta_ttl(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        # Retry diagnostics create the sparse meta hash.
        await self.queue.bump_attempts('aaa', last_error='timeout')
        await self.queue.mark(
            'aaa', state=VideoState.UNAVAILABLE,
            last_error='private',
        )
        ttl: int = await self.redis.ttl(
            'youtube:video:meta:aaa',
        )
        self.assertGreater(ttl, 0)
        self.assertLessEqual(
            ttl, TERMINAL_META_TTL_SECONDS,
        )
        self.assertEqual(
            await self.redis.hget('youtube:video:meta:aaa', 'state'),
            'unavailable',
        )

    async def test_mark_without_diagnostics_creates_no_meta(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark('aaa', state=VideoState.FAILED)
        self.assertEqual(
            await self.redis.exists('youtube:video:meta:aaa'), 0,
        )

    async def test_queued_meta_has_no_ttl(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.bump_attempts('aaa', last_error='timeout')
        ttl: int = await self.redis.ttl(
            'youtube:video:meta:aaa',
        )
        self.assertEqual(ttl, -1)

    async def test_unmark_persists_meta(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.bump_attempts('aaa', last_error='timeout')
        await self.queue.mark(
            'aaa', state=VideoState.FAILED,
        )
        await self.queue.unmark('aaa')
        state: str | None = await self.redis.hget(
            'youtube:video:meta:aaa', 'state',
        )
        self.assertIsNone(state)
        self.assertEqual(
            await self.queue.get_state('aaa'), VideoState.QUEUED,
        )
        ttl: int = await self.redis.ttl(
            'youtube:video:meta:aaa',
        )
        self.assertEqual(ttl, -1)

    async def test_force_enqueue_revive_persists_meta(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.bump_attempts('aaa', last_error='timeout')
        await self.queue.mark(
            'aaa', state=VideoState.REMOVED,
        )
        outcome: str = await self.queue.force_enqueue(
            'aaa', source='rss',
        )
        self.assertEqual(outcome, 'revived')
        ttl: int = await self.redis.ttl(
            'youtube:video:meta:aaa',
        )
        self.assertEqual(ttl, -1)


class TestUnmark(_RedisQueueTestBase):

    async def test_unmark_returns_to_queue(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark(
            'aaa', state=VideoState.FAILED,
        )
        await self.queue.unmark('aaa')
        in_state: str | None = await self.redis.hget(
            'youtube:video:failed', 'aaa',
        )
        self.assertIsNone(in_state)
        score: float | None = await self.redis.zscore(
            'youtube:video:queue', 'aaa',
        )
        self.assertIsNotNone(score)
        meta: dict[str, str] = await self.queue.get_meta('aaa')
        self.assertEqual(meta['state'], 'queued')
        # The terminal record's context survives the round trip.
        self.assertEqual(meta['source'], 'rss')

    async def test_unmark_clears_all_terminal(
        self,
    ) -> None:
        await self.redis.hset(
            'youtube:video:failed', 'aaa', '{}',
        )
        await self.redis.hset(
            'youtube:video:unavailable', 'aaa', '{}',
        )
        await self.queue.unmark('aaa')
        for s in (
            'failed', 'unavailable', 'removed',
        ):
            v: str | None = await self.redis.hget(
                f'youtube:video:{s}', 'aaa',
            )
            self.assertIsNone(v)

    async def test_unmark_clears_force(self) -> None:
        '''Reviving a terminal record must not leave a stale
        force flag that a later non-force scrape would honour.'''
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark(
            'aaa', state=VideoState.FAILED,
        )
        await self.redis.hset(
            'youtube:video:meta:aaa', 'force', '1',
        )
        await self.queue.unmark('aaa')
        force: str | None = await self.redis.hget(
            'youtube:video:meta:aaa', 'force',
        )
        self.assertIsNone(force)


class TestPriority(_RedisQueueTestBase):
    '''The Redis backend has one lane, so ``priority`` is accepted
    and ignored: the score stays the enqueue time.'''

    async def test_enqueue_priority_ignored(self) -> None:
        before: float = time.time()
        await self.queue.enqueue('normal', source='rss')
        added: bool = await self.queue.enqueue(
            'urgent', source='rss', priority=True,
        )
        self.assertTrue(added)
        score: float | None = await self.redis.zscore(
            'youtube:video:queue', 'urgent',
        )
        self.assertIsNotNone(score)
        self.assertGreaterEqual(score, int(before))
        self.assertEqual(
            await self.queue.pop(2), ['normal', 'urgent'],
        )

    async def test_enqueue_many_priority_ignored(self) -> None:
        before: float = time.time()
        added: int = await self.queue.enqueue_many(
            ['aaa', 'bbb'], source='rss', priority=True,
        )
        self.assertEqual(added, 2)
        score: float | None = await self.redis.zscore(
            'youtube:video:queue', 'aaa',
        )
        self.assertGreaterEqual(score, int(before))

    async def test_unmark_returns_true(self) -> None:
        before: float = time.time()
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark(
            'aaa', state=VideoState.FAILED,
        )
        self.assertTrue(await self.queue.unmark('aaa', priority=True))
        score: float | None = await self.redis.zscore(
            'youtube:video:queue', 'aaa',
        )
        self.assertGreaterEqual(score, int(before))
        self.assertEqual(
            await self.queue.get_state('aaa'), VideoState.QUEUED,
        )


class TestForceEnqueue(_RedisQueueTestBase):

    async def test_absent_adds_with_force(self) -> None:
        outcome: str = await self.queue.force_enqueue(
            'aaa', source='cli',
        )
        self.assertEqual(outcome, 'added')
        score: float | None = await self.redis.zscore(
            'youtube:video:queue', 'aaa',
        )
        self.assertIsNotNone(score)
        meta: dict[str, str] = await self.queue.get_meta('aaa')
        self.assertEqual(meta.get('state'), 'queued')
        self.assertEqual(meta.get('force'), '1')
        self.assertEqual(meta.get('source'), 'cli')

    async def test_terminal_revives_with_force(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark(
            'aaa', state=VideoState.FAILED,
        )
        outcome: str = await self.queue.force_enqueue(
            'aaa', source='cli',
        )
        self.assertEqual(outcome, 'revived')
        in_failed: str | None = await self.redis.hget(
            'youtube:video:failed', 'aaa',
        )
        self.assertIsNone(in_failed)
        score: float | None = await self.redis.zscore(
            'youtube:video:queue', 'aaa',
        )
        self.assertIsNotNone(score)
        meta: dict[str, str] = await self.queue.get_meta('aaa')
        self.assertEqual(meta.get('state'), 'queued')
        self.assertEqual(meta.get('force'), '1')
        # The original source survives the revive.
        self.assertEqual(meta.get('source'), 'rss')

    async def test_terminal_revive_updates_channel_context(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.mark(
            'aaa', state=VideoState.FAILED,
        )
        await self.queue.force_enqueue(
            'aaa',
            source='cli',
            channel_id='UC1234567890abcdefghij',
            channel_handle='ForcedHandle',
            channel_url='https://www.youtube.com/@ForcedHandle',
            channel_is_verified=True,
        )

        meta: dict[str, str] = await self.queue.get_meta('aaa')
        self.assertEqual(
            meta['channel_id'], 'UC1234567890abcdefghij',
        )
        self.assertEqual(meta['channel_handle'], 'ForcedHandle')
        self.assertNotIn('channel_url', meta)
        self.assertEqual(meta['channel_is_verified'], '1')

    async def test_queued_waiting_sets_force(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        outcome: str = await self.queue.force_enqueue(
            'aaa', source='cli',
        )
        self.assertEqual(outcome, 'forced_pending')
        # Still queued exactly once.
        size: int = await self.redis.zcard(
            'youtube:video:queue',
        )
        self.assertEqual(size, 1)
        force: str | None = await self.redis.hget(
            'youtube:video:meta:aaa', 'force',
        )
        self.assertEqual(force, '1')

    async def test_queued_after_pop_requeues(
        self,
    ) -> None:
        '''An id popped (mid-scrape) keeps state=queued but is
        gone from the zset; force re-adds it via ZADD NX.'''
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.pop(1)
        score_gone: float | None = await self.redis.zscore(
            'youtube:video:queue', 'aaa',
        )
        self.assertIsNone(score_gone)
        outcome: str = await self.queue.force_enqueue(
            'aaa', source='cli',
        )
        self.assertEqual(outcome, 'forced_pending')
        score: float | None = await self.redis.zscore(
            'youtube:video:queue', 'aaa',
        )
        self.assertIsNotNone(score)

    async def test_empty_video_id_raises(self) -> None:
        with self.assertRaises(ValueError):
            await self.queue.force_enqueue('', source='cli')


class TestConsumeForce(_RedisQueueTestBase):

    async def test_returns_true_and_clears(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.redis.hset(
            'youtube:video:meta:aaa', 'force', '1',
        )
        first: bool = await self.queue.consume_force('aaa')
        self.assertTrue(first)
        force: str | None = await self.redis.hget(
            'youtube:video:meta:aaa', 'force',
        )
        self.assertIsNone(force)
        # Consumed exactly once.
        second: bool = await self.queue.consume_force('aaa')
        self.assertFalse(second)

    async def test_returns_false_when_unset(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        result: bool = await self.queue.consume_force('aaa')
        self.assertFalse(result)

    async def test_missing_meta_returns_false(self) -> None:
        result: bool = await self.queue.consume_force('nope')
        self.assertFalse(result)


class TestMetaOps(_RedisQueueTestBase):

    async def test_bump_attempts_increments(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        count_1: int = await self.queue.bump_attempts(
            'aaa', last_error='timeout',
        )
        self.assertEqual(count_1, 1)
        count_2: int = await self.queue.bump_attempts(
            'aaa', last_error='timeout',
        )
        self.assertEqual(count_2, 2)
        attempts: str | None = await self.redis.hget(
            'youtube:video:meta:aaa', 'attempts',
        )
        self.assertEqual(attempts, '2')
        last_err: str | None = await self.redis.hget(
            'youtube:video:meta:aaa', 'last_error',
        )
        self.assertEqual(last_err, 'timeout')

    async def test_get_state_queued(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        s: VideoState | None = (
            await self.queue.get_state('aaa')
        )
        self.assertEqual(s, VideoState.QUEUED)

    async def test_get_state_missing(self) -> None:
        s: VideoState | None = (
            await self.queue.get_state('nope')
        )
        self.assertIsNone(s)

    async def test_get_set_meta(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.set_meta(
            'aaa', note='reviewed',
        )
        meta: dict[str, str] = (
            await self.queue.get_meta('aaa')
        )
        self.assertEqual(meta.get('note'), 'reviewed')


class TestCountAndSearch(_RedisQueueTestBase):

    async def test_count_by_state(self) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.enqueue('bbb', source='rss')
        await self.queue.enqueue('ccc', source='rss')
        await self.queue.mark(
            'bbb', state=VideoState.FAILED,
        )
        await self.queue.mark(
            'ccc', state=VideoState.UNAVAILABLE,
        )
        counts: dict[VideoState, int] = (
            await self.queue.count_by_state()
        )
        self.assertEqual(counts[VideoState.QUEUED], 1)
        self.assertEqual(counts[VideoState.FAILED], 1)
        self.assertEqual(
            counts[VideoState.UNAVAILABLE], 1,
        )
        self.assertEqual(counts[VideoState.REMOVED], 0)

    async def test_search_meta_by_source(
        self,
    ) -> None:
        await self.queue.enqueue('aaa', source='rss')
        await self.queue.enqueue('bbb', source='cli')
        await self.queue.enqueue(
            'ccc', source='migration',
        )
        matches: list[str] = (
            await self.queue.search_meta(
                'rss', fields=('source',),
            )
        )
        self.assertEqual(matches, ['aaa'])
