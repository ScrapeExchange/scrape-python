'''Unit tests for the batched atomic admission path.

``enqueue_new_many`` admits a channel ID the queue has never
seen into tier 0 and reports every other case without
touching it: an existing state is echoed back, a meta hash
without a state is ``'no_state'``, a member parked in a
scheduled tier, a terminal-state hash or the tier map
without metadata is an ``'orphan'``, and a fresh ID is
``'new'``.
'''

import hashlib
import time
import unittest

import fakeredis.aioredis
from redis.exceptions import ResponseError

from scrape_exchange.channel_scrape_queue import (
    _ADMIT_NEW_LUA,
    INVENTORY_KEYS,
    ChannelScrapeQueueSettings,
    ChannelState,
    RedisChannelScrapeQueue,
    _encoded_command_len,
)

_TIER_COUNT: int = 5
_TIERS: str = 'youtube:channel:tiers'


def _cid(tag: str) -> str:
    '''A unique 24-character channel ID derived from a
    short *tag*: 'UC' plus a 22-character body.'''
    return 'UC' + tag + 'A' * (22 - len(tag))


def _member(channel_id: str) -> str:
    return f'i:{channel_id}'


def _meta_key(channel_id: str) -> str:
    return f'youtube:channel:meta:{_member(channel_id)}'


def _tier_key(tier: int) -> str:
    return f'youtube:channel:queue:scheduled:{tier}'


class TestChannelScrapeQueueAdmit(
    unittest.IsolatedAsyncioTestCase,
):
    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(
                decode_responses=True,
            )
        )
        self.settings: ChannelScrapeQueueSettings = (
            ChannelScrapeQueueSettings(
                channel_reschedule_jitter=0.0,
            )
        )
        self.queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis, self.settings,
            )
        )

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()

    async def _tier_scores(
        self, channel_id: str,
    ) -> list[float | None]:
        member: str = _member(channel_id)
        scores: list[float | None] = [
            await self.redis.zscore(
                _tier_key(tier), member,
            )
            for tier in range(_TIER_COUNT)
        ]
        return scores

    async def test_new_ids_admitted_tier0_due_now(self) -> None:
        cid: str = _cid('new0')
        before: float = time.time()
        result: dict[str, str] = (
            await self.queue.enqueue_new_many(
                [cid], source='cli', priority=False,
            )
        )
        self.assertEqual(result, {cid: 'new'})
        score: float | None = await self.redis.zscore(
            _tier_key(0), _member(cid),
        )
        self.assertIsNotNone(score)
        assert score is not None
        self.assertGreaterEqual(score, before)
        self.assertLessEqual(score, time.time())
        meta: dict[str, str] = await self.redis.hgetall(
            _meta_key(cid),
        )
        self.assertEqual(meta['channel_id'], cid)
        self.assertEqual(meta['source'], 'cli')
        self.assertTrue(meta['created_at'])
        self.assertTrue(meta['created_at'].isdigit())
        self.assertEqual(meta['state'], 'scheduled')

    async def test_new_ids_priority_score_zero(self) -> None:
        cid: str = _cid('pri0')
        result: dict[str, str] = (
            await self.queue.enqueue_new_many(
                [cid], source='cli', priority=True,
            )
        )
        self.assertEqual(result, {cid: 'new'})
        score: float | None = await self.redis.zscore(
            _tier_key(0), _member(cid),
        )
        self.assertEqual(score, 0.0)
        state: str | None = await self.redis.hget(
            _meta_key(cid), 'state',
        )
        self.assertEqual(state, 'scheduled')

    async def test_each_state_reported_and_untouched(
        self,
    ) -> None:
        cid_queued: str = _cid('stq0')
        cid_popped: str = _cid('stp0')
        cid_pending: str = _cid('stpr')
        cid_removed: str = _cid('strm')
        await self.redis.hset(
            _meta_key(cid_queued),
            mapping={'state': 'scheduled', 'note': 'keep'},
        )
        await self.redis.zadd(
            _tier_key(2), {_member(cid_queued): 123.0},
        )
        await self.redis.hset(
            _meta_key(cid_popped),
            mapping={'state': 'scheduled', 'note': 'keep'},
        )
        await self.redis.hset(
            _meta_key(cid_pending),
            mapping={
                'state': 'pending_resolution',
                'note': 'keep',
            },
        )
        await self.redis.hset(
            _meta_key(cid_removed),
            mapping={'state': 'removed', 'note': 'keep'},
        )
        await self.redis.hset(
            'youtube:channel:removed',
            _member(cid_removed),
            '1',
        )
        result: dict[str, str] = (
            await self.queue.enqueue_new_many(
                [
                    cid_queued, cid_popped,
                    cid_pending, cid_removed,
                ],
                source='cli',
                priority=False,
            )
        )
        self.assertEqual(
            result,
            {
                cid_queued: 'scheduled',
                cid_popped: 'scheduled',
                cid_pending: 'pending_resolution',
                cid_removed: 'removed',
            },
        )
        queued_scores: list[float | None] = (
            await self._tier_scores(cid_queued)
        )
        self.assertEqual(
            queued_scores,
            [None, None, 123.0, None, None],
        )
        popped_scores: list[float | None] = (
            await self._tier_scores(cid_popped)
        )
        self.assertEqual(popped_scores, [None] * _TIER_COUNT)
        for cid in (
            cid_queued, cid_popped,
            cid_pending, cid_removed,
        ):
            meta: dict[str, str] = await self.redis.hgetall(
                _meta_key(cid),
            )
            self.assertEqual(meta.get('note'), 'keep')
            self.assertNotIn('created_at', meta)

    async def test_no_state_meta_reported(self) -> None:
        cid: str = _cid('nost')
        await self.redis.hset(_meta_key(cid), 'note', 'x')
        result: dict[str, str] = (
            await self.queue.enqueue_new_many(
                [cid], source='cli', priority=False,
            )
        )
        self.assertEqual(result, {cid: 'no_state'})
        score: float | None = await self.redis.zscore(
            _tier_key(0), _member(cid),
        )
        self.assertIsNone(score)

    async def test_orphan_in_tier(self) -> None:
        cid: str = _cid('orp1')
        await self.redis.zadd(
            _tier_key(3), {_member(cid): 5.0},
        )
        result: dict[str, str] = (
            await self.queue.enqueue_new_many(
                [cid], source='cli', priority=False,
            )
        )
        self.assertEqual(result, {cid: 'orphan'})
        score: float | None = await self.redis.zscore(
            _tier_key(0), _member(cid),
        )
        self.assertIsNone(score)
        self.assertEqual(
            await self.redis.exists(_meta_key(cid)), 0,
        )

    async def test_orphan_in_terminal_hash(self) -> None:
        cid: str = _cid('orp2')
        await self.redis.hset(
            'youtube:channel:no_videos',
            _member(cid),
            '1',
        )
        result: dict[str, str] = (
            await self.queue.enqueue_new_many(
                [cid], source='cli', priority=False,
            )
        )
        self.assertEqual(result, {cid: 'orphan'})
        score: float | None = await self.redis.zscore(
            _tier_key(0), _member(cid),
        )
        self.assertIsNone(score)

    async def test_orphan_in_tier_map(self) -> None:
        cid: str = _cid('orp3')
        await self.redis.hset(_TIERS, cid, '1')
        result: dict[str, str] = (
            await self.queue.enqueue_new_many(
                [cid], source='cli', priority=False,
            )
        )
        self.assertEqual(result, {cid: 'orphan'})
        score: float | None = await self.redis.zscore(
            _tier_key(0), _member(cid),
        )
        self.assertIsNone(score)

    async def test_duplicate_within_call_admitted_once(
        self,
    ) -> None:
        cid: str = _cid('dup0')
        first: dict[str, str] = (
            await self.queue.enqueue_new_many(
                [cid, cid], source='cli', priority=False,
            )
        )
        self.assertEqual(list(first.keys()), [cid])
        self.assertEqual(first[cid], 'new')
        self.assertEqual(
            await self.redis.zcard(_tier_key(0)), 1,
        )
        created_at: str = await self.redis.hget(
            _meta_key(cid), 'created_at',
        )
        second: dict[str, str] = (
            await self.queue.enqueue_new_many(
                [cid], source='cli', priority=False,
            )
        )
        self.assertEqual(second, {cid: 'scheduled'})
        again: str = await self.redis.hget(
            _meta_key(cid), 'created_at',
        )
        self.assertEqual(again, created_at)

    async def test_each_inventory_key_detected_including_empty_value(
        self,
    ) -> None:
        inv_key: str
        kind: str
        for index, (inv_key, kind) in enumerate(INVENTORY_KEYS):
            cid: str = _cid(f'iv{index}')
            if kind == 'hash':
                await self.redis.hset(inv_key, cid, '')
            else:
                await self.redis.sadd(inv_key, cid)
            self.assertEqual(
                await self.queue.precheck_inventories(
                    [cid],
                ),
                {cid},
            )
            await self.redis.delete(inv_key)
            index += 1
        self.assertEqual(
            await self.queue.precheck_inventories([]),
            set(),
        )

    async def test_wrong_type_inventory_key_raises(
        self,
    ) -> None:
        cid: str = _cid('wti0')
        await self.redis.set(
            'rss:youtube:creators', 'not-a-hash',
        )
        with self.assertRaises(ResponseError):
            await self.queue.precheck_inventories([cid])

    async def test_wrong_type_meta_raises_without_write(
        self,
    ) -> None:
        cid: str = _cid('wtm0')
        meta_key: str = _meta_key(cid)
        await self.redis.set(meta_key, 'oops')
        with self.assertRaises(ResponseError):
            await self.queue.enqueue_new_many(
                [cid], source='cli', priority=False,
            )
        score: float | None = await self.redis.zscore(
            _tier_key(0), _member(cid),
        )
        self.assertIsNone(score)

    async def test_wrong_type_tier0_raises_without_write(
        self,
    ) -> None:
        cid: str = _cid('wt00')
        tier0: str = _tier_key(0)
        await self.redis.delete(tier0)
        await self.redis.hset(tier0, 'x', '1')
        with self.assertRaises(ResponseError):
            await self.queue.enqueue_new_many(
                [cid], source='cli', priority=False,
            )
        self.assertEqual(
            await self.redis.exists(_meta_key(cid)), 0,
        )

    async def test_request_bytes_covers_both_stages(
        self,
    ) -> None:
        cid: str = _cid('bts0')
        self.assertEqual(len(cid), 24)
        precheck: int = 0
        inv_key: str
        kind: str
        for inv_key, kind in INVENTORY_KEYS:
            command: str = (
                'HEXISTS' if kind == 'hash' else 'SISMEMBER'
            )
            precheck += _encoded_command_len(
                command, inv_key, cid,
            )
        keys: list[str] = self.queue._admit_keys(
            f'i:{cid}', self.queue._k_all_scheduled(),
        )
        digest: str = hashlib.sha1(
            _ADMIT_NEW_LUA.encode(),
        ).hexdigest()
        admission: int = _encoded_command_len(
            'EVALSHA',
            digest,
            str(len(keys)),
            *keys,
            f'i:{cid}',
            cid,
            '0',
            '',
            '0',
            ChannelState.SCHEDULED.value,
            str(len(keys) - 17),
        )
        self.assertEqual(
            self.queue.admission_request_bytes(cid),
            admission,
        )
        self.assertGreaterEqual(admission, precheck)
        self.assertEqual(len(keys), 20)
        self.assertGreater(admission, precheck)


if __name__ == '__main__':
    unittest.main()
