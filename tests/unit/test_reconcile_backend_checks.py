'''The reconcile audit and repair on the channel-state server backend.

The cross-checks against RSS and creator-map state run on both
backends and must agree; checks that only exist because channel state
was spread over Redis keys are skipped on the server backend, and
repairs use the queue's state commands instead of writing channel keys.
'''

import json
import unittest
from typing import Any

import fakeredis.aioredis

from scrape_exchange.channel_queue_reconcile import (
    ChannelQueueAuditor,
    ChannelQueueRepairer,
    RepairOptions,
)
from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueueSettings,
    ChannelState,
    RedisChannelScrapeQueue,
)

KEY_RSS_CREATORS: str = 'rss:youtube:creators'
KEY_RSS_SUPPRESSED: str = 'rss:youtube:suppressed'
KEY_CREATOR_MAP: str = 'youtube:creator_map'

CROSS_KINDS: tuple[str, ...] = (
    'rss_creator_missing_channel_state',
    'channel_state_missing_rss_accounting',
    'channel_state_missing_rss_unseedable',
    'channel_terminal_missing_rss_suppression',
    'rss_suppressed_channel_active',
    'identity_map_missing_for_channel_state',
)

REDIS_ONLY_KINDS: tuple[str, ...] = (
    'meta_scheduled_missing_zset',
    'meta_pending_missing_unresolved',
    'meta_terminal_missing_hash',
    'zset_missing_meta',
    'terminal_hash_missing_meta',
    'terminal_hash_meta_disagrees',
    'scheduled_tier_mismatch',
    'member_in_multiple_states',
)

REDIS_ONLY_REPAIR_MODES: tuple[str, ...] = (
    'meta-orphans',
    'meta-cache',
    'state-membership',
    'tier-placement',
    'unresolved-revive',
)


def _cid(index: int) -> str:
    return f'UC{index:022d}'


class FakeServerQueue:
    '''An in-memory ChannelScrapeQueue with ``backend == 'server'``.

    Implements the interface methods reconcile uses; everything else
    is deliberately absent so an accidental private Redis read fails.
    '''

    backend: str = 'server'

    def __init__(self, num_tiers: int = 5) -> None:
        self.num_tiers: int = num_tiers
        self.scheduled: dict[int, dict[str, float]] = {
            tier: {} for tier in range(num_tiers)
        }
        self.unresolved: dict[str, float] = {}
        self.parked: dict[ChannelState, dict[str, str]] = {
            state: {} for state in ChannelState.terminal_states()
        }
        self.meta: dict[str, dict[str, str]] = {}
        self.enqueue_calls: list[tuple[str, str]] = []
        self.set_meta_calls: list[tuple[str, dict[str, str]]] = []

    async def iter_scheduled(self, tier: int, *, page_size: int = 1000):
        member: str
        due: float
        for member, due in list(self.scheduled[tier].items()):
            yield member, due

    async def iter_parked(
        self, state: ChannelState, *, page_size: int = 1000,
    ):
        member: str
        raw: str
        for member, raw in list(self.parked[state].items()):
            try:
                record: Any = json.loads(raw)
            except ValueError:
                record = {}
            if not isinstance(record, dict):
                record = {}
            yield member, record

    async def members_present(
        self, members: list[str], *, active_only: bool = False,
    ) -> set[str]:
        present: set[str] = set()
        member: str
        for member in members:
            if any(
                member in self.scheduled[tier]
                for tier in range(self.num_tiers)
            ):
                present.add(member)
            elif member in self.unresolved:
                present.add(member)
            elif not active_only and any(
                member in self.parked[state]
                for state in ChannelState.terminal_states()
            ):
                present.add(member)
        return present

    async def get_meta_fields(
        self, members: list[str], fields: list[str],
    ) -> dict[str, dict[str, str | None]]:
        return {
            member: {
                field: self.meta.get(member, {}).get(field)
                for field in fields
            }
            for member in members
        }

    async def count_by_state(self) -> dict[ChannelState, int]:
        counts: dict[ChannelState, int] = {
            ChannelState.SCHEDULED: sum(
                len(self.scheduled[tier])
                for tier in range(self.num_tiers)
            ),
            ChannelState.PENDING_RESOLUTION: len(self.unresolved),
        }
        state: ChannelState
        for state in ChannelState.terminal_states():
            counts[state] = len(self.parked[state])
        return counts

    async def count_by_tier(self) -> dict[int, int]:
        return {
            tier: len(self.scheduled[tier])
            for tier in range(self.num_tiers)
        }

    async def enqueue_scheduled(
        self, channel_id: str, *, source: str, priority: bool = False,
    ) -> bool:
        member: str = f'i:{channel_id}'
        self.enqueue_calls.append((channel_id, source))
        if await self.members_present([member]):
            return False
        self.scheduled[0][member] = 0.0
        self.meta.setdefault(member, {})['state'] = (
            ChannelState.SCHEDULED.value
        )
        return True

    async def set_meta(self, member: str, **fields: str) -> None:
        self.set_meta_calls.append((member, dict(fields)))
        self.meta.setdefault(member, {}).update(fields)


async def _seed_redis(
    redis: fakeredis.aioredis.FakeRedis,
    queue: RedisChannelScrapeQueue,
) -> None:
    await redis.zadd(
        queue._k_scheduled(0),
        {f'i:{_cid(0)}': 1.0, f'i:{_cid(1)}': 2.0,
         f'i:{_cid(3)}': 3.0},
    )
    await redis.hset(
        queue._k_meta(f'i:{_cid(0)}'),
        mapping={'state': 'scheduled', 'handle': 'h0'},
    )
    await redis.hset(
        queue._k_meta(f'i:{_cid(1)}'),
        mapping={'state': 'scheduled', 'handle': 'h1'},
    )
    await redis.hset(
        queue._k_state(ChannelState.REMOVED), f'i:{_cid(2)}', '{}',
    )
    await redis.hset(KEY_RSS_CREATORS, _cid(100), 'h100')
    await redis.hset(KEY_RSS_SUPPRESSED, _cid(1), '{}')
    await redis.hset(KEY_CREATOR_MAP, _cid(0), 'h0')


def _seed_fake(queue: FakeServerQueue) -> None:
    queue.scheduled[0] = {
        f'i:{_cid(0)}': 1.0,
        f'i:{_cid(1)}': 2.0,
        f'i:{_cid(3)}': 3.0,
    }
    queue.meta[f'i:{_cid(0)}'] = {
        'state': 'scheduled', 'handle': 'h0',
    }
    queue.meta[f'i:{_cid(1)}'] = {
        'state': 'scheduled', 'handle': 'h1',
    }
    queue.parked[ChannelState.REMOVED][f'i:{_cid(2)}'] = '{}'


class _BackendTestCase(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.redis_queue: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(
                self.redis, ChannelScrapeQueueSettings(),
            )
        )
        self.fake: FakeServerQueue = FakeServerQueue()
        await _seed_redis(self.redis, self.redis_queue)
        _seed_fake(self.fake)

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()

    async def _scan(self, queue: Any) -> dict[str, Any]:
        auditor: ChannelQueueAuditor = ChannelQueueAuditor(
            queue, self.redis, batch_size=1000, sample_size=100,
        )
        return (await auditor.scan()).to_dict()


class TestServerBackendChecks(_BackendTestCase):

    async def test_server_backend_skips_redis_only_checks(self) -> None:
        report: dict[str, Any] = await self._scan(self.fake)
        drift: dict[str, Any] = report['drift']
        self.assertEqual(set(drift), set(CROSS_KINDS))
        kind: str
        for kind in REDIS_ONLY_KINDS:
            self.assertNotIn(kind, drift)
        for kind in CROSS_KINDS:
            self.assertGreater(drift[kind]['count'], 0, kind)

    async def test_server_backend_matches_redis_on_cross_checks(
        self,
    ) -> None:
        redis_report: dict[str, Any] = await self._scan(
            self.redis_queue,
        )
        server_report: dict[str, Any] = await self._scan(self.fake)
        kind: str
        for kind in CROSS_KINDS:
            self.assertEqual(
                server_report['drift'][kind]['count'],
                redis_report['drift'][kind]['count'],
                kind,
            )
            self.assertEqual(
                server_report['drift'][kind]['samples'],
                redis_report['drift'][kind]['samples'],
                kind,
            )

    async def test_server_inspected_has_no_channel_meta(self) -> None:
        report: dict[str, Any] = await self._scan(self.fake)
        inspected: dict[str, int] = report['inspected']
        self.assertEqual(inspected['rss_creators'], 1)
        self.assertEqual(inspected['rss_suppressed'], 1)
        self.assertEqual(inspected['scheduled_members'], 3)
        self.assertEqual(inspected['unresolved_members'], 0)
        self.assertNotIn('channel_meta', inspected)


class TestServerBackendRepairs(_BackendTestCase):

    async def asyncSetUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.redis_queue = RedisChannelScrapeQueue(
            self.redis, ChannelScrapeQueueSettings(),
        )
        self.fake = FakeServerQueue()
        await self.redis.hset(KEY_RSS_CREATORS, _cid(100), 'h100')

    async def test_repairs_use_state_commands(self) -> None:
        channel_id: str = _cid(100)
        repairer: ChannelQueueRepairer = ChannelQueueRepairer(
            self.fake, self.redis,
        )
        counts: dict[str, int] = await repairer.repair(
            RepairOptions(mode='rss-missing', due_now=True),
        )
        self.assertEqual(counts, {'rss-missing': 1})
        self.assertEqual(
            self.fake.enqueue_calls,
            [(channel_id, 'reconcile')],
        )
        self.assertEqual(len(self.fake.set_meta_calls), 1)
        member: str
        fields: dict[str, str]
        member, fields = self.fake.set_meta_calls[0]
        self.assertEqual(member, f'i:{channel_id}')
        self.assertEqual(
            set(fields), {'reconciled_at', 'reconcile_reason'},
        )
        self.assertEqual(
            fields['reconcile_reason'],
            'rss_creator_missing_channel_state',
        )
        channel_keys: list[str] = [
            key async for key in self.redis.scan_iter(
                match='youtube:channel:*',
            )
        ]
        self.assertEqual(channel_keys, [])

    async def test_redis_only_repair_refused_on_server(self) -> None:
        repairer: ChannelQueueRepairer = ChannelQueueRepairer(
            self.fake, self.redis,
        )
        mode: str
        for mode in REDIS_ONLY_REPAIR_MODES:
            with self.assertRaisesRegex(
                ValueError, 'needs the redis backend',
            ):
                await repairer.repair(RepairOptions(mode=mode))
        self.assertEqual(self.fake.enqueue_calls, [])
        self.assertEqual(self.fake.set_meta_calls, [])
        channel_keys: list[str] = [
            key async for key in self.redis.scan_iter(
                match='youtube:channel:*',
            )
        ]
        self.assertEqual(channel_keys, [])


if __name__ == '__main__':
    unittest.main()
