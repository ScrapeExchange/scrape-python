'''Interface tests for the extended ChannelScrapeQueue.

The Redis backend keeps today's behaviour; these tests pin the async
iterator form of ``iter_parked``, the ``top_parked`` selection order,
and the new no-ops the channel-state server will need.
'''

import json
import unittest
from typing import Any

import fakeredis.aioredis

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueue,
    ChannelScrapeQueueSettings,
    ChannelState,
    RedisChannelScrapeQueue,
)

NOW: float = 1_000_000.0


class _QueueInterfaceTestBase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.redis: fakeredis.aioredis.FakeRedis = (
            fakeredis.aioredis.FakeRedis(decode_responses=True)
        )
        self.settings: ChannelScrapeQueueSettings = (
            ChannelScrapeQueueSettings(channel_reschedule_jitter=0.0)
        )
        self.queue: RedisChannelScrapeQueue = RedisChannelScrapeQueue(
            self.redis, self.settings,
        )

    async def asyncTearDown(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()


class TestIterParked(_QueueInterfaceTestBase):

    async def test_iter_parked_yields_all(self) -> None:
        member: str
        for index in range(30):
            member = f'i:UC{index:03d}'
            await self.redis.hset(
                self.queue._k_state(ChannelState.LOW_SUBS),
                member,
                json.dumps({'subscriber_count': str(index)}),
            )
        await self.redis.hset(
            self.queue._k_state(ChannelState.LOW_SUBS),
            'i:UCbad',
            'not json',
        )
        pairs: list[tuple[str, dict[str, Any]]] = [
            (member, record)
            async for member, record in self.queue.iter_parked(
                ChannelState.LOW_SUBS,
            )
        ]
        found: dict[str, dict[str, Any]] = dict(pairs)
        self.assertEqual(len(found), 31)
        self.assertEqual(found['i:UC000']['subscriber_count'], '0')
        self.assertEqual(found['i:UC029']['subscriber_count'], '29')
        self.assertEqual(found['i:UCbad'], {})


class TestTopParked(_QueueInterfaceTestBase):

    async def _park(
        self, channel_id: str, record: dict[str, Any],
    ) -> None:
        await self.redis.hset(
            self.queue._k_state(ChannelState.LOW_SUBS),
            f'i:{channel_id}',
            json.dumps(record),
        )

    async def test_top_parked_orders_never_checked_then_largest(
        self,
    ) -> None:
        await self._park('UCchecked_old', {
            'subscriber_count': '100', 'checked_at': NOW - 100.0,
        })
        await self._park('UCchecked_recent', {
            'subscriber_count': '9000', 'checked_at': NOW + 100.0,
        })
        await self._park('UCnever_small', {
            'subscriber_count': '50',
        })
        await self._park('UCnever_large', {
            'subscriber_count': '200',
        })
        await self._park('UCnever_unknown', {})
        await self._park('UCchecked_unknown', {
            'checked_at': NOW - 100.0,
        })
        top: list[tuple[str, dict[str, Any]]] = (
            await self.queue.top_parked(
                ChannelState.LOW_SUBS, 5, checked_before=NOW,
            )
        )
        order: list[str] = [member for member, _ in top]
        self.assertEqual(order, [
            'i:UCnever_large',
            'i:UCnever_small',
            'i:UCnever_unknown',
            'i:UCchecked_old',
            'i:UCchecked_unknown',
        ])
        limited: list[tuple[str, dict[str, Any]]] = (
            await self.queue.top_parked(
                ChannelState.LOW_SUBS, 2, checked_before=NOW,
            )
        )
        self.assertEqual(
            [member for member, _ in limited],
            ['i:UCnever_large', 'i:UCnever_small'],
        )


class TestTouchAndRelease(_QueueInterfaceTestBase):

    async def test_touch_is_noop_true(self) -> None:
        before: dict[str, str] = await self.redis.hgetall(
            self.queue._k_state(ChannelState.LOW_SUBS),
        )
        self.assertTrue(await self.queue.touch('UCabcdefghijklmnopqrstuv'))
        after: dict[str, str] = await self.redis.hgetall(
            self.queue._k_state(ChannelState.LOW_SUBS),
        )
        self.assertEqual(before, after)

    async def test_require_delayed_release_is_noop(self) -> None:
        self.assertIsNone(await self.queue.require_delayed_release())

    async def test_mark_low_subs_released_adds_to_set(self) -> None:
        await self.queue.mark_low_subs_released('UCabcdefghijklmnopqrstuv')
        self.assertTrue(await self.redis.sismember(
            'youtube:channel:low_subs_released',
            'UCabcdefghijklmnopqrstuv',
        ))


class TestIterScheduled(_QueueInterfaceTestBase):

    async def test_iter_scheduled_yields_member_and_due(self) -> None:
        key: str = self.queue._k_scheduled(1)
        await self.redis.zadd(key, {
            'i:UCa': 100.5,
            'i:UCb': 200.0,
        })
        pairs: list[tuple[str, float]] = [
            (member, due)
            async for member, due in self.queue.iter_scheduled(1)
        ]
        self.assertEqual(sorted(pairs), [
            ('i:UCa', 100.5),
            ('i:UCb', 200.0),
        ])


class TestPublicRedisHelpers(_QueueInterfaceTestBase):

    async def test_num_tiers_matches_configured_tiers(self) -> None:
        self.assertGreater(self.queue.num_tiers, 0)
        self.assertEqual(
            self.queue.num_tiers,
            len(self.queue._tiers),
        )

    async def test_key_accessors(self) -> None:
        self.assertEqual(
            self.queue.scheduled_tier_key(2),
            self.queue._k_scheduled(2),
        )
        self.assertEqual(
            self.queue.scheduled_tier_keys(),
            self.queue._k_all_scheduled(),
        )
        self.assertEqual(
            self.queue.state_key(ChannelState.LOW_SUBS),
            self.queue._k_state(ChannelState.LOW_SUBS),
        )
        self.assertEqual(
            self.queue.unresolved_key(),
            self.queue._k_unresolved(),
        )

    async def test_iter_key_members_yields_zset_and_hash(self) -> None:
        await self.redis.zadd(
            self.queue.scheduled_tier_key(0),
            {'i:UCa': 100.5, 'i:UCb': 200.0},
        )
        await self.redis.hset(
            self.queue.state_key(ChannelState.LOW_SUBS),
            'i:UCc',
            '',
        )
        zset: list[tuple[str, float | None]] = [
            (member, score)
            async for member, score in self.queue.iter_key_members(
                self.queue.scheduled_tier_key(0),
                'zset',
                batch_size=10,
            )
        ]
        self.assertEqual(sorted(zset), [
            ('i:UCa', 100.5), ('i:UCb', 200.0),
        ])
        hashed: list[tuple[str, float | None]] = [
            (member, score)
            async for member, score in self.queue.iter_key_members(
                self.queue.state_key(ChannelState.LOW_SUBS),
                'hash',
                batch_size=10,
            )
        ]
        self.assertEqual(hashed, [('i:UCc', None)])

    async def test_clear_all_keys_leaves_other_namespaces(self) -> None:
        await self.redis.zadd(
            self.queue.scheduled_tier_key(0), {'i:UCa': 1.0},
        )
        await self.redis.hset('rss:youtube:creators', 'UCa', 'a')
        await self.queue.clear_all_keys()
        self.assertFalse(await self.redis.exists(
            self.queue.scheduled_tier_key(0),
        ))
        self.assertTrue(await self.redis.exists(
            'rss:youtube:creators',
        ))

    async def test_scan_scheduled_tier_keys_sorted(self) -> None:
        await self.redis.zadd(
            self.queue.scheduled_tier_key(2), {'i:UCa': 1.0},
        )
        await self.redis.zadd(
            self.queue.scheduled_tier_key(0), {'i:UCb': 1.0},
        )
        found: list[tuple[int, str]] = (
            await self.queue.scan_scheduled_tier_keys(batch_size=10)
        )
        self.assertEqual(found, [
            (0, self.queue.scheduled_tier_key(0)),
            (2, self.queue.scheduled_tier_key(2)),
        ])

    async def test_backfill_scheduled_batch_dry_run_writes_nothing(
        self,
    ) -> None:
        await self.queue.enqueue_scheduled(
            'UCknown000000000000000000',
            source='test',
        )
        added: int
        known: int
        added, known = await self.queue.backfill_scheduled_batch(
            ['UCknown000000000000000000', 'UCnew00000000000000000000'],
            [0, 1],
            source='rss',
            dry_run=True,
        )
        self.assertEqual((added, known), (1, 1))
        self.assertFalse(await self.redis.exists(
            self.queue._k_meta('i:UCnew00000000000000000000'),
        ))

    async def test_backfill_scheduled_batch_writes_tier_and_meta(
        self,
    ) -> None:
        added: int
        known: int
        added, known = await self.queue.backfill_scheduled_batch(
            ['UCnew00000000000000000000'],
            [1],
            source='rss',
            dry_run=False,
        )
        self.assertEqual((added, known), (1, 0))
        member: str = 'i:UCnew00000000000000000000'
        self.assertEqual(
            await self.redis.zscore(
                self.queue.scheduled_tier_key(1), member,
            ),
            0.0,
        )
        self.assertEqual(
            await self.redis.hget(
                self.queue._k_tiers(), 'UCnew00000000000000000000',
            ),
            '1',
        )
        meta: dict[str, str] = await self.queue.get_meta(member)
        self.assertEqual(meta['state'], 'scheduled')
        self.assertEqual(meta['source'], 'rss')

    async def test_move_scheduled_member_preserves_score(self) -> None:
        member: str = 'i:UCa'
        await self.redis.zadd(
            self.queue.scheduled_tier_key(2), {member: 123.5},
        )
        moved: float | None = await self.queue.move_scheduled_member(
            2, 1, tier_field='UCa', new_tier=1, member=member,
        )
        self.assertEqual(moved, 123.5)
        self.assertIsNone(await self.redis.zscore(
            self.queue.scheduled_tier_key(2), member,
        ))
        self.assertEqual(
            await self.redis.zscore(
                self.queue.scheduled_tier_key(1), member,
            ),
            123.5,
        )
        self.assertEqual(
            await self.redis.hget(self.queue._k_tiers(), 'UCa'),
            '1',
        )


class TestMembersPresent(_QueueInterfaceTestBase):

    async def test_scheduled_parked_and_unresolved_are_present(
        self,
    ) -> None:
        scheduled: str = 'i:UCsched'
        parked: str = 'i:UCparked'
        unresolved: str = 'i:UCunres'
        absent: str = 'i:UCabsent'
        await self.redis.zadd(
            self.queue.scheduled_tier_key(1), {scheduled: 0.0},
        )
        await self.redis.hset(
            self.queue._k_state(ChannelState.REMOVED), parked, '{}',
        )
        await self.redis.zadd(
            self.queue._k_unresolved(), {unresolved: 1.0},
        )
        present: set[str] = await self.queue.members_present(
            [scheduled, parked, unresolved, absent],
        )
        self.assertEqual(present, {scheduled, parked, unresolved})

    async def test_active_only_excludes_terminal_parked(self) -> None:
        scheduled: str = 'i:UCsched'
        parked: str = 'i:UCparked'
        unresolved: str = 'i:UCunres'
        await self.redis.zadd(
            self.queue.scheduled_tier_key(1), {scheduled: 1.0},
        )
        await self.redis.hset(
            self.queue._k_state(ChannelState.LOW_SUBS), parked, '{}',
        )
        await self.redis.zadd(
            self.queue._k_unresolved(), {unresolved: 1.0},
        )
        present: set[str] = await self.queue.members_present(
            [scheduled, parked, unresolved], active_only=True,
        )
        self.assertEqual(present, {scheduled, unresolved})

    async def test_meta_state_alone_is_not_presence(self) -> None:
        member: str = 'i:UCmetaonly'
        await self.redis.hset(
            self.queue._k_meta(member),
            mapping={'state': ChannelState.SCHEDULED.value},
        )
        self.assertEqual(
            await self.queue.members_present([member]), set(),
        )

    async def test_zset_member_without_meta_is_present(self) -> None:
        member: str = 'i:UCzsetonly'
        await self.redis.zadd(
            self.queue.scheduled_tier_key(0), {member: 2.0},
        )
        self.assertEqual(
            await self.queue.members_present([member]), {member},
        )


class TestGetMetaFields(_QueueInterfaceTestBase):

    async def test_returns_values_and_none(self) -> None:
        member: str = 'i:UCfields'
        await self.redis.hset(
            self.queue._k_meta(member),
            mapping={'handle': 'someone', 'state': 'scheduled'},
        )
        fields: dict[str, dict[str, str | None]] = (
            await self.queue.get_meta_fields(
                [member, 'i:UCmissing'], ['handle', 'state'],
            )
        )
        self.assertEqual(
            fields[member],
            {'handle': 'someone', 'state': 'scheduled'},
        )
        self.assertEqual(
            fields['i:UCmissing'],
            {'handle': None, 'state': None},
        )

    async def test_empty_inputs(self) -> None:
        self.assertEqual(
            await self.queue.get_meta_fields([], ['handle']), {},
        )
        self.assertEqual(
            await self.queue.get_meta_fields(['i:UCx'], []),
            {'i:UCx': {}},
        )


class TestAbcDeclaresInterface(unittest.TestCase):

    def test_abc_declares_interface(self) -> None:
        names: tuple[str, ...] = (
            'touch',
            'get_scrape_progress',
            'count_listing',
            'mark_low_subs_released',
            'iter_parked',
            'top_parked',
            'iter_scheduled',
            'topic_tier',
            'members_present',
            'get_meta_fields',
        )
        name: str
        for name in names:
            method: Any = getattr(ChannelScrapeQueue, name)
            self.assertTrue(
                getattr(method, '__isabstractmethod__', False),
                f'{name} is not abstract',
            )
        self.assertEqual(RedisChannelScrapeQueue.backend, 'redis')
        self.assertIsInstance(
            ChannelScrapeQueue.__dict__['num_tiers'], property,
        )
        self.assertTrue(
            ChannelScrapeQueue.__dict__['num_tiers'].fget
            .__isabstractmethod__,
        )



class TestScanPageSize(_QueueInterfaceTestBase):
    '''Without a COUNT hint Redis returns 10 entries per SCAN round
    trip; the iterators must pass their page size.'''

    async def test_iterators_pass_page_size(self) -> None:
        calls: list[tuple[str, int | None]] = []
        hscan_iter = self.redis.hscan_iter
        zscan_iter = self.redis.zscan_iter

        def spy_hscan(name: str, *args: Any, **kwargs: Any) -> Any:
            calls.append(('hscan', kwargs.get('count')))
            return hscan_iter(name, *args, **kwargs)

        def spy_zscan(name: str, *args: Any, **kwargs: Any) -> Any:
            calls.append(('zscan', kwargs.get('count')))
            return zscan_iter(name, *args, **kwargs)

        self.redis.hscan_iter = spy_hscan  # type: ignore[method-assign]
        self.redis.zscan_iter = spy_zscan  # type: ignore[method-assign]
        async for _ in self.queue.iter_parked(ChannelState.LOW_SUBS):
            pass
        async for _ in self.queue.iter_scheduled(0, page_size=250):
            pass
        self.assertEqual(calls, [('hscan', 1000), ('zscan', 250)])

if __name__ == '__main__':
    unittest.main()
