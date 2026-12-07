'''Backend-neutral behaviour tests for ChannelScrapeQueue.

The mixin asserts only the public behaviour both backends must share:
the Redis queue today and the channel-server client once it is wired
in. It never inspects Redis keys, so a server run proves the server
matches the reference behaviour instead of proving the keys match.

Run it through ``test_channel_queue_behaviour_redis`` (fakeredis) and
``tests/integration/test_channel_queue_behaviour_server`` (a real
channel-server).
'''

import asyncio
import json
import time
import unittest

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeProgress,
    ChannelScrapeQueue,
    ChannelScrapeQueueSettings,
    ChannelState,
)

#: Valid channel IDs: UC, 21 base64url characters, one of A/Q/g/w.
ID_A: str = 'UC' + 'A' * 22
ID_B: str = 'UC' + 'B' * 21 + 'Q'
ID_C: str = 'UC' + 'C' * 21 + 'g'
MEMBER_A: str = f'i:{ID_A}'
MEMBER_B: str = f'i:{ID_B}'
MEMBER_C: str = f'i:{ID_C}'


def behaviour_settings() -> ChannelScrapeQueueSettings:
    '''The settings every backend is exercised with.

    Two tiers: 0 for 1,000+ subscribers (7-day interval) and a
    no-respawn catch-all with a ``-1`` interval. Jitter is off so due
    times are exact, and the retry delays are one second so the tests
    can wait for a channel to become due: the server uses its own
    clock, so a test cannot fast-forward ``pop_scheduled(now=...)``.
    The server must be started with two tiers.
    '''
    return ChannelScrapeQueueSettings(
        channel_reschedule_jitter=0.0,
        channel_priority_queues='7:1000,0:0',
        channel_partial_retry_seconds=1,
        channel_not_found_retry_seconds=1,
        channel_unavailable_soft_retry_seconds=1,
    )


class ChannelQueueBehaviour(unittest.IsolatedAsyncioTestCase):
    '''Behaviour every ChannelScrapeQueue backend must implement.'''

    queue: ChannelScrapeQueue

    async def make_queue(self) -> ChannelScrapeQueue:
        raise NotImplementedError

    async def close_queue(self) -> None:
        raise NotImplementedError

    async def asyncSetUp(self) -> None:
        self.queue = await self.make_queue()

    async def asyncTearDown(self) -> None:
        await self.close_queue()

    async def test_enqueue_pop_complete_per_tier(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(
            ID_A, source='test', priority=True,
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A],
        )
        progress: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(ID_A, existing=False)
        )
        await self.queue.update_tier(
            ID_A, sub_count=5_000, now=now, progress=progress,
        )
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.SCHEDULED,
        )
        # Tier 0 re-scrapes weekly, so it is not due before then.
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [],
        )
        scheduled: dict[str, float] = {
            member: due
            async for member, due in self.queue.iter_scheduled(0)
        }
        self.assertAlmostEqual(
            scheduled[MEMBER_A], time.time() + 7 * 24 * 60 * 60,
            delta=5,
        )

    async def test_no_respawn_tier_drops_the_channel(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(
            ID_B, source='test', priority=True,
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_B],
        )
        self.assertEqual(self.queue.tier_for_sub_count(500), 1)
        progress: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(ID_B, existing=False)
        )
        await self.queue.update_tier(
            ID_B, sub_count=500, now=now, progress=progress,
        )
        self.assertEqual(
            await self.queue.get_state(MEMBER_B),
            ChannelState.SCHEDULED,
        )
        scheduled: list[str] = [
            member
            for tier in range(self.queue.num_tiers)
            async for member, _due in self.queue.iter_scheduled(tier)
        ]
        self.assertEqual(scheduled, [])
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=time.time()), [],
        )

    async def test_iter_scheduled_hides_popped_channels(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(
            ID_A, source='test', priority=True,
        )
        listed: list[str] = [
            member async for member, _due in self.queue.iter_scheduled(0)
        ]
        self.assertEqual(listed, [MEMBER_A])
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A],
        )
        # A popped channel is out with a worker: the Redis queue walks
        # the zset, which the pop removed it from, and the server must
        # skip it too.
        self.assertEqual(
            [member async for member, _due in self.queue.iter_scheduled(0)],
            [],
        )
        progress: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(ID_A, existing=False)
        )
        await self.queue.update_tier(
            ID_A, sub_count=5_000, now=now, progress=progress,
        )
        self.assertEqual(
            [member async for member, _due in self.queue.iter_scheduled(0)],
            [MEMBER_A],
        )

    async def test_partial_scrape_retried_then_capped(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(
            ID_A, source='test', priority=True,
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A],
        )
        for attempt in range(3):
            retried: bool | None = await self.queue.mark_partial(
                ID_A, last_error='half listed', now=time.time(),
            )
            self.assertTrue(retried, f'attempt {attempt}')
            self.assertEqual(
                await self.queue.get_state(MEMBER_A),
                ChannelState.SCHEDULED,
            )
            # The retry delay is one second (see behaviour_settings).
            self.assertEqual(
                await self.queue.pop_scheduled(
                    10, now=time.time(),
                ),
                [],
            )
            await asyncio.sleep(1.2)
            self.assertEqual(
                await self.queue.pop_scheduled(
                    10, now=time.time(),
                ),
                [ID_A],
            )
        capped: bool | None = await self.queue.mark_partial(
            ID_A, last_error='half listed', now=now,
        )
        self.assertFalse(capped)

    async def test_soft_unavailable_escalates_to_hard(self) -> None:
        await self.queue.enqueue_scheduled(ID_A, source='test')
        await self.queue.mark_soft_unavailable(
            ID_A, last_error='boom',
        )
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.SOFT_UNAVAILABLE,
        )
        await self.queue.mark_soft_unavailable(
            ID_A, last_error='boom again',
        )
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.SOFT_UNAVAILABLE,
        )
        await self.queue.mark_soft_unavailable(
            ID_A, last_error='boom thrice',
        )
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.HARD_UNAVAILABLE,
        )
        counts: dict[ChannelState, int] = (
            await self.queue.count_by_state()
        )
        self.assertEqual(counts[ChannelState.HARD_UNAVAILABLE], 1)

    async def test_not_found_confirmed_at_threshold(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(
            ID_A, source='test', priority=True,
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A],
        )
        self.assertFalse(await self.queue.mark_not_found_confirmed(
            MEMBER_A, last_error='404',
        ))
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.SCHEDULED,
        )
        await asyncio.sleep(1.2)
        self.assertEqual(
            await self.queue.pop_scheduled(
                10, now=time.time(),
            ),
            [ID_A],
        )
        self.assertFalse(await self.queue.mark_not_found_confirmed(
            MEMBER_A, last_error='404',
        ))
        self.assertTrue(await self.queue.mark_not_found_confirmed(
            MEMBER_A, last_error='404',
        ))
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.NOT_FOUND,
        )

    async def test_force_rescrape_revives_a_terminal_channel(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(ID_A, source='test')
        await self.queue.mark(
            MEMBER_A, state=ChannelState.LOW_SUBS, note='parked',
        )
        await self.queue.force_rescrape(
            MEMBER_A, mode='full', now=now,
        )
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.SCHEDULED,
        )
        meta: dict[str, str] = await self.queue.get_meta(MEMBER_A)
        self.assertEqual(meta.get('force_rescrape_mode'), 'full')
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A],
        )
        await self.queue.clear_force_rescrape(MEMBER_A)
        meta = await self.queue.get_meta(MEMBER_A)
        self.assertNotIn('force_rescrape_mode', meta)

    async def test_unmark_makes_a_terminal_channel_due_now(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(ID_A, source='test')
        await self.queue.mark(
            MEMBER_A, state=ChannelState.LOW_SUBS,
        )
        await self.queue.unmark(MEMBER_A)
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.SCHEDULED,
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A],
        )

    async def test_requeue_interrupted_puts_it_back_due_now(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(
            ID_A, source='test', priority=True,
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A],
        )
        self.assertTrue(
            await self.queue.requeue_interrupted(ID_A, now=now),
        )
        self.assertFalse(
            await self.queue.requeue_interrupted(ID_A, now=now),
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A],
        )

    async def test_backoff_moves_a_queued_channel_only(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(
            ID_A, source='test', priority=True,
        )
        await self.queue.requeue_with_backoff(
            ID_A, seconds=1, now=now,
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=time.time()), [],
        )
        await asyncio.sleep(1.2)
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=time.time()), [ID_A],
        )
        # A popped channel is in no zset: the same call is a no-op.
        await self.queue.requeue_with_backoff(
            ID_A, seconds=1, now=now,
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=time.time()), [],
        )

    async def test_low_subs_park_and_recheck(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(ID_A, source='test')
        await self.queue.mark(
            MEMBER_A, state=ChannelState.LOW_SUBS, note='parked',
            extra={'subscriber_count': 42, 'checked_at': int(now)},
        )
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.LOW_SUBS,
        )
        due: list[tuple[str, dict[str, object]]] = (
            await self.queue.top_parked(
                ChannelState.LOW_SUBS, 10,
                checked_before=now + 1,
            )
        )
        self.assertEqual([member for member, _ in due], [MEMBER_A])
        fields: dict[str, object] = due[0][1]
        value: object = fields.get('subscriber_count')
        self.assertIsNotNone(value)
        self.assertEqual(int(str(value)), 42)
        ok: bool = await self.queue.update_parked_record(
            MEMBER_A, ChannelState.LOW_SUBS,
            {'checked_at': int(now) + 10},
        )
        self.assertTrue(ok)
        await self.queue.unmark(MEMBER_A)
        self.assertEqual(
            await self.queue.get_state(MEMBER_A),
            ChannelState.SCHEDULED,
        )
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A],
        )

    async def test_listing_resume_round_trip(self) -> None:
        await self.queue.enqueue_scheduled(ID_A, source='test')
        resume: str = json.dumps({'videos': 'token-1', 'shorts': ''})
        await self.queue.set_meta(
            MEMBER_A, listing_resume=resume,
        )
        meta: dict[str, str] = await self.queue.get_meta(MEMBER_A)
        self.assertEqual(meta.get('listing_resume'), resume)
        await self.queue.delete_meta(MEMBER_A, 'listing_resume')
        meta = await self.queue.get_meta(MEMBER_A)
        self.assertNotIn('listing_resume', meta)

    async def test_scrape_progress_initialises_and_advances(self) -> None:
        await self.queue.enqueue_scheduled(ID_A, source='test')
        await self.queue.enqueue_scheduled(ID_B, source='test')
        first: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(ID_A, existing=False)
        )
        self.assertEqual(
            (first.successful_scrapes, first.next_full_scrape), (0, 1),
        )
        again: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(ID_A, existing=True)
        )
        self.assertEqual(
            (again.successful_scrapes, again.next_full_scrape), (0, 1),
        )
        existing: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(ID_B, existing=True)
        )
        self.assertEqual(
            (existing.successful_scrapes,
             existing.next_full_scrape), (1, 11),
        )
        await self.queue.update_tier(
            ID_A, sub_count=5_000, now=time.time(),
            progress=first, full_scrape=True,
        )
        after: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(ID_A, existing=True)
        )
        self.assertEqual(
            (after.successful_scrapes, after.next_full_scrape),
            (1, 11),
        )

    async def test_counts_by_state_and_tier_exclude_popped(self) -> None:
        now: float = time.time()
        await self.queue.enqueue_scheduled(
            ID_A, source='test', priority=True,
        )
        await self.queue.enqueue_scheduled(
            ID_B, source='test', priority=True,
        )
        counts: dict[ChannelState, int] = (
            await self.queue.count_by_state()
        )
        self.assertEqual(counts[ChannelState.SCHEDULED], 2)
        self.assertEqual(counts[ChannelState.PENDING_RESOLUTION], 0)
        tiers: dict[int, int] = await self.queue.count_by_tier()
        self.assertEqual(tiers, {0: 2, 1: 0})
        self.assertEqual(
            await self.queue.pop_scheduled(10, now=now), [ID_A, ID_B],
        )
        counts = await self.queue.count_by_state()
        self.assertEqual(counts[ChannelState.SCHEDULED], 0)
        await self.queue.mark(MEMBER_C, state=ChannelState.LOW_SUBS)
        counts = await self.queue.count_by_state()
        self.assertEqual(counts[ChannelState.LOW_SUBS], 1)

    async def test_listing_counts_follow_scrape_progress(self) -> None:
        await self.queue.enqueue_scheduled(ID_A, source='test')
        buckets: dict[tuple[int, str], int] = (
            await self.queue.count_listing()
        )
        self.assertEqual(buckets.get((0, 'never_scraped')), 1)
        progress: ChannelScrapeProgress = (
            await self.queue.get_scrape_progress(ID_A, existing=False)
        )
        await self.queue.update_tier(
            ID_A, sub_count=5_000, now=time.time(),
            progress=progress, full_scrape=True,
        )
        buckets = await self.queue.count_listing()
        self.assertEqual(buckets.get((0, 'partial')), 1)
        self.assertEqual(buckets.get((0, 'never_scraped'), 0), 0)
