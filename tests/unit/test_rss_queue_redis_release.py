'''
Unit tests for RedisCreatorQueue.release() idempotency and
recover_claim() targeted orphan recovery.

Uses fakeredis with Lua scripting so no live Redis is required.
'''

import asyncio
import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch

try:
    import fakeredis.aioredis
    HAS_FAKEREDIS: bool = True
except ImportError:
    HAS_FAKEREDIS = False

from scrape_exchange.creator_queue import (
    RedisCreatorQueue,
    TierConfig,
)
from scrape_exchange.youtube.rescrape import (
    UNKNOWN_MIGRATION_DELAY_SECONDS,
)

TEST_PLATFORM: str = 'test'

DEFAULT_TIERS: list[TierConfig] = [
    TierConfig(
        tier=1,
        min_subscribers=1_000_000,
        interval_hours=4.0,
    ),
    TierConfig(
        tier=2,
        min_subscribers=100_000,
        interval_hours=12.0,
    ),
    TierConfig(
        tier=3,
        min_subscribers=0,
        interval_hours=48.0,
    ),
]


@unittest.skipUnless(
    HAS_FAKEREDIS,
    'fakeredis not installed',
)
class TestReleaseIdempotency(
    unittest.IsolatedAsyncioTestCase,
):
    '''
    release() must repair a missing tier hash entry instead of
    silently ZADDing into the fallback tier without recording
    the cid's tier. Otherwise the queue drifts into
    "zset orphan" state — cid is in queue:N but not in the
    tier hash, so reconciliation cannot tell where it belongs.
    '''

    async def _queue(self) -> RedisCreatorQueue:
        redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        q: RedisCreatorQueue = RedisCreatorQueue(
            redis_dsn='redis://fake',
            worker_id='w1',
            platform=TEST_PLATFORM,
        )
        q._redis = redis
        q._tiers = DEFAULT_TIERS
        q._key_queues = q._build_queue_keys(DEFAULT_TIERS)
        return q

    async def test_release_restores_missing_tier_hash_entry(
        self,
    ) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'

        # Simulate a cid that was claimed (no queue
        # membership) and whose tier hash entry is missing —
        # the exact orphan scenario produced by historical
        # schema drift.
        await q._redis.hset(q._key_claims, cid, 'w1')
        # _key_tiers has no entry for cid.

        await q.release(cid)

        # After release: cid must appear in SOME tier queue,
        # AND its tier hash entry must be present so future
        # reconciliation / update_tier can find it.
        tier_str: str | None = await q._redis.hget(
            q._key_tiers, cid,
        )
        self.assertIsNotNone(
            tier_str,
            msg=(
                'release() must write a tier hash entry '
                'when none exists, otherwise the cid '
                'becomes a zset orphan'
            ),
        )

        tier: int = int(tier_str)
        score: float | None = await q._redis.zscore(
            f'rss:{TEST_PLATFORM}:queue:{tier}', cid,
        )
        self.assertIsNotNone(
            score,
            msg=(
                'cid must be in the zset matching the '
                'tier hash entry'
            ),
        )
        self.assertGreater(score, 0)

    async def test_release_explicit_delay_shorter_than_tier(self) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        tier: int = 3
        await q._redis.hset(q._key_tiers, cid, str(tier))
        await q._redis.hset(q._key_claims, cid, 'w1')
        now: float = datetime.now(UTC).timestamp()
        await q.release(cid, delay_seconds=900)
        self.assertFalse(
            await q._redis.hexists(q._key_claims, cid),
        )
        score: float | None = await q._redis.zscore(
            q._queue_key(tier), cid,
        )
        self.assertIsNotNone(score)
        assert score is not None
        delay: float = float(score) - now
        self.assertGreater(delay, 850.0)
        self.assertLess(delay, 950.0)
        # The tier hash entry is preserved.
        self.assertEqual(
            await q._redis.hget(q._key_tiers, cid), str(tier),
        )

    async def test_release_unknown_deferral_exact_score_frozen_clock(
        self,
    ) -> None:
        # The RSS unknown-migration deferral releases with
        # delay_seconds=UNKNOWN_MIGRATION_DELAY_SECONDS. With a
        # frozen clock, a 24h tier interval and a 0.25
        # eligibility fraction, the actual Redis zset score must
        # be exactly now + one week: the explicit delay is not
        # scaled by the eligibility fraction nor floored by the
        # tier interval.
        q: RedisCreatorQueue = await self._queue()
        tiers: list[TierConfig] = [
            TierConfig(
                tier=1, min_subscribers=0, interval_hours=24.0,
            ),
        ]
        q._tiers = tiers
        q._key_queues = q._build_queue_keys(tiers)
        q._eligibility_fraction = 0.25
        cid: str = 'UCtest1234567890abcdef'
        await q._redis.hset(q._key_tiers, cid, '1')
        await q._redis.hset(q._key_claims, cid, 'w1')
        frozen_dt: datetime = datetime(2026, 1, 1, tzinfo=UTC)
        frozen_ts: float = frozen_dt.timestamp()
        with patch(
            'scrape_exchange.creator_queue.datetime',
            SimpleNamespace(now=lambda _tz: frozen_dt),
        ):
            await q.release(
                cid, delay_seconds=UNKNOWN_MIGRATION_DELAY_SECONDS,
            )
        self.assertFalse(
            await q._redis.hexists(q._key_claims, cid),
        )
        score: float | None = await q._redis.zscore(
            q._queue_key(1), cid,
        )
        self.assertIsNotNone(score)
        assert score is not None
        self.assertEqual(
            score, frozen_ts + UNKNOWN_MIGRATION_DELAY_SECONDS,
        )
        # The tier hash entry is preserved.
        self.assertEqual(
            await q._redis.hget(q._key_tiers, cid), '1',
        )

    async def test_release_preserves_existing_tier_hash_entry(
        self,
    ) -> None:
        '''
        When tier hash entry exists, release() must not overwrite
        it — the existing value is the source of truth, set by
        populate() or update_tier().
        '''
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'

        await q._redis.hset(q._key_tiers, cid, '1')
        await q._redis.hset(q._key_claims, cid, 'w1')

        await q.release(cid)

        tier_str: str | None = await q._redis.hget(
            q._key_tiers, cid,
        )
        self.assertEqual(tier_str, '1')
        score: float | None = await q._redis.zscore(
            f'rss:{TEST_PLATFORM}:queue:1', cid,
        )
        self.assertIsNotNone(score)


@unittest.skipUnless(
    HAS_FAKEREDIS,
    'fakeredis not installed',
)
class TestReleaseRetryInterval(
    unittest.IsolatedAsyncioTestCase,
):
    '''release() accepts an optional retry_interval_seconds
    floor so that failed channels are held back at least
    that long, on top of the normal tier interval.'''

    async def _queue(self) -> RedisCreatorQueue:
        redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        q: RedisCreatorQueue = RedisCreatorQueue(
            redis_dsn='redis://fake',
            worker_id='w1',
            platform=TEST_PLATFORM,
        )
        q._redis = redis
        q._tiers = DEFAULT_TIERS
        q._key_queues = q._build_queue_keys(DEFAULT_TIERS)
        return q

    async def _release_and_read_score(
        self,
        q: RedisCreatorQueue,
        cid: str,
        tier: int,
        retry_interval_seconds: float | None,
    ) -> tuple[float, float]:
        before: float = datetime.now(UTC).timestamp()
        await q.release(
            cid,
            retry_interval_seconds=retry_interval_seconds,
        )
        score: float | None = await q._redis.zscore(
            f'rss:{TEST_PLATFORM}:queue:{tier}', cid,
        )
        self.assertIsNotNone(score)
        return score, before

    async def test_no_retry_interval_uses_tier_interval(
        self,
    ) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await q._redis.hset(q._key_tiers, cid, '1')
        await q._redis.hset(q._key_claims, cid, 'w1')
        score: float
        before: float
        score, before = (
            await self._release_and_read_score(
                q, cid, 1, None,
            )
        )
        self.assertAlmostEqual(
            score - before, 4.0 * 3600, delta=5.0,
        )

    async def test_retry_interval_raises_floor(
        self,
    ) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await q._redis.hset(q._key_tiers, cid, '1')
        await q._redis.hset(q._key_claims, cid, 'w1')
        score: float
        before: float
        score, before = (
            await self._release_and_read_score(
                q, cid, 1, 24.0 * 3600,
            )
        )
        # 24h > 4h → retry floor wins.
        self.assertAlmostEqual(
            score - before, 24.0 * 3600, delta=5.0,
        )

    async def test_retry_interval_below_tier_is_ignored(
        self,
    ) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await q._redis.hset(q._key_tiers, cid, '3')
        await q._redis.hset(q._key_claims, cid, 'w1')
        score: float
        before: float
        score, before = (
            await self._release_and_read_score(
                q, cid, 3, 4.0 * 3600,
            )
        )
        # 48h > 4h → tier interval wins.
        self.assertAlmostEqual(
            score - before, 48.0 * 3600, delta=5.0,
        )


@unittest.skipUnless(
    HAS_FAKEREDIS,
    'fakeredis not installed',
)
class TestRecoverClaim(
    unittest.IsolatedAsyncioTestCase,
):
    '''
    recover_claim() reschedules a claimed creator at its
    claim expiry without releasing the claim, so a worker
    whose required state read failed does not leave the
    channel unqueued until the fleet-wide orphan scan.
    '''

    async def _queue(self) -> RedisCreatorQueue:
        redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        q: RedisCreatorQueue = RedisCreatorQueue(
            redis_dsn='redis://fake',
            worker_id='w1',
            platform=TEST_PLATFORM,
        )
        q._redis = redis
        q._tiers = DEFAULT_TIERS
        q._key_queues = q._build_queue_keys(DEFAULT_TIERS)
        return q

    async def _seed_due(
        self,
        q: RedisCreatorQueue,
        cid: str,
        tier: int,
        *,
        with_tier_entry: bool = True,
    ) -> None:
        '''Seed a due member plus its creators/tier entries.'''
        await q._redis.hset(q._key_creators, cid, 'name')
        if with_tier_entry:
            await q._redis.hset(q._key_tiers, cid, str(tier))
        await q._redis.zadd(q._queue_key(tier), {cid: 0.0})

    async def test_recover_preserves_claim_and_established_tier(
        self,
    ) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await self._seed_due(q, cid, 2)
        batch = await q.claim_batch(
            1, 'w1', claim_identity='w1:claim-a',
        )
        self.assertEqual([row[0] for row in batch], [cid])
        # The claim now carries the unique identity.
        self.assertEqual(
            await q.claim_owner(cid), 'w1:claim-a',
        )

        before: float = datetime.now(UTC).timestamp()
        self.assertTrue(
            await q.recover_claim(cid, 'w1:claim-a'),
        )

        # Rescheduled into the established tier at ~now+TTL.
        score: float | None = await q._redis.zscore(
            q._queue_key(2), cid,
        )
        self.assertIsNotNone(score)
        assert score is not None
        self.assertGreater(score - before, 590.0)
        self.assertLess(score - before, 610.0)
        # Not in any other tier queue.
        self.assertIsNone(
            await q._redis.zscore(q._queue_key(1), cid),
        )
        self.assertIsNone(
            await q._redis.zscore(q._queue_key(3), cid),
        )
        # The unexpired claim is preserved (not released).
        self.assertEqual(
            await q.claim_owner(cid), 'w1:claim-a',
        )
        # The established tier entry is untouched.
        self.assertEqual(
            await q._redis.hget(q._key_tiers, cid), '2',
        )

    async def test_no_early_claim_before_expiry(self) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await self._seed_due(q, cid, 1)
        await q.claim_batch(1, 'w1', claim_identity='w1:a')
        self.assertTrue(await q.recover_claim(cid, 'w1:a'))
        # Not due yet: an ordinary claim returns nothing.
        self.assertEqual(await q.claim_batch(1, 'w2'), [])
        # Still not due well before the expiry.
        lookahead: float = (
            datetime.now(UTC).timestamp() + 300
        )
        self.assertEqual(
            await q.claim_batch(1, 'w2', cutoff=lookahead),
            [],
        )
        # The claim is still held: the member is blocked by
        # both its future score and the live claim.
        self.assertEqual(await q.claim_owner(cid), 'w1:a')

    async def test_claimable_once_claim_expires(self) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await self._seed_due(q, cid, 1)
        await q.claim_batch(
            1, 'w1', claim_ttl=1, claim_identity='w1:a',
        )
        recovered_at: float = datetime.now(UTC).timestamp()
        self.assertTrue(
            await q.recover_claim(cid, 'w1:a', claim_ttl=1),
        )
        # Due by score but blocked by the live claim field.
        due_but_claimed: float = (
            datetime.now(UTC).timestamp() + 2
        )
        self.assertEqual(
            await q.claim_batch(
                1, 'w2', cutoff=due_but_claimed,
            ),
            [],
        )
        await asyncio.sleep(1.2)
        # The claim field expired; the rescheduled member is
        # due at its expiry and gets claimed again.
        batch = await q.claim_batch(1, 'w2', cutoff=None)
        self.assertEqual([row[0] for row in batch], [cid])
        self.assertAlmostEqual(
            batch[0][2], recovered_at + 1, delta=1.0,
        )

    async def test_stale_identity_after_same_worker_reacquire(
        self,
    ) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await self._seed_due(q, cid, 2)
        # First claim under identity A; it expires and the
        # SAME worker reacquires under identity B (a
        # worker_id alone repeats across claims).
        await q.claim_batch(1, 'w1', claim_identity='A')
        await q._redis.hdel(q._key_claims, cid)
        await q._redis.zadd(q._queue_key(2), {cid: 0.0})
        reacquired = await q.claim_batch(
            1, 'w1', claim_identity='B',
        )
        self.assertEqual(
            [row[0] for row in reacquired], [cid],
        )

        # A stale recovery for identity A must be a no-op.
        self.assertFalse(await q.recover_claim(cid, 'A'))
        # The member stays claimed by B and unqueued.
        self.assertEqual(await q.claim_owner(cid), 'B')
        self.assertIsNone(
            await q._redis.zscore(q._queue_key(2), cid),
        )
        # The current identity still recovers.
        self.assertTrue(await q.recover_claim(cid, 'B'))
        self.assertIsNotNone(
            await q._redis.zscore(q._queue_key(2), cid),
        )

    async def test_recover_is_idempotent(self) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await self._seed_due(q, cid, 1)
        await q.claim_batch(1, 'w1', claim_identity='A')
        self.assertTrue(await q.recover_claim(cid, 'A'))
        score: float | None = await q._redis.zscore(
            q._queue_key(1), cid,
        )
        self.assertIsNotNone(score)
        # A repeat recovery skips: the existing schedule is
        # never overwritten (score unchanged).
        self.assertFalse(await q.recover_claim(cid, 'A'))
        self.assertEqual(
            await q._redis.zscore(q._queue_key(1), cid),
            score,
        )

    async def test_excluded_member_is_never_reinserted(
        self,
    ) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await self._seed_due(q, cid, 1)
        await q.claim_batch(1, 'w1', claim_identity='A')
        await q._redis.sadd(q._key_excluded, cid)
        self.assertFalse(await q.recover_claim(cid, 'A'))
        self.assertIsNone(
            await q._redis.zscore(q._queue_key(1), cid),
        )

    async def test_unknown_identity_is_a_noop(self) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await self._seed_due(q, cid, 1)
        # No claim at all: recovery must be a no-op and must
        # not fabricate or reschedule a queue entry.
        self.assertFalse(await q.recover_claim(cid, 'A'))
        score: float | None = await q._redis.zscore(
            q._queue_key(1), cid,
        )
        self.assertIsNotNone(score)
        assert score is not None
        # Still the seeded score, not a now+TTL schedule.
        self.assertAlmostEqual(score, 0.0, delta=0.001)

    async def test_missing_tier_entry_self_heals_to_fallback(
        self,
    ) -> None:
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        # Claimed from queue:2 with no tiers hash entry — the
        # historical zset-orphan drift release() self-heals.
        await self._seed_due(
            q, cid, 2, with_tier_entry=False,
        )
        await q.claim_batch(1, 'w1', claim_identity='A')
        self.assertTrue(await q.recover_claim(cid, 'A'))
        # Falls back to the lowest-priority declared queue
        # and records the tier so the cid is not a zset
        # orphan.
        self.assertIsNotNone(
            await q._redis.zscore(q._queue_key(3), cid),
        )
        self.assertEqual(
            await q._redis.hget(q._key_tiers, cid), '3',
        )

    async def test_claim_without_identity_stores_worker_id(
        self,
    ) -> None:
        # Regression: callers that do not opt in keep the
        # historical claim value (the worker id).
        q: RedisCreatorQueue = await self._queue()
        cid: str = 'UCtest1234567890abcdef'
        await self._seed_due(q, cid, 1)
        await q.claim_batch(1, 'w1')
        self.assertEqual(await q.claim_owner(cid), 'w1')
