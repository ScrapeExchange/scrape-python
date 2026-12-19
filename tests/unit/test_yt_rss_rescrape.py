'''Tests for the temporary rescrape floor in the RSS scraper.'''

import asyncio
import os
import unittest
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis

from scrape_exchange.channel_state_reader import ChannelStateUnavailable
from scrape_exchange.creator_queue import (
    DEFAULT_CLAIM_TTL,
    RedisCreatorQueue,
    TierConfig,
)
from scrape_exchange.youtube.rescrape import (
    UNKNOWN_MIGRATION_DELAY_SECONDS,
    MigrationResult,
)
from scrape_exchange.youtube.settings import YouTubeScraperSettings
from tools import yt_rss_scrape
from tools.yt_rss_scrape import (
    RssHistory,
    RssSettings,
    _load_rss_history,
    _remember_rss_observation,
    _tier_subscriber_count,
    process_channel,
    rss_observation_key,
)

CID: str = 'UCabc00000000000000000000'


def _settings(**overrides: object) -> RssSettings:
    return RssSettings(
        _env_file=None,
        _cli_parse_args=[],
        **overrides,
    )


class TestRssStartupIdentity(unittest.IsolatedAsyncioTestCase):
    async def test_gate_requires_authenticated_account_before_startup(
        self,
    ) -> None:
        for client in (None, SimpleNamespace(authenticated_username=None)):
            with self.subTest(client=client), patch.object(
                yt_rss_scrape.resource, 'getrlimit',
            ) as getrlimit, self.assertLogs(level='CRITICAL') as logs:
                ctx: SimpleNamespace = SimpleNamespace(
                    settings=_settings(
                        youtube_rescrape_min_subscribers=100_000,
                    ),
                    client=client,
                )
                with self.assertRaises(SystemExit) as failure:
                    await yt_rss_scrape._run_worker(ctx)
                self.assertEqual(failure.exception.code, 1)
                getrlimit.assert_not_called()
                self.assertIn(
                    'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS', logs.output[0],
                )

    async def test_valid_account_or_disabled_gate_continues_startup(
        self,
    ) -> None:
        for floor, client in (
            (100_000, SimpleNamespace(authenticated_username='account')),
            (0, None),
        ):
            with self.subTest(floor=floor), patch.object(
                yt_rss_scrape.resource, 'getrlimit',
                side_effect=RuntimeError('worker startup reached'),
            ) as getrlimit:
                ctx: SimpleNamespace = SimpleNamespace(
                    settings=_settings(youtube_rescrape_min_subscribers=floor),
                    client=client,
                )
                with self.assertRaisesRegex(
                    RuntimeError, 'worker startup reached',
                ):
                    await yt_rss_scrape._run_worker(ctx)
                getrlimit.assert_called_once()


class TestRssRolloutSetting(unittest.TestCase):

    def test_default_and_aliases(self) -> None:
        self.assertEqual(_settings().youtube_rescrape_rollout, 'v1')
        with patch.dict(os.environ, {
            'YOUTUBE_RESCRAPE_ROLLOUT': 'v2',
        }, clear=False):
            self.assertEqual(
                _settings().youtube_rescrape_rollout, 'v2',
            )
        self.assertEqual(
            _settings(youtube_rescrape_rollout='v3')
            .youtube_rescrape_rollout,
            'v3',
        )


class TestLoadHistory(unittest.IsolatedAsyncioTestCase):

    async def test_channel_history_preferred(self) -> None:
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '2',
            'last_attempt_at': '123',
            'subscriber_count': '55',
        }}
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        history: RssHistory = await _load_rss_history(
            queue, reader, _settings(), CID,
        )
        self.assertEqual(history.channel_count, 55)
        self.assertIsNone(history.observed_count)
        self.assertEqual(history.tier_count, 55)
        self.assertFalse(history.unavailable)
        queue.redis_client.get.assert_not_awaited()

    async def test_rss_observation_used_without_channel_count(self) -> None:
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '0',
            'subscriber_count': None,
        }}
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        queue.redis_client.get.return_value = '99999'
        history: RssHistory = await _load_rss_history(
            queue, reader,
            _settings(youtube_rescrape_min_subscribers=100000), CID,
        )
        self.assertIsNone(history.channel_count)
        self.assertEqual(history.observed_count, 99999)
        self.assertEqual(history.tier_count, 99999)
        queue.redis_client.get.assert_awaited_once_with(
            rss_observation_key('v1', CID),
        )

    async def test_parked_measured_record_is_history(self) -> None:
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'low_subs',
            'successful_scrapes': '1',
            'subscriber_count': '55',
        }}
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        history: RssHistory = await _load_rss_history(
            queue, reader, _settings(), CID,
        )
        self.assertEqual(history.channel_count, 55)

    async def test_unavailable_required_read(self) -> None:
        reader: AsyncMock = AsyncMock()
        reader.lookup.side_effect = ChannelStateUnavailable('down')
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        history: RssHistory = await _load_rss_history(
            queue, reader, _settings(), CID,
        )
        self.assertTrue(history.unavailable)
        self.assertIsNone(history.channel_count)
        queue.redis_client.get.assert_not_awaited()

    async def test_optional_observation_error_is_ignored(self) -> None:
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '1',
            'last_attempt_at': '1',
            'subscriber_count': None,
        }}
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        queue.redis_client.get.side_effect = ConnectionError('down')
        history: RssHistory = await _load_rss_history(
            queue, reader, _settings(), CID,
        )
        self.assertFalse(history.unavailable)
        self.assertIsNone(history.observed_count)

    async def test_zero_observation_is_ignored(self) -> None:
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: None}
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        queue.redis_client.get.return_value = '0'
        history: RssHistory = await _load_rss_history(
            queue, reader, _settings(), CID,
        )
        self.assertIsNone(history.observed_count)


class TestRememberObservation(unittest.IsolatedAsyncioTestCase):

    async def test_writes_positive_count_with_ttl(self) -> None:
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        history: RssHistory = RssHistory(None, None, None)
        await _remember_rss_observation(
            queue,
            _settings(
                youtube_rescrape_min_subscribers=100000,
                youtube_rescrape_rollout='r2',
            ),
            CID, 99999, history,
        )
        queue.redis_client.set.assert_awaited_once_with(
            rss_observation_key('r2', CID), '99999', ex=604800,
        )

    async def test_skips_with_channel_history_or_disabled(self) -> None:
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        await _remember_rss_observation(
            queue, _settings(), CID, 99999, RssHistory(None, None, None),
        )
        await _remember_rss_observation(
            queue,
            _settings(youtube_rescrape_min_subscribers=100000),
            CID, 99999, RssHistory(55, None, 55),
        )
        queue.redis_client.set.assert_not_awaited()

    async def test_write_error_does_not_raise(self) -> None:
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        queue.redis_client.set.side_effect = ConnectionError('down')
        await _remember_rss_observation(
            queue,
            _settings(youtube_rescrape_min_subscribers=100000),
            CID, 55, RssHistory(None, None, None),
        )


class TestTierCountHistory(unittest.IsolatedAsyncioTestCase):

    async def test_reuses_history_without_second_lookup(self) -> None:
        queue: MagicMock = MagicMock()
        reader: AsyncMock = AsyncMock()
        count = await _tier_subscriber_count(
            queue, CID, None, reader,
            history=RssHistory(500, None, 500),
        )
        self.assertEqual(count, 500)
        reader.lookup.assert_not_awaited()

    async def test_unavailable_history_returns_none(self) -> None:
        queue: MagicMock = MagicMock()
        count = await _tier_subscriber_count(
            queue, CID, None, None,
            history=RssHistory(None, None, None, unavailable=True),
        )
        self.assertIsNone(count)


class TestStreamProcessorGate(unittest.IsolatedAsyncioTestCase):

    def _watchdog(self) -> None:
        watchdog = MagicMock()
        watchdog.get.return_value = MagicMock()
        self.enterContext(patch.object(
            yt_rss_scrape.Watchdog, 'get', return_value=watchdog,
        ))

    def _queue(self, batch: list[tuple[str, str, float]]) -> MagicMock:
        queue: MagicMock = MagicMock()
        queue.claim_batch = AsyncMock(
            side_effect=[batch, asyncio.CancelledError()],
        )
        queue.get_tier = AsyncMock(return_value=1)
        queue.release = AsyncMock()
        queue.remove = AsyncMock()
        queue.get_tier_interval = MagicMock(return_value=1.0)
        queue.redis_client = AsyncMock()
        return queue

    async def _run(self, queue: MagicMock, reader: AsyncMock,
                   settings: RssSettings) -> None:
        self._watchdog()
        with self.assertRaises(asyncio.CancelledError):
            await yt_rss_scrape._stream_processor(
                streamer_id=0,
                creator_queue=queue,
                client=MagicMock(),
                creator_map_backend=MagicMock(),
                name_map_backend=MagicMock(),
                channel_validator=MagicMock(),
                settings=settings,
                video_queue=MagicMock(),
                reader=reader,
            )

    async def test_skip_releases_without_poll(self) -> None:
        queue: MagicMock = self._queue([(CID, 'name', 0.0)])
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '1',
            'last_attempt_at': '1',
            'subscriber_count': '55',
        }}
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        with patch.object(
            yt_rss_scrape, 'check_channel_migration',
            new=AsyncMock(return_value=MigrationResult(
                outcome='not_migrated',
            )),
        ), patch.object(
            yt_rss_scrape, 'process_channel', new_callable=AsyncMock,
        ) as process:
            await self._run(queue, reader, settings)
        process.assert_not_awaited()
        queue.release.assert_awaited_once_with(CID)
        queue.remove.assert_not_awaited()

    async def test_missing_count_on_legacy_storage_releases_without_poll(self) -> None:
        queue: MagicMock = self._queue([(CID, 'name', 0.0)])
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '1',
            'last_attempt_at': '1',
        }}
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        with patch.object(
            yt_rss_scrape, 'check_channel_migration',
            new=AsyncMock(return_value=MigrationResult(
                outcome='not_migrated', has_legacy_path=True,
            )),
        ), patch.object(
            yt_rss_scrape, 'process_channel', new_callable=AsyncMock,
        ) as process:
            await self._run(queue, reader, settings)
        process.assert_not_awaited()
        queue.release.assert_awaited_once_with(CID)
        queue.remove.assert_not_awaited()

    async def test_unknown_uses_exact_one_week_delay(self) -> None:
        queue: MagicMock = self._queue([(CID, 'name', 0.0)])
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '1',
            'last_attempt_at': '1',
            'subscriber_count': '55',
        }}
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        with patch.object(
            yt_rss_scrape, 'check_channel_migration',
            new=AsyncMock(return_value=MigrationResult(
                outcome='unknown',
            )),
        ), patch.object(
            yt_rss_scrape, 'process_channel', new_callable=AsyncMock,
        ) as process, patch.object(
            yt_rss_scrape, '_record_tier_sla',
        ) as record_sla:
            await self._run(queue, reader, settings)
        process.assert_not_awaited()
        record_sla.assert_not_called()
        queue.release.assert_awaited_once()
        assert queue.release.await_args is not None
        self.assertEqual(queue.release.await_args.args, (CID,))
        delay: int = queue.release.await_args.kwargs['delay_seconds']
        self.assertEqual(delay, UNKNOWN_MIGRATION_DELAY_SECONDS)
        self.assertEqual(delay, 604800)
        # Deferral must not refresh the RSS-only observation.
        queue.redis_client.set.assert_not_awaited()

    async def test_unknown_delay_ignores_longer_retry_after(
        self,
    ) -> None:
        # A real httpx2 429 whose Retry-After is two weeks (longer
        # than the one-week deferral) must not stretch the exact
        # delay: the worker boundary runs the real migration check,
        # classifies the response unknown and releases at the fixed
        # constant.
        import httpx2

        queue: MagicMock = self._queue([(CID, 'name', 0.0)])
        # Bypass the Dragonfly membership cache so the real lookup
        # runs against the mocked content endpoint.
        queue.redis_client.sismember = AsyncMock(return_value=0)
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '1',
            'last_attempt_at': '1',
            'subscriber_count': '55',
        }}
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        request = httpx2.Request('GET', 'https://scrape.exchange/x')
        response = httpx2.Response(
            429, request=request, headers={'Retry-After': '1209600'},
        )
        error = httpx2.HTTPStatusError(
            'rate limited', request=request, response=response,
        )
        client = MagicMock()
        client.authenticated_username = 'account'
        client.exchange_url = 'https://scrape.exchange'
        watchdog = MagicMock()
        watchdog.get.return_value = MagicMock()
        with patch.object(
            yt_rss_scrape.Watchdog, 'get', return_value=watchdog,
        ), patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new=AsyncMock(side_effect=error),
        ), patch.object(
            yt_rss_scrape, 'process_channel', new_callable=AsyncMock,
        ) as process, patch.object(
            yt_rss_scrape, '_record_tier_sla',
        ) as record_sla, self.assertRaises(asyncio.CancelledError):
            await yt_rss_scrape._stream_processor(
                streamer_id=0,
                creator_queue=queue,
                client=client,
                creator_map_backend=MagicMock(),
                name_map_backend=MagicMock(),
                channel_validator=MagicMock(),
                settings=settings,
                video_queue=MagicMock(),
                reader=reader,
            )
        process.assert_not_awaited()
        record_sla.assert_not_called()
        queue.release.assert_awaited_once()
        assert queue.release.await_args is not None
        delay: int = queue.release.await_args.kwargs['delay_seconds']
        self.assertEqual(delay, UNKNOWN_MIGRATION_DELAY_SECONDS)
        self.assertEqual(delay, 604800)
        # Deferral must not refresh the RSS-only observation.
        queue.redis_client.set.assert_not_awaited()

    async def test_expired_observation_allows_remeasurement_poll(
        self,
    ) -> None:
        # With no channel history and an expired (absent) RSS-only
        # observation there is no measured count, so the floor gate
        # must not defer: the channel is polled again to
        # re-measure.
        queue: MagicMock = self._queue([(CID, 'name', 0.0)])
        queue.get_tier.side_effect = [1, 1]
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '0',
            'subscriber_count': None,
        }}
        queue.redis_client.get.return_value = None
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        migration: AsyncMock = AsyncMock()
        process: AsyncMock = AsyncMock(return_value=None)
        with patch.object(
            yt_rss_scrape, 'check_channel_migration', new=migration,
        ), patch.object(
            yt_rss_scrape, 'process_channel', new=process,
        ):
            await self._run(queue, reader, settings)
        migration.assert_not_awaited()
        process.assert_awaited_once()
        queue.release.assert_not_awaited()
        queue.remove.assert_awaited_once_with(CID)

    async def test_migrated_processes_with_history(self) -> None:
        queue: MagicMock = self._queue([(CID, 'name', 0.0)])
        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '1',
            'last_attempt_at': '1',
            'subscriber_count': '55',
        }}
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        process: AsyncMock = AsyncMock(return_value=None)
        with patch.object(
            yt_rss_scrape, 'check_channel_migration',
            new=AsyncMock(return_value=MigrationResult(
                outcome='migrated', exchange_exists=True,
            )),
        ), patch.object(yt_rss_scrape, 'process_channel', new=process):
            await self._run(queue, reader, settings)
        process.assert_awaited_once()
        assert process.await_args is not None
        passed: RssHistory = process.await_args.args[-1]
        self.assertEqual(passed.channel_count, 55)

    async def test_unavailable_state_does_not_poll_or_release(self) -> None:
        queue: MagicMock = self._queue([(CID, 'name', 0.0)])
        reader: AsyncMock = AsyncMock()
        reader.lookup.side_effect = ChannelStateUnavailable('down')
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        with patch.object(
            yt_rss_scrape, 'process_channel', new_callable=AsyncMock,
        ) as process:
            await self._run(queue, reader, settings)
        process.assert_not_awaited()
        queue.release.assert_not_awaited()
        queue.remove.assert_not_awaited()

    async def test_disabled_reads_no_history_and_passes_none(self) -> None:
        queue: MagicMock = self._queue([(CID, 'name', 0.0)])
        queue.get_tier.side_effect = [1, 1]
        reader: AsyncMock = AsyncMock()
        settings: RssSettings = _settings()
        process: AsyncMock = AsyncMock(return_value=None)
        with patch.object(yt_rss_scrape, 'process_channel', new=process):
            await self._run(queue, reader, settings)
        reader.lookup.assert_not_awaited()
        process.assert_awaited_once()
        assert process.await_args is not None
        self.assertIsNone(process.await_args.args[-1])


class TestProcessChannelObservation(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_successful_write_stores_rss_observation(self) -> None:
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        queue: MagicMock = MagicMock()
        queue.redis_client = AsyncMock()
        queue.get_no_feeds = AsyncMock(return_value=None)
        queue.has_had_feed = AsyncMock(return_value=False)
        queue.mark_had_feed = AsyncMock()
        queue.update_tier = AsyncMock()
        breaker: MagicMock = MagicMock()
        breaker.acquire = AsyncMock(return_value=0.0)
        breaker.report = AsyncMock(
            return_value=SimpleNamespace(transition=None),
        )
        limiter: MagicMock = MagicMock()
        limiter.select_proxy.return_value = None
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = 'handle'
        with patch.object(
            yt_rss_scrape, 'update_channel',
            new=AsyncMock(return_value=(True, 99999, 'handle', False)),
        ), patch.object(
            yt_rss_scrape, '_fetch_rss_safe',
            new=AsyncMock(return_value=[]),
        ), patch.object(
            yt_rss_scrape, '_get_rss_circuit_breaker',
            return_value=breaker,
        ), patch.object(
            yt_rss_scrape.YouTubeRateLimiter, 'get',
            return_value=limiter,
        ), patch.object(
            yt_rss_scrape, '_tier_subscriber_count',
            new=AsyncMock(return_value=99999),
        ):
            result: object = await process_channel(
                'handle', CID, MagicMock(), queue, settings,
                creator_map, MagicMock(), MagicMock(), 1, MagicMock(),
                None,
                RssHistory(None, None, None),
            )
        self.assertTrue(result)
        queue.redis_client.set.assert_awaited_once_with(
            rss_observation_key('v1', CID), '99999', ex=604800,
        )


class TestUnavailableClaimRecovery(unittest.IsolatedAsyncioTestCase):
    '''
    End-to-end worker failure path on a real RedisCreatorQueue
    (fakeredis): a failed required state read reschedules the
    claimed channel at its claim expiry without polling, a
    normal release, feed/failure state changes or SLA.
    '''

    async def test_unavailable_reschedules_claim_without_release(
        self,
    ) -> None:
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        state = SimpleNamespace(
            calls=0,
            worker_ids=[],
            identities=[],
        )

        class OneShotQueue(RedisCreatorQueue):
            '''Real Redis queue that cancels after one claim.'''

            async def claim_batch(
                self,
                batch_size: int,
                worker_id: str,
                claim_ttl: int = DEFAULT_CLAIM_TTL,
                cutoff: float | None = None,
                claim_identity: str | None = None,
            ) -> list[tuple[str, str, float]]:
                state.calls += 1
                if state.calls > 1:
                    raise asyncio.CancelledError()
                state.worker_ids.append(worker_id)
                state.identities.append(claim_identity)
                return await super().claim_batch(
                    batch_size, worker_id,
                    claim_ttl=claim_ttl, cutoff=cutoff,
                    claim_identity=claim_identity,
                )

        queue: RedisCreatorQueue = OneShotQueue(
            redis_dsn='redis://fake',
            worker_id='w1',
            platform='test',
        )
        queue._redis = redis
        tiers: list[TierConfig] = [
            TierConfig(
                tier=1, min_subscribers=1_000_000,
                interval_hours=4.0,
            ),
        ]
        queue._tiers = tiers
        queue._key_queues = queue._build_queue_keys(tiers)
        now: float = datetime.now(UTC).timestamp()
        await redis.hset(queue._key_creators, CID, 'name')
        await redis.hset(queue._key_tiers, CID, '1')
        await redis.zadd(queue._queue_key(1), {CID: now - 1})

        reader: AsyncMock = AsyncMock()
        reader.lookup.side_effect = ChannelStateUnavailable('down')
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        watchdog = MagicMock()
        watchdog.get.return_value = MagicMock()
        with patch.object(
            yt_rss_scrape.Watchdog, 'get', return_value=watchdog,
        ), patch.object(
            yt_rss_scrape, 'process_channel', new_callable=AsyncMock,
        ) as process, self.assertRaises(asyncio.CancelledError):
            await yt_rss_scrape._stream_processor(
                streamer_id=0,
                creator_queue=queue,
                client=MagicMock(),
                creator_map_backend=MagicMock(),
                name_map_backend=MagicMock(),
                channel_validator=MagicMock(),
                settings=settings,
                video_queue=MagicMock(),
                reader=reader,
            )
        process.assert_not_awaited()

        # Rescheduled into the established tier at ~now+TTL.
        score: float | None = await redis.zscore(
            queue._queue_key(1), CID,
        )
        self.assertIsNotNone(score)
        assert score is not None
        self.assertGreater(score - now, 590.0)
        self.assertLess(score - now, 610.0)
        # The claim was preserved under the unique identity the
        # worker passed to claim_batch — not released. The
        # identity is per-claim unique under the worker id.
        identity: str | None = state.identities[0]
        self.assertIsNotNone(identity)
        assert identity is not None
        worker: str = yt_rss_scrape.get_worker_id()
        self.assertTrue(identity.startswith(f'{worker}:'))
        self.assertEqual(len(identity), len(worker) + 1 + 32)
        self.assertEqual(await queue.claim_owner(CID), identity)
        self.assertTrue(
            await redis.hexists(queue._key_claims, CID),
        )
        # One claim ran, then cancellation on the next.
        self.assertEqual(state.calls, 2)
        # No feed/failure state was written.
        self.assertIsNone(
            await redis.hget(queue._key_creator_state, CID),
        )
        self.assertEqual(
            await redis.exists(f'{queue._no_feeds_prefix}{CID}'),
            0,
        )


FROZEN_DT: datetime = datetime(2026, 1, 1, tzinfo=UTC)
FROZEN_TS: float = FROZEN_DT.timestamp()


class TestUnknownDeferralQueueScore(unittest.IsolatedAsyncioTestCase):
    '''
    End-to-end deferral on a real RedisCreatorQueue (fakeredis)
    with a frozen clock: the unknown-migration branch must
    release at exactly now + UNKNOWN_MIGRATION_DELAY_SECONDS,
    un-scaled by the tier interval and the eligibility
    fraction.
    '''

    async def test_deferral_scores_exact_week_on_real_queue(self) -> None:
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        state = SimpleNamespace(calls=0)

        class OneShotQueue(RedisCreatorQueue):
            '''Real Redis queue that cancels after one claim.'''

            async def claim_batch(
                self,
                batch_size: int,
                worker_id: str,
                claim_ttl: int = DEFAULT_CLAIM_TTL,
                cutoff: float | None = None,
                claim_identity: str | None = None,
            ) -> list[tuple[str, str, float]]:
                state.calls += 1
                if state.calls > 1:
                    raise asyncio.CancelledError()
                return await super().claim_batch(
                    batch_size, worker_id,
                    claim_ttl=claim_ttl, cutoff=cutoff,
                    claim_identity=claim_identity,
                )

        # Eligibility fraction 0.5 and a 12-hour tier interval
        # both differ from the one-week deferral, so a mis-wired
        # release would produce a visibly different score.
        queue: RedisCreatorQueue = OneShotQueue(
            redis_dsn='redis://fake',
            worker_id='w1',
            platform='test',
            eligibility_fraction=0.5,
        )
        queue._redis = redis
        tiers: list[TierConfig] = [
            TierConfig(
                tier=1, min_subscribers=1_000_000,
                interval_hours=12.0,
            ),
        ]
        queue._tiers = tiers
        queue._key_queues = queue._build_queue_keys(tiers)
        await redis.hset(queue._key_creators, CID, 'name')
        await redis.hset(queue._key_tiers, CID, '1')
        await redis.zadd(queue._queue_key(1), {CID: FROZEN_TS - 1})

        reader: AsyncMock = AsyncMock()
        reader.lookup.return_value = {CID: {
            'state': 'scheduled',
            'successful_scrapes': '1',
            'last_attempt_at': str(int(FROZEN_TS)),
            'subscriber_count': '55',
        }}
        settings: RssSettings = _settings(
            youtube_rescrape_min_subscribers=100000,
        )
        watchdog = MagicMock()
        watchdog.get.return_value = MagicMock()
        frozen_clock = SimpleNamespace(now=lambda _tz: FROZEN_DT)
        with patch.object(
            yt_rss_scrape.Watchdog, 'get', return_value=watchdog,
        ), patch(
            'scrape_exchange.creator_queue.datetime', frozen_clock,
        ), patch.object(
            yt_rss_scrape, 'check_channel_migration',
            new=AsyncMock(return_value=MigrationResult(
                outcome='unknown',
            )),
        ), patch.object(
            yt_rss_scrape, 'process_channel', new_callable=AsyncMock,
        ) as process, self.assertRaises(asyncio.CancelledError):
            await yt_rss_scrape._stream_processor(
                streamer_id=0,
                creator_queue=queue,
                client=MagicMock(),
                creator_map_backend=MagicMock(),
                name_map_backend=MagicMock(),
                channel_validator=MagicMock(),
                settings=settings,
                video_queue=MagicMock(),
                reader=reader,
            )
        process.assert_not_awaited()
        # The deferred claim re-enters the tier queue at exactly
        # the frozen now + one week — no eligibility scaling, no
        # tier-interval floor.
        score: float | None = await redis.zscore(
            queue._queue_key(1), CID,
        )
        self.assertIsNotNone(score)
        assert score is not None
        self.assertEqual(score, FROZEN_TS + UNKNOWN_MIGRATION_DELAY_SECONDS)
        # The claim was released, not preserved.
        self.assertFalse(await redis.hexists(queue._key_claims, CID))
        # The deferral wrote no RSS observation.
        self.assertIsNone(
            await redis.get(rss_observation_key('v1', CID)),
        )


if __name__ == '__main__':
    unittest.main()
