'''Unit tests for scrape_exchange.freshness.'''

import asyncio
import json
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest import mock

import fakeredis.aioredis
from redis.exceptions import OutOfMemoryError

from scrape_exchange import freshness
from scrape_exchange.async_scope import run_async
from scrape_exchange.freshness import (
    FreshnessIndex,
    FreshnessTarget,
    freshness_index,
    freshness_target,
    freshness_variant,
)
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.scrape_time import to_version

COLLATERAL: Path = Path(__file__).parents[1] / 'collateral'
CHANNEL: FreshnessTarget = FreshnessTarget(
    'youtube', 'channel', 'full', 'UC1',
)
CHANNEL_KEY: str = 'fresh:1:youtube:full:UC1'
DAY_AGO: datetime = datetime.now(UTC) - timedelta(days=1)


def settings(**overrides: Any) -> Any:
    values: dict[str, Any] = {
        'redis_dsn': 'redis://localhost/0',
        'freshness_generation': 1,
        'freshness_ttl_days': 60,
    }
    return SimpleNamespace(**(values | overrides))


def count(metric: Any, **labels: str) -> float:
    return metric.labels(**labels)._value.get()


class TestFreshnessTarget(unittest.TestCase):

    def test_target_by_filename(self) -> None:
        cases: list[tuple[str, str, str, dict[str, Any], str]] = [
            ('youtube', 'channel', 'channel-UC1.json.br',
             {'channel_id': 'UC1'}, 'full'),
            ('youtube', 'channel', 'channel-rss-UC1.json.br',
             {'channel_id': 'UC1'}, 'rss'),
        ]
        prefix: str
        for prefix in ('creatorid-S1', 'creator-alex', 'creatorname-alex'):
            cases.append((
                'tiktok', 'creator', f'tiktok-{prefix}.json.br',
                {'sec_uid': 'S1', 'username': 'alex'}, 'creator',
            ))
        platform: str
        entity: str
        name: str
        data: dict[str, Any]
        variant: str
        for platform, entity, name, data, variant in cases:
            with self.subTest(name=name):
                self.assertEqual(
                    freshness_target(platform, entity, name, data),
                    FreshnessTarget(
                        platform, entity, variant,
                        'S1' if platform == 'tiktok' else 'UC1',
                    ),
                )

    def test_files_that_are_never_checked(self) -> None:
        platform: str
        entity: str
        name: str
        for platform, entity, name in (
            ('youtube', 'channel', 'channel-partial-UC1.json.br'),
            ('youtube', 'video', 'video-min-x.json.br'),
            ('tiktok', 'video', 'tiktok-video-x.json.br'),
            ('tiktok', 'hashtag', 'tiktok-hashtag-x.json.br'),
            ('youtube', 'channel', 'channel-rss-UC1.json.br.low_subs'),
        ):
            with self.subTest(name=name):
                self.assertIsNone(freshness_variant(platform, entity, name))
                self.assertIsNone(freshness_target(
                    platform, entity, name,
                    {'channel_id': 'UC1', 'sec_uid': 'S1'},
                ))

    def test_unusable_id_has_no_target(self) -> None:
        value: object
        for value in (None, '', 'a/b', 12):
            with self.subTest(value=value):
                self.assertIsNone(freshness_target(
                    'twitch', 'creator', 'twitch-creatorname-a.json.br',
                    {'user_id': value},
                ))

    def test_id_field_matches_schema(self) -> None:
        platform: str
        owner: str
        for platform, owner in (
            ('youtube', 'boinko'), ('tiktok', 'drand'),
            ('instagram', 'drand'), ('twitch', 'drand'),
            ('onlyfans', 'drand'),
        ):
            entity: str = 'channel' if platform == 'youtube' else 'creator'
            schema: dict[str, Any] = json.loads((
                COLLATERAL / f'{owner}-{platform}-{entity}-schema.json'
            ).read_text())
            fields: list[str] = [
                name for name, spec in schema['properties'].items()
                if spec.get('x-scrape-field') == 'platform_content_id'
            ]
            with self.subTest(platform=platform):
                self.assertEqual(
                    fields, [freshness.STABLE_ID_FIELDS[platform]],
                )


class IndexTestCase(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.server: fakeredis.FakeServer = fakeredis.FakeServer()
        self.redis: Any = fakeredis.aioredis.FakeRedis(server=self.server)
        self.factory: mock.Mock = mock.Mock(
            side_effect=lambda *a, **k: fakeredis.aioredis.FakeRedis(
                server=self.server,
            ),
        )
        for target, name, value in (
            (freshness, 'redis_from_url', self.factory),
            (freshness, '_BY_LOOP', {}),
        ):
            patched: Any = mock.patch.object(target, name, value)
            patched.start()
            self.addCleanup(patched.stop)

    def index(self, **overrides: Any) -> FreshnessIndex:
        index: FreshnessIndex | None = freshness_index(
            settings(**overrides), 'test',
        )
        assert index is not None
        return index

    def published(self, outcome: str) -> float:
        return count(
            freshness.METRIC_FRESHNESS_PUBLICATIONS, platform='youtube',
            entity='channel', variant='full', outcome=outcome,
        )

    def failures(self, reason: str) -> float:
        return count(
            freshness.METRIC_FRESHNESS_LOOKUP_FAILURES,
            platform='youtube', entity='channel', reason=reason,
        )


class TestFreshnessIndex(IndexTestCase):

    async def test_missing_version(self) -> None:
        self.assertIsNone(await self.index().lookup(CHANNEL))

    async def test_publish_keeps_newest(self) -> None:
        index: FreshnessIndex = self.index()
        newest: datetime = DAY_AGO + timedelta(seconds=2)
        await index.publish(CHANNEL, newest)
        before: float = self.published('not_newer')
        await index.publish(CHANNEL, DAY_AGO + timedelta(seconds=1))
        self.assertEqual(self.published('not_newer'), before + 1)
        self.assertEqual(await index.lookup(CHANNEL), to_version(newest))

        newest = DAY_AGO + timedelta(seconds=3)
        await index.publish(CHANNEL, newest)
        self.assertEqual(await index.lookup(CHANNEL), to_version(newest))
        self.assertEqual(
            await self.redis.get(CHANNEL_KEY),
            str(to_version(newest)).encode(),
        )

    async def test_publish_sets_lifetime(self) -> None:
        await self.index().publish(CHANNEL, DAY_AGO)
        ttl: int = await self.redis.ttl(CHANNEL_KEY)
        self.assertAlmostEqual(ttl, 60 * 86400, delta=5)

    async def test_zero_lifetime_stops_publishing(self) -> None:
        await self.redis.set(CHANNEL_KEY, str(to_version(DAY_AGO)))
        index: FreshnessIndex = self.index(freshness_ttl_days=0)
        await index.publish(CHANNEL, datetime.now(UTC))
        self.assertEqual(await index.lookup(CHANNEL), to_version(DAY_AGO))

    async def test_future_version_is_refused(self) -> None:
        index: FreshnessIndex = self.index()
        before: float = self.published('future')
        await index.publish(
            CHANNEL, datetime.now(UTC) + timedelta(minutes=11),
        )
        self.assertIsNone(await self.redis.get(CHANNEL_KEY))
        self.assertEqual(self.published('future'), before + 1)
        await index.publish(
            CHANNEL, datetime.now(UTC) + timedelta(minutes=9),
        )
        self.assertIsNotNone(await index.lookup(CHANNEL))

    async def test_targets_do_not_share_versions(self) -> None:
        await self.index().publish(CHANNEL, DAY_AGO)
        other: FreshnessTarget
        for other in (
            FreshnessTarget('youtube', 'channel', 'rss', 'UC1'),
            FreshnessTarget('youtube', 'channel', 'full', 'UC2'),
            FreshnessTarget('tiktok', 'creator', 'creator', 'UC1'),
        ):
            with self.subTest(other=other):
                self.assertIsNone(await self.index().lookup(other))
        self.assertIsNone(
            await self.index(freshness_generation=2).lookup(CHANNEL),
        )

    async def test_malformed_version_is_ignored(self) -> None:
        value: str
        for value in (
            'abc', '-1', '1_798_000_000_00', '179800000000000 ',
            '1.79800000000e15', '4102444800000000', '',
        ):
            with self.subTest(value=value):
                index: FreshnessIndex = self.index()
                await self.redis.set(CHANNEL_KEY, value)
                before: float = self.failures('malformed')
                self.assertIsNone(await index.lookup(CHANNEL))
                self.assertEqual(self.failures('malformed'), before + 1)
                await index.publish(CHANNEL, DAY_AGO)
                self.assertEqual(
                    await index.lookup(CHANNEL), to_version(DAY_AGO),
                )

    async def test_wrong_local_clock(self) -> None:
        index: FreshnessIndex = self.index()
        minutes: int
        for minutes in (-6, 6):
            with self.subTest(minutes=minutes), mock.patch.object(
                freshness, '_now', lambda m=minutes: (
                    datetime.now(UTC) + timedelta(minutes=m)
                ),
            ):
                await self.redis.delete(CHANNEL_KEY)
                published: float = self.published('clock')
                await index.publish(CHANNEL, DAY_AGO)
                self.assertIsNone(await self.redis.get(CHANNEL_KEY))
                self.assertEqual(self.published('clock'), published + 1)
                await self.redis.set(
                    CHANNEL_KEY, str(to_version(DAY_AGO)),
                )
                failed: float = self.failures('clock')
                self.assertIsNone(await index.lookup(CHANNEL))
                self.assertEqual(self.failures('clock'), failed + 1)
        for minutes in (-4, 4):
            with self.subTest(minutes=minutes), mock.patch.object(
                freshness, '_now', lambda m=minutes: (
                    datetime.now(UTC) + timedelta(minutes=m)
                ),
            ):
                await self.redis.delete(CHANNEL_KEY)
                await index.publish(CHANNEL, DAY_AGO)
                self.assertEqual(
                    await index.lookup(CHANNEL), to_version(DAY_AGO),
                )

    async def test_index_uses_its_own_settings(self) -> None:
        await self.index().publish(CHANNEL, DAY_AGO)
        await self.index(freshness_generation=2).publish(CHANNEL, DAY_AGO)
        await self.index(freshness_ttl_days=1).publish(
            CHANNEL, DAY_AGO + timedelta(seconds=1),
        )
        self.assertEqual(
            sorted(await self.redis.keys()),
            [CHANNEL_KEY.encode(), b'fresh:2:youtube:full:UC1'],
        )
        self.assertAlmostEqual(
            await self.redis.ttl(CHANNEL_KEY), 86400, delta=5,
        )
        self.assertEqual(self.factory.call_count, 1)

    async def test_no_index_without_dsn(self) -> None:
        self.assertIsNone(freshness_index(settings(redis_dsn=None), 'test'))

    async def test_run_async_closes_connections(self) -> None:
        client: Any = redis_from_url('redis://localhost/0', component='t')
        disconnect: mock.AsyncMock = mock.AsyncMock()
        client.connection_pool.disconnect = disconnect

        async def body() -> None:
            self.index()._connection.client()

        with (
            mock.patch.object(
                freshness, 'redis_from_url', return_value=client,
            ),
            mock.patch(
                'scrape_exchange.async_scope.close_backlog_clients',
                side_effect=RuntimeError('boom'),
            ),
            self.assertRaisesRegex(RuntimeError, 'boom'),
        ):
            await asyncio.to_thread(run_async, body())
        disconnect.assert_awaited()

    async def test_decoded_replies(self) -> None:
        # REDIS_DSN can end in ?decode_responses=true.
        self.factory.side_effect = lambda *a, **k: (
            fakeredis.aioredis.FakeRedis(
                server=self.server, decode_responses=True,
            )
        )
        index: FreshnessIndex = self.index()
        before: float = self.published('published')
        await index.publish(CHANNEL, DAY_AGO)
        self.assertEqual(self.published('published'), before + 1)
        self.assertEqual(await index.lookup(CHANNEL), to_version(DAY_AGO))


class TestFailures(IndexTestCase):

    async def test_unexpected_replies(self) -> None:
        index: FreshnessIndex = self.index()
        client: Any = index._connection.client()
        reply: Any
        for reply in (None, 5, [b'x'], b'other'):
            with self.subTest(reply=reply), mock.patch.object(
                client, 'eval', mock.AsyncMock(return_value=reply),
            ), mock.patch.object(client, 'pipeline') as pipeline:
                pipeline.return_value.execute = mock.AsyncMock(
                    return_value=reply,
                )
                published: float = self.published('error')
                failed: float = self.failures('error')
                await index.publish(CHANNEL, DAY_AGO)
                self.assertIsNone(await index.lookup(CHANNEL))
                self.assertEqual(self.published('error'), published + 1)
                self.assertEqual(self.failures('error'), failed + 1)

    async def test_client_creation_error(self) -> None:
        self.factory.side_effect = ValueError('bad DSN')
        index: FreshnessIndex = self.index()
        with self.assertLogs(freshness._LOGGER, 'WARNING'):
            await index.publish(CHANNEL, DAY_AGO)
            self.assertIsNone(await index.lookup(CHANNEL))

    async def _hanging(self) -> mock.Mock:
        async def hang(*args: Any, **kwargs: Any) -> None:
            await asyncio.sleep(30)

        client: mock.Mock = mock.Mock(eval=mock.Mock(side_effect=hang))
        client.pipeline.return_value.execute = mock.Mock(side_effect=hang)
        self.factory.side_effect = lambda *a, **k: client
        return client.pipeline.return_value.execute

    async def test_hanging_server_blocks_once(self) -> None:
        execute: mock.Mock = await self._hanging()
        index: FreshnessIndex = self.index()
        clock: list[float] = [1000.0]
        with (
            mock.patch.object(freshness, 'CALL_TIMEOUT_SECONDS', 0.05),
            mock.patch.object(freshness, '_monotonic', lambda: clock[0]),
            self.assertLogs(freshness._LOGGER, 'WARNING') as logs,
        ):
            timeouts: float = self.failures('timeout')
            skipped: float = self.failures('skipped')
            async with asyncio.timeout(1):
                for _ in range(100):
                    self.assertIsNone(await index.lookup(CHANNEL))
            self.assertEqual(execute.call_count, 1)
            self.assertEqual(self.failures('timeout'), timeouts + 1)
            self.assertEqual(self.failures('skipped'), skipped + 99)
            self.assertEqual(len(logs.records), 1)
            # Publishing shares the pause.
            paused: float = self.published('skipped')
            await index.publish(CHANNEL, DAY_AGO)
            self.factory.side_effect().eval.assert_not_called()
            self.assertEqual(self.published('skipped'), paused + 1)
            clock[0] += 61
            await asyncio.gather(*(
                index.lookup(CHANNEL) for _ in range(3)
            ))
            self.assertLessEqual(execute.call_count, 4)
            self.assertGreaterEqual(execute.call_count, 2)

    async def test_cancellation_is_not_swallowed(self) -> None:
        await self._hanging()
        task: asyncio.Task = asyncio.create_task(
            self.index().lookup(CHANNEL),
        )
        await asyncio.sleep(0.01)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task

    async def test_out_of_memory_does_not_pause(self) -> None:
        index: FreshnessIndex = self.index()
        client: Any = index._connection.client()
        before: float = self.published('error')
        with (
            mock.patch.object(
                client, 'eval',
                side_effect=OutOfMemoryError('Out of memory'),
            ),
            self.assertLogs(freshness._LOGGER, 'WARNING') as logs,
        ):
            await index.publish(CHANNEL, DAY_AGO)
            await index.publish(CHANNEL, DAY_AGO)
        self.assertEqual(self.published('error'), before + 2)
        self.assertEqual(len(logs.records), 1)
        await self.redis.set(CHANNEL_KEY, str(to_version(DAY_AGO)))
        self.assertEqual(await index.lookup(CHANNEL), to_version(DAY_AGO))


if __name__ == '__main__':
    unittest.main()
