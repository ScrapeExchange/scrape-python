'''Unit tests for the channel state export tool (migration step 2).'''

import json
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import fakeredis.aioredis

from scrape_exchange.channel_scrape_queue import ChannelScrapeQueueSettings

from tools import yt_channel_state_export as export

ID_A: str = 'UCIDDTKpFprPwQ36bbhYbSvw'
ID_B: str = 'UC6SOIzIoYSUqawUdE2MPMzA'
ID_C: str = 'UCc6h2MjQQD3XcuT8LyfLB2A'
MEMBER_A: str = f'i:{ID_A}'
MEMBER_B: str = f'i:{ID_B}'
MEMBER_C: str = f'i:{ID_C}'
NOW: int = 1_800_000_000


def _encode(value: int) -> str:
    '''A valid channel ID for *value* (the inverse of decode).'''
    out: str = 'UC'
    rest: int = value >> 2
    payload: list[str] = []
    for _ in range(21):
        payload.append(export.ALPHABET[rest & 0x3F])
        rest >>= 6
    return out + ''.join(reversed(payload)) + export.ALPHABET[
        (value & 3) << 4
    ]


def _build(
    member: str,
    meta: dict[str, str],
    parked: dict[str, str] | None = None,
    tier_hash: int | None = None,
    zsets: dict[int, float] | None = None,
    intervals: list[int] | None = None,
    cutoffs: list[int] | None = None,
) -> tuple[dict[str, Any] | None, list[str]]:
    return export.build_row(
        member,
        meta,
        parked or {},
        tier_hash,
        zsets or {},
        [604_800, 86_400] if intervals is None else intervals,
        NOW,
        tier_cutoffs=[100_000, 0] if cutoffs is None else cutoffs,
    )


class TierPrecedenceTest(unittest.TestCase):

    def test_tier_precedence(self) -> None:
        row, conflicts = _build(
            MEMBER_A, {'state': 'scheduled'},
            tier_hash=1, zsets={0: 5.0},
        )
        self.assertIsNotNone(row)
        assert row is not None
        self.assertEqual(row['tier'], 1)
        self.assertIn('tier_disagreement', conflicts)

    def test_tier_falls_back_to_the_zset(self) -> None:
        row, conflicts = _build(
            MEMBER_A, {'state': 'scheduled'}, zsets={1: 5.0},
        )
        assert row is not None
        self.assertEqual(row['tier'], 1)
        self.assertEqual(conflicts, [])

    def test_tier_falls_back_to_the_subscriber_count(self) -> None:
        row, _ = _build(
            MEMBER_A, {'state': 'scheduled', 'subscriber_count': '250000'},
        )
        assert row is not None
        self.assertEqual(row['tier'], 0)


class StateRulesTest(unittest.TestCase):

    def test_meta_state_wins_but_parked_fields_kept(self) -> None:
        parked: dict[str, str] = {
            'low_subs': json.dumps({
                'ts': 1_700_000_000,
                'subscriber_count': 12,
                'video_count': 3,
                'view_count': 40,
                'channel_title': 'A channel',
                'handle': '@achannel',
                'note': 'too small',
                'checked_at': 1_700_000_100,
            }),
        }
        row, conflicts = _build(
            MEMBER_A, {'state': 'scheduled', 'subscriber_count': '13'},
            parked=parked,
        )
        assert row is not None
        self.assertEqual(row['state'], 'scheduled')
        self.assertIn('state_disagreement', conflicts)
        fields = row['fields']
        self.assertEqual(fields['parked_subscriber_count'], '12')
        self.assertEqual(fields['parked_video_count'], '3')
        self.assertEqual(fields['parked_view_count'], '40')
        self.assertEqual(fields['ts'], '1700000000')
        self.assertEqual(row['blobs']['channel_title'], 'A channel')
        self.assertEqual(row['blobs']['handle'], '@achannel')
        self.assertEqual(row['blobs']['note'], 'too small')
        # checked_at drives the low-subs re-check order, so it is
        # imported, and the meta count stays the live count.
        self.assertEqual(fields['checked_at'], '1700000100')
        self.assertEqual(fields['subscriber_count'], '13')

    def test_successful_scrapes_absent_not_tracked(self) -> None:
        row, _ = _build(MEMBER_A, {'state': 'scheduled'})
        assert row is not None
        self.assertNotIn('successful_scrapes', row['fields'])

    def test_h_members_skipped(self) -> None:
        row, conflicts = export.build_row(
            'h:@achannel', {'state': 'scheduled'}, {}, None, {},
            [604_800], NOW,
        )
        self.assertIsNone(row)
        self.assertEqual(conflicts, [])

    def test_bad_id_quarantined(self) -> None:
        row, conflicts = _build('i:UCnotachannelid000000', {})
        self.assertIsNone(row)
        self.assertIn('bad_id', conflicts)


class ScheduleRulesTest(unittest.TestCase):

    def test_scheduled_without_zset_deterministic_spread(self) -> None:
        interval: int = 86_400
        row, conflicts = _build(
            MEMBER_B, {'state': 'scheduled', 'subscriber_count': '0'},
            tier_hash=1,
            intervals=[604_800, interval],
        )
        assert row is not None
        expected: int = NOW + (export.decode_channel_id(ID_B) % interval)
        self.assertEqual(row['due'], expected)
        self.assertIn('scheduled_without_zset', conflicts)

    def test_scheduled_without_zset_no_respawn_has_no_due(self) -> None:
        row, conflicts = _build(
            MEMBER_B, {'state': 'scheduled'},
            tier_hash=1, intervals=[604_800, -1],
        )
        assert row is not None
        self.assertIsNone(row['due'])
        self.assertIn('scheduled_without_zset_no_due', conflicts)

    def test_zset_only_minimal_record(self) -> None:
        row, conflicts = _build(
            MEMBER_C, {}, zsets={0: float(NOW + 60)},
        )
        assert row is not None
        self.assertEqual(row['state'], 'scheduled')
        self.assertEqual(row['tier'], 0)
        self.assertEqual(row['due'], NOW + 60)
        self.assertEqual(row['fields'], {})
        self.assertEqual(row['blobs'], {})
        self.assertIn('zset_only', conflicts)

    def test_several_zsets_earliest_due(self) -> None:
        row, conflicts = _build(
            MEMBER_A, {'state': 'scheduled'},
            zsets={0: 500.0, 1: 100.0},
        )
        assert row is not None
        self.assertEqual(row['due'], 100)
        self.assertEqual(row['tier'], 1)
        self.assertIn('several_zsets', conflicts)

    def test_scheduled_due_is_the_zset_score(self) -> None:
        row, _ = _build(
            MEMBER_A, {'state': 'scheduled'}, zsets={0: 1234.9},
        )
        assert row is not None
        self.assertEqual(row['due'], 1234)


class RowSchemaTest(unittest.TestCase):

    SCHEMA_KEYS = frozenset(
        {'id', 'state', 'tier', 'due', 'fields', 'blobs'},
    )

    def test_known_source_is_sent_as_its_code(self) -> None:
        row, conflicts = _build(
            MEMBER_A, {'state': 'scheduled', 'source': 'cli'},
        )
        assert row is not None
        self.assertEqual(row['fields']['source'], 'cli')
        self.assertNotIn('source', row['blobs'])
        self.assertNotIn('source_other', conflicts)

    def test_open_ended_source_is_other_with_the_label_kept(self) -> None:
        # Production carries labels no enum knows ('rss_rebuild',
        # 'consolidate_external_links'); the record keeps the code and
        # the blob keeps the label, which the read view returns.
        row, conflicts = _build(
            MEMBER_A, {'state': 'scheduled', 'source': 'rss_rebuild'},
        )
        assert row is not None
        self.assertEqual(row['fields']['source'], 'other')
        self.assertEqual(row['blobs']['source'], 'rss_rebuild')
        self.assertIn('source_other', conflicts)

    def test_unknown_force_source_is_omitted(self) -> None:
        # The record's ForceSource::Unknown is the default and reads
        # back as absent, so an unknown label is counted and dropped:
        # the report row must match what the server will answer.
        row, conflicts = _build(MEMBER_A, {
            'state': 'scheduled',
            'force_source': 'banner_repair',
            'force_rescrape_mode': 'metadata',
        })
        assert row is not None
        self.assertNotIn('force_source', row['fields'])
        self.assertEqual(row['fields']['force_rescrape_mode'], 'metadata')
        self.assertIn('force_source_unknown', conflicts)

    def test_known_force_source_is_unchanged(self) -> None:
        row, conflicts = _build(MEMBER_A, {
            'state': 'scheduled',
            'force_source': 'missing_subscriber_count',
        })
        assert row is not None
        self.assertEqual(
            row['fields']['force_source'], 'missing_subscriber_count',
        )
        self.assertNotIn('force_source_unknown', conflicts)

    def test_unknown_force_mode_imports_as_default(self) -> None:
        row, conflicts = _build(MEMBER_A, {
            'state': 'scheduled', 'force_rescrape_mode': 'everything',
        })
        assert row is not None
        self.assertEqual(row['fields']['force_rescrape_mode'], 'default')
        self.assertIn('force_mode_unknown', conflicts)

    def test_fractional_timestamp_is_truncated(self) -> None:
        # Redis holds created_at as a float string; the record holds
        # u32 epoch seconds, so the row says what the server answers.
        row, _ = _build(MEMBER_A, {
            'state': 'scheduled', 'created_at': '1789112462.491032',
        })
        assert row is not None
        self.assertEqual(row['fields']['created_at'], '1789112462')

    def test_subscriber_count_not_public_is_a_flag(self) -> None:
        # The record keeps a one-bit flag, not the timestamp Redis
        # holds; anything non-zero means set.
        row, _ = _build(MEMBER_A, {
            'state': 'scheduled',
            'subscriber_count_not_public': '1796388696',
        })
        assert row is not None
        self.assertEqual(row['fields']['subscriber_count_not_public'], '1')

    def test_cleared_subscriber_count_not_public_is_omitted(self) -> None:
        row, _ = _build(MEMBER_A, {
            'state': 'scheduled', 'subscriber_count_not_public': '0',
        })
        assert row is not None
        self.assertNotIn('subscriber_count_not_public', row['fields'])

    def test_topic_is_a_flag(self) -> None:
        row, _ = _build(MEMBER_A, {
            'state': 'scheduled',
            'topic': '{"categories":["gaming"]}',
        })
        assert row is not None
        self.assertEqual(row['fields']['topic'], '1')

    def test_oversized_listing_resume_is_dropped(self) -> None:
        row, conflicts = _build(MEMBER_A, {
            'state': 'scheduled', 'listing_resume': 'x' * (1024 * 1024 + 1),
        })
        assert row is not None
        self.assertNotIn('listing_resume', row['blobs'])
        self.assertIn('listing_resume_too_large', conflicts)

    def test_listing_resume_at_the_cap_is_kept(self) -> None:
        row, conflicts = _build(MEMBER_A, {
            'state': 'scheduled', 'listing_resume': 'x' * (1024 * 1024),
        })
        assert row is not None
        self.assertEqual(
            len(row['blobs']['listing_resume']), 1024 * 1024,
        )
        self.assertNotIn('listing_resume_too_large', conflicts)

    def test_long_blob_is_truncated_on_a_character_boundary(self) -> None:
        # 255 bytes of ASCII plus a two-byte character: the cap splits
        # it, and the export must cut it the way the server does.
        row, conflicts = _build(MEMBER_A, {
            'state': 'scheduled', 'channel_title': 'a' * 255 + 'é',
        })
        assert row is not None
        self.assertEqual(row['blobs']['channel_title'], 'a' * 255)
        self.assertIn('blob_truncated', conflicts)

    def test_row_matches_import_schema(self) -> None:
        mapped: set[str] = set(
            Path(
                'backlog-server/channel-server/tests/fields_mapped.txt',
            ).read_text(encoding='utf-8').split()
        )
        parked: dict[str, str] = {
            'low_subs': json.dumps({
                'subscriber_count': 12, 'channel_title': 'T',
                'last_error': 'gone',
            }),
        }
        row, _ = _build(
            MEMBER_A,
            {'state': 'low_subs', 'subscriber_count': '12'},
            parked=parked, cutoffs=[100_000, 0],
        )
        assert row is not None
        self.assertEqual(set(row), self.SCHEMA_KEYS)
        allowed: set[str] = mapped | set(export.PARKED_FIELD_NAMES.values())
        self.assertTrue(set(row['fields']) <= allowed)
        self.assertEqual(str(row['id']), ID_A)
        self.assertIn('parked_subscriber_count', row['fields'])
        self.assertTrue(
            set(row['blobs']) <= export.BLOB_FIELD_NAMES,
        )
        export.validate_row(row)
        bad: dict[str, Any] = dict(row)
        bad['fields'] = {**row['fields'], 'not_a_field': '1'}
        with self.assertRaises(ValueError):
            export.validate_row(bad)

    def test_partition_matches_the_rust_mix(self) -> None:
        value: int = export.decode_channel_id(ID_A)
        mask: int = (1 << 128) - 1
        constant: int = 0x9E3779B97F4A7C15F39CC0605CEDC835
        expected: int = ((value * constant) & mask) >> 120
        self.assertEqual(export.partition_for(ID_A), expected)
        self.assertLess(expected, 256)


class StreamingExportTest(unittest.IsolatedAsyncioTestCase):

    async def test_streams_meta_parked_tiers_and_zsets(self) -> None:
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        settings = ChannelScrapeQueueSettings(
            channel_priority_queues='7:100000,0:0',
        )
        await redis.hset(
            f'youtube:channel:meta:{MEMBER_A}', mapping={'state': 'scheduled'},
        )
        await redis.hset('youtube:channel:tiers', ID_A, '1')
        await redis.zadd(
            'youtube:channel:queue:scheduled:1', {MEMBER_A: 500.0},
        )
        await redis.hset(
            'youtube:channel:low_subs', MEMBER_B,
            json.dumps({'subscriber_count': 5}),
        )
        server = MagicMock()
        server.execute_command = AsyncMock()
        report = await export.export(
            settings, redis=redis, server=server, batch_size=1,
        )
        self.assertEqual(report['rows'], 2)
        self.assertEqual(report['counts']['state:scheduled'], 1)
        self.assertEqual(report['counts']['state:low_subs'], 1)
        # One BEGIN, one BATCH per non-empty batch, one END.
        calls = [
            call.args[0]
            for call in server.execute_command.await_args_list
        ]
        self.assertEqual(calls[0], 'CHANNEL.IMPORT.BEGIN')
        self.assertEqual(calls[-1], 'CHANNEL.IMPORT.END')
        self.assertEqual(calls.count('CHANNEL.IMPORT.BATCH'), 2)
        rows = {
            json.loads(call.args[1])['id']
            for call in server.execute_command.await_args_list
            if call.args[0] == 'CHANNEL.IMPORT.BATCH'
        }
        self.assertEqual(rows, {ID_A, ID_B})

    async def test_a_failed_export_aborts_the_import(self) -> None:
        '''A run that dies must not leave the server mid-import.'''
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        settings = ChannelScrapeQueueSettings(
            channel_priority_queues='7:100000,0:0',
        )
        await redis.hset(
            f'youtube:channel:meta:{MEMBER_A}',
            mapping={'state': 'scheduled'},
        )
        await redis.zadd(
            'youtube:channel:queue:scheduled:0', {MEMBER_A: 1.0},
        )

        async def _fail(name: str, *args: Any) -> str:
            if name == 'CHANNEL.IMPORT.BATCH':
                raise ConnectionError('reset by peer')
            return 'OK'

        server = MagicMock()
        server.execute_command = AsyncMock(side_effect=_fail)
        with self.assertRaises(ConnectionError):
            await export.export(
                settings, redis=redis, server=server, batch_size=10,
            )
        calls: list[Any] = [
            call.args[0]
            for call in server.execute_command.await_args_list
        ]
        self.assertIn('CHANNEL.IMPORT.ABORT', calls)
        self.assertNotIn('CHANNEL.IMPORT.END', calls)

    async def test_the_tally_arrives_before_the_import_ends(self) -> None:
        '''END commits the import, so the report must already be out:
        a crash after END would otherwise leave a committed store with
        nothing for the verify tool to compare against.'''
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        settings = ChannelScrapeQueueSettings(
            channel_priority_queues='7:100000,0:0',
        )
        await redis.hset(
            f'youtube:channel:meta:{MEMBER_A}',
            mapping={'state': 'scheduled'},
        )
        await redis.zadd(
            'youtube:channel:queue:scheduled:0', {MEMBER_A: 1.0},
        )
        order: list[str] = []
        written: list[dict[str, Any]] = []

        async def _record(name: str, *args: Any) -> str:
            order.append(name)
            return 'OK'

        server = MagicMock()
        server.execute_command = AsyncMock(side_effect=_record)

        def _tally(report: dict[str, Any]) -> None:
            written.append(report)
            order.append('REPORT')

        await export.export(
            settings, redis=redis, server=server, batch_size=10,
            on_tally=_tally,
        )
        self.assertEqual(written[0]['rows'], 1)
        self.assertEqual(order[-2:], ['REPORT', 'CHANNEL.IMPORT.END'])

    async def test_a_tier_the_run_does_not_know_aborts(self) -> None:
        '''A channel in a tier beyond the configured ones would be
        imported scheduled with no due, so it would never be scraped
        again: refuse instead of importing it silently.'''
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        settings = ChannelScrapeQueueSettings(
            channel_priority_queues='7:100000,0:0',
        )
        await redis.hset(
            f'youtube:channel:meta:{MEMBER_A}',
            mapping={'state': 'scheduled'},
        )
        await redis.hset('youtube:channel:tiers', ID_A, '5')
        await redis.zadd(
            'youtube:channel:queue:scheduled:5', {MEMBER_A: 500.0},
        )
        server = MagicMock()
        server.execute_command = AsyncMock()
        with self.assertRaises(ValueError):
            await export.export(
                settings, redis=redis, server=server, batch_size=10,
            )
        calls = [
            call.args[0]
            for call in server.execute_command.await_args_list
        ]
        self.assertNotIn('CHANNEL.IMPORT.END', calls)
        self.assertIn('CHANNEL.IMPORT.ABORT', calls)

    async def test_a_failed_end_still_leaves_a_report(self) -> None:
        '''The endpoint that killed the last import was END itself.'''
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        settings = ChannelScrapeQueueSettings(
            channel_priority_queues='7:100000,0:0',
        )
        await redis.hset(
            f'youtube:channel:meta:{MEMBER_A}',
            mapping={'state': 'scheduled'},
        )
        await redis.zadd(
            'youtube:channel:queue:scheduled:0', {MEMBER_A: 1.0},
        )

        async def _fail(name: str, *args: Any) -> str:
            if name == 'CHANNEL.IMPORT.END':
                raise ConnectionError('reset by peer')
            return 'OK'

        server = MagicMock()
        server.execute_command = AsyncMock(side_effect=_fail)
        written: list[dict[str, Any]] = []
        with self.assertRaises(ConnectionError):
            await export.export(
                settings, redis=redis, server=server, batch_size=10,
                on_tally=written.append,
            )
        self.assertEqual(written[0]['rows'], 1)
        self.assertNotIn('server', written[0])

    async def _export_rows(self, redis: Any) -> dict[str, Any]:
        settings = ChannelScrapeQueueSettings(
            channel_priority_queues='7:100000,0:0',
        )
        server = MagicMock()
        server.execute_command = AsyncMock()
        report = await export.export(
            settings, redis=redis, server=server, batch_size=10,
        )
        rows: dict[str, Any] = {}
        for call in server.execute_command.await_args_list:
            if call.args[0] != 'CHANNEL.IMPORT.BATCH':
                continue
            for raw in call.args[1:]:
                row = json.loads(raw)
                self.assertNotIn(row['id'], rows, 'duplicate row')
                rows[row['id']] = row
        self.assertEqual(len(rows), report['rows'])
        return rows

    async def test_zset_and_parked_without_meta_is_kept(self) -> None:
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        await redis.hset('youtube:channel:tiers', ID_A, '1')
        await redis.zadd(
            'youtube:channel:queue:scheduled:1', {MEMBER_A: 500.0},
        )
        await redis.hset(
            'youtube:channel:low_subs', MEMBER_A,
            json.dumps({'subscriber_count': 5, 'checked_at': 1_700}),
        )
        rows = await self._export_rows(redis)
        self.assertEqual(list(rows), [ID_A])
        row = rows[ID_A]
        self.assertEqual(row['state'], 'low_subs')
        self.assertEqual(row['tier'], 1)
        # Only a scheduled row carries a due time.
        self.assertIsNone(row['due'])
        self.assertEqual(row['fields']['parked_subscriber_count'], '5')
        self.assertEqual(row['fields']['checked_at'], '1700')

    async def test_two_parked_hashes_make_one_row(self) -> None:
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        await redis.hset(
            'youtube:channel:hard_unavailable', MEMBER_A,
            json.dumps({'subscriber_count': 0, 'note': 'gone'}),
        )
        await redis.hset(
            'youtube:channel:low_subs', MEMBER_A,
            json.dumps({'subscriber_count': 7, 'checked_at': 1_600}),
        )
        rows = await self._export_rows(redis)
        self.assertEqual(list(rows), [ID_A])
        row = rows[ID_A]
        self.assertEqual(row['state'], 'hard_unavailable')
        self.assertEqual(row['fields']['parked_subscriber_count'], '7')
        self.assertEqual(row['fields']['checked_at'], '1600')
        self.assertEqual(row['blobs']['note'], 'gone')

    async def test_zset_only_and_parked_only_use_the_tier_map(self) -> None:
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        # Two configured tiers; ID_A sits in both zsets and ID_B only in
        # a parked hash, and both take their tier from the tier map.
        await redis.hset(
            'youtube:channel:tiers', mapping={ID_A: '1', ID_B: '0'},
        )
        await redis.zadd(
            'youtube:channel:queue:scheduled:0', {MEMBER_A: 700.0},
        )
        await redis.zadd(
            'youtube:channel:queue:scheduled:1', {MEMBER_A: 700.0},
        )
        await redis.hset(
            'youtube:channel:low_subs', MEMBER_B,
            json.dumps({'subscriber_count': 3}),
        )
        rows = await self._export_rows(redis)
        self.assertEqual(sorted(rows), sorted([ID_A, ID_B]))
        # Emitted once, at its lowest zset tier, with the map's tier.
        self.assertEqual(rows[ID_A]['state'], 'scheduled')
        self.assertEqual(rows[ID_A]['tier'], 1)
        self.assertEqual(rows[ID_A]['due'], 700)
        self.assertEqual(rows[ID_B]['tier'], 0)

    async def test_handle_members_in_a_parked_hash_are_skipped(self) -> None:
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        await redis.hset(
            'youtube:channel:low_subs', 'h:otherhandle',
            json.dumps({'subscriber_count': 12}),
        )
        await redis.hset(
            'youtube:channel:low_subs', MEMBER_A,
            json.dumps({'subscriber_count': 5}),
        )
        rows = await self._export_rows(redis)
        self.assertEqual(list(rows), [ID_A])

    async def test_memory_stays_bounded(self) -> None:
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        settings = ChannelScrapeQueueSettings(
            channel_priority_queues='7:0,0:0',
        )
        for index in range(5):
            channel_id = _encode(index)
            await redis.hset(
                f'youtube:channel:meta:i:{channel_id}',
                mapping={'state': 'scheduled'},
            )
            await redis.zadd(
                'youtube:channel:queue:scheduled:1',
                {f'i:{channel_id}': 500.0},
            )
        server = MagicMock()
        server.execute_command = AsyncMock()
        batches: list[int] = []
        original = export._meta_batch

        async def counting_batch(*args: Any, **kwargs: Any) -> Any:
            batch = await original(*args, **kwargs)
            batches.append(len(batch.rows))
            return batch

        with patch.object(export, '_meta_batch', counting_batch):
            report = await export.export(
                settings, redis=redis, server=server, batch_size=2,
            )
        self.assertEqual(report['rows'], 5)
        self.assertEqual(max(batches), 2)
        self.assertEqual(len(batches), 3)

    async def test_dry_run_sends_no_import(self) -> None:
        redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(redis.aclose)
        server = MagicMock()
        server.execute_command = AsyncMock()
        settings = ChannelScrapeQueueSettings(channel_priority_queues='7:0,0:0')
        await redis.hset(
            f'youtube:channel:meta:{MEMBER_A}',
            mapping={'state': 'scheduled', 'subscriber_count': '0'},
        )
        await redis.zadd(
            'youtube:channel:queue:scheduled:1', {MEMBER_A: 500.0},
        )
        report = await export.export(
            settings, redis=redis, server=server, dry_run=True,
        )
        server.execute_command.assert_not_awaited()
        self.assertEqual(report['rows'], 1)
        self.assertEqual(report['counts'].get('total'), 1)
        self.assertIn('partitions', report)
        self.assertEqual(report['expected']['rows'], 1)
        self.assertEqual(report['expected']['tier:1'], 1)
        self.assertEqual(
            report['tier_breakdown']['1'],
            {'in_zset': 1, 'no_zset': 0, 'zset_only': 0},
        )
        self.assertEqual(len(report['field_sample']), 1)
        self.assertEqual(report['privacy_sample'], [])


if __name__ == '__main__':
    unittest.main()
