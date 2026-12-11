'''Unit tests for the channel state verify tool (migration step 4).'''

import unittest
from typing import Any

from tools import yt_channel_state_verify as verify

ID_A: str = 'UCIDDTKpFprPwQ36bbhYbSvw'
ID_B: str = 'UC6SOIzIoYSUqawUdE2MPMzA'
ID_C: str = 'UCc6h2MjQQD3XcuT8LyfLB2A'

COUNT_KEYS: tuple[str, ...] = (
    'state:scheduled', 'state:low_subs', 'tier:0', 'tier:1',
)


def _report() -> dict[str, Any]:
    return {
        'rows': 3,
        'expected': {
            'rows': 3,
            'state:scheduled': 2,
            'state:low_subs': 1,
            'tier:0': 1,
            'tier:1': 1,
        },
        'tier_breakdown': {
            '0': {'in_zset': 0, 'no_zset': 0, 'zset_only': 1},
            '1': {'in_zset': 1, 'no_zset': 0, 'zset_only': 0},
        },
        'field_sample': [
            {
                'id': ID_A, 'state': 'scheduled', 'tier': 1,
                'due': 4_102_444_800,
                'fields': {'subscriber_count': '5'},
                'blobs': {'channel_title': 'A', 'listing_resume': '{}'},
            },
        ],
        'privacy_sample': [
            {
                'id': ID_B, 'meta_subscriber_count': None,
                'meta_view_count': None, 'parked_subscriber_count': '500',
                'parked_view_count': None, 'topic': None,
            },
            {
                'id': ID_C, 'meta_subscriber_count': '500',
                'meta_view_count': None, 'parked_subscriber_count': '500',
                'parked_view_count': None, 'topic': None,
            },
        ],
    }


def _counts() -> dict[str, Any]:
    return {
        'state:scheduled': 2, 'state:low_subs': 1,
        'tier:0': 1, 'tier:1': 1,
    }


def _stats(live: int = 1, leased: int = 0) -> dict[str, Any]:
    return {
        'tier:0:live': live, 'tier:0:leased': leased,
        'tier:0:queued': live - leased,
        'tier:1:live': live, 'tier:1:leased': leased,
        'tier:1:queued': live - leased,
    }


class FakeServer:
    '''The channel-server commands the checks use, scripted.'''

    def __init__(
        self,
        counts: dict[str, Any] | None = None,
        stats: dict[str, Any] | None = None,
        pops: dict[str, list[list[Any]]] | None = None,
        metas: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        self.counts = counts if counts is not None else _counts()
        self.stats = stats if stats is not None else _stats()
        self.pops = {k: list(v) for k, v in (pops or {}).items()}
        self.metas = metas if metas is not None else {}
        self.released: list[tuple[str, str]] = []
        self.calls: list[str] = []

    async def execute_command(
        self, command: str, *args: Any,
    ) -> Any:
        self.calls.append(command)
        if command == 'CHANNEL.COUNTS':
            return self.counts
        if command == 'CHANNEL.SCHEDSTATS':
            return self.stats
        if command == 'CHANNEL.POP':
            tier = str(args[1])
            queue = self.pops.get(tier) or []
            return [0, queue.pop(0) if queue else []]
        if command == 'CHANNEL.GETMETA':
            return self.metas.get(str(args[0]), {})
        if command == 'CHANNEL.MGETMETA':
            count = int(str(args[0]))
            fields = [str(name) for name in args[1:1 + count]]
            ids = [str(name) for name in args[1 + count:]]
            return [
                [self.metas.get(cid, {}).get(name) for name in fields]
                for cid in ids
            ]
        if command == 'CHANNEL.RELEASE':
            self.released.append((str(args[0]), str(args[1])))
            return 'OK'
        raise AssertionError(f'unexpected command {command}')


def _settings(**overrides: Any) -> verify.VerifySettings:
    values: dict[str, Any] = {
        'min_subscribers': 10, 'privacy_subscribers': 4000,
        'views_per_subscriber': 100,
    }
    values.update(overrides)
    return verify.VerifySettings(
        _cli_parse_args=False, **values,  # type: ignore[call-arg]
    )


class EquationTest(unittest.TestCase):

    def test_tier_queued_equation(self) -> None:
        check = verify.tier_queued_equation(
            _report(), _counts(), tiers=2,
        )
        self.assertTrue(check.ok, check.detail)
        broken = _counts()
        broken['tier:1'] = 0
        check = verify.tier_queued_equation(_report(), broken, tiers=2)
        self.assertFalse(check.ok)
        self.assertIn('tier 1', check.detail)

    def test_empty_middle_tier_is_still_checked(self) -> None:
        report: dict[str, Any] = {
            'expected': {'tier:0': 1, 'tier:2': 1},
            'tier_breakdown': {
                '0': {'in_zset': 1, 'no_zset': 0, 'zset_only': 0},
                '2': {'in_zset': 1, 'no_zset': 0, 'zset_only': 0},
            },
        }
        counts: dict[str, Any] = {'tier:0': 1, 'tier:2': 0}
        self.assertFalse(
            verify.tier_queued_equation(report, counts, tiers=3).ok,
        )
        self.assertTrue(
            verify.tier_queued_equation(report, counts, tiers=2).ok,
        )

    def test_terminal_counts_per_state(self) -> None:
        check = verify.terminal_counts_per_state(_report(), _counts())
        self.assertTrue(check.ok, check.detail)
        broken = _counts()
        broken['state:low_subs'] = 0
        check = verify.terminal_counts_per_state(_report(), broken)
        self.assertFalse(check.ok)
        self.assertIn('state:low_subs', check.detail)

    def test_schedule_entries_equal_queued(self) -> None:
        check = verify.schedule_entries_equal_queued(
            _report(), _stats(), tiers=2,
        )
        self.assertTrue(check.ok, check.detail)
        leased = verify.schedule_entries_equal_queued(
            _report(), _stats(live=2, leased=1), tiers=2,
        )
        self.assertFalse(leased.ok)
        self.assertIn('leased 1', leased.detail)
        running = verify.schedule_entries_equal_queued(
            _report(), _stats(live=2, leased=1), tiers=2, leased=True,
        )
        self.assertTrue(running.ok, running.detail)


class PopSampleTest(unittest.IsolatedAsyncioTestCase):

    async def test_pop_release_sample_per_tier(self) -> None:
        server = FakeServer(
            pops={
                '0': [[[ID_A, 0, 7]]],
                '1': [[[ID_B, 1, 8]]],
            },
            metas={
                ID_A: {
                    'state': 'scheduled', 'tier': 0,
                    'next_due': 1_700_000_000,
                },
                ID_B: {
                    'state': 'scheduled', 'tier': 1,
                    'next_due': 1_700_000_000,
                },
            },
        )
        check = await verify.pop_release_sample_per_tier(
            server, tiers=2, batch=100, now=1_800_000_000,
        )
        self.assertTrue(check.ok, check.detail)
        self.assertEqual(
            server.released, [(ID_A, '7'), (ID_B, '8')],
        )

    async def test_bad_pop_released_anyway(self) -> None:
        server = FakeServer(
            pops={'0': [[[ID_A, 1, 7]]]},
            metas={
                ID_A: {
                    'state': 'low_subs', 'tier': 1,
                    'next_due': 1_700_000_000,
                },
            },
        )
        check = await verify.pop_release_sample_per_tier(
            server, tiers=1, batch=10, now=1_800_000_000,
        )
        self.assertFalse(check.ok)
        self.assertEqual(server.released, [(ID_A, '7')])


class FieldSampleTest(unittest.IsolatedAsyncioTestCase):

    async def test_field_sample_compares_listing_resume_and_title(
        self,
    ) -> None:
        server = FakeServer(metas={
            ID_A: {
                'state': 'scheduled', 'tier': 1, 'subscriber_count': '5',
                'channel_title': 'A', 'listing_resume': '{}',
            },
        })
        check = (
            await verify.field_sample_compares_listing_resume_and_title(
                server, _report(),
            )
        )
        self.assertTrue(check.ok, check.detail)
        server.metas[ID_A]['channel_title'] = 'B'
        check = (
            await verify.field_sample_compares_listing_resume_and_title(
                server, _report(),
            )
        )
        self.assertFalse(check.ok)
        self.assertIn('channel_title', check.detail)

    async def test_record_representations_compare_equal(self) -> None:
        # A float epoch string is stored as u32 seconds and
        # subscriber_count_not_public as a one-bit flag, so the row
        # from the source must still compare equal.
        report: dict[str, Any] = _report()
        report['field_sample'] = [{
            'id': ID_A, 'state': 'scheduled', 'tier': 1,
            'due': 4_102_444_800,
            'fields': {
                'created_at': '1789112462.491032',
                'subscriber_count_not_public': '1796388696',
                'force_source': 'unknown',
            },
            'blobs': {},
        }]
        server = FakeServer(metas={ID_A: {
            'state': 'scheduled', 'tier': 1,
            'created_at': '1789112462',
            'subscriber_count_not_public': '1',
            'force_source': None,
        }})
        check = (
            await verify.field_sample_compares_listing_resume_and_title(
                server, report,
            )
        )
        self.assertTrue(check.ok, check.detail)


class PrivacySampleTest(unittest.IsolatedAsyncioTestCase):

    async def test_privacy_sample_changes_only_parked_count_channels(
        self,
    ) -> None:
        # B has its only count in the parked record: TINY before,
        # SMALL after. C keeps a count in its meta: unchanged. The
        # server's reader view falls back to the parked count.
        server = FakeServer(metas={
            ID_B: {'state': 'low_subs', 'subscriber_count': '500'},
            ID_C: {'state': 'low_subs', 'subscriber_count': '500'},
        })
        check = (
            await verify
            .privacy_sample_changes_only_parked_count_channels(
                server, _report(), _settings(),
            )
        )
        self.assertTrue(check.ok, check.detail)
        self.assertIn('1 reclassified', check.detail)

    async def test_a_changed_class_fails(self) -> None:
        server = FakeServer(metas={
            ID_B: {'state': 'low_subs'},
            ID_C: {'state': 'low_subs', 'subscriber_count': '500'},
        })
        check = (
            await verify
            .privacy_sample_changes_only_parked_count_channels(
                server, _report(), _settings(),
            )
        )
        self.assertFalse(check.ok)
        self.assertIn(ID_B, check.detail)


class VerifyAllTest(unittest.IsolatedAsyncioTestCase):

    async def test_verify_runs_every_check(self) -> None:
        server = FakeServer(
            pops={'0': [[[ID_A, 0, 1]]]},
            metas={
                ID_A: {
                    'state': 'scheduled', 'tier': 0, 'next_due': 1,
                },
                ID_B: {'subscriber_count': '500'},
                ID_C: {'subscriber_count': '500'},
            },
        )
        report: dict[str, Any] = _report()
        report['field_sample'] = [
            {
                'id': ID_A, 'state': 'scheduled', 'tier': 0, 'due': 1,
                'fields': {}, 'blobs': {},
            },
        ]
        checks = await verify.verify(report, server, _settings())
        names = [check.name for check in checks]
        self.assertIn('tier_queued_equation', names)
        self.assertIn('schedule_entries_equal_queued', names)
        self.assertIn(
            'pop_release_sample_per_tier', names,
        )


if __name__ == '__main__':
    unittest.main()
