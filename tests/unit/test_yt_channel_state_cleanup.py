'''Unit tests for the channel state cleanup tool (migration step 7).'''

import json
import unittest
from typing import Any
from unittest.mock import patch

import fakeredis.aioredis

from tools import yt_channel_state_cleanup as cleanup

ID_A: str = 'UCIDDTKpFprPwQ36bbhYbSvw'
ID_B: str = 'UC6SOIzIoYSUqawUdE2MPMzA'
HANDLE: str = 'h:@achannel'
NOW: int = 1_800_000_000
DAY: int = 86_400


ALPHABET: str = (
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'
)


def _encode(value: int) -> str:
    """A valid channel ID for *value*."""
    out: str = 'UC'
    rest: int = value >> 2
    payload: list[str] = []
    for _ in range(21):
        payload.append(ALPHABET[rest & 0x3F])
        rest >>= 6
    return out + ''.join(reversed(payload)) + ALPHABET[(value & 3) << 4]


def _info(imported_at: int = NOW - 20 * DAY, tiers: int = 2) -> dict[str, Any]:
    return {'imported_at': imported_at, 'tiers': tiers}


async def _seed(redis: fakeredis.aioredis.FakeRedis) -> None:
    await redis.hset(f'youtube:channel:meta:i:{ID_A}', mapping={
        'state': 'scheduled', 'subscriber_count': '5',
    })
    await redis.hset(f'youtube:channel:meta:i:{ID_B}', mapping={
        'state': 'low_subs',
    })
    await redis.hset('youtube:channel:meta:h:@achannel', mapping={
        'state': 'scheduled',
    })
    await redis.hset('youtube:channel:low_subs', mapping={
        f'i:{ID_B}': json.dumps({'subscriber_count': 5}),
        HANDLE: json.dumps({'subscriber_count': 7}),
    })
    await redis.hset('youtube:channel:tiers', mapping={
        ID_A: '1', HANDLE: '0',
    })
    await redis.hset('youtube:channel:listing_counts', mapping={
        '1:partial': '1',
    })
    await redis.zadd('youtube:channel:queue:scheduled:0', {HANDLE: 5.0})
    await redis.zadd('youtube:channel:queue:scheduled:1', {
        f'i:{ID_A}': 5.0, f'i:{ID_B}': 9.0,
    })
    await redis.zadd('youtube:channel:queue:unresolved', {HANDLE: 5.0})
    await redis.sadd('youtube:channel:low_subs_released', ID_B)
    await redis.set('unrelated:key', 'keep me')


class CleanupTest(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        self.redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
        self.addCleanup(self.redis.aclose)

    async def test_deletes_only_i_members(self) -> None:
        await _seed(self.redis)
        report = await cleanup.cleanup(
            self.redis, _info(), apply=True, now=NOW,
        )
        self.assertEqual(
            await self.redis.keys('youtube:channel:meta:i:*'), [],
        )
        self.assertTrue(await self.redis.exists(
            'youtube:channel:meta:h:@achannel',
        ))
        self.assertEqual(
            await self.redis.hkeys('youtube:channel:low_subs'), [HANDLE],
        )
        self.assertEqual(
            await self.redis.hkeys('youtube:channel:tiers'), [HANDLE],
        )
        self.assertEqual(
            await self.redis.keys('youtube:channel:queue:scheduled:*'), [],
        )
        self.assertEqual(report['meta_keys'], 2)
        self.assertEqual(
            report['removed']['end_state_fields'],
            {'youtube:channel:low_subs': 1},
        )
        self.assertEqual(report['removed']['tier_fields'], 1)

    async def test_keeps_allowlisted_keys(self) -> None:
        await _seed(self.redis)
        await cleanup.cleanup(self.redis, _info(), apply=True, now=NOW)
        members: list[Any] = list(await self.redis.zrange(
            'youtube:channel:queue:unresolved', 0, -1,
        ))
        unresolved: list[str] = [
            member.decode() if isinstance(member, bytes) else str(member)
            for member in members
        ]
        self.assertEqual(unresolved, [HANDLE])
        self.assertTrue(await self.redis.exists(
            'youtube:channel:listing_counts',
            'youtube:channel:low_subs_released',
            'unrelated:key',
        ))
        self.assertEqual(
            await self.redis.hget(
                'youtube:channel:listing_counts', '1:partial',
            ),
            '1',
        )

    async def test_dry_run_changes_nothing(self) -> None:
        await _seed(self.redis)
        report = await cleanup.cleanup(
            self.redis, _info(), apply=False, now=NOW,
        )
        self.assertFalse(report['applied'])
        self.assertNotIn('removed', report)
        self.assertEqual(report['meta_keys'], 2)
        self.assertEqual(
            len(await self.redis.keys('youtube:channel:meta:i:*')), 2,
        )
        self.assertEqual(
            len(await self.redis.keys('youtube:channel:queue:scheduled:*')),
            2,
        )

    async def test_refuses_before_rollback_window(self) -> None:
        await _seed(self.redis)
        with self.assertRaises(cleanup.CleanupRefused) as caught:
            await cleanup.cleanup(
                self.redis, _info(NOW - 5 * DAY), apply=True, now=NOW,
            )
        self.assertIn('rollback window', str(caught.exception))
        self.assertEqual(
            len(await self.redis.keys('youtube:channel:meta:i:*')), 2,
        )

    async def test_cutover_at_overrides_the_import(self) -> None:
        await _seed(self.redis)
        with self.assertRaises(cleanup.CleanupRefused):
            await cleanup.cleanup(
                self.redis, _info(NOW - 5 * DAY), apply=True, now=NOW,
            )
        report = await cleanup.cleanup(
            self.redis, _info(NOW - 30 * DAY), apply=True, now=NOW,
            cutover_at=NOW - 20 * DAY,
        )
        self.assertTrue(report['applied'])
        self.assertEqual(
            await self.redis.keys('youtube:channel:meta:i:*'), [],
        )

    async def test_refuses_without_an_import_stamp(self) -> None:
        with self.assertRaises(cleanup.CleanupRefused) as caught:
            await cleanup.cleanup(
                self.redis, _info(0), apply=True, now=NOW,
            )
        self.assertIn('no import', str(caught.exception))

    async def test_large_hashes_are_paged_not_read_whole(self) -> None:
        ids: list[str] = [_encode(index) for index in range(1_200)]
        await self.redis.hset('youtube:channel:low_subs', mapping={
            f'i:{channel_id}': json.dumps({'subscriber_count': 1})
            for channel_id in ids
        })
        async def no_hkeys(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError('HKEYS must not be used on a big hash')

        self.redis.hkeys = no_hkeys
        with patch.object(cleanup, 'BATCH', 10):
            report = await cleanup.cleanup(
                self.redis, _info(), apply=True, now=NOW,
            )
        self.assertEqual(report['removed']['end_state_fields'][
            'youtube:channel:low_subs'
        ], 1_200)
        self.assertEqual(await self.redis.hlen('youtube:channel:low_subs'), 0)

    def test_rollback_deadline(self) -> None:
        self.assertEqual(
            cleanup.rollback_deadline(NOW, None),
            NOW + cleanup.ROLLBACK_SECONDS,
        )
        self.assertEqual(
            cleanup.rollback_deadline(NOW, NOW + 5 * DAY),
            NOW + 5 * DAY + cleanup.ROLLBACK_SECONDS,
        )


if __name__ == '__main__':
    unittest.main()
