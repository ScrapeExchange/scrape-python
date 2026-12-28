'''Unit tests for the wait between attempts to reach a server.'''

import asyncio
import unittest
from typing import Any
from unittest import mock

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from scrape_exchange import reconnect_backoff
from scrape_exchange.backlog_channel_queue import (
    BacklogChannelScrapeQueue,
    ChannelServerUnavailable,
    ChannelStoreFull,
)
from scrape_exchange.channel_scrape_queue import ChannelScrapeQueueSettings
from scrape_exchange.channel_state_reader import (
    ChannelStateUnavailable,
    ServerChannelStateReader,
)
from scrape_exchange.reconnect_backoff import ReconnectBackoff

CHANNEL_ID: str = 'UC' + 'a' * 21 + 'A'
DOWN: RedisConnectionError = RedisConnectionError('down')


class ClockTestCase(unittest.IsolatedAsyncioTestCase):
    '''Time only passes in the waits, which are recorded.'''

    def setUp(self) -> None:
        self.now: float = 1000.0
        self.waits: list[float] = []

        async def sleep(seconds: float) -> None:
            self.waits.append(seconds)
            self.now += seconds

        patcher: Any
        for patcher in (
            mock.patch.object(
                reconnect_backoff, '_monotonic', lambda: self.now,
            ),
            mock.patch.object(reconnect_backoff, '_sleep', sleep),
            # The longest wait that the jitter allows.
            mock.patch.object(
                reconnect_backoff, '_jitter', lambda low, high: high,
            ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)


class TestReconnectBackoff(ClockTestCase):

    async def _fail(self, backoff: ReconnectBackoff) -> None:
        started: float = await backoff.wait()
        self.now += 0.1
        backoff.failed(started)

    async def test_doubles_to_32_seconds_and_resets(self) -> None:
        backoff: ReconnectBackoff = ReconnectBackoff('test')
        for _ in range(8):
            await self._fail(backoff)
        await backoff.wait()
        self.assertEqual(
            [round(wait) for wait in self.waits],
            [1, 2, 4, 8, 16, 32, 32, 32],
        )
        backoff.succeeded()
        self.waits.clear()
        await self._fail(backoff)
        self.assertEqual(self.waits, [])
        await backoff.wait()
        self.assertEqual([round(wait) for wait in self.waits], [1])

    async def test_failures_of_one_moment_count_once(self) -> None:
        backoff: ReconnectBackoff = ReconnectBackoff('test')
        started: list[float] = [await backoff.wait() for _ in range(48)]
        start: float
        for start in started:
            self.now += 0.01
            backoff.failed(start)
        self.now += 0.01
        await backoff.wait()
        self.assertEqual(len(self.waits), 1)
        self.assertLessEqual(self.waits[0], 1)

    async def test_jitter_spreads_processes(self) -> None:
        jitter: mock.Mock = mock.Mock(return_value=0.7)
        with mock.patch.object(reconnect_backoff, '_jitter', jitter):
            backoff: ReconnectBackoff = ReconnectBackoff('test')
            backoff.failed(await backoff.wait())
            await backoff.wait()
        jitter.assert_called_once_with(0.5, 1.0)
        self.assertAlmostEqual(self.waits[0], 0.7)


class TestChannelQueue(ClockTestCase):

    def setUp(self) -> None:
        super().setUp()
        self.server: mock.AsyncMock = mock.AsyncMock()
        self.queue: BacklogChannelScrapeQueue = BacklogChannelScrapeQueue(
            self.server, mock.MagicMock(), ChannelScrapeQueueSettings(),
        )

    async def test_next_command_waits_after_a_failure(self) -> None:
        self.server.execute_command.side_effect = DOWN
        for _ in range(3):
            with self.assertRaises(ChannelServerUnavailable):
                await self.queue._execute('CHANNEL.POP')
        # A write that is not retry-safe is still sent only once.
        self.assertEqual(self.server.execute_command.await_count, 3)
        self.assertEqual([round(wait) for wait in self.waits], [1, 2])
        self.server.execute_command.side_effect = None
        await self.queue._execute('CHANNEL.POP')
        await self.queue._execute('CHANNEL.POP')
        self.assertEqual([round(wait) for wait in self.waits], [1, 2, 4])

    async def test_a_stalled_disk_does_not_fail_a_command(self) -> None:
        # The server's disk can stall for about 9 seconds.
        limits: list[float] = []
        real: Any = asyncio.wait_for

        async def wait_for(call: Any, timeout: float) -> Any:
            limits.append(timeout)
            return await real(call, timeout)

        with mock.patch(
            'scrape_exchange.backlog_channel_queue.asyncio.wait_for',
            wait_for,
        ):
            await self.queue._execute('CHANNEL.POP')
        self.assertGreater(limits[0], 9)

    async def test_unanswered_command_counts_as_failure(self) -> None:
        # The server still accepts connections while it is stuck.
        async def hang(*args: Any) -> None:
            await asyncio.Event().wait()

        self.server.execute_command.side_effect = hang
        with (
            mock.patch(
                'scrape_exchange.backlog_channel_queue.'
                'COMMAND_TIMEOUT_SECONDS', 0.01,
            ),
            self.assertRaises(ChannelServerUnavailable),
        ):
            await self.queue._execute('CHANNEL.POP')
        self.server.execute_command.side_effect = None
        await self.queue._execute('CHANNEL.POP')
        self.assertEqual([round(wait) for wait in self.waits], [1])

    async def test_read_is_retried_with_doubling_waits(self) -> None:
        self.server.execute_command.side_effect = [DOWN, DOWN, DOWN, 'ok']
        self.assertEqual(await self.queue._execute('CHANNEL.INFO'), 'ok')
        self.assertEqual([round(wait) for wait in self.waits], [1, 2, 4])

    async def test_read_gives_up_in_a_long_outage(self) -> None:
        self.server.execute_command.side_effect = DOWN
        for _ in range(6):
            with self.assertRaises(ChannelServerUnavailable):
                await self.queue._execute('CHANNEL.INFO')
        before: float = self.now
        with self.assertRaises(ChannelServerUnavailable):
            await self.queue._execute('CHANNEL.INFO')
        self.assertLessEqual(self.now - before, 64)

    async def test_error_reply_is_an_answer(self) -> None:
        text: str
        error: type[Exception]
        for text, error in (
            ('ERR bad tier', RuntimeError),
            ('BUSY store full', ChannelStoreFull),
        ):
            with self.subTest(text=text):
                self.server.execute_command.side_effect = [
                    DOWN, ResponseError(text), 'ok',
                ]
                with self.assertRaises(ChannelServerUnavailable):
                    await self.queue._execute('CHANNEL.POP')
                with self.assertRaises(error):
                    await self.queue._execute('CHANNEL.POP')
                self.waits.clear()
                await self.queue._execute('CHANNEL.POP')
                self.assertEqual(self.waits, [])


class TestStateReader(ClockTestCase):

    async def test_lookup_waits_and_recovers(self) -> None:
        client: mock.AsyncMock = mock.AsyncMock()
        client.execute_command.side_effect = [DOWN, DOWN, [['x']], [['y']]]
        reader: ServerChannelStateReader = ServerChannelStateReader(client)
        self.assertEqual(
            await reader.lookup([CHANNEL_ID], ('state',)),
            {CHANNEL_ID: {'state': 'x'}},
        )
        self.assertEqual([round(wait) for wait in self.waits], [1, 2])
        await reader.lookup([CHANNEL_ID], ('state',))
        self.assertEqual(len(self.waits), 2)

    async def test_a_stalled_disk_does_not_fail_a_lookup(self) -> None:
        # The server's disk can stall for about 9 seconds.
        limits: list[float] = []
        real: Any = asyncio.wait_for

        async def wait_for(call: Any, timeout: float) -> Any:
            limits.append(timeout)
            return await real(call, timeout)

        client: mock.AsyncMock = mock.AsyncMock()
        client.execute_command.return_value = [['x']]
        with mock.patch(
            'scrape_exchange.channel_state_reader.asyncio.wait_for',
            wait_for,
        ):
            await ServerChannelStateReader(client).lookup(
                [CHANNEL_ID], ('state',),
            )
        self.assertGreater(limits[0], 9)

    async def test_lookup_gives_up(self) -> None:
        client: mock.AsyncMock = mock.AsyncMock()
        client.execute_command.side_effect = DOWN
        with self.assertRaises(ChannelStateUnavailable):
            await ServerChannelStateReader(client).lookup(
                [CHANNEL_ID], ('state',),
            )


if __name__ == '__main__':
    unittest.main()
