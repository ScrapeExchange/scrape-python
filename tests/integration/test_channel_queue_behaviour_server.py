'''Backend behaviour tests: a real channel-server binary.

Skipped with a message when the binary has not been built. Build it
with ``cargo build --release`` in ``backlog-server/`` (or a debug
build) to run these against the server instead of fakeredis.
'''

import shutil
import socket
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any

import fakeredis.aioredis
import redis.asyncio as aioredis

from scrape_exchange.backlog_channel_queue import (
    BacklogChannelScrapeQueue,
)
from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueue,
    parse_channel_priority_queues,
)
from tests.unit.channel_queue_behaviour import (
    ChannelQueueBehaviour,
    behaviour_settings,
)

REPO_ROOT: Path = Path(__file__).resolve().parents[2]
CANDIDATES: tuple[Path, ...] = (
    REPO_ROOT / 'backlog-server/target/release/channel-server',
    REPO_ROOT / 'backlog-server/target/debug/channel-server',
)
BINARY: Path = next(
    (path for path in CANDIDATES if path.is_file()), CANDIDATES[0],
)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return int(sock.getsockname()[1])


def wait_for_port(
    port: int, proc: subprocess.Popen[bytes], log: Path,
) -> None:
    deadline: float = time.time() + 30.0
    while time.time() < deadline:
        if proc.poll() is not None:
            tail: str = log.read_text(errors='replace')[-2000:]
            raise AssertionError(
                f'channel-server exited early: {tail}',
            )
        try:
            with socket.create_connection(
                ('127.0.0.1', port), timeout=0.5,
            ):
                return
        except OSError:
            time.sleep(0.1)
    raise AssertionError(
        f'channel-server did not listen on port {port}',
    )


@unittest.skipUnless(
    BINARY.is_file(),
    f'channel-server binary missing: {BINARY}',
)
class TestChannelQueueBehaviourServer(ChannelQueueBehaviour):
    '''The same behaviour, through the channel-server client.'''

    redis: fakeredis.aioredis.FakeRedis
    server: aioredis.Redis
    proc: subprocess.Popen[bytes]
    data_dir: Path
    log_path: Path
    server_port: int

    async def asyncSetUp(self) -> None:
        self.data_dir = Path(
            tempfile.mkdtemp(prefix='channel-server-test-'),
        )
        self.log_path = self.data_dir / 'server.log'
        self.server_port = free_port()
        metrics_port: int = free_port()
        tiers: int = len(parse_channel_priority_queues(
            behaviour_settings().channel_priority_queues,
        ))
        log: Any = self.log_path.open('wb')
        try:
            self.proc = subprocess.Popen(
                [
                    str(BINARY), 'serve',
                    '--data-dir', str(self.data_dir),
                    '--listen', f'127.0.0.1:{self.server_port}',
                    '--metrics-listen',
                    f'127.0.0.1:{metrics_port}',
                    '--tiers', str(tiers),
                    '--merge-interval', '3600',
                    '--checkpoint-interval', '3600',
                    '--disk-reserve-bytes', '0',
                ],
                stdout=log, stderr=subprocess.STDOUT,
            )
        finally:
            log.close()
        wait_for_port(self.server_port, self.proc, self.log_path)
        self.redis = fakeredis.aioredis.FakeRedis(
            decode_responses=True,
        )
        self.server = aioredis.from_url(
            f'redis://127.0.0.1:{self.server_port}/0',
            decode_responses=True,
        )
        await self.server.ping()
        await super().asyncSetUp()

    async def asyncTearDown(self) -> None:
        await super().asyncTearDown()
        self.proc.terminate()
        try:
            self.proc.wait(10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
        shutil.rmtree(self.data_dir, ignore_errors=True)

    async def make_queue(self) -> ChannelScrapeQueue:
        return BacklogChannelScrapeQueue(
            self.server, self.redis, behaviour_settings(),
        )

    async def close_queue(self) -> None:
        await self.redis.flushall()
        await self.redis.aclose()
        await self.server.aclose()


def load_tests(
    loader: unittest.TestLoader,
    tests: unittest.TestSuite,
    pattern: str | None,
) -> unittest.TestSuite:
    '''Load only this module's concrete class, not the imported mixin.'''
    return loader.loadTestsFromTestCase(TestChannelQueueBehaviourServer)
