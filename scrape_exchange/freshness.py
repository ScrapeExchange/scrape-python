'''
The time of the newest scrape of each channel and creator, shared by
all hosts through Redis.

A scraper publishes the scrape time of a file after saving it. If
uploads on one host fall far behind, its uploader can see here that
another host has saved a newer scrape, and skip its own old file.

Nothing depends on this index: when it cannot be reached or gives no
clear answer, files are saved and uploaded as if it did not exist.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import logging
import re
import weakref
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from time import monotonic as _monotonic
from typing import TYPE_CHECKING, Any

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from scrape_exchange.asset_names import safe_stable_id
from scrape_exchange.file_management import (
    CHANNEL_FILE_PREFIX,
    CHANNEL_PARTIAL_FILE_PREFIX,
    CHANNEL_RSS_FILE_PREFIX,
    COMPRESSED_JSON_SUFFIX,
    AssetFileManagement,
)
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.scrape_time import (
    CLOCK_MARGIN,
    parse_scraped_at,
    to_version,
)
from scrape_exchange.scraper_metrics import (
    METRIC_FRESHNESS_LOOKUP_FAILURES,
    METRIC_FRESHNESS_PUBLICATIONS,
)

if TYPE_CHECKING:
    from scrape_exchange.settings import ScraperSettings

_LOGGER: logging.Logger = logging.getLogger(__name__)

# The payload field that each schema marks as ``platform_content_id``.
STABLE_ID_FIELDS: dict[str, str] = {
    'youtube': 'channel_id',
    'tiktok': 'sec_uid',
    'instagram': 'user_id',
    'twitch': 'user_id',
    'onlyfans': 'user_id',
}

# Covers waiting for a connection, connecting and the command.
CALL_TIMEOUT_SECONDS: float = 2.0
# How long to leave the server alone after it did not answer.
PAUSE_SECONDS: float = 60.0
# How far this host's clock may be from the server's. Two hosts that
# are both this far off stay within CLOCK_MARGIN of each other.
MAX_CLOCK_OFFSET: timedelta = CLOCK_MARGIN / 2

_MICROSECOND: timedelta = timedelta(microseconds=1)
_VERSION: re.Pattern[str] = re.compile(r'[1-9][0-9]{15}')

# Stores ARGV[1] itself: Lua would format the number with an exponent.
_PUBLISH_SCRIPT: str = '''
local version = tonumber(ARGV[1])
local time = redis.call('TIME')
local now = time[1] * 1000000 + time[2]
if math.abs(tonumber(ARGV[4]) - now) > tonumber(ARGV[5]) then
    return 'clock'
end
local limit = now + tonumber(ARGV[2])
if version > limit then
    return 'future'
end
local stored = redis.call('GET', KEYS[1])
if stored and #stored == 16 and string.find(stored, '^[1-9]%d+$') then
    local current = tonumber(stored)
    if current >= version and current <= limit then
        return 'not_newer'
    end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
return 'published'
'''
_PUBLISH_OUTCOMES: frozenset[str] = frozenset({
    'clock', 'future', 'not_newer', 'published',
})


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class FreshnessTarget:
    '''What one version belongs to. A newer scrape only replaces older
    scrapes of the same variant: an RSS record of a channel holds less
    than a full one.'''

    platform: str
    entity: str
    variant: str
    stable_id: str


def freshness_variant(
    platform: str, entity: str, filename: str,
) -> str | None:
    '''The variant of a file, or ``None`` for a file that is never
    checked: videos, partial channel records and marker files.'''
    if not filename.endswith(COMPRESSED_JSON_SUFFIX):
        return None
    if platform == 'youtube' and entity == 'channel':
        if filename.startswith(CHANNEL_PARTIAL_FILE_PREFIX):
            return None
        if filename.startswith(CHANNEL_RSS_FILE_PREFIX):
            return 'rss'
        if filename.startswith(CHANNEL_FILE_PREFIX):
            return 'full'
    elif entity == 'creator' and platform in STABLE_ID_FIELDS:
        return 'creator'
    return None


def freshness_target(
    platform: str, entity: str, filename: str, data: dict[str, Any],
) -> FreshnessTarget | None:
    '''The target of the scrape *data* in *filename*, or ``None`` if the
    file is never checked or has no usable account ID. The ID in the
    filename is not used: it can be a username.'''
    variant: str | None = freshness_variant(platform, entity, filename)
    if variant is None:
        return None
    stable_id: str | None = safe_stable_id(
        data.get(STABLE_ID_FIELDS[platform]),
    )
    if stable_id is None:
        return None
    return FreshnessTarget(platform, entity, variant, stable_id)


def _text(reply: bytes | str) -> str:
    '''*reply* as text; ``REDIS_DSN`` can ask for decoded replies.'''
    return reply if isinstance(reply, str) else reply.decode()


class _Connection:
    '''The client of one event loop and DSN, and whether to use it.'''

    def __init__(self, dsn: str, component: str) -> None:
        self._dsn: str = dsn
        self._component: str = component
        self._client: Any = None
        self._paused_until: float = float('-inf')
        self._quiet_until: float = float('-inf')

    def client(self) -> Any:
        if self._client is None:
            self._client = redis_from_url(
                self._dsn, component=self._component,
                connect_retry=False,
                socket_timeout=CALL_TIMEOUT_SECONDS,
                socket_connect_timeout=CALL_TIMEOUT_SECONDS,
            )
        return self._client

    async def call(
        self, command: Callable[[Any], Awaitable[Any]],
    ) -> tuple[Any, str | None]:
        '''The reply to *command*, and why there is none. *command* must
        also parse the reply, so that a bad one is a failure too.'''
        if _monotonic() < self._paused_until:
            return None, 'skipped'
        try:
            async with asyncio.timeout(CALL_TIMEOUT_SECONDS):
                return await command(self.client()), None
        except (TimeoutError, RedisTimeoutError) as exc:
            self._failed(exc, pause=True)
            return None, 'timeout'
        except (RedisConnectionError, OSError) as exc:
            self._failed(exc, pause=True)
        except Exception as exc:  # noqa: BLE001 - never fail the caller
            # The server answered, for instance that it has no memory
            # left for this key. Other keys can still work.
            self._failed(exc, pause=False)
        return None, 'error'

    def _failed(self, exc: Exception, *, pause: bool) -> None:
        now: float = _monotonic()
        if pause:
            self._paused_until = now + PAUSE_SECONDS
        if now < self._quiet_until:
            return
        self._quiet_until = now + PAUSE_SECONDS
        _LOGGER.warning(
            'Scrape freshness index failed; continuing without it',
            extra={'error': repr(exc), 'paused': pause},
        )

    async def aclose(self) -> None:
        if self._client is not None:
            # Without this, a client made from a pool leaves it open.
            await self._client.aclose(close_connection_pool=True)


# Async connections belong to the event loop they were opened on.
_BY_LOOP: weakref.WeakKeyDictionary[Any, dict[str, _Connection]] = (
    weakref.WeakKeyDictionary()
)


class FreshnessIndex:
    '''Publish and look up versions. Only cancellation is raised.'''

    def __init__(
        self, connection: _Connection, generation: int, ttl_days: int,
    ) -> None:
        self._connection: _Connection = connection
        self._generation: int = generation
        self._ttl_seconds: int = ttl_days * 86400

    def _key(self, target: FreshnessTarget) -> str:
        return (
            f'fresh:{self._generation}:{target.platform}:'
            f'{target.variant}:{target.stable_id}'
        )

    async def publish(
        self, target: FreshnessTarget, scraped_at: datetime,
    ) -> None:
        '''Record that a scrape of *target* was saved, unless a newer
        one is already recorded.'''
        if self._ttl_seconds == 0:
            return
        async def store(client: Any) -> str:
            outcome: str = _text(await client.eval(
                _PUBLISH_SCRIPT, 1, self._key(target),
                str(to_version(scraped_at)),
                CLOCK_MARGIN // _MICROSECOND,
                self._ttl_seconds,
                to_version(_now()),
                MAX_CLOCK_OFFSET // _MICROSECOND,
            ))
            if outcome not in _PUBLISH_OUTCOMES:
                raise ValueError(f'Unexpected reply: {outcome!r}')
            return outcome

        outcome: str | None
        failure: str | None
        outcome, failure = await self._connection.call(store)
        if failure is not None:
            outcome = 'skipped' if failure == 'skipped' else 'error'
        METRIC_FRESHNESS_PUBLICATIONS.labels(
            platform=target.platform, entity=target.entity,
            variant=target.variant, outcome=outcome,
        ).inc()

    async def lookup(self, target: FreshnessTarget) -> int | None:
        '''The version of the newest saved scrape of *target*, or
        ``None`` if that is not known.'''
        async def read(client: Any) -> tuple[int | None, str | None]:
            pipe: Any = client.pipeline(transaction=False)
            pipe.get(self._key(target))
            pipe.time()
            value: bytes | str | None
            time: tuple[int, int]
            value, time = await pipe.execute()
            return self._check(
                None if value is None else _text(value), time,
            )

        checked: tuple[int | None, str | None] | None
        failure: str | None
        checked, failure = await self._connection.call(read)
        version: int | None = None
        if checked is not None:
            version, failure = checked
        if failure is not None:
            METRIC_FRESHNESS_LOOKUP_FAILURES.labels(
                platform=target.platform, entity=target.entity,
                reason=failure,
            ).inc()
        return version

    @staticmethod
    def _check(
        value: str | None, time: tuple[int, int],
    ) -> tuple[int | None, str | None]:
        now: int = time[0] * 1_000_000 + time[1]
        offset: int = abs(to_version(_now()) - now)
        if offset > MAX_CLOCK_OFFSET // _MICROSECOND:
            return None, 'clock'
        if value is None:
            return None, None
        if (
            not _VERSION.fullmatch(value)
            or int(value) > now + CLOCK_MARGIN // _MICROSECOND
        ):
            return None, 'malformed'
        return int(value), None


def freshness_index(
    settings: ScraperSettings, component: str,
) -> FreshnessIndex | None:
    '''The index for *settings*, or ``None`` without ``REDIS_DSN``. Call
    it on the event loop that will use it. Cheap to call repeatedly.'''
    dsn: str | None = settings.redis_dsn
    if not dsn:
        return None
    connections: dict[str, _Connection] = _BY_LOOP.setdefault(
        asyncio.get_running_loop(), {},
    )
    if dsn not in connections:
        connections[dsn] = _Connection(dsn, component)
    return FreshnessIndex(
        connections[dsn], settings.freshness_generation,
        settings.freshness_ttl_days,
    )


async def publish_scrape(
    target: FreshnessTarget | None, data: dict[str, Any],
    index: FreshnessIndex | None,
) -> None:
    '''Publish the time of the scrape *data*, which has been saved.'''
    if target is None or index is None:
        return
    scraped_at: datetime | None = parse_scraped_at(
        data.get('scraped_timestamp'),
    )
    if scraped_at is not None:
        await index.publish(target, scraped_at)


async def save_scrape(
    fm: AssetFileManagement, filename: str, data: dict[str, Any], *,
    platform: str, entity: str, index: FreshnessIndex | None,
) -> bool:
    '''Write the new scrape *data* and publish its time.

    A file without a usable account ID is written unconditionally: it
    is named after a username, so an existing file of that name can
    belong to another account.

    :param data: the record, with a valid ``scraped_timestamp``.
    :returns: ``False`` if a newer scrape was kept.
    :raises OSError: if the file cannot be written.
    '''
    target: FreshnessTarget | None = freshness_target(
        platform, entity, filename, data,
    )
    if target is None:
        await fm.write_file(filename, data)
        return True
    if not await fm.write_scrape(filename, data):
        return False
    await publish_scrape(target, data, index)
    return True


async def close_freshness_clients() -> None:
    '''Close the clients of the running loop, before the loop ends.'''
    connection: _Connection
    for connection in _BY_LOOP.pop(
        asyncio.get_running_loop(), {},
    ).values():
        try:
            await connection.aclose()
        except Exception as exc:  # noqa: BLE001 - the program is ending
            _LOGGER.warning(
                'Closing a freshness client failed',
                extra={'error': repr(exc)},
            )
