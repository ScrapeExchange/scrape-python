'''Read-only access to the channel scrape queue's channel state.

The video and RSS scrapers only need a few fields of a channel's
state. On the Redis backend that state lives in the channel queue's
meta hashes; on the server backend it lives in ``channel-server``.
:class:`ChannelStateReader` gives both one interface:

    ``lookup(ids, fields) -> {id: None | {field: value | None}}``

``None`` means the channel has no record at all, which is how a
missing ``EXISTS`` answers today. A record with some fields unset is a
dict whose unset fields are ``None``.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import re
from abc import ABC, abstractmethod
from typing import Any

import redis.asyncio as aioredis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from .channel_scrape_queue import KEY_PREFIX, ChannelScrapeQueueSettings
from .reconnect_backoff import MAX_WAIT_SECONDS, ReconnectBackoff
from .redis_client import redis_from_url


# The server rejects the whole ``MGETMETA`` command when one ID is not
# a valid channel ID, so IDs are validated client-side with the same
# rule as ``ChannelId::parse`` in
# ``backlog-server/channel-server/src/id.rs``: ``UC``, 21 base64url
# characters, then one of ``A``, ``Q``, ``g`` or ``w`` (the last two
# bits of the 128-bit value).
_CHANNEL_ID: re.Pattern[str] = re.compile(
    r'UC[A-Za-z0-9_-]{21}[AQgw]',
)

# A single ``MGETMETA`` carries at most this many IDs.
MAX_IDS_PER_COMMAND: int = 500

# One attempt may take at most this long. The server's disk can stall
# for several seconds, so a short limit fails lookups that would have
# been answered.
LOOKUP_TIMEOUT_SECONDS: float = 15.0

# Delays before the second, third and fourth attempt after an error
# reply. Without a reply, ``ReconnectBackoff`` sets the delay.
RETRY_DELAYS: tuple[float, ...] = (0.2, 0.4, 0.8)


class ChannelStateUnavailable(Exception):
    '''The channel state could not be read: after retries the reader
    gave up. Callers fail closed and retry the item later.'''


def is_valid_channel_id(channel_id: str) -> bool:
    '''True when *channel_id* is a channel ID ``channel-server``
    accepts. IDs that fail this rule must not be sent, because the
    server rejects the whole batch.'''
    return _CHANNEL_ID.fullmatch(channel_id) is not None


def _text(value: Any) -> str | None:
    '''A field value as text; ``None`` stays ``None`` and bytes are
    decoded, so a client without ``decode_responses`` reads the same
    as one with it.'''
    if value is None:
        return None
    if isinstance(value, bytes):
        return value.decode('utf-8', errors='replace')
    return str(value)


class ChannelStateReader(ABC):
    '''Read-only view of the channel state for one backend.'''

    @abstractmethod
    async def lookup(
        self,
        channel_ids: list[str],
        fields: tuple[str, ...],
    ) -> dict[str, dict[str, str | None] | None]:
        '''The requested *fields* of every channel in *channel_ids*.

        The result has one entry per requested ID: ``None`` when the
        channel has no record, otherwise a dict with every requested
        field, whose value is ``None`` when unset. Duplicate IDs are
        looked up once; an empty list performs no I/O.
        '''


class RedisChannelStateReader(ChannelStateReader):
    '''Reads the channel queue's Redis meta hashes (today's path).'''

    def __init__(self, redis: aioredis.Redis) -> None:
        self._redis: aioredis.Redis = redis

    @staticmethod
    def _key(channel_id: str) -> str:
        return f'{KEY_PREFIX}:meta:i:{channel_id}'

    async def lookup(
        self,
        channel_ids: list[str],
        fields: tuple[str, ...],
    ) -> dict[str, dict[str, str | None] | None]:
        unique: list[str] = list(dict.fromkeys(channel_ids))
        if not unique:
            return {}
        field_list: list[str] = list(fields)
        pipe: Any = self._redis.pipeline(transaction=False)
        for channel_id in unique:
            key: str = self._key(channel_id)
            pipe.hmget(key, field_list)
            # Only needed to tell "no hash" from "hash with no fields".
            pipe.exists(key)
        results: list[Any] = await pipe.execute()
        found: dict[str, dict[str, str | None] | None] = {}
        index: int
        for index, channel_id in enumerate(unique):
            values: list[Any] = results[2 * index]
            exists: int = results[2 * index + 1]
            if all(value is None for value in values) and not exists:
                found[channel_id] = None
                continue
            found[channel_id] = {
                field: _text(value)
                for field, value in zip(field_list, values)
            }
        return found


class ServerChannelStateReader(ChannelStateReader):
    '''Reads channel state from ``channel-server`` with ``MGETMETA``.

    Each attempt has a 15 s timeout; a timeout, a connection error or
    an ``-ERR`` reply is retried three times with back-off, then
    :class:`ChannelStateUnavailable` is raised with the cause
    chained.
    '''

    def __init__(self, client: aioredis.Redis) -> None:
        self._client: aioredis.Redis = client
        self._backoff: ReconnectBackoff = ReconnectBackoff(
            'channel-server',
        )

    async def _mgetmeta(
        self,
        fields: list[str],
        ids: list[str],
    ) -> list[Any]:
        args: list[Any] = [
            'CHANNEL.MGETMETA', str(len(fields)), *fields, *ids,
        ]
        last: BaseException | None = None
        first_started: float | None = None
        attempt: int
        for attempt in range(len(RETRY_DELAYS) + 1):
            started: float = await self._backoff.wait()
            if first_started is None:
                first_started = started
            elif started - first_started > MAX_WAIT_SECONDS:
                break
            try:
                reply: Any = await asyncio.wait_for(
                    self._client.execute_command(*args),
                    timeout=LOOKUP_TIMEOUT_SECONDS,
                )
            except Exception as exc:  # noqa: BLE001 - retried below
                last = exc
                if isinstance(exc, ResponseError) and not isinstance(
                    exc, RedisConnectionError,
                ):
                    self._backoff.succeeded()
                    if attempt < len(RETRY_DELAYS):
                        await asyncio.sleep(RETRY_DELAYS[attempt])
                else:
                    self._backoff.failed(started)
                continue
            self._backoff.succeeded()
            return list(reply)
        raise ChannelStateUnavailable(
            f'channel state unavailable after '
            f'{len(RETRY_DELAYS) + 1} attempts: {last}',
        ) from last

    async def lookup(
        self,
        channel_ids: list[str],
        fields: tuple[str, ...],
    ) -> dict[str, dict[str, str | None] | None]:
        unique: list[str] = list(dict.fromkeys(channel_ids))
        if not unique:
            return {}
        field_list: list[str] = list(fields)
        found: dict[str, dict[str, str | None] | None] = {
            channel_id: None for channel_id in unique
        }
        valid: list[str] = [
            channel_id for channel_id in unique
            if is_valid_channel_id(channel_id)
        ]
        start: int
        for start in range(0, len(valid), MAX_IDS_PER_COMMAND):
            batch: list[str] = valid[start:start + MAX_IDS_PER_COMMAND]
            replies: list[Any] = await self._mgetmeta(
                field_list, batch,
            )
            offset: int
            for offset, channel_id in enumerate(batch):
                if offset >= len(replies):
                    raise ChannelStateUnavailable(
                        'channel state reply has too few entries',
                    )
                row: Any = replies[offset]
                if row is None:
                    found[channel_id] = None
                    continue
                values: list[Any] = list(row)
                found[channel_id] = {
                    field: _text(
                        values[position]
                        if position < len(values) else None,
                    )
                    for position, field in enumerate(field_list)
                }
        return found


def channel_server_client_from_settings(
    settings: ChannelScrapeQueueSettings,
) -> aioredis.Redis:
    '''The ``channel-server`` client for *settings*.

    Raises ``ValueError`` naming ``CHANNEL_SERVER_DSN`` when the
    server backend is selected but the DSN is unset.
    '''
    dsn: str | None = settings.channel_server_dsn
    if not dsn:
        raise ValueError(
            'CHANNEL_SERVER_DSN must be set when '
            'CHANNEL_QUEUE_BACKEND is "server"',
        )
    return redis_from_url(
        dsn,
        component='youtube-channel-state',
        decode_responses=True,
        connect_retry=False,
    )


def channel_state_reader_from_settings(
    settings: ChannelScrapeQueueSettings,
    redis: aioredis.Redis,
) -> ChannelStateReader:
    '''The reader for the configured channel queue backend.

    ``redis`` is the client the caller already uses for the channel
    queue; it serves the ``redis`` backend. The ``server`` backend
    opens its own client from ``CHANNEL_SERVER_DSN``.
    '''
    if settings.channel_queue_backend == 'redis':
        return RedisChannelStateReader(redis)
    client: aioredis.Redis = channel_server_client_from_settings(settings)
    return ServerChannelStateReader(client)
