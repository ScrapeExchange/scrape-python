'''Channel scrape queue backed by ``channel-server``.

The server owns every ``i:`` (channel ID) member's state: the record,
the schedule, the leases and the parked end states. ``h:`` (handle)
members stay in Redis, because resolving a handle is still the
scraper's job, so this class embeds a
:class:`RedisChannelScrapeQueue` and forwards every method that takes
an ``h:`` member to it.

``num_tiers`` is parsed from ``channel_priority_queues`` exactly as
the Redis queue parses it. It must equal the server's ``--tiers``
setting: this client cannot read the server's configuration, and a
mismatch makes ``ITERSTATE ... TIER`` and the ``COUNTS`` tier keys
mean different tiers on each side. Keep both settings in sync.

The command set and every argument and reply shape come from
``backlog-server/channel-server/src/commands.rs`` and ``scan.rs``.
'''

import asyncio
import json
import logging
from collections.abc import AsyncIterator
from typing import Any

import redis.asyncio as aioredis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from .channel_scrape_queue import (
    KEY_PREFIX,
    LISTING_RESUME_FIELD,
    LISTING_RESUME_MAX_BYTES,
    SCAN_PAGE_SIZE,
    ChannelScrapeProgress,
    ChannelScrapeQueue,
    ChannelScrapeQueueSettings,
    ChannelState,
    DelayedReleaseUnsupported,
    RedisChannelScrapeQueue,
)
from .channel_state_reader import (
    MAX_IDS_PER_COMMAND,
    is_valid_channel_id,
)
from .reconnect_backoff import MAX_WAIT_SECONDS, ReconnectBackoff


_LOGGER: logging.Logger = logging.getLogger(__name__)

#: Set once the first oversized ``listing_resume`` is dropped, so a
#: channel whose token will never fit does not log on every save.
_OVERSIZED_RESUME_WARNED: bool = False

#: One attempt may take at most this long. The server saves every change
#: before it answers, and a consumer SSD can stall for several seconds.
#: Giving up earlier leaves finished work to be done again.
COMMAND_TIMEOUT_SECONDS: float = 15.0

#: Delays before the second, third and fourth attempt of a read or of
#: a retry-safe write that the server refused because it is busy.
#: Without an answer, :class:`ReconnectBackoff` sets the delay.
RETRY_DELAYS: tuple[float, ...] = (0.2, 0.4, 0.8)

#: The back-pressure reply ``-BUSY store full`` carries no seconds.
STORE_FULL_RETRY_AFTER: float = 1.0

#: Old-meta fields PROMOTE replaces or does not need on the wire.
_PROMOTE_SKIP: frozenset[str] = frozenset({
    'channel_id', 'state',
})

#: Extra keys the server parses as numbers; an empty value means
#: "unknown" in the Redis records, so it is omitted from the payload.
_NUMERIC_EXTRAS: frozenset[str] = frozenset({
    'subscriber_count',
    'video_count',
    'view_count',
    'retries_done',
    'next_retry_at',
    'checked_at',
})

#: Server parked count names -> the Python meta names.
_PARKED_FIELDS: dict[str, str] = {
    'parked_subscriber_count': 'subscriber_count',
    'parked_video_count': 'video_count',
    'parked_view_count': 'view_count',
}

#: Search fields the server's SEARCHMETA understands.
_SERVER_SEARCH_FIELDS: frozenset[str] = frozenset({
    'handle', 'channel_id', 'name',
})


class ChannelStoreFull(Exception):
    '''The channel server is at its hard cap.

    *retry_after* is the number of seconds to wait before trying
    again: the POP reply's value when it carries one, otherwise the
    1 second the back-pressure policy uses.
    '''

    def __init__(self, retry_after: float = STORE_FULL_RETRY_AFTER) -> None:
        self.retry_after: float = retry_after
        super().__init__(
            f'channel store full; retry after {retry_after:g}s',
        )


class ChannelServerUnavailable(Exception):
    '''A mutating command failed to reach the server, or a read or
    retry-safe write failed after its retries. The caller fails the
    item and retries it later; any other mutating command is never
    re-sent.'''


#: The single read/write split: reads are retried, writes are not,
#: except those in ``RETRY_SAFE_WRITES``.
COMMAND_IS_READ: dict[str, bool] = {
    'CHANNEL.GETSTATE': True,
    'CHANNEL.GETMETA': True,
    'CHANNEL.MGETMETA': True,
    'CHANNEL.COUNTS': True,
    'CHANNEL.INFO': True,
    'CHANNEL.SCHEDSTATS': True,
    'CHANNEL.ITERSTATE': True,
    'CHANNEL.TOPSTATE': True,
    'CHANNEL.SEARCHMETA': True,
    'CHANNEL.ENQUEUE': False,
    'CHANNEL.PROMOTE': False,
    'CHANNEL.POP': False,
    'CHANNEL.RELEASE': False,
    'CHANNEL.TOUCH': False,
    'CHANNEL.SETMETA': False,
    'CHANNEL.DELMETA': False,
    'CHANNEL.UPDATETIER': False,
    'CHANNEL.PROGRESS': False,
    'CHANNEL.RETRYMISSING': False,
    'CHANNEL.BACKOFF': False,
    'CHANNEL.MARK': False,
    'CHANNEL.UNMARK': False,
    'CHANNEL.FORCE': False,
    'CHANNEL.CLEARFORCE': False,
    'CHANNEL.MARKPARTIAL': False,
    'CHANNEL.MARKSOFT': False,
    'CHANNEL.REAPSOFT': False,
    'CHANNEL.NOTFOUNDCONFIRMED': False,
    'CHANNEL.UPDATEPARKED': False,
}

#: The read commands, derived from the table above.
READ_COMMANDS: frozenset[str] = frozenset(
    command for command, is_read in COMMAND_IS_READ.items() if is_read
)

#: The mutating commands, derived from the table above.
WRITE_COMMANDS: frozenset[str] = frozenset(
    command
    for command, is_read in COMMAND_IS_READ.items()
    if not is_read
)

#: Writes re-sent after a timeout or a lost connection, like reads.
#: Such a failure leaves the client unsure whether the server applied
#: the command; these are safe to send again:
#:
#: * ``ENQUEUE scheduled`` on a channel already queued is a no-op that
#:   replies 1. The one exception: if a scraper pops the channel
#:   between the attempts, the retry requeues it and ends that lease.
#: * ``ENQUEUE new`` on a channel the first attempt created replies
#:   ``known`` instead of ``enqueued``; the channel is queued either
#:   way.
#:
#: ``POP`` is not: a re-sent POP leases a second batch.
RETRY_SAFE_WRITES: frozenset[str] = frozenset({'CHANNEL.ENQUEUE'})

_CONNECTION_ERRORS: tuple[type[BaseException], ...] = (
    ConnectionError,
    TimeoutError,
    OSError,
    RedisConnectionError,
    RedisTimeoutError,
)


def _text(value: Any) -> str:
    '''A reply value as text; ``None`` becomes an empty string.'''
    if value is None:
        return ''
    if isinstance(value, bytes):
        return value.decode('utf-8', errors='replace')
    return str(value)


def _optional_text(value: Any) -> str | None:
    '''A reply value as text, keeping ``None``.'''
    if value is None:
        return None
    return _text(value)


def _without_oversized_resume(
    member: str, fields: dict[str, str],
) -> dict[str, str]:
    '''Drop a ``listing_resume`` the server would refuse.

    The server rejects a token over ``LISTING_RESUME_MAX_BYTES``, and
    that refusal used to fail the whole ``SETMETA``. Sending the rest of
    the fields and dropping the token is harmless: the scraper re-walks
    the tab from its first page, exactly as it does when the token was
    never written.
    '''
    global _OVERSIZED_RESUME_WARNED
    value: str | None = fields.get(LISTING_RESUME_FIELD)
    if value is None:
        return fields
    size: int = len(value.encode('utf-8'))
    if size <= LISTING_RESUME_MAX_BYTES:
        return fields
    if not _OVERSIZED_RESUME_WARNED:
        _OVERSIZED_RESUME_WARNED = True
        _LOGGER.warning(
            'dropping oversized listing_resume (%d B, cap %d B) for %s; '
            'the tab will be re-walked from its first page',
            size, LISTING_RESUME_MAX_BYTES, member,
        )
    fields = dict(fields)
    del fields[LISTING_RESUME_FIELD]
    return fields


def _int(value: Any) -> int:
    return int(_text(value))


def _pairs(value: Any) -> dict[str, Any]:
    '''A RESP map as a dict; accepts a dict or a list of pairs.'''
    if value is None:
        return {}
    if isinstance(value, dict):
        return {
            _text(key): item for key, item in value.items()
        }
    pairs: dict[str, Any] = {}
    for key, item in value:
        pairs[_text(key)] = item
    return pairs


def _array(value: Any) -> list[Any]:
    if value is None:
        return []
    return list(value)


def _error_kind(exc: BaseException) -> str:
    '''Classify a server error: store full, scan cap, connection or
    an ``-ERR`` reply.'''
    text: str = str(exc)
    lowered: str = text.lower()
    if 'busy store full' in lowered:
        return 'store_full'
    if 'too many scans' in lowered:
        return 'scan_busy'
    if isinstance(exc, _CONNECTION_ERRORS):
        return 'connection'
    if lowered.lstrip().startswith(('-err', 'err')):
        return 'error'
    return 'connection'


def _python_fields(record: dict[str, Any]) -> dict[str, Any]:
    '''The server's record map with parked counts under the Python
    meta names and the server-only aliases removed.'''
    if not record:
        return {}
    out: dict[str, Any] = {}
    for name, value in record.items():
        plain: str | None = _PARKED_FIELDS.get(name)
        if plain is not None:
            if plain not in record:
                out[plain] = value
            continue
        out[name] = value
    return out


def _json_extras(extra: dict[str, Any] | None) -> str:
    '''Extra fields as the JSON object the server accepts: strings and
    numbers only, absent values dropped.'''
    if not extra:
        return '-'
    payload: dict[str, Any] = {}
    for key, value in extra.items():
        # The record is keyed by channel ID already; MARK rejects the
        # extra as unknown.
        if key == 'channel_id' or value is None:
            continue
        if (
            key in _NUMERIC_EXTRAS
            and isinstance(value, str)
            and not value
        ):
            continue
        if isinstance(value, bool):
            payload[key] = '1' if value else '0'
        elif isinstance(value, (str, int, float)):
            payload[key] = value
        else:
            payload[key] = str(value)
    if not payload:
        return '-'
    return json.dumps(payload, sort_keys=True)


class BacklogChannelScrapeQueue(ChannelScrapeQueue):
    '''The server-backed queue: ``i:`` to ``channel-server``, ``h:``
    to an embedded Redis queue.'''

    backend: str = 'server'

    def __init__(
        self,
        server: aioredis.Redis,
        redis: aioredis.Redis,
        settings: ChannelScrapeQueueSettings,
    ) -> None:
        self._server: aioredis.Redis = server
        self._redis: aioredis.Redis = redis
        self._settings: ChannelScrapeQueueSettings = settings
        self._embedded: RedisChannelScrapeQueue = (
            RedisChannelScrapeQueue(redis, settings)
        )
        self._tiers = self._embedded._tiers
        self._tokens: dict[str, int] = {}
        self._backoff: ReconnectBackoff = ReconnectBackoff(
            'channel-server',
        )

    @property
    def num_tiers(self) -> int:
        '''The configured tier count, parsed exactly as the Redis
        queue parses it; the server's ``--tiers`` must match.'''
        return self._embedded.num_tiers

    def tier_for_sub_count(self, sub_count: int) -> int:
        return self._embedded.tier_for_sub_count(sub_count)

    def topic_tier(self, sub_count: int | None = None) -> int:
        return self._embedded.topic_tier(sub_count)

    def _weighted_tier_order(self) -> list[int]:
        return self._embedded._weighted_tier_order()

    def _jittered_interval(self, interval: int) -> int:
        return self._embedded._jittered_interval(interval)

    async def _execute(
        self,
        command: str,
        *args: Any,
        read: bool | None = None,
    ) -> Any:
        '''Run one command with the split's retry policy: reads and
        retry-safe writes are re-sent after a timeout or a lost
        connection, other writes are sent once. While the server does
        not answer, every command first waits for its turn.'''
        is_read: bool = (
            COMMAND_IS_READ[command] if read is None else read
        )
        retried: bool = is_read or command in RETRY_SAFE_WRITES
        attempts: int = len(RETRY_DELAYS) + 1 if retried else 1
        last: BaseException | None = None
        first_started: float | None = None
        attempt: int
        for attempt in range(attempts):
            started: float = await self._backoff.wait()
            if first_started is None:
                first_started = started
            elif started - first_started > MAX_WAIT_SECONDS:
                break
            try:
                reply: Any = await asyncio.wait_for(
                    self._server.execute_command(command, *args),
                    timeout=COMMAND_TIMEOUT_SECONDS,
                )
                self._backoff.succeeded()
                return reply
            except Exception as exc:  # noqa: BLE001 - classified below
                kind: str = _error_kind(exc)
                if kind == 'connection':
                    self._backoff.failed(started)
                else:
                    self._backoff.succeeded()
                if kind == 'scan_busy' and attempt < attempts - 1:
                    await asyncio.sleep(RETRY_DELAYS[attempt])
                if kind == 'store_full':
                    raise ChannelStoreFull() from exc
                if retried and kind in ('scan_busy', 'connection'):
                    last = exc
                    continue
                if kind == 'error':
                    raise RuntimeError(str(exc)) from exc
                raise ChannelServerUnavailable(
                    f'{command} failed: {exc}',
                ) from exc
        raise ChannelServerUnavailable(
            f'{command} failed after {attempts} attempts: {last}',
        ) from last

    @staticmethod
    def _require_channel_id(channel_id: str) -> str:
        if not is_valid_channel_id(channel_id):
            raise ValueError(
                f'malformed channel ID {channel_id!r}',
            )
        return channel_id

    @staticmethod
    def _member_channel_id(member: str, *, write: bool) -> str | None:
        '''The channel ID of an ``i:`` member, or ``None`` for an
        ``h:`` member. A malformed ID raises for writes and reads as
        absent.'''
        if member.startswith('h:'):
            return None
        if not member.startswith('i:'):
            if write:
                raise ValueError(
                    f'member must have h: or i: prefix: {member!r}',
                )
            return None
        channel_id: str = member[2:]
        if not is_valid_channel_id(channel_id):
            if write:
                raise ValueError(
                    f'malformed channel ID {member!r}',
                )
            return None
        return channel_id

    def _drop_token(self, channel_id: str) -> None:
        self._tokens.pop(channel_id, None)

    async def _stored_tier(self, channel_id: str) -> int:
        raw: Any = await self._redis.hget(
            f'{KEY_PREFIX}:tiers', channel_id,
        )
        if raw is None:
            return 0
        try:
            tier: int = int(_text(raw))
        except ValueError:
            return 0
        if 0 <= tier < self.num_tiers:
            return tier
        return 0

    async def enqueue_unresolved(
        self,
        handle: str,
        *,
        source: str,
        priority: bool = False,
    ) -> None:
        await self._embedded.enqueue_unresolved(
            handle, source=source, priority=priority,
        )

    async def enqueue_scheduled(
        self,
        channel_id: str,
        *,
        source: str,
        priority: bool = False,
    ) -> bool:
        channel_id = self._require_channel_id(channel_id)
        reply: Any = await self._execute(
            'CHANNEL.ENQUEUE',
            channel_id,
            'scheduled',
            source,
            '1' if priority else '0',
            '0',
        )
        return _int(reply) == 1

    async def enqueue_new(
        self,
        channel_id: str,
        *,
        source: str,
    ) -> str:
        channel_id = self._require_channel_id(channel_id)
        reply: Any = await self._execute(
            'CHANNEL.ENQUEUE',
            channel_id,
            'new',
            source,
            '0',
            '0',
        )
        return _text(reply)

    async def pop_unresolved(self, batch: int) -> list[str]:
        return await self._embedded.pop_unresolved(batch)

    async def pop_scheduled(
        self, batch: int, *, now: float,
    ) -> list[str]:
        tiers: str = ','.join(
            str(tier) for tier in self._weighted_tier_order()
        )
        reply: Any = await self._execute(
            'CHANNEL.POP', str(batch), tiers,
        )
        parts: list[Any] = _array(reply)
        if len(parts) < 2:
            return []
        retry_after: int = _int(parts[0])
        items: list[Any] = _array(parts[1])
        if retry_after and not items:
            raise ChannelStoreFull(float(retry_after))
        out: list[str] = []
        item: Any
        for item in items:
            row: list[Any] = _array(item)
            if len(row) < 3:
                continue
            channel_id: str = _text(row[0])
            token: int = _int(row[2])
            self._tokens[channel_id] = token
            out.append(channel_id)
        return out

    async def promote_to_scheduled(
        self, handle: str, channel_id: str,
    ) -> None:
        channel_id = self._require_channel_id(channel_id)
        canonical: str = (
            RedisChannelScrapeQueue._normalise_handle(handle)
        )
        old_member: str = f'h:{canonical}'
        old_meta: dict[str, Any] = await self._embedded.get_meta(
            old_member,
        )
        carried: dict[str, str] = {
            str(key): _text(value)
            for key, value in old_meta.items()
            if key not in _PROMOTE_SKIP
        }
        # The server stores the handle only when it is in the payload.
        carried['handle'] = canonical
        tier: int = await self._stored_tier(channel_id)
        await self._execute(
            'CHANNEL.PROMOTE',
            channel_id,
            str(tier),
            json.dumps(carried, sort_keys=True),
        )
        pipe: Any = self._redis.pipeline(transaction=True)
        pipe.delete(f'{KEY_PREFIX}:meta:{old_member}')
        pipe.zrem(f'{KEY_PREFIX}:queue:unresolved', old_member)
        await pipe.execute()

    async def get_scrape_progress(
        self, channel_id: str, *, existing: bool,
    ) -> ChannelScrapeProgress:
        channel_id = self._require_channel_id(channel_id)
        reply: Any = await self._execute(
            'CHANNEL.PROGRESS',
            channel_id,
            '1' if existing else '0',
        )
        parts: list[Any] = _array(reply)
        return ChannelScrapeProgress(
            successful_scrapes=_int(parts[0]) if parts else 0,
            next_full_scrape=_int(parts[1]) if len(parts) > 1 else 1,
        )

    async def update_tier(
        self,
        channel_id: str,
        *,
        sub_count: int | None,
        now: float,
        progress: ChannelScrapeProgress | None = None,
        full_scrape: bool = False,
        topic: bool = False,
    ) -> bool | None:
        channel_id = self._require_channel_id(channel_id)
        catch_all_tier: int = max(self.num_tiers - 1, 0)
        catch_all_interval: int = self._tiers[-1].interval_seconds
        missing_base: int = (
            self._settings.channel_missing_subscriber_retry_seconds
        )
        unpublished: int = (
            self._settings.channel_unpublished_subscriber_retries
        )
        expected: str = '-'
        new_count: str = '-'
        next_full: str = '-'
        if progress is not None:
            expected = str(progress.successful_scrapes)
            new_count = str(progress.successful_scrapes + 1)
            next_full = str(progress.next_full_scrape)
            if full_scrape and progress.full_scrape_due:
                value: int = progress.next_full_scrape
                while value <= progress.successful_scrapes + 1:
                    value += 10
                next_full = str(value)
            if topic:
                tier: int = self.topic_tier(sub_count)
            elif sub_count is None:
                tier = -1
            else:
                tier = self.tier_for_sub_count(sub_count)
            interval: int = (
                self._jittered_interval(
                    self._tiers[tier].interval_seconds,
                )
                if tier >= 0 else -1
            )
            with_progress: str = '1'
        else:
            if sub_count is None and not topic:
                tier = -1
                interval = -1
            else:
                if topic:
                    tier = self.topic_tier(sub_count)
                else:
                    tier = self.tier_for_sub_count(sub_count or 0)
                interval = self._jittered_interval(
                    self._tiers[tier].interval_seconds,
                )
            with_progress = '0'
        reply: Any = await self._execute(
            'CHANNEL.UPDATETIER',
            channel_id,
            expected,
            new_count,
            next_full,
            str(tier),
            str(interval),
            str(int(missing_base)),
            str(catch_all_tier),
            str(int(catch_all_interval)),
            str(int(unpublished)),
            '1' if full_scrape else '0',
            '1' if topic else '0',
            with_progress,
        )
        self._drop_token(channel_id)
        if _is_map_reply(reply):
            return None
        if isinstance(reply, (list, tuple)):
            parts: list[Any] = _array(reply)
            return bool(_int(parts[0])) if parts else False
        if isinstance(reply, (int, bytes, str)):
            return _int(reply) == 1
        return None

    async def retry_missing_subscriber_count(
        self,
        *,
        channel_id: str,
        now: float,
    ) -> None:
        channel_id = self._require_channel_id(channel_id)
        await self._execute(
            'CHANNEL.RETRYMISSING',
            channel_id,
            str(int(now)),
            str(int(
                self._settings.channel_missing_subscriber_retry_seconds
            )),
            str(max(self.num_tiers - 1, 0)),
            str(int(self._tiers[-1].interval_seconds)),
            str(int(
                self._settings.channel_unpublished_subscriber_retries
            )),
        )

    async def requeue_with_backoff(
        self,
        key: str,
        *,
        seconds: int,
        now: float,
        unresolved: bool = False,
    ) -> None:
        if unresolved:
            await self._embedded.requeue_with_backoff(
                key, seconds=seconds, now=now, unresolved=True,
            )
            return
        channel_id: str = (
            key[2:] if key.startswith('i:') else key
        )
        channel_id = self._require_channel_id(channel_id)
        await self._execute(
            'CHANNEL.BACKOFF', channel_id, str(int(seconds)),
        )

    async def touch(self, channel_id: str) -> bool:
        channel_id = self._require_channel_id(channel_id)
        token: int | None = self._tokens.get(channel_id)
        if token is None:
            return False
        reply: Any = await self._execute(
            'CHANNEL.TOUCH', channel_id, str(token),
        )
        return _int(reply) == 1

    async def mark(
        self,
        member: str,
        *,
        state: ChannelState,
        note: str | None = None,
        last_error: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        if state not in ChannelState.terminal_states():
            raise ValueError(
                f'mark target must be terminal, got {state.value!r}',
            )
        channel_id: str | None = self._member_channel_id(
            member, write=True,
        )
        if channel_id is None:
            await self._embedded.mark(
                member,
                state=state,
                note=note,
                last_error=last_error,
                extra=extra,
            )
            return
        await self._execute(
            'CHANNEL.MARK',
            channel_id,
            state.value,
            note if note is not None else '-',
            last_error if last_error is not None else '-',
            _json_extras(extra),
        )
        self._drop_token(channel_id)

    async def mark_soft_unavailable(
        self,
        channel_id: str,
        *,
        last_error: str | None,
    ) -> None:
        channel_id = self._require_channel_id(channel_id)
        await self._execute(
            'CHANNEL.MARKSOFT',
            channel_id,
            last_error if last_error is not None else '-',
            str(int(
                self._settings.channel_unavailable_hard_threshold
            )),
            str(int(
                self._settings.channel_unavailable_soft_retry_seconds
            )),
        )
        self._drop_token(channel_id)

    async def mark_partial(
        self,
        channel_id: str,
        *,
        last_error: str | None,
        now: float,
        progress: ChannelScrapeProgress | None = None,
    ) -> bool | None:
        channel_id = self._require_channel_id(channel_id)
        expected: str = (
            str(progress.successful_scrapes)
            if progress is not None else '-'
        )
        reply: Any = await self._execute(
            'CHANNEL.MARKPARTIAL',
            channel_id,
            last_error if last_error is not None else '-',
            str(int(self._settings.channel_partial_retry_seconds)),
            str(int(self._settings.channel_partial_max_retries)),
            expected,
        )
        self._drop_token(channel_id)
        result: int = _int(reply)
        if result < 0:
            return None
        return result == 1

    async def requeue_interrupted(
        self, channel_id: str, *, now: float,
    ) -> bool:
        channel_id = self._require_channel_id(channel_id)
        token: int | None = self._tokens.get(channel_id)
        if token is None:
            return False
        reply: Any = await self._execute(
            'CHANNEL.RELEASE', channel_id, str(token),
        )
        self._drop_token(channel_id)
        return _int(reply) == 1

    async def require_delayed_release(self) -> None:
        '''Verify the server advertises delayed release.

        Fails closed: a missing capability, a non-integer value or an
        unreadable INFO reply raises
        :class:`DelayedReleaseUnsupported`.
        '''
        try:
            reply: Any = await self._execute('CHANNEL.INFO')
        except ChannelServerUnavailable as exc:
            raise DelayedReleaseUnsupported(
                f'could not read CHANNEL.INFO: {exc}',
            ) from exc
        pairs: dict[str, Any] = _pairs(reply)
        value: Any = pairs.get('delayed_release')
        supported: bool = (
            isinstance(value, int)
            and not isinstance(value, bool)
            and value == 1
        )
        if not supported:
            raise DelayedReleaseUnsupported(
                'channel-server does not advertise delayed release; '
                'upgrade channel-server or disable '
                'YOUTUBE_RESCRAPE_MIN_SUBSCRIBERS',
            )

    async def defer_scheduled(
        self, channel_id: str, *, delay_seconds: int,
    ) -> bool:
        '''Release the popped channel's lease due after *delay_seconds*.

        The local token is dropped only when it still matches the
        captured token, including on error and cancellation. An
        unsupported arity reply raises
        :class:`DelayedReleaseUnsupported`.
        '''
        channel_id = self._require_channel_id(channel_id)
        token: int | None = self._tokens.get(channel_id)
        if token is None:
            return False
        try:
            reply: Any = await self._execute(
                'CHANNEL.RELEASE', channel_id, str(token),
                str(int(delay_seconds)),
            )
        except RuntimeError as exc:
            lowered: str = str(exc).lower()
            if (
                'expects 2 arguments' in lowered
                or 'unknown command' in lowered
            ):
                raise DelayedReleaseUnsupported(
                    'channel-server rejected delayed release; '
                    'stop claiming and upgrade the server',
                ) from exc
            raise
        finally:
            if self._tokens.get(channel_id) == token:
                self._drop_token(channel_id)
        return _int(reply) == 1

    async def mark_not_found_confirmed(
        self,
        member: str,
        *,
        last_error: str | None,
    ) -> bool:
        channel_id: str | None = self._member_channel_id(
            member, write=True,
        )
        if channel_id is None:
            return await self._embedded.mark_not_found_confirmed(
                member, last_error=last_error,
            )
        reply: Any = await self._execute(
            'CHANNEL.NOTFOUNDCONFIRMED',
            channel_id,
            last_error if last_error is not None else '-',
            str(int(
                self._settings.channel_not_found_terminal_threshold
            )),
            str(int(
                self._settings.channel_not_found_retry_seconds
            )),
        )
        self._drop_token(channel_id)
        return _int(reply) == 1

    async def unmark(
        self, member: str, *, score: float | None = None,
        tier: int | None = None,
    ) -> None:
        channel_id: str | None = self._member_channel_id(
            member, write=True,
        )
        if channel_id is None:
            await self._embedded.unmark(
                member, score=score, tier=tier,
            )
            return
        score_arg: str = '-' if score is None else str(int(score))
        tier_arg: str = '-' if tier is None else str(int(tier))
        await self._execute(
            'CHANNEL.UNMARK', channel_id, score_arg, tier_arg,
        )
        self._drop_token(channel_id)

    async def force_rescrape(
        self,
        member: str,
        *,
        mode: str,
        source: str = 'cli',
        now: float | None = None,
    ) -> None:
        if mode not in ('default', 'full', 'metadata'):
            raise ValueError(
                f'unknown force rescrape mode: {mode!r}',
            )
        channel_id: str | None = self._member_channel_id(
            member, write=True,
        )
        if channel_id is None:
            await self._embedded.force_rescrape(
                member, mode=mode, source=source, now=now,
            )
            return
        await self._execute(
            'CHANNEL.FORCE', channel_id, mode, source,
        )
        self._drop_token(channel_id)

    async def clear_force_rescrape(self, member: str) -> None:
        channel_id: str | None = self._member_channel_id(
            member, write=True,
        )
        if channel_id is None:
            await self._embedded.clear_force_rescrape(member)
            return
        await self._execute('CHANNEL.CLEARFORCE', channel_id)

    async def reap_soft_unavailable(self, *, now: float) -> int:
        reply: Any = await self._execute('CHANNEL.REAPSOFT')
        return _int(reply)

    async def get_state(
        self, member: str,
    ) -> ChannelState | None:
        channel_id: str | None = self._member_channel_id(
            member, write=False,
        )
        if channel_id is None:
            if not member.startswith('h:'):
                return None
            return await self._embedded.get_state(member)
        reply: Any = await self._execute(
            'CHANNEL.GETSTATE', channel_id,
        )
        raw: str | None = _optional_text(reply)
        if not raw:
            return None
        try:
            return ChannelState(raw)
        except ValueError:
            return None

    async def in_state(
        self, member: str, state: ChannelState,
    ) -> bool:
        current: ChannelState | None = await self.get_state(member)
        return current == state

    async def get_meta(self, member: str) -> dict[str, str]:
        channel_id: str | None = self._member_channel_id(
            member, write=False,
        )
        if channel_id is None:
            if not member.startswith('h:'):
                return {}
            return await self._embedded.get_meta(member)
        reply: Any = await self._execute(
            'CHANNEL.GETMETA', channel_id,
        )
        record: dict[str, Any] = _python_fields(_pairs(reply))
        return {
            str(key): _text(value)
            for key, value in record.items()
        }

    async def set_meta(
        self, member: str, **fields: str,
    ) -> None:
        channel_id: str | None = self._member_channel_id(
            member, write=True,
        )
        if channel_id is None:
            await self._embedded.set_meta(member, **fields)
            return
        if not fields:
            return
        fields = _without_oversized_resume(member, fields)
        args: list[Any] = [channel_id]
        for key, value in fields.items():
            args.extend((key, value))
        await self._execute('CHANNEL.SETMETA', *args)

    async def count_listing(self) -> dict[tuple[int, str], int]:
        reply: Any = await self._execute('CHANNEL.COUNTS')
        counts: dict[tuple[int, str], int] = {}
        for key, value in _pairs(reply).items():
            if not key.startswith('listing:'):
                continue
            parts: list[str] = key.split(':', 2)
            if len(parts) != 3:
                continue
            try:
                tier: int = int(parts[1])
            except ValueError:
                continue
            counts[(tier, parts[2])] = _int(value)
        return counts

    async def mark_low_subs_released(self, channel_id: str) -> None:
        await self._embedded.mark_low_subs_released(channel_id)

    async def iter_parked(
        self,
        state: ChannelState,
        *,
        page_size: int = SCAN_PAGE_SIZE,
    ) -> AsyncIterator[tuple[str, dict[str, Any]]]:
        cursor: str = '0'
        while True:
            reply: Any = await self._execute(
                'CHANNEL.ITERSTATE',
                state.value,
                cursor,
                str(page_size),
            )
            parts: list[Any] = _array(reply)
            if len(parts) < 2:
                break
            next_cursor: str = _text(parts[0])
            item: Any
            for item in _array(parts[1]):
                row: list[Any] = _array(item)
                if len(row) < 2:
                    continue
                member: str = f'i:{_text(row[0])}'
                yield member, _python_fields(_pairs(row[1]))
            if next_cursor in ('', '0') or next_cursor == cursor:
                break
            cursor = next_cursor
        redis_state_key: str = self._embedded.state_key(state)
        if await self._redis.exists(redis_state_key):
            pair: tuple[str, dict[str, Any]]
            async for pair in self._embedded.iter_parked(
                state, page_size=page_size,
            ):
                if pair[0].startswith('h:'):
                    yield pair

    async def top_parked(
        self,
        state: ChannelState,
        n: int,
        *,
        checked_before: float,
    ) -> list[tuple[str, dict[str, Any]]]:
        reply: Any = await self._execute(
            'CHANNEL.TOPSTATE',
            state.value,
            str(n),
            str(int(checked_before)),
        )
        out: list[tuple[str, dict[str, Any]]] = []
        item: Any
        for item in _array(reply):
            row: list[Any] = _array(item)
            if len(row) < 2:
                continue
            out.append((
                f'i:{_text(row[0])}',
                _python_fields(_pairs(row[1])),
            ))
        redis_state_key: str = self._embedded.state_key(state)
        if await self._redis.exists(redis_state_key):
            extra: list[tuple[str, dict[str, Any]]] = (
                await self._embedded.top_parked(
                    state, n, checked_before=checked_before,
                )
            )
            out.extend(
                pair for pair in extra
                if pair[0].startswith('h:')
            )
        out.sort(key=_top_rank)
        return out[:n]

    async def iter_scheduled(
        self,
        tier: int,
        *,
        page_size: int = SCAN_PAGE_SIZE,
    ) -> AsyncIterator[tuple[str, float]]:
        cursor: str = '0'
        while True:
            reply: Any = await self._execute(
                'CHANNEL.ITERSTATE',
                ChannelState.SCHEDULED.value,
                cursor,
                str(page_size),
                'TIER',
                str(tier),
                'FIELDS',
                'next_due',
            )
            parts: list[Any] = _array(reply)
            if len(parts) < 2:
                break
            next_cursor: str = _text(parts[0])
            item: Any
            for item in _array(parts[1]):
                row: list[Any] = _array(item)
                if len(row) < 2:
                    continue
                record: dict[str, Any] = _pairs(row[1])
                due: float = float(_text(
                    record.get('next_due') or 0,
                ))
                yield f'i:{_text(row[0])}', due
            if next_cursor in ('', '0') or next_cursor == cursor:
                break
            cursor = next_cursor

    async def update_parked_record(
        self,
        member: str,
        state: ChannelState,
        fields: dict[str, Any],
    ) -> bool:
        channel_id: str | None = self._member_channel_id(
            member, write=True,
        )
        if channel_id is None:
            return await self._embedded.update_parked_record(
                member, state, fields,
            )
        reply: Any = await self._execute(
            'CHANNEL.UPDATEPARKED',
            channel_id,
            state.value,
            _json_extras(fields),
        )
        return _int(reply) == 1

    async def delete_meta(
        self, member: str, *fields: str,
    ) -> None:
        channel_id: str | None = self._member_channel_id(
            member, write=True,
        )
        if channel_id is None:
            await self._embedded.delete_meta(member, *fields)
            return
        if not fields:
            return
        await self._execute(
            'CHANNEL.DELMETA', channel_id, *fields,
        )

    async def members_present(
        self, members: list[str], *, active_only: bool = False,
    ) -> set[str]:
        if not members:
            return set()
        present: set[str] = set()
        h_members: list[str] = []
        i_members: list[str] = []
        member: str
        for member in members:
            channel_id: str | None = self._member_channel_id(
                member, write=False,
            )
            if channel_id is None:
                if member.startswith('h:'):
                    h_members.append(member)
                continue
            i_members.append(channel_id)
        if h_members:
            present |= await self._embedded.members_present(
                h_members, active_only=active_only,
            )
        start: int
        for start in range(0, len(i_members), MAX_IDS_PER_COMMAND):
            batch: list[str] = i_members[
                start:start + MAX_IDS_PER_COMMAND
            ]
            reply: Any = await self._execute(
                'CHANNEL.MGETMETA', '1', 'state', *batch,
            )
            rows: list[Any] = _array(reply)
            channel_id: str
            for channel_id, row in zip(batch, rows):
                if row is None:
                    continue
                values: list[Any] = _array(row)
                state: str = (
                    _text(values[0]) if values else ''
                )
                if active_only and state != 'scheduled':
                    continue
                present.add(f'i:{channel_id}')
        return present

    async def get_meta_fields(
        self, members: list[str], fields: list[str],
    ) -> dict[str, dict[str, str | None]]:
        out: dict[str, dict[str, str | None]] = {
            member: {field: None for field in fields}
            for member in members
        }
        if not members or not fields:
            return out
        h_members: list[str] = []
        i_members: list[str] = []
        member: str
        for member in members:
            channel_id: str | None = self._member_channel_id(
                member, write=False,
            )
            if channel_id is None:
                if member.startswith('h:'):
                    h_members.append(member)
                continue
            i_members.append(channel_id)
        if h_members:
            found: dict[str, dict[str, str | None]] = (
                await self._embedded.get_meta_fields(
                    h_members, fields,
                )
            )
            out.update(found)
        start: int
        for start in range(0, len(i_members), MAX_IDS_PER_COMMAND):
            batch: list[str] = i_members[
                start:start + MAX_IDS_PER_COMMAND
            ]
            reply: Any = await self._execute(
                'CHANNEL.MGETMETA',
                str(len(fields)),
                *fields,
                *batch,
            )
            rows: list[Any] = _array(reply)
            channel_id: str
            for channel_id, row in zip(batch, rows):
                if row is None:
                    continue
                values: list[Any] = _array(row)
                position: int
                for position, field in enumerate(fields):
                    value: Any = (
                        values[position]
                        if position < len(values) else None
                    )
                    out[f'i:{channel_id}'][field] = (
                        _optional_text(value)
                    )
        return out

    async def count_by_state(self) -> dict[ChannelState, int]:
        reply: Any = await self._execute('CHANNEL.COUNTS')
        counts: dict[str, int] = {
            key: _int(value) for key, value in _pairs(reply).items()
        }
        redis_counts: dict[ChannelState, int] = (
            await self._embedded.count_by_state()
        )
        out: dict[ChannelState, int] = {}
        state: ChannelState
        for state in ChannelState:
            server: int = counts.get(f'state:{state.value}', 0)
            if state is ChannelState.SCHEDULED:
                out[state] = server
            else:
                out[state] = server + redis_counts.get(state, 0)
        return out

    async def count_by_tier(self) -> dict[int, int]:
        reply: Any = await self._execute('CHANNEL.COUNTS')
        counts: dict[str, int] = {
            key: _int(value) for key, value in _pairs(reply).items()
        }
        out: dict[int, int] = {}
        tier: int
        for tier in range(self.num_tiers):
            out[tier] = counts.get(f'tier:{tier}', 0)
        return out

    async def search_meta(
        self,
        pattern: str,
        fields: tuple[str, ...] = (
            'handle', 'channel_id', 'name',
        ),
    ) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()
        field: str
        for field in fields:
            if field not in _SERVER_SEARCH_FIELDS:
                continue
            cursor: str = '0'
            while True:
                reply: Any = await self._execute(
                    'CHANNEL.SEARCHMETA',
                    field,
                    pattern,
                    cursor,
                    '500',
                )
                parts: list[Any] = _array(reply)
                if len(parts) < 2:
                    break
                next_cursor: str = _text(parts[0])
                for member in _array(parts[1]):
                    found: str = f'i:{_text(member)}'
                    if found not in seen:
                        seen.add(found)
                        out.append(found)
                if next_cursor in ('', '0') or next_cursor == cursor:
                    break
                cursor = next_cursor
        for member in await self._embedded.search_meta(pattern, fields):
            if member not in seen:
                seen.add(member)
                out.append(member)
        return out


def _is_map_reply(reply: Any) -> bool:
    '''True for the SETMETA/DELMETA/UPDATETIER ``OK`` reply.'''
    return isinstance(reply, (bytes, str)) and _text(reply) == 'OK'


def _top_rank(
    pair: tuple[str, dict[str, Any]],
) -> tuple[bool, bool, int]:
    '''The ordering of ``low_subs_recheck.select_due``.'''
    from .youtube.low_subs_recheck import _as_timestamp
    from .youtube.privacy import parse_count

    record: dict[str, Any] = pair[1]
    checked: float | None = _as_timestamp(record.get('checked_at'))
    subs: int | None = parse_count(record.get('subscriber_count'))
    return (
        checked is not None,
        subs is None,
        -(subs or 0),
    )
