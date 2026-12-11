'''Remove the ``i:`` channel state from Redis after the rollback window.

Migration step 7 of ``channel-state-server-design.md``. Only the keys
in the allowlist below are touched; ``h:`` members, ``queue:unresolved``,
``low_subs_released`` and the tier and listing maps survive, so the
video and RSS scrapers that still read ``h:`` members keep working.

Refuses to run until 14 days after the import (or after ``--cutover-at``
when the write-side cutover came later): switching back after that
window loses every change made since.

Usage::

    uv run tools/yt_channel_state_cleanup.py \\
        --redis-dsn redis://… --channel-server-dsn redis://… \\
        [--apply] [--cutover-at 2026-12-20T00:00:00Z]
'''

import asyncio
import json
import sys
import time
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from scrape_exchange.env_files import ENV_FILES

from scrape_exchange.channel_scrape_queue import (
    ChannelState,
    parse_channel_priority_queues,
)
from scrape_exchange.redis_client import redis_from_url

#: The rollback window: switching back after this loses later changes.
ROLLBACK_DAYS: int = 14
ROLLBACK_SECONDS: int = ROLLBACK_DAYS * 24 * 60 * 60

KEY_PREFIX: str = 'youtube:channel'
#: Only this pattern is scanned for meta hashes; ``meta:h:`` stays.
META_PATTERN: str = f'{KEY_PREFIX}:meta:i:*'
#: ``i:`` fields are removed from these hashes; ``h:`` fields stay.
END_STATE_KEYS: tuple[str, ...] = tuple(
    f'{KEY_PREFIX}:{state.value}'
    for state in sorted(ChannelState.terminal_states(),
                        key=lambda item: item.value)
)
TIERS_KEY: str = f'{KEY_PREFIX}:tiers'

SCAN_COUNT: int = 1000
#: One HDEL/DEL per this many keys, to keep a pipeline small.
BATCH: int = 500


class CleanupRefused(Exception):
    '''The rollback window has not passed, so nothing was removed.'''


class CleanupSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix='CHANNEL_CLEANUP_', env_file=ENV_FILES, extra='ignore',
        cli_parse_args=True, cli_kebab_case=True,
        cli_implicit_flags=True,
    )

    redis_dsn: str = Field(
        default='', description='Dragonfly DSN to clean.',
    )
    channel_server_dsn: str = Field(
        default='', description='channel-server DSN, for CHANNEL.INFO.',
    )
    apply: bool = Field(
        default=False,
        description='Delete; without it the run only reports.',
    )
    cutover_at: str | None = Field(
        default=None,
        description=(
            'When the write-side cutover happened (ISO 8601 or epoch '
            'seconds); the window is counted from it instead of the '
            'import.'
        ),
    )
    report: Path | None = Field(
        default=None, description='Where to write the JSON report.',
    )


def _stamp(value: str | int) -> int:
    '''Epoch seconds from an ISO 8601 string or a number.'''
    if isinstance(value, int):
        return value
    text: str = value.strip()
    if text.lstrip('-').isdigit():
        return int(text)
    return int(datetime.fromisoformat(text.replace('Z', '+00:00')).timestamp())


def rollback_deadline(
    imported_at: int, cutover_at: int | None,
) -> int:
    '''When the rollback window closes, in epoch seconds.'''
    start: int = imported_at if cutover_at is None else cutover_at
    return start + ROLLBACK_SECONDS


def check_window(
    imported_at: int, cutover_at: int | None, now: int,
) -> int:
    '''The deadline, or ``CleanupRefused`` when it is still ahead.'''
    if imported_at <= 0 and cutover_at is None:
        raise CleanupRefused(
            'CHANNEL.INFO reports no import; pass --cutover-at',
        )
    deadline: int = rollback_deadline(imported_at, cutover_at)
    if now < deadline:
        days: float = (deadline - now) / 86_400
        raise CleanupRefused(
            f'rollback window ends in {days:.1f} days '
            f'({deadline}); nothing removed',
        )
    return deadline


def _as_text(member: Any) -> str:
    return member if isinstance(member, str) else member.decode()


async def _delete_i_keys(redis: Any, pattern: str, apply: bool) -> int:
    '''Count (and with *apply*, delete) matching keys in pages.'''
    pending: list[str] = []
    total: int = 0
    async for key in redis.scan_iter(match=pattern, count=SCAN_COUNT):
        pending.append(_as_text(key))
        if len(pending) >= BATCH:
            if apply:
                await redis.delete(*pending)
            total += len(pending)
            pending = []
    if pending:
        if apply:
            await redis.delete(*pending)
        total += len(pending)
    return total


async def _delete_fields(
    redis: Any, key: str, apply: bool, wanted: Callable[[str], bool],
) -> int:
    '''Count (and with *apply*, delete) the wanted fields of a hash in
    pages, so a 26M-field hash never arrives in one reply.'''
    pending: list[str] = []
    total: int = 0
    if not await redis.exists(key):
        return 0
    async for member, _value in redis.hscan_iter(key, count=SCAN_COUNT):
        text: str = _as_text(member)
        if not wanted(text):
            continue
        pending.append(text)
        if len(pending) >= BATCH:
            if apply:
                await _hdel(redis, key, pending)
            total += len(pending)
            pending = []
    if pending:
        if apply:
            await _hdel(redis, key, pending)
        total += len(pending)
    return total


async def _hdel(redis: Any, key: str, members: list[str]) -> int:
    removed: int = 0
    for start in range(0, len(members), BATCH):
        chunk: list[str] = members[start:start + BATCH]
        if not chunk:
            continue
        removed += int(await redis.hdel(key, *chunk) or 0)
    return removed


async def cleanup(
    redis: Any,
    info: dict[str, Any],
    *,
    apply: bool,
    now: int | None = None,
    cutover_at: int | None = None,
) -> dict[str, Any]:
    '''Plan (and with *apply*, perform) the ``i:`` cleanup.'''
    stamp: int = int(time.time()) if now is None else int(now)
    imported_at: int = int(info.get('imported_at') or 0)
    deadline: int = check_window(imported_at, cutover_at, stamp)
    tiers: int = int(info.get('tiers') or 0)
    if tiers <= 0:
        tiers = len(parse_channel_priority_queues(
            '7:1000000,30:100000,90:10000,180:1000,365:0',
        ))
    zsets: list[str] = [
        f'{KEY_PREFIX}:queue:scheduled:{tier}' for tier in range(tiers)
    ]
    report: dict[str, Any] = {
        'applied': apply,
        'imported_at': imported_at,
        'rollback_deadline': deadline,
        'meta_keys': await _delete_i_keys(redis, META_PATTERN, apply),
        'end_state_fields': {},
        'tier_fields': 0,
        'zsets': list(zsets),
    }
    removed: dict[str, int] = {}
    for key in END_STATE_KEYS:
        count: int = await _delete_fields(
            redis, key, apply, lambda member: member.startswith('i:'),
        )
        if count:
            removed[key] = count
    report['end_state_fields'] = removed
    report['tier_fields'] = await _delete_fields(
        redis, TIERS_KEY, apply, lambda member: not member.startswith('h:'),
    )
    zset_count: int = await _delete_i_keys(
        redis, f'{KEY_PREFIX}:queue:scheduled:*', apply,
    )
    if apply:
        report['removed'] = {
            'meta_keys': report['meta_keys'],
            'end_state_fields': report['end_state_fields'],
            'tier_fields': report['tier_fields'],
            'zsets': zset_count,
        }
    return report


async def _info(server: Any) -> dict[str, Any]:
    reply: Any = await server.execute_command('CHANNEL.INFO')
    if isinstance(reply, dict):
        return {str(key): value for key, value in reply.items()}
    items: list[Any] = list(reply or [])
    out: dict[str, Any] = {}
    for index in range(0, len(items) - 1, 2):
        out[str(items[index])] = items[index + 1]
    return out


def main() -> int:
    settings: CleanupSettings = CleanupSettings()
    if not settings.redis_dsn or not settings.channel_server_dsn:
        print(
            '--redis-dsn and --channel-server-dsn are required',
            file=sys.stderr,
        )
        return 2
    cutover_at: int | None = (
        _stamp(settings.cutover_at)
        if settings.cutover_at is not None else None
    )
    redis: Any = redis_from_url(
        settings.redis_dsn, component='youtube-channel-cleanup',
        decode_responses=True,
    )
    server: Any = redis_from_url(
        settings.channel_server_dsn, component='youtube-channel-cleanup',
        decode_responses=True, connect_retry=False,
    )

    async def run() -> dict[str, Any]:
        try:
            return await cleanup(
                redis, await _info(server), apply=settings.apply,
                cutover_at=cutover_at,
            )
        finally:
            await redis.aclose()
            await server.aclose()

    try:
        report: dict[str, Any] = asyncio.run(run())
    except CleanupRefused as exc:
        print(f'REFUSED {exc}', file=sys.stderr)
        return 3
    if settings.report is not None:
        settings.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + '\n',
            encoding='utf-8',
        )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
