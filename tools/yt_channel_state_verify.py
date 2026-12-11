'''Verify an imported channel store against the export report.

Migration step 4 of ``channel-state-server-design.md``. Every check
prints PASS or FAIL with its numbers and the process exits non-zero
when any check fails. The report is the one ``yt_channel_state_export``
writes; the server side is only read and, for the pop sample, borrowed
with a lease and released again.

Usage::

    uv run tools/yt_channel_state_verify.py \\
        --report report.json --channel-server-dsn redis://… \\
        [--pop-sample 100] [--field-sample 10000]
'''

import asyncio
import json
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from scrape_exchange.env_files import ENV_FILES

from scrape_exchange.channel_scrape_queue import (
    parse_channel_priority_queues,
)
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.youtube.privacy import (
    ChannelSize,
    classify_channel_size,
)
from scrape_exchange.youtube.settings import (
    DEFAULT_CHANNEL_MIN_SUBSCRIBERS,
    DEFAULT_CHANNEL_PRIVACY_SUBSCRIBERS,
    DEFAULT_CHANNEL_VIEWS_PER_SUBSCRIBER,
)
from tools.yt_channel_state_export import (
    BLOB_FIELD_NAMES,
    RECORD_FIELD_NAMES,
    wire_value,
)

#: Every read-view field the checks compare (derived ones included).
FIELD_NAMES: list[str] = sorted(
    RECORD_FIELD_NAMES | BLOB_FIELD_NAMES | {'state', 'tier'},
)

#: How many channels the pop sample borrows per tier.
POP_SAMPLE: int = 100
#: How many rows the field sample compares.
FIELD_SAMPLE: int = 10_000
#: How many ids one MGETMETA asks for.
MGET_BATCH: int = 500


@dataclass(frozen=True)
class Check:
    '''The outcome of one verification check.'''

    name: str
    ok: bool
    detail: str


class VerifySettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix='CHANNEL_VERIFY_', env_file=ENV_FILES, extra='ignore',
        cli_parse_args=True, cli_kebab_case=True,
        cli_implicit_flags=True,
    )

    report: Path = Field(
        default=Path('report.json'),
        description='The export report to verify against.',
    )
    channel_server_dsn: str = Field(
        default='', description='channel-server DSN.',
    )
    pop_sample: int = Field(
        default=POP_SAMPLE,
        description='Channels to pop and release per tier.',
    )
    field_sample: int = Field(
        default=FIELD_SAMPLE,
        description='Rows whose fields are compared.',
    )
    min_subscribers: int = Field(
        default=DEFAULT_CHANNEL_MIN_SUBSCRIBERS,
        description='CHANNEL_MIN_SUBSCRIBERS.',
    )
    privacy_subscribers: int = Field(
        default=DEFAULT_CHANNEL_PRIVACY_SUBSCRIBERS,
        description='CHANNEL_PRIVACY_SUBSCRIBERS.',
    )
    views_per_subscriber: int = Field(
        default=DEFAULT_CHANNEL_VIEWS_PER_SUBSCRIBER,
        description='CHANNEL_VIEWS_PER_SUBSCRIBER.',
    )
    channel_priority_queues: str = Field(
        default='7:1000000,30:100000,90:10000,180:1000,365:0',
        description=(
            'CHANNEL_PRIORITY_QUEUES as the server was started with; '
            'its tier count is what every tier is checked against, '
            'including an empty one in the middle.'
        ),
    )


def _pairs(reply: Any) -> dict[str, Any]:
    '''A RESP map reply as a dict (redis-py may already have done it).'''
    if isinstance(reply, dict):
        return {str(key): value for key, value in reply.items()}
    pairs: dict[str, Any] = {}
    items: list[Any] = list(reply or [])
    for index in range(0, len(items) - 1, 2):
        key: Any = items[index]
        pairs[str(key)] = items[index + 1]
    return pairs


def _int(value: Any) -> int:
    if value is None:
        return 0
    if isinstance(value, bytes):
        value = value.decode()
    return int(value)


def _text(value: Any) -> str | None:
    if value is None:
        return None
    return value.decode() if isinstance(value, bytes) else str(value)


def configured_tiers(settings: VerifySettings) -> int:
    '''The tier count the server was started with.'''
    return len(parse_channel_priority_queues(settings.channel_priority_queues))


def _size(
    subscriber_count: Any, view_count: Any, settings: VerifySettings,
) -> ChannelSize:
    return classify_channel_size(
        _int(subscriber_count) if subscriber_count not in (None, '')
        else None,
        _int(view_count) if view_count not in (None, '') else None,
        min_subscribers=settings.min_subscribers,
        privacy_subscribers=settings.privacy_subscribers,
        views_per_subscriber=settings.views_per_subscriber,
    )


def tier_queued_equation(
    report: dict[str, Any], counts: dict[str, Any], *, tiers: int,
) -> Check:
    '''Server queued count per tier equals the export's expected count,
    and equals the breakdown's zset + spread + zset-only terms.'''
    expected: dict[str, Any] = report.get('expected', {})
    breakdown: dict[str, Any] = report.get('tier_breakdown', {})
    problems: list[str] = []
    for tier in range(tiers):
        want: int = _int(expected.get(f'tier:{tier}', 0))
        got: int = _int(counts.get(f'tier:{tier}', 0))
        bucket: dict[str, Any] = breakdown.get(str(tier), {})
        total: int = sum(_int(bucket.get(name, 0)) for name in (
            'in_zset', 'no_zset', 'zset_only',
        ))
        if want != got or total != want:
            problems.append(
                f'tier {tier}: server {got}, expected {want}, '
                f'breakdown {total} ({bucket})',
            )
    if problems:
        return Check('tier_queued_equation', False, '; '.join(problems))
    total: int = sum(
        _int(expected.get(f'tier:{tier}', 0)) for tier in range(tiers)
    )
    return Check(
        'tier_queued_equation', True,
        f'{tiers} tiers, {total} queued channels',
    )


def terminal_counts_per_state(
    report: dict[str, Any], counts: dict[str, Any],
) -> Check:
    '''Server per-state counts equal the export's expected counts.'''
    expected: dict[str, Any] = report.get('expected', {})
    states: list[str] = sorted(
        key for key in expected if key.startswith('state:')
    )
    problems: list[str] = []
    for key in states:
        want: int = _int(expected[key])
        got: int = _int(counts.get(key, 0))
        if want != got:
            problems.append(f'{key}: server {got}, expected {want}')
    if problems:
        return Check(
            'terminal_counts_per_state', False, '; '.join(problems),
        )
    return Check(
        'terminal_counts_per_state', True,
        f'{len(states)} states, {sum(_int(expected[k]) for k in states)} '
        f'channels',
    )


def schedule_entries_equal_queued(
    report: dict[str, Any], stats: dict[str, Any], *,
    tiers: int, leased: bool = False,
) -> Check:
    '''SCHEDSTATS live = queued count + leased, per tier. Right after an
    import nothing is leased, so *leased* must be zero.'''
    expected: dict[str, Any] = report.get('expected', {})
    problems: list[str] = []
    for tier in range(tiers):
        want: int = _int(expected.get(f'tier:{tier}', 0))
        live: int = _int(stats.get(f'tier:{tier}:live', 0))
        held: int = _int(stats.get(f'tier:{tier}:leased', 0))
        queued: int = _int(stats.get(f'tier:{tier}:queued', 0))
        if leased:
            if live - held != want:
                problems.append(
                    f'tier {tier}: live {live} - leased {held} != {want}',
                )
        elif live != want or held != 0 or queued != want:
            problems.append(
                f'tier {tier}: live {live}, leased {held}, '
                f'queued {queued}, expected {want}',
            )
    if problems:
        return Check(
            'schedule_entries_equal_queued', False, '; '.join(problems),
        )
    return Check(
        'schedule_entries_equal_queued', True,
        f'{tiers} tiers at zero leases',
    )


async def _pop_tier(
    server: Any, tier: int, batch: int,
) -> list[tuple[str, int, int]]:
    reply: Any = await server.execute_command(
        'CHANNEL.POP', str(batch), str(tier),
    )
    parts: list[Any] = list(reply or [])
    items: list[Any] = list(parts[1]) if len(parts) > 1 else []
    popped: list[tuple[str, int, int]] = []
    for item in items:
        fields: list[Any] = list(item)
        popped.append(
            (_text(fields[0]) or '', _int(fields[1]), _int(fields[2])),
        )
    return popped


async def _release(server: Any, channel_id: str, token: int) -> None:
    await server.execute_command(
        'CHANNEL.RELEASE', channel_id, str(token),
    )


async def pop_release_sample_per_tier(
    server: Any, *, tiers: int, batch: int = POP_SAMPLE,
    now: float | None = None,
) -> Check:
    '''Pop up to *batch* channels per tier, validate each, release it.'''
    stamp: int = int(time.time()) if now is None else int(now)
    problems: list[str] = []
    sampled: int = 0
    for tier in range(tiers):
        popped: list[tuple[str, int, int]] = await _pop_tier(
        server, tier, batch,
    )
        for channel_id, got_tier, token in popped:
            sampled += 1
            try:
                meta: dict[str, Any] = _pairs(
                    await server.execute_command(
                        'CHANNEL.GETMETA', channel_id,
                    ),
                )
                if _text(meta.get('state')) != 'scheduled':
                    problems.append(
                        f'{channel_id} state {meta.get("state")}',
                    )
                if _int(meta.get('tier', -1)) != tier or got_tier != tier:
                    problems.append(
                        f'{channel_id} tier {got_tier}/'
                        f'{meta.get("tier")} != {tier}',
                    )
                due: Any = meta.get('next_due')
                if due is None or _int(due) > stamp:
                    problems.append(f'{channel_id} not due ({due})')
            finally:
                await _release(server, channel_id, token)
    if problems:
        return Check(
            'pop_release_sample_per_tier', False,
            '; '.join(problems[:10]),
        )
    return Check(
        'pop_release_sample_per_tier', True,
        f'{sampled} channels popped and released',
    )


async def _mgetmeta(
    server: Any, ids: list[str],
) -> dict[str, dict[str, Any]]:
    '''Every comparable field of *ids*, in one MGETMETA per batch.'''
    reply: Any = await server.execute_command(
        'CHANNEL.MGETMETA', str(len(FIELD_NAMES)), *FIELD_NAMES, *ids,
    )
    result: dict[str, dict[str, Any]] = {}
    for channel_id, row in zip(ids, list(reply or [])):
        if row is None:
            continue
        result[channel_id] = dict(zip(FIELD_NAMES, list(row)))
    return result


async def field_sample_compares_listing_resume_and_title(
    server: Any, report: dict[str, Any], *, limit: int = FIELD_SAMPLE,
) -> Check:
    '''Every field and blob of the sampled rows is on the server.'''
    rows: list[dict[str, Any]] = report.get('field_sample', [])[:limit]
    problems: list[str] = []
    compared: int = 0
    for start in range(0, len(rows), MGET_BATCH):
        chunk: list[dict[str, Any]] = rows[start:start + MGET_BATCH]
        metas: dict[str, dict[str, Any]] = await _mgetmeta(
            server, [str(row['id']) for row in chunk],
        )
        for row in chunk:
            meta: dict[str, Any] = metas.get(str(row['id']), {})
            if not meta:
                problems.append(f'{row["id"]} missing from the server')
                continue
            compared += 1
            expected: dict[str, Any] = {
                **row.get('fields', {}), **row.get('blobs', {}),
            }
            for name, want in expected.items():
                got: Any = meta.get(name)
                raw: str | None = None if want is None else str(want)
                # The record stores epoch seconds and one-bit flags, so
                # compare the row as the import would have sent it.
                if _text(got) != wire_value(name, raw):
                    problems.append(
                        f'{row["id"]}.{name}: server {got!r} != {want!r}',
                    )
            if str(meta.get('state')) != str(row['state']):
                problems.append(f'{row["id"]}.state differs')
    if not rows:
        return Check(
            'field_sample_compares_listing_resume_and_title', True,
            'no sample rows to compare',
        )
    if problems:
        return Check(
            'field_sample_compares_listing_resume_and_title', False,
            '; '.join(problems[:10]),
        )
    return Check(
        'field_sample_compares_listing_resume_and_title', True,
        f'{compared} rows, every field matches',
    )


async def privacy_sample_changes_only_parked_count_channels(
    server: Any, report: dict[str, Any], settings: VerifySettings,
) -> Check:
    '''Only a terminal channel whose count lives solely in its parked
    record changes class (TINY -> the class of that count); every other
    sampled channel keeps its class.'''
    sample: list[dict[str, Any]] = report.get('privacy_sample', [])
    problems: list[str] = []
    changed: int = 0
    for start in range(0, len(sample), MGET_BATCH):
        chunk: list[dict[str, Any]] = sample[start:start + MGET_BATCH]
        metas: dict[str, dict[str, Any]] = await _mgetmeta(
            server, [str(entry['id']) for entry in chunk],
        )
        for entry in chunk:
            before: ChannelSize = _size(
                entry.get('meta_subscriber_count'),
                entry.get('meta_view_count'), settings,
            )
            after_source: tuple[Any, Any] = (
                entry.get('meta_subscriber_count')
                if entry.get('meta_subscriber_count') is not None
                else entry.get('parked_subscriber_count'),
                entry.get('meta_view_count')
                if entry.get('meta_view_count') is not None
                else entry.get('parked_view_count'),
            )
            expects_change: bool = (
                entry.get('meta_subscriber_count') is None
                and entry.get('meta_view_count') is None
                and (entry.get('parked_subscriber_count') is not None
                     or entry.get('parked_view_count') is not None)
            )
            meta: dict[str, Any] = metas.get(str(entry['id']), {})
            got: ChannelSize = _size(
                meta.get('subscriber_count'), meta.get('view_count'),
                settings,
            )
            expected: ChannelSize = _size(*after_source, settings)
            if got != expected:
                problems.append(
                    f'{entry["id"]}: server class {got.value} != '
                    f'{expected.value}',
                )
            if expects_change:
                if before is not ChannelSize.TINY:
                    problems.append(
                        f'{entry["id"]}: before {before.value}, not TINY',
                    )
                if got is not ChannelSize.TINY:
                    changed += 1
            elif got is not before:
                problems.append(
                    f'{entry["id"]}: {before.value} -> {got.value}',
                )
    if problems:
        return Check(
            'privacy_sample_changes_only_parked_count_channels', False,
            '; '.join(problems[:10]),
        )
    return Check(
        'privacy_sample_changes_only_parked_count_channels', True,
        f'{len(sample)} terminal channels, {changed} reclassified',
    )


async def verify(
    report: dict[str, Any], server: Any, settings: VerifySettings,
) -> list[Check]:
    '''Run every check against *server*.'''
    counts: dict[str, Any] = _pairs(
        await server.execute_command('CHANNEL.COUNTS'),
    )
    stats: dict[str, Any] = _pairs(
        await server.execute_command('CHANNEL.SCHEDSTATS'),
    )
    tiers: int = configured_tiers(settings)
    checks: list[Check] = [
        tier_queued_equation(report, counts, tiers=tiers),
        terminal_counts_per_state(report, counts),
        schedule_entries_equal_queued(report, stats, tiers=tiers),
    ]
    pop: Check = await pop_release_sample_per_tier(
        server, tiers=tiers, batch=settings.pop_sample,
    )
    checks.append(pop)
    if pop.ok:
        checks.append(schedule_entries_equal_queued(
            report, _pairs(await server.execute_command(
                'CHANNEL.SCHEDSTATS',
            )), tiers=tiers, leased=True,
        ))
    checks.append(
        await field_sample_compares_listing_resume_and_title(
            server, report, limit=settings.field_sample,
        ),
    )
    checks.append(
        await privacy_sample_changes_only_parked_count_channels(
            server, report, settings,
        ),
    )
    return checks


def main() -> int:
    settings: VerifySettings = VerifySettings()
    if not settings.channel_server_dsn:
        print('--channel-server-dsn is required', file=sys.stderr)
        return 2
    report: dict[str, Any] = json.loads(
        settings.report.read_text(encoding='utf-8'),
    )
    server: Any = redis_from_url(
        settings.channel_server_dsn, component='youtube-channel-verify',
        decode_responses=True, connect_retry=False,
    )

    async def run() -> list[Check]:
        try:
            return await verify(report, server, settings)
        finally:
            await server.aclose()

    checks: list[Check] = asyncio.run(run())
    for check in checks:
        print(
            f'{"PASS" if check.ok else "FAIL"} {check.name}: '
            f'{check.detail}',
        )
    return 0 if all(check.ok for check in checks) else 1


if __name__ == '__main__':
    sys.exit(main())
