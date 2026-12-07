'''Export Redis channel queue state to a channel-server import.

Migration step 2 of ``channel-state-server-design.md``: read every
``i:`` member of the meta hashes, the end-state hashes, the tier map
and the scheduled zsets, apply the conflict table, and write rows in
the schema ``CHANNEL.IMPORT.BATCH`` accepts (Task 18). ``h:`` members
stay in Redis and are skipped.

Usage::

    uv run tools/yt_channel_state_export.py \\
        --redis-dsn redis://… --channel-server-dsn redis://… \\
        [--dry-run] [--report report.json]

``--dry-run`` writes only the report; nothing is sent.
'''

import asyncio
import json
import sys
import time
from collections import Counter
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueueSettings,
    ChannelState,
    parse_channel_priority_queues,
)
from scrape_exchange.redis_client import redis_from_url

#: Base64url alphabet, the same as ``ChannelId::parse`` (no padding).
ALPHABET: str = (
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'
)
#: The four last characters whose low four bits are zero.
LAST_CHARS: dict[str, int] = {'A': 0, 'Q': 1, 'g': 2, 'w': 3}
#: ``ChannelId::partition`` uses this multiplicative mix; never change
#: it, it decides where data lives.
PARTITION_MIX: int = 0x9E3779B97F4A7C15F39CC0605CEDC835
MASK_128: int = (1 << 128) - 1

#: Server record fields: ``fields_mapped.txt`` plus the parked counts
#: and ``checked_at`` (written only by ``update_parked_record``, so the
#: generated file omits them; the design imports ``checked_at`` so the
#: low-subs re-check order survives migration). ``state``, ``tier``,
#: ``next_due`` and ``listing_bucket`` are derived and never sent.
RECORD_FIELD_NAMES: frozenset[str] = frozenset({
    'channel_handle', 'channel_title', 'checked_at', 'created_at',
    'force_requested_at',
    'force_rescrape_mode', 'force_source', 'handle', 'last_attempt_at',
    'last_error', 'last_not_found_at', 'last_partial_error',
    'last_subscriber_count_missing_at', 'listing_resume',
    'missing_subscriber_attempts', 'moved_to', 'next_full_scrape',
    'next_retry_at', 'not_found_attempts', 'note', 'partial_attempts',
    'parked_subscriber_count', 'parked_video_count', 'parked_view_count',
    'reconcile_reason', 'reconciled_at', 'redirected_to', 'retries_done',
    'source', 'subscriber_count', 'subscriber_count_not_public',
    'successful_scrapes', 'topic', 'ts', 'unavailable_attempts',
    'video_count', 'video_ids_enumerated_at', 'view_count',
})
#: ``BlobField::from_name`` names.
BLOB_FIELD_NAMES: frozenset[str] = frozenset({
    'listing_resume', 'channel_title', 'name', 'handle', 'channel_handle',
    'redirected_to', 'moved_to', 'note', 'last_error',
    'last_partial_error', 'source',
})
#: Names the row itself carries; a meta field with one of these is
#: skipped instead of being sent (the server derives it).
RESERVED_FIELD_NAMES: frozenset[str] = frozenset({
    'state', 'tier', 'next_due', 'listing_bucket', 'sched_seq',
})
#: Parked-record keys -> server names. ``checked_at`` is the low-subs
#: re-check stamp: without it every migrated parked channel looks never
#: checked and the re-check order starts over.
PARKED_FIELD_NAMES: dict[str, str] = {
    'subscriber_count': 'parked_subscriber_count',
    'video_count': 'parked_video_count',
    'view_count': 'parked_view_count',
    'channel_title': 'channel_title',
    'title': 'channel_title',
    'handle': 'handle',
    'note': 'note',
    'checked_at': 'checked_at',
    'last_error': 'last_error',
    'error': 'last_error',
    'ts': 'ts',
}

META_KEY_PREFIX: str = 'youtube:channel:meta:'
TIERS_KEY: str = 'youtube:channel:tiers'
SCHEDULED_KEY_PREFIX: str = 'youtube:channel:queue:scheduled:'

SCAN_COUNT: int = 1000

#: Every state name the server accepts.
STATE_NAMES: frozenset[str] = frozenset(
    state.value for state in ChannelState
)


class ChannelIdError(ValueError):
    '''A member's channel ID does not decode round trip.'''


class ExportSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix='CHANNEL_EXPORT_', env_file='.env', extra='ignore',
        cli_parse_args=True, cli_kebab_case=True,
        cli_implicit_flags=True,
    )

    redis_dsn: str = Field(
        default='',
        description='Dragonfly DSN holding the channel queue state.',
    )
    channel_server_dsn: str = Field(
        default='',
        description='channel-server DSN to import into.',
    )
    dry_run: bool = Field(
        default=False, description='Write the report only; send nothing.',
    )
    report: Path | None = Field(
        default=None, description='Where to write the JSON report.',
    )
    batch_size: int = Field(
        default=1000, description='Rows per CHANNEL.IMPORT.BATCH.',
    )


def decode_channel_id(channel_id: str) -> int:
    '''The 128-bit value of a channel ID, as ``ChannelId::parse``.'''
    if len(channel_id) != 24:
        raise ChannelIdError(f'bad channel ID length: {channel_id!r}')
    if not channel_id.startswith('UC'):
        raise ChannelIdError(f'bad channel ID prefix: {channel_id!r}')
    value: int = 0
    for index, char in enumerate(channel_id[2:]):
        if index == 21:
            if char not in LAST_CHARS:
                raise ChannelIdError(
                    f'bad channel ID last character: {channel_id!r}',
                )
            value = (value << 2) | LAST_CHARS[char]
            continue
        digit: int = ALPHABET.find(char)
        if digit < 0:
            raise ChannelIdError(
                f'bad channel ID character: {channel_id!r}',
            )
        value = (value << 6) | digit
    return value


def partition_for(channel_id: str) -> int:
    '''The partition the server stores *channel_id* in.'''
    return (
        (decode_channel_id(channel_id) * PARTITION_MIX) & MASK_128
    ) >> 120


def _text(value: Any) -> str | None:
    '''A meta or parked value as the server's string form; ``None``
    when the field should be omitted.'''
    if value is None or value == '':
        return None
    if isinstance(value, bool):
        return '1' if value else None
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def _parked_records(parked: dict[str, str]) -> dict[str, dict[str, Any]]:
    records: dict[str, dict[str, Any]] = {}
    for state_value, raw in parked.items():
        try:
            record: Any = json.loads(raw)
        except ValueError:
            continue
        if isinstance(record, dict):
            records[state_value] = record
    return records


def _split_fields(
    meta: dict[str, str], parked_records: dict[str, dict[str, Any]],
) -> tuple[dict[str, str], dict[str, str]]:
    fields: dict[str, str] = {}
    blobs: dict[str, str] = {}
    for name, value in meta.items():
        if name in RESERVED_FIELD_NAMES:
            continue
        text: str | None = _text(value)
        if text is None:
            continue
        if name in BLOB_FIELD_NAMES:
            blobs[name] = text
        elif name in RECORD_FIELD_NAMES:
            fields[name] = text
    for record in parked_records.values():
        for name, value in record.items():
            target: str | None = PARKED_FIELD_NAMES.get(name)
            if target is None:
                continue
            text = _text(value)
            if text is None:
                continue
            if target in BLOB_FIELD_NAMES:
                blobs[target] = text
            else:
                fields[target] = text
    return fields, blobs


def _planned_tier(
    meta: dict[str, str],
    tier_hash: int | None,
    zsets: dict[int, float],
    tier_cutoffs: Sequence[int] | None,
) -> int:
    if tier_hash is not None:
        return tier_hash
    if zsets:
        return min(zsets, key=lambda tier: (zsets[tier], tier))
    raw_count: str | None = meta.get('subscriber_count')
    if tier_cutoffs and raw_count and raw_count.isdigit():
        count: int = int(raw_count)
        for index, cutoff in enumerate(tier_cutoffs):
            if count >= cutoff:
                return index
        return len(tier_cutoffs) - 1
    return 0


def build_row(
    member: str,
    meta: dict[str, str],
    parked: dict[str, str],
    tier_hash: int | None,
    zsets: dict[int, float],
    tier_intervals: list[int],
    now: int,
    *,
    tier_cutoffs: Sequence[int] | None = None,
) -> tuple[dict[str, Any] | None, list[str]]:
    '''One import row (or ``None``) for a queue member.

    :param member: ``i:<channel id>`` or ``h:<handle>``.
    :param meta: the member's meta hash, ``{}`` when it has none.
    :param parked: end-state name -> its raw record JSON.
    :param tier_hash: the member's tier in the tier map, if any.
    :param zsets: scheduled tier -> due score.
    :param tier_intervals: per tier seconds; ``<= 0`` is no-respawn.
    :param tier_cutoffs: per tier minimum subscriber count, for the
        computed-tier fallback.
    :returns: the row and the conflict classes hit.
    '''
    conflicts: list[str] = []
    if not member.startswith('i:'):
        return None, conflicts
    channel_id: str = member[2:]
    try:
        value: int = decode_channel_id(channel_id)
    except ChannelIdError:
        return None, ['bad_id']
    if zsets:
        zset_tier: int | None = min(
            zsets, key=lambda tier: (zsets[tier], tier),
        )
    else:
        zset_tier = None
    meta_state: str | None = meta.get('state')
    parked_records: dict[str, dict[str, Any]] = _parked_records(parked)
    if meta_state in STATE_NAMES:
        state: str = str(meta_state)
        if parked_records and state not in parked_records:
            conflicts.append('state_disagreement')
    elif parked_records:
        state = sorted(parked_records)[0]
    elif zsets:
        state = ChannelState.SCHEDULED.value
        conflicts.append('zset_only')
    else:
        state = ChannelState.PENDING_RESOLUTION.value
    tier: int = _planned_tier(meta, tier_hash, zsets, tier_cutoffs)
    if tier_hash is not None and zsets and zset_tier != tier_hash:
        conflicts.append('tier_disagreement')
    due: int | None = None
    if state == ChannelState.SCHEDULED.value:
        if zsets:
            due = int(min(zsets.values()))
            if len(zsets) > 1:
                conflicts.append('several_zsets')
        else:
            interval: int = (
                tier_intervals[tier]
                if tier < len(tier_intervals) else -1
            )
            if interval > 0:
                due = now + (value % interval)
                conflicts.append('scheduled_without_zset')
            else:
                conflicts.append('scheduled_without_zset_no_due')
    fields, blobs = _split_fields(meta, parked_records)
    row: dict[str, Any] = {
        'id': channel_id,
        'state': state,
        'tier': tier,
        'due': due,
        'fields': fields,
        'blobs': blobs,
    }
    return row, conflicts


def validate_row(row: dict[str, Any]) -> None:
    '''Raise ``ValueError`` when *row* is not an import row.'''
    if set(row) != {'id', 'state', 'tier', 'due', 'fields', 'blobs'}:
        raise ValueError(f'bad row keys: {sorted(row)}')
    decode_channel_id(str(row['id']))
    if row['state'] not in {state.value for state in ChannelState}:
        raise ValueError(f"unknown state {row['state']!r}")
    if not isinstance(row['tier'], int) or row['tier'] < 0:
        raise ValueError(f"bad tier {row['tier']!r}")
    if row['due'] is not None and not isinstance(row['due'], int):
        raise ValueError(f"bad due {row['due']!r}")
    for name, value in row['fields'].items():
        if name not in RECORD_FIELD_NAMES:
            raise ValueError(f'unknown record field {name!r}')
        if not isinstance(value, str):
            raise ValueError(f'field {name!r} is not a string')
    for name, value in row['blobs'].items():
        if name not in BLOB_FIELD_NAMES:
            raise ValueError(f'unknown blob field {name!r}')
        if not isinstance(value, str):
            raise ValueError(f'blob field {name!r} is not a string')


@dataclass
class StateSnapshot:
    '''Everything the export reads from Redis.'''

    meta: dict[str, dict[str, str]] = field(default_factory=dict)
    parked: dict[str, dict[str, str]] = field(default_factory=dict)
    tiers: dict[str, int] = field(default_factory=dict)
    zsets: dict[str, dict[int, float]] = field(default_factory=dict)


async def _scan_keys(redis: Any, match: str) -> AsyncIterator[str]:
    async for key in redis.scan_iter(match=match, count=SCAN_COUNT):
        yield key if isinstance(key, str) else key.decode()


async def collect_state(
    redis: Any, settings: ChannelScrapeQueueSettings,
) -> StateSnapshot:
    '''Read the meta hashes, end-state hashes, tier map and zsets.'''
    snapshot: StateSnapshot = StateSnapshot()
    async for key in _scan_keys(redis, f'{META_KEY_PREFIX}i:*'):
        member: str = f'i:{key.rsplit(":", 1)[-1]}'
        snapshot.meta[member] = await redis.hgetall(key)
    for state in sorted(ChannelState.terminal_states(),
                        key=lambda item: item.value):
        key = f'youtube:channel:{state.value}'
        async for member, raw in redis.hscan_iter(
            key, count=SCAN_COUNT,
        ):
            member = member if isinstance(member, str) else member.decode()
            raw = raw if isinstance(raw, str) else raw.decode()
            snapshot.parked.setdefault(member, {})[state.value] = raw
    for channel_id, tier_text in (await redis.hgetall(TIERS_KEY)).items():
        channel_id = (
            channel_id if isinstance(channel_id, str)
            else channel_id.decode()
        )
        tier_text = (
            tier_text if isinstance(tier_text, str)
            else tier_text.decode()
        )
        if tier_text.lstrip('-').isdigit():
            snapshot.tiers[channel_id] = int(tier_text)
    for tier in range(len(parse_channel_priority_queues(
        settings.channel_priority_queues,
    ))):
        key = f'{SCHEDULED_KEY_PREFIX}{tier}'
        async for member, score in redis.zscan_iter(
            key, count=SCAN_COUNT,
        ):
            member = member if isinstance(member, str) else member.decode()
            snapshot.zsets.setdefault(member, {})[tier] = float(score)
    return snapshot


async def send_import(
    server: Any, rows: list[dict[str, Any]], *, batch_size: int = 1000,
) -> Any:
    '''``IMPORT.BEGIN``, batched ``IMPORT.BATCH`` and ``IMPORT.END``.'''
    await server.execute_command('CHANNEL.IMPORT.BEGIN')
    for start in range(0, len(rows), batch_size):
        chunk: list[dict[str, Any]] = rows[start:start + batch_size]
        await server.execute_command(
            'CHANNEL.IMPORT.BATCH',
            *(json.dumps(row, sort_keys=True) for row in chunk),
        )
    return await server.execute_command('CHANNEL.IMPORT.END')


async def export(
    settings: ChannelScrapeQueueSettings,
    *,
    redis: Any,
    server: Any,
    dry_run: bool = False,
    batch_size: int = 1000,
    now: int | None = None,
) -> dict[str, Any]:
    '''Build the rows, send them unless *dry_run*, return the report.'''
    snapshot: StateSnapshot = await collect_state(redis, settings)
    tiers = parse_channel_priority_queues(
        settings.channel_priority_queues,
    )
    intervals: list[int] = [
        tier.interval_seconds for tier in tiers
    ]
    cutoffs: list[int] = [tier.min_subscribers for tier in tiers]
    stamp: int = int(time.time()) if now is None else now
    members: list[str] = sorted(
        set(snapshot.meta) | set(snapshot.parked) | set(snapshot.zsets),
    )
    counts: Counter[str] = Counter()
    expected: Counter[str] = Counter()
    breakdown: dict[int, dict[str, int]] = {}
    quarantine: list[str] = []
    partitions: Counter[int] = Counter()
    rows: list[dict[str, Any]] = []
    privacy: list[dict[str, Any]] = []
    for member in members:
        channel_id: str = member[2:] if member.startswith('i:') else member
        row, conflicts = build_row(
            member,
            snapshot.meta.get(member, {}),
            snapshot.parked.get(member, {}),
            snapshot.tiers.get(channel_id),
            snapshot.zsets.get(member, {}),
            intervals,
            stamp,
            tier_cutoffs=cutoffs,
        )
        counts.update(conflicts)
        if row is None:
            if 'bad_id' in conflicts:
                quarantine.append(member)
                counts['quarantined'] += 1
            continue
        validate_row(row)
        rows.append(row)
        counts['total'] += 1
        counts[f'state:{row["state"]}'] += 1
        expected[f'state:{row["state"]}'] += 1
        if row['state'] == ChannelState.SCHEDULED.value and (
            row['due'] is not None
        ):
            tier: int = int(row['tier'])
            expected[f'tier:{tier}'] += 1
            bucket = breakdown.setdefault(tier, {
                'in_zset': 0, 'no_zset': 0, 'zset_only': 0,
            })
            if 'zset_only' in conflicts:
                bucket['zset_only'] += 1
            elif 'scheduled_without_zset' in conflicts:
                bucket['no_zset'] += 1
            else:
                bucket['in_zset'] += 1
        if row['state'] not in (
            ChannelState.SCHEDULED.value,
            ChannelState.PENDING_RESOLUTION.value,
        ):
            parked_counts: dict[str, int] = {
                name: int(value)
                for name, value in row['fields'].items()
                if name.startswith('parked_')
            }
            if parked_counts:
                privacy.append({
                    'id': row['id'],
                    'meta_subscriber_count': row['fields'].get(
                        'subscriber_count',
                    ),
                    'meta_view_count': row['fields'].get('view_count'),
                    'parked_subscriber_count': parked_counts.get(
                        'parked_subscriber_count',
                    ),
                    'parked_view_count': parked_counts.get(
                        'parked_view_count',
                    ),
                    'topic': row['fields'].get('topic'),
                })
        partitions[partition_for(str(row['id']))] += 1
    report: dict[str, Any] = {
        'rows': len(rows),
        'counts': dict(sorted(counts.items())),
        'expected': {
            'rows': len(rows),
            **dict(sorted(expected.items())),
        },
        'tier_breakdown': {
            str(tier): bucket
            for tier, bucket in sorted(breakdown.items())
        },
        'quarantine': quarantine,
        'partitions': {
            str(part): count for part, count in sorted(partitions.items())
        },
        'field_sample': rows[:: max(1, len(rows) // 10_000)][:10_000],
        'privacy_sample': privacy[:10_000],
        'dry_run': dry_run,
    }
    if not dry_run and rows:
        reply: Any = await send_import(
            server, rows, batch_size=batch_size,
        )
        report['server'] = (
            reply if isinstance(reply, dict) else repr(reply)
        )
    return report


def _print_summary(report: dict[str, Any]) -> None:
    print(f"rows: {report['rows']}")
    for name, count in report['counts'].items():
        print(f'  {name}: {count}')
    if report['quarantine']:
        print(f"quarantined: {', '.join(report['quarantine'])}")
    if 'server' in report:
        print(f"import reply: {report['server']}")


def main() -> int:
    settings: ExportSettings = ExportSettings()
    if not settings.redis_dsn or not settings.channel_server_dsn:
        print(
            '--redis-dsn and --channel-server-dsn are required',
            file=sys.stderr,
        )
        return 2
    queue_settings: ChannelScrapeQueueSettings = (
        ChannelScrapeQueueSettings()
    )
    redis = redis_from_url(
        settings.redis_dsn, component='youtube-channel-export',
        decode_responses=True,
    )
    server = redis_from_url(
        settings.channel_server_dsn, component='youtube-channel-state',
        decode_responses=True, connect_retry=False,
    )

    async def run() -> dict[str, Any]:
        try:
            return await export(
                queue_settings, redis=redis, server=server,
                dry_run=settings.dry_run,
                batch_size=settings.batch_size,
            )
        finally:
            await redis.aclose()
            await server.aclose()

    report: dict[str, Any] = asyncio.run(run())
    if settings.report is not None:
        settings.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + '\n',
            encoding='utf-8',
        )
    _print_summary(report)
    return 0


if __name__ == '__main__':
    sys.exit(main())
