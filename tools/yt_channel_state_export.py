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
import contextlib
import json
import sys
import time
from collections import Counter
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from scrape_exchange.env_files import ENV_FILES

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
#: The server's ``Source`` codes (``record.rs``). An open-ended label
#: is stored as ``other``; the raw label stays in the ``source`` blob
#: and the read view returns it back.
SOURCE_CODES: frozenset[str] = frozenset({
    'unknown', 'cli', 'migration', 'rss', 'rss_backfill', 'rss_discover',
    'reconcile', 'channel', 'priority_directory', 'discovered_popular',
    'discovered_link', 'channel_redirect', 'other',
})
#: The server's ``ForceSource`` codes (``record.rs``). Labels written
#: by repair tools (``banner_repair``) have no record code; they are
#: imported as ``unknown``, the same code the ``FORCE`` command uses
#: for a label it does not know.
FORCE_SOURCE_CODES: frozenset[str] = frozenset({
    'unknown', 'cli', 'missing_subscriber_count',
    'scrape_upload_corrupt_channel_file',
})
#: The server's ``ForceMode`` codes (``record.rs``).
FORCE_MODE_CODES: frozenset[str] = frozenset({
    'default', 'full', 'metadata',
})
#: Per-blob byte caps (``blobs.rs``). ``listing_resume`` is rejected
#: when it is over its cap (a truncated continuation token is worse
#: than none: the design drops it and logs); every other blob is
#: truncated, so the export sends exactly what the server stores and
#: the verify sample compares equal.
BLOB_CAPS: dict[str, int] = {
    'listing_resume': 1024 * 1024, 'channel_title': 256, 'name': 256,
    'handle': 128, 'channel_handle': 128, 'redirected_to': 24,
    'moved_to': 24, 'note': 512, 'last_error': 512,
    'last_partial_error': 512, 'source': 256,
}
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
#: End states, in a stable order; their hashes hold the parked records.
TERMINAL_STATES: tuple[str, ...] = tuple(
    sorted(state.value for state in ChannelState.terminal_states())
)
#: Rows kept for the verify tool's field and privacy samples.
SAMPLE_ROWS: int = 10_000


class ChannelIdError(ValueError):
    '''A member's channel ID does not decode round trip.'''


class ExportSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix='CHANNEL_EXPORT_', env_file=ENV_FILES, extra='ignore',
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


#: Fields the record stores as u32 epoch seconds (0 = absent). A meta
#: value may be a float string; the server truncates it, so send the
#: truncation rather than let the report and the record disagree.
WIRE_TIMESTAMP_FIELDS: frozenset[str] = frozenset({
    'created_at', 'next_full_scrape', 'last_attempt_at', 'force_requested_at',
    'last_subscriber_count_missing_at', 'last_not_found_at', 'next_retry_at',
    'reconciled_at', 'ts', 'video_ids_enumerated_at', 'checked_at',
})
#: Fields the record stores as a one-bit flag: any value means set.
WIRE_FLAG_FIELDS: frozenset[str] = frozenset({
    'subscriber_count_not_public', 'topic',
})


def wire_value(name: str, text: str | None) -> str | None:
    '''The value as the record will hold it.

    The report's field sample is compared against what the server
    answers, so the row recorded there has to be the row that was
    sent: epoch seconds truncated to an integer, one-bit flags as
    ``1``, nothing for a cleared flag.
    '''
    if text is None:
        return None
    if name == 'force_source' and text == 'unknown':
        # ``unknown`` is the record's default and reads back as absent.
        return None
    if name in WIRE_TIMESTAMP_FIELDS:
        try:
            return str(int(float(text)))
        except ValueError:
            return text
    if name in WIRE_FLAG_FIELDS:
        return None if text.strip() in ('', '0') else '1'
    return text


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
        text: str | None = wire_value(name, _text(value))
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
            text = wire_value(target, _text(value))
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


def _normalise_enums(
    fields: dict[str, str], blobs: dict[str, str], conflicts: list[str],
) -> None:
    '''Send only codes the server stores.

    ``source`` is a record code plus, for an open-ended label, the
    label itself in the blob: a script or a repair tool may write a
    label this code base has never seen, and the import would fail on
    it otherwise. ``force_source`` and ``force_rescrape_mode`` have no
    blob slot, so an unknown label is imported as the catch-all code
    and counted, as the ``FORCE`` command does.
    '''
    label: str | None = blobs.get('source')
    if label is not None:
        if label in SOURCE_CODES:
            fields['source'] = label
            del blobs['source']
        else:
            fields['source'] = 'other'
            conflicts.append('source_other')
    source: str | None = fields.get('force_source')
    if source is not None and source not in FORCE_SOURCE_CODES:
        fields['force_source'] = 'unknown'
        conflicts.append('force_source_unknown')
    if fields.get('force_source') == 'unknown':
        # ``unknown`` is the record's default and reads back as absent,
        # so sending it would put a key in the report the server omits.
        del fields['force_source']
    mode: str | None = fields.get('force_rescrape_mode')
    if mode is not None and mode not in FORCE_MODE_CODES:
        fields['force_rescrape_mode'] = 'default'
        conflicts.append('force_mode_unknown')


def _truncate_utf8(value: str, cap: int) -> str:
    '''*value* cut to at most *cap* bytes on a character boundary.'''
    raw: bytes = value.encode('utf-8')
    if len(raw) <= cap:
        return value
    return raw[:cap].decode('utf-8', 'ignore')


def _fit_blobs(blobs: dict[str, str], conflicts: list[str]) -> None:
    '''Drop or truncate blob values the server would reject.

    The server rejects an oversized ``listing_resume`` (a truncated
    continuation token would silently skip or repeat pages) and
    truncates the free-text blobs. Doing both here keeps the import
    alive and keeps the report equal to what the server stores.
    '''
    for name in list(blobs):
        cap: int = BLOB_CAPS[name]
        if len(blobs[name].encode('utf-8')) <= cap:
            continue
        if name == 'listing_resume':
            del blobs[name]
            conflicts.append('listing_resume_too_large')
        else:
            blobs[name] = _truncate_utf8(blobs[name], cap)
            conflicts.append('blob_truncated')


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
    _normalise_enums(fields, blobs, conflicts)
    _fit_blobs(blobs, conflicts)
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
class Batch:
    '''One streamed batch: rows with the conflict classes they hit.'''

    rows: list[dict[str, Any]] = field(default_factory=list)
    conflicts: dict[str, list[str]] = field(default_factory=dict)


def _text_or(value: Any) -> str:
    return value if isinstance(value, str) else str(value)


async def _scan_keys(redis: Any, match: str) -> AsyncIterator[str]:
    async for key in redis.scan_iter(match=match, count=SCAN_COUNT):
        yield key if isinstance(key, str) else key.decode()


async def _parked_blocks(
    redis: Any, ids: Sequence[str],
) -> list[list[Any]]:
    '''For each end state, the raw record of each ID (``None`` if
    absent), one pipeline.'''
    pipe: Any = redis.pipeline(transaction=False)
    for state in TERMINAL_STATES:
        pipe.hmget(
            f'youtube:channel:{state}',
            [f'i:{channel_id}' for channel_id in ids],
        )
    return [list(block or []) for block in await pipe.execute()]


MAX_SCHEDULED_INDEX = 20_000_000


async def _zset_scores(
    redis: Any, ids: Sequence[str], tier_count: int,
) -> list[dict[int, float]]:
    '''The scheduled score of each ID in each tier, one pipeline per
    tier; the fallback when the schedule index is too large to hold.'''
    scores: list[dict[int, float]] = [{} for _ in ids]
    for tier in range(tier_count):
        pipe: Any = redis.pipeline(transaction=False)
        for channel_id in ids:
            pipe.zscore(f'{SCHEDULED_KEY_PREFIX}{tier}', f'i:{channel_id}')
        for index, score in enumerate(await pipe.execute()):
            if score is not None:
                scores[index][tier] = float(score)
    return scores


async def _exists_meta(redis: Any, ids: Sequence[str]) -> list[bool]:
    pipe: Any = redis.pipeline(transaction=False)
    for channel_id in ids:
        pipe.exists(f'{META_KEY_PREFIX}i:{channel_id}')
    return [bool(value) for value in await pipe.execute()]


async def _scheduled_index(
    redis: Any, tier_count: int,
) -> dict[str, tuple[int, float]] | None:
    '''Every scheduled member with its tier and score, or ``None`` when
    there are too many to hold.

    The zsets are far smaller than the meta hashes: hundreds of
    thousands of members against tens of millions of rows. One scan of
    them replaces five point lookups per row, which is what makes the
    export slow enough to miss the cutover window.
    '''
    index: dict[str, tuple[int, float]] = {}
    for tier in range(tier_count):
        async for member, score in redis.zscan_iter(
            f'{SCHEDULED_KEY_PREFIX}{tier}', count=SCAN_COUNT,
        ):
            index[_text_or(member)] = (tier, float(score))
            if len(index) > MAX_SCHEDULED_INDEX:
                return None
    return index


def _zsets_of(
    ids: Sequence[str], scheduled: dict[str, tuple[int, float]],
) -> list[dict[int, float]]:
    zsets: list[dict[int, float]] = []
    for channel_id in ids:
        entry: tuple[int, float] | None = scheduled.get(f'i:{channel_id}')
        zsets.append({entry[0]: entry[1]} if entry is not None else {})
    return zsets


async def _meta_batch(
    redis: Any, ids: Sequence[str], tier_count: int,
    scheduled: dict[str, tuple[int, float]] | None,
    now: int, tier_intervals: Sequence[int], tier_cutoffs: Sequence[int],
) -> Batch:
    '''Rows for IDs whose meta hash exists.'''
    pipe: Any = redis.pipeline(transaction=False)
    for channel_id in ids:
        pipe.hgetall(f'{META_KEY_PREFIX}i:{channel_id}')
    metas: list[dict[str, str]] = [
        {_text_or(key): _text_or(value) for key, value in (meta or {}).items()}
        for meta in await pipe.execute()
    ]
    tier_values: list[Any] = await _tier_hash(redis, ids)
    parked_blocks: list[list[Any]] = await _parked_blocks(redis, ids)
    zsets: list[dict[int, float]] = (
        await _zset_scores(redis, ids, tier_count)
        if scheduled is None else _zsets_of(ids, scheduled)
    )
    return _build_batch(
        ids, metas, tier_values, parked_blocks, zsets,
        now=now, tier_intervals=tier_intervals, tier_cutoffs=tier_cutoffs,
    )


async def _meta_pass(
    redis: Any, tier_count: int, batch_size: int,
    scheduled: dict[str, tuple[int, float]] | None,
    now: int, tier_intervals: Sequence[int], tier_cutoffs: Sequence[int],
) -> AsyncIterator[Batch]:
    ids: list[str] = []
    async for key in _scan_keys(redis, f'{META_KEY_PREFIX}i:*'):
        ids.append(key.rsplit(':', 1)[-1])
        if len(ids) >= batch_size:
            yield await _meta_batch(
                redis, ids, tier_count, scheduled,
                now, tier_intervals, tier_cutoffs,
            )
            ids = []
    if ids:
        yield await _meta_batch(
            redis, ids, tier_count, scheduled,
            now, tier_intervals, tier_cutoffs,
        )


async def _tier_hash(
    redis: Any, ids: Sequence[str],
) -> list[int | None]:
    '''The tier map value of each ID, ``None`` when it has none.'''
    values: list[Any] = list(await redis.hmget(TIERS_KEY, list(ids)) or [])
    tiers: list[int | None] = []
    for index in range(len(ids)):
        text: Any = values[index] if index < len(values) else None
        if isinstance(text, str) and text.lstrip('-').isdigit():
            tiers.append(int(text))
        else:
            tiers.append(None)
    return tiers


def _parked_map(
    parked_blocks: list[list[Any]], index: int,
) -> dict[str, str]:
    parked: dict[str, str] = {}
    for position, state in enumerate(TERMINAL_STATES):
        block: list[Any] = parked_blocks[position]
        if index < len(block) and block[index] is not None:
            parked[state] = _text_or(block[index])
    return parked


async def _zset_pass(
    redis: Any, tier_count: int, batch_size: int,
    scheduled: dict[str, tuple[int, float]] | None,
    now: int, tier_intervals: Sequence[int], tier_cutoffs: Sequence[int],
) -> AsyncIterator[Batch]:
    '''Rows for scheduled zset members with no meta hash.

    A channel can be in a zset and an end-state hash with no meta hash;
    its parked records are merged in like the meta pass merges them. A
    channel in more than one zset is emitted by its lowest tier only.
    '''
    for tier in range(tier_count):
        ids: list[str] = []
        async for member, _score in redis.zscan_iter(
            f'{SCHEDULED_KEY_PREFIX}{tier}', count=SCAN_COUNT,
        ):
            text: str = _text_or(member)
            if text.startswith('i:'):
                ids.append(text[2:])
            if len(ids) >= batch_size:
                yield await _zset_batch(
                    redis, ids, tier, tier_count, scheduled,
                    now, tier_intervals, tier_cutoffs,
                )
                ids = []
        if ids:
            yield await _zset_batch(
                redis, ids, tier, tier_count, scheduled,
                now, tier_intervals, tier_cutoffs,
            )


async def _zset_batch(
    redis: Any, ids: Sequence[str], tier: int, tier_count: int,
    scheduled: dict[str, tuple[int, float]] | None,
    now: int, tier_intervals: Sequence[int], tier_cutoffs: Sequence[int],
) -> Batch:
    has_meta: list[bool] = await _exists_meta(redis, ids)
    zsets: list[dict[int, float]] = (
        await _zset_scores(redis, ids, tier_count)
        if scheduled is None else _zsets_of(ids, scheduled)
    )
    parked_blocks: list[list[Any]] = await _parked_blocks(redis, ids)
    tiers: list[int | None] = await _tier_hash(redis, ids)
    keep: list[int] = [
        index for index, channel_id in enumerate(ids)
        if not has_meta[index]
        and min(zsets[index], default=tier) == tier
    ]
    return _build_batch(
        [ids[index] for index in keep],
        [{} for _ in keep],
        [tiers[index] for index in keep],
        [
            [block[index] for index in keep]
            for block in parked_blocks
        ],
        [zsets[index] for index in keep],
        now=now, tier_intervals=tier_intervals, tier_cutoffs=tier_cutoffs,
    )


async def _terminal_pass(
    redis: Any, tier_count: int, batch_size: int,
    scheduled: dict[str, tuple[int, float]] | None,
    now: int, tier_intervals: Sequence[int], tier_cutoffs: Sequence[int],
) -> AsyncIterator[Batch]:
    '''Rows for end-state hash members with no meta hash and no
    scheduled entry, emitted once at their lowest end state.

    Handle members (`h:`) live in the same hashes in production; they
    are not channel IDs and are skipped, like the zset pass skips them.
    '''
    for state in TERMINAL_STATES:
        members: list[str] = []
        async for member, _raw in redis.hscan_iter(
            f'youtube:channel:{state}', count=SCAN_COUNT,
        ):
            text: str = _text_or(member)
            if not text.startswith('i:'):
                continue
            members.append(text[2:])
            if len(members) >= batch_size:
                yield await _terminal_batch(
                    redis, state, members, tier_count, scheduled,
                    now, tier_intervals, tier_cutoffs,
                )
                members = []
        if members:
            yield await _terminal_batch(
                redis, state, members, tier_count, scheduled,
                now, tier_intervals, tier_cutoffs,
            )


async def _terminal_batch(
    redis: Any, state: str, members: list[str], tier_count: int,
    scheduled: dict[str, tuple[int, float]] | None,
    now: int, tier_intervals: Sequence[int], tier_cutoffs: Sequence[int],
) -> Batch:
    has_meta: list[bool] = [False for _ in members]
    if scheduled is None:
        zsets: list[dict[int, float]] = await _zset_scores(
            redis, members, tier_count,
        )
        candidates: list[int] = list(range(len(members)))
    else:
        zsets = _zsets_of(members, scheduled)
        candidates = [
            index for index, channel_id in enumerate(members)
            if f'i:{channel_id}' not in scheduled
        ]
    if candidates:
        flags: list[bool] = await _exists_meta(
            redis, [members[index] for index in candidates],
        )
        for position, index in enumerate(candidates):
            has_meta[index] = flags[position]
    parked_blocks: list[list[Any]] = await _parked_blocks(redis, members)
    tiers: list[int | None] = await _tier_hash(redis, members)
    keep: list[int] = []
    for index, _channel_id in enumerate(members):
        if has_meta[index] or zsets[index]:
            continue
        # A channel parked in two hashes is one channel: emit it at the
        # lowest end state and merge every parked record into the row.
        if min(_parked_map(parked_blocks, index)) != state:
            continue
        keep.append(index)
    return _build_batch(
        [members[index] for index in keep],
        [{} for _ in keep],
        [tiers[index] for index in keep],
        [
            [block[index] for index in keep]
            for block in parked_blocks
        ],
        [{} for _ in keep],
        now=now, tier_intervals=tier_intervals, tier_cutoffs=tier_cutoffs,
    )


def _build_batch(
    ids: Sequence[str],
    metas: list[dict[str, str]],
    tier_values: list[Any],
    parked_blocks: list[list[Any]],
    zsets: list[dict[int, float]],
    *,
    now: int = 0,
    tier_intervals: Sequence[int] | None = None,
    tier_cutoffs: Sequence[int] | None = None,
) -> Batch:
    '''Rows for a batch whose meta, tier, parked and zset data is
    already gathered.'''
    batch: Batch = Batch()
    for index, channel_id in enumerate(ids):
        parked: dict[str, str] = _parked_map(parked_blocks, index)
        tier_text: Any = (
            tier_values[index] if index < len(tier_values) else None
        )
        tier_hash: int | None = None
        if isinstance(tier_text, str) and tier_text.lstrip('-').isdigit():
            tier_hash = int(tier_text)
        elif isinstance(tier_text, int):
            tier_hash = tier_text
        if (
            tier_hash is not None and tier_intervals
            and tier_hash >= len(tier_intervals)
        ):
            # A channel in a tier this run does not know about has no
            # interval, so it would be imported scheduled with no due
            # and never be scraped again. That is a configuration
            # mismatch, not data: the scrapers' CHANNEL_PRIORITY_QUEUES
            # is what the tiers hash is keyed by.
            raise ValueError(
                f'{channel_id} is in tier {tier_hash} but this run has '
                f'{len(tier_intervals)} tiers; export with the same '
                'CHANNEL_PRIORITY_QUEUES the scrapers use',
            )
        row, conflicts = build_row(
            f'i:{channel_id}', metas[index], parked, tier_hash,
            zsets[index], list(tier_intervals or []), now,
            tier_cutoffs=tier_cutoffs,
        )
        if row is None:
            batch.conflicts[channel_id] = conflicts
            continue
        batch.rows.append(row)
        batch.conflicts[channel_id] = conflicts
    return batch


@dataclass
class Tally:
    '''The report counters, kept while the rows stream away.'''

    counts: Counter[str] = field(default_factory=Counter)
    expected: Counter[str] = field(default_factory=Counter)
    breakdown: dict[int, dict[str, int]] = field(default_factory=dict)
    partitions: Counter[int] = field(default_factory=Counter)
    quarantine: list[str] = field(default_factory=list)
    rows: int = 0
    field_sample: list[dict[str, Any]] = field(default_factory=list)
    privacy_sample: list[dict[str, Any]] = field(default_factory=list)

    def add(self, batch: Batch) -> None:
        for channel_id, conflicts in batch.conflicts.items():
            self.counts.update(conflicts)
            if 'bad_id' in conflicts:
                self.quarantine.append(f'i:{channel_id}')
                self.counts['quarantined'] += 1
        for row in batch.rows:
            validate_row(row)
            channel_id: str = str(row['id'])
            conflicts: list[str] = batch.conflicts.get(channel_id, [])
            self.rows += 1
            self.counts['total'] += 1
            self.counts[f'state:{row["state"]}'] += 1
            self.expected[f'state:{row["state"]}'] += 1
            if row['state'] == ChannelState.SCHEDULED.value and (
                row['due'] is not None
            ):
                tier: int = int(row['tier'])
                self.expected[f'tier:{tier}'] += 1
                bucket: dict[str, int] = self.breakdown.setdefault(tier, {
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
                self._privacy(row)
            if len(self.field_sample) < SAMPLE_ROWS:
                self.field_sample.append(row)
            self.partitions[partition_for(channel_id)] += 1

    def _privacy(self, row: dict[str, Any]) -> None:
        parked_counts: dict[str, int] = {
            name: int(value)
            for name, value in row['fields'].items()
            if name.startswith('parked_')
        }
        if parked_counts and len(self.privacy_sample) < SAMPLE_ROWS:
            self.privacy_sample.append({
                'id': row['id'],
                'meta_subscriber_count': row['fields'].get('subscriber_count'),
                'meta_view_count': row['fields'].get('view_count'),
                'parked_subscriber_count': parked_counts.get(
                    'parked_subscriber_count',
                ),
                'parked_view_count': parked_counts.get('parked_view_count'),
                'topic': row['fields'].get('topic'),
            })

    def report(self, dry_run: bool) -> dict[str, Any]:
        return {
            'rows': self.rows,
            'counts': dict(sorted(self.counts.items())),
            'expected': {
                'rows': self.rows,
                **dict(sorted(self.expected.items())),
            },
            'tier_breakdown': {
                str(tier): bucket
                for tier, bucket in sorted(self.breakdown.items())
            },
            'quarantine': self.quarantine,
            'partitions': {
                str(part): count
                for part, count in sorted(self.partitions.items())
            },
            'field_sample': self.field_sample,
            'privacy_sample': self.privacy_sample,
            'dry_run': dry_run,
        }


async def _batches(
    redis: Any, tier_count: int, batch_size: int,
    scheduled: dict[str, tuple[int, float]] | None,
    tier_intervals: Sequence[int], tier_cutoffs: Sequence[int],
    now: int,
) -> AsyncIterator[Batch]:
    async for batch in _meta_pass(
        redis, tier_count, batch_size, scheduled,
        now, tier_intervals, tier_cutoffs,
    ):
        yield batch
    async for batch in _zset_pass(
        redis, tier_count, batch_size, scheduled,
        now, tier_intervals, tier_cutoffs,
    ):
        yield batch
    async for batch in _terminal_pass(
        redis, tier_count, batch_size, scheduled,
        now, tier_intervals, tier_cutoffs,
    ):
        yield batch


async def export(
    settings: ChannelScrapeQueueSettings,
    *,
    redis: Any,
    server: Any,
    dry_run: bool = False,
    batch_size: int = 1000,
    now: int | None = None,
    on_tally: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    '''Stream the rows into the server, unless *dry_run*, and report.

    Each batch is sent as it is built, so peak memory is one batch plus
    the counters and samples, not the whole store.

    *on_tally* is handed the report before ``CHANNEL.IMPORT.END`` is
    sent. The tally is the only baseline the verify tool has, and END
    commits the import, so a crash after END must not be able to leave
    a committed store with no report: callers that persist the report
    do it from here, not from the return value.
    '''
    tiers: list[Any] = parse_channel_priority_queues(
        settings.channel_priority_queues,
    )
    intervals: list[int] = [tier.interval_seconds for tier in tiers]
    cutoffs: list[int] = [tier.min_subscribers for tier in tiers]
    stamp: int = int(time.time()) if now is None else now
    tally: Tally = Tally()
    reply: Any = None
    if not dry_run:
        await server.execute_command('CHANNEL.IMPORT.BEGIN')
    try:
        scheduled: dict[str, tuple[int, float]] | None = (
            await _scheduled_index(redis, len(tiers))
        )
        async for batch in _batches(
            redis, len(tiers), batch_size, scheduled,
            intervals, cutoffs, stamp,
        ):
            tally.add(batch)
            if not dry_run and batch.rows:
                await server.execute_command(
                    'CHANNEL.IMPORT.BATCH',
                    *(json.dumps(row, sort_keys=True) for row in batch.rows),
                )
        report: dict[str, Any] = tally.report(dry_run)
        if on_tally is not None:
            on_tally(report)
        if not dry_run:
            reply = await server.execute_command('CHANNEL.IMPORT.END')
    except BaseException:
        # The spool is only useful to the run that wrote it, and a run
        # that died would otherwise hold the server in "import in
        # progress" until it is restarted.
        if not dry_run:
            with contextlib.suppress(Exception):
                await server.execute_command('CHANNEL.IMPORT.ABORT')
        raise
    report = tally.report(dry_run)
    if reply is not None:
        report['server'] = reply if isinstance(reply, dict) else repr(reply)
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
    redis: Any = redis_from_url(
        settings.redis_dsn, component='youtube-channel-export',
        decode_responses=True,
    )
    server: Any = redis_from_url(
        settings.channel_server_dsn, component='youtube-channel-state',
        decode_responses=True, connect_retry=False,
    )

    def write_report(report: dict[str, Any]) -> None:
        '''Persist *report*, if a path was given. Called twice: once
        before END commits the import, once after it answers.'''
        if settings.report is None:
            return
        settings.report.write_text(
            json.dumps(report, indent=2, sort_keys=True) + '\n',
            encoding='utf-8',
        )

    async def run() -> dict[str, Any]:
        try:
            return await export(
                queue_settings, redis=redis, server=server,
                dry_run=settings.dry_run,
                batch_size=settings.batch_size,
                on_tally=write_report,
            )
        finally:
            await redis.aclose()
            await server.aclose()

    report: dict[str, Any] = asyncio.run(run())
    write_report(report)
    _print_summary(report)
    return 0


if __name__ == '__main__':
    sys.exit(main())
