#!/usr/bin/env python3
'''Operator CLI for the channel scrape queue.

Backs every subcommand with the ChannelScrapeQueue
interface. See ADR 0001 and
docs/superpowers/specs/2026-05-18-channel-scrape-queue-design.md
for the full vocabulary.
'''

import asyncio
import json
import json as json_mod
import os
import signal
import stat
import sys
import time
from pathlib import Path
from datetime import datetime, timezone
from typing import Awaitable, BinaryIO, Callable, Iterator, Self
from urllib.parse import quote
from argparse import (
    ArgumentParser, Namespace,
    _SubParsersAction, _MutuallyExclusiveGroup
)

import redis.asyncio as aioredis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import WatchError
from pydantic import (
    AliasChoices,
    Field,
    ValidationError,
    model_validator,
)
from pydantic_settings import (
    BaseSettings,
    SettingsConfigDict,
)
from httpx2 import Response

from scrape_exchange.channel_queue_reconcile import (
    ChannelQueueAuditor,
    ChannelQueueRepairer,
    DriftClassReport,
    REPAIR_MODES,
    RepairOptions,
    ReconcileReport,
    publish_reconcile_metrics,
    record_reconcile_error,
)
from scrape_exchange.channel_import_checkpoint import (
    CheckpointError,
    CheckpointSaveError,
    CheckpointState,
    CheckpointStore,
    FileIdentity,
    backend_digest,
    file_identity,
    new_state,
    validate_resume,
)
from scrape_exchange.channel_import_reader import (
    DEFAULT_MAX_LINE_BYTES,
)
from scrape_exchange.channel_import_runner import (
    ImportOptions,
    ImportResult,
    StopFlag,
    run_id_import,
)
from scrape_exchange.channel_import_stage import StagePolicy
from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueue,
    ChannelScrapeQueueSettings,
    ChannelState,
    KEY_PREFIX,
    KnownScope,
    RedisChannelScrapeQueue,
    channel_queue_from_settings,
)
from scrape_exchange.creator_queue import (
    TierConfig,
    parse_priority_queues,
    tier_for_subscriber_count,
)
from scrape_exchange.env_files import ENV_FILES
from scrape_exchange.exchange_client import ExchangeClient
from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.metrics_server import start_metrics_server
from scrape_exchange.redis_client import (
    redis_from_url,
    redis_slowdown_settings,
)
from scrape_exchange.youtube.channel_identity import (
    ChannelIdentityStore,
    is_valid_channel_handle,
)
from scrape_exchange.youtube.channel_record import (
    LocalChannelRecord,
    iter_local_channel_records,
)
from scrape_exchange.youtube.privacy import is_topic_channel_title

from scrape_exchange.youtube.youtube_channel import (
    YouTubeChannel,
)


_Handler = Callable[
    [Namespace, ChannelScrapeQueue, aioredis.Redis],
    Awaitable[int],
]

#: Subcommands that call public methods only the Redis queue has.
_REDIS_ONLY_COMMANDS: frozenset[str] = frozenset({
    'backfill-rss', 'export', 'export-rss', 'retier',
})


class YtChannelQueueSettings(BaseSettings):
    # Standalone settings — the CLI tool is
    # importable on its own and does not pull in
    # scraper-level config (proxies, etc.).
    model_config = SettingsConfigDict(
        env_file=ENV_FILES,
        env_file_encoding='utf-8',
        extra='ignore',
    )

    redis_dsn: str = Field(
        default='redis://localhost:6379/0',
    )
    channel_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'YOUTUBE_CHANNEL_DATA_DIR',
            'YOUTUBE_CHANNELS_DATA_DIR',
            'channel_data_directory',
        ),
    )
    exchange_url: str = Field(
        default='https://scrape.exchange',
        validation_alias=AliasChoices(
            'EXCHANGE_URL',
            'exchange_url',
        ),
    )
    api_key_id: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'API_KEY_ID',
            'api_key_id',
        ),
    )
    api_key_secret: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'API_KEY_SECRET',
            'api_key_secret',
        ),
    )
    rss_priority_queues: str = Field(
        default='1:10000000,4:1000000,12:100000,24:10000,48:0',
        validation_alias=AliasChoices(
            'RSS_PRIORITY_QUEUES',
            'rss_priority_queues',
        ),
        description=(
            'RSS queue tier spec used only to discover queue '
            'keys and the second-to-last default RSS repair tier.'
        ),
    )


class ChannelImportSettings(BaseSettings):
    '''Channel import options from flags and CHANNEL_IMPORT_* env.'''

    model_config = SettingsConfigDict(
        env_prefix='CHANNEL_IMPORT_', extra='ignore',
    )

    file: str | None = None
    ids_only: bool = False
    known_scope: KnownScope = 'queue'
    checkpoint: str | None = None
    resume: bool = False
    batch_records: int = Field(1000, ge=1, le=5000)
    batch_bytes: int = Field(
        1_048_576, ge=1, le=4_194_304,
    )
    attempt_timeout_seconds: float = Field(30.0, gt=0)
    retry_window_seconds: float = Field(
        default_factory=lambda: (
            redis_slowdown_settings().max_wait_seconds
        ),
        gt=0,
    )
    progress_interval_seconds: float = Field(5.0, gt=0)

    @model_validator(mode='after')
    def _check_combinations(self) -> Self:
        '''Reject option combinations the runner cannot honour.'''
        if self.known_scope == 'inventories' and not self.ids_only:
            raise ValueError(
                '--known-scope inventories requires --ids-only'
            )
        if self.file is not None and not self.ids_only:
            raise ValueError('--file requires --ids-only')
        if (self.checkpoint or self.resume) and not (
            self.file and self.ids_only
        ):
            raise ValueError(
                '--checkpoint and --resume require --file and '
                '--ids-only'
            )
        if self.resume and not self.checkpoint:
            raise ValueError('--resume requires --checkpoint')
        return self


def _normalise_key(key: str) -> str:
    '''Convert operator input into a prefixed
    queue member. Channel ids match
    ``^UC[A-Za-z0-9_-]{22}$``; anything else is
    treated as a handle and gets ``h:`` plus a
    canonical strip.'''
    stripped: str = (
        key.strip().removeprefix('@').strip()
    )
    if YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(stripped):
        return f'i:{stripped}'
    return f'h:{stripped}'


def _build_parser() -> ArgumentParser:
    p: ArgumentParser = ArgumentParser(prog='yt_channel_queue')

    sub: _SubParsersAction[ArgumentParser] = \
        p.add_subparsers(dest='command')
    sub.required = False
    c_count = sub.add_parser('count')
    c_count.add_argument('--tier', type=int)
    c_count.add_argument('--state')
    sub.add_parser('stats')
    c_show: ArgumentParser = sub.add_parser('show')
    c_show.add_argument('key')
    c_search = sub.add_parser('search')
    c_search.add_argument('pattern')
    c_search.add_argument(
        '--by',
        choices=['handle', 'channel_id', 'name'],
    )
    c_add: ArgumentParser = sub.add_parser(
        'add',
        help=(
            'Add one or more channels. KEY can be a UC… '
            'channel_id, a handle (with or without leading '
            '@), or "-" to read newline-separated entries '
            'from stdin. With no KEY arguments, stdin is '
            'read. Stdin lines may also be JSON with '
            '"channel_id" and/or "channel_handle" fields. '
            'Channels the queue already knows (in any state) are '
            'skipped, also with --priority; use "rescrape" to '
            'bring a known channel forward. With --ids-only, '
            'stream a file or stdin of one channel ID per line '
            'through the batched, resumable import.'
        ),
    )
    c_add.add_argument('keys', nargs='*')
    c_add.add_argument(
        '--priority', action='store_true',
    )
    c_add.add_argument('--source', default='cli')
    c_add.add_argument('--file', default=None)
    c_add.add_argument('--ids-only', action='store_true')
    c_add.add_argument(
        '--known-scope',
        choices=['queue', 'inventories'],
        default=None,
    )
    c_add.add_argument('--checkpoint', default=None)
    c_add.add_argument('--resume', action='store_true')
    c_remove: ArgumentParser = sub.add_parser('remove')
    c_remove.add_argument('keys', nargs='+')
    c_remove.add_argument('--note', default=None)
    c_rescrape = sub.add_parser('rescrape')
    c_rescrape.add_argument('keys', nargs='*')
    c_rescrape.add_argument(
        '--mode',
        choices=['default', 'full', 'metadata'],
        default='default',
        help=(
            'default: make due now and let the scraper choose; '
            'full: force video_ids; metadata: force without video_ids'
        ),
    )
    c_mark: ArgumentParser = sub.add_parser(
        'mark',
        help=(
            'Mark one channel, or pass --batch to mark '
            'multiple channel IDs/handles from args or stdin.'
        ),
    )
    c_mark.add_argument(
        'args',
        nargs='*',
        metavar='key state',
        help=(
            'default: KEY STATE. With --batch: STATE [KEY ...]. '
            'Batch KEY may be "-" for stdin; with no KEY, stdin '
            'is read.'
        ),
    )
    c_mark.add_argument(
        '--batch',
        action='store_true',
        help=(
            'read multiple channel_ids/channel_handles from '
            'command line or stdin'
        ),
    )
    c_mark.add_argument('--note', default=None)
    c_mark.add_argument(
        '--hard',
        action='store_true',
        help='for soft_unavailable, jump to hard',
    )
    c_unmark: ArgumentParser = sub.add_parser('unmark')
    c_unmark.add_argument('key')
    c_unmark.add_argument('--to', default=None)
    c_import = sub.add_parser(
        'import',
        help=(
            'Import channels from a JSON-lines file. Only '
            'channels the queue has never seen and that have no '
            'scraped file in YOUTUBE_CHANNEL_DATA_DIR are added; '
            'known ones, terminal included, are left alone '
            '(use "unmark" or "rescrape" for those).'
        ),
    )
    c_import.add_argument('file')
    mx: _MutuallyExclusiveGroup = c_import.add_mutually_exclusive_group()
    mx.add_argument(
        '--replace', action='store_true',
    )
    mx.add_argument(
        '--merge', action='store_true',
    )
    c_ingest: ArgumentParser = sub.add_parser('ingest-sentinels')
    c_ingest.add_argument('directory')
    c_backfill = sub.add_parser(
        'backfill-rss',
        help=(
            'One-shot backfill from rss:youtube:tiers into '
            'the subscriber-equivalent channel priority tier. '
            'Only channel IDs with no existing channel queue '
            'state are inserted; new entries are due immediately.'
        ),
    )
    c_backfill.add_argument(
        '--source', default='rss_backfill',
    )
    c_backfill.add_argument(
        '--batch-size', type=int, default=1000,
    )
    c_backfill.add_argument(
        '--limit', type=int, default=None,
        help='maximum number of RSS creator IDs to inspect',
    )
    c_backfill.add_argument(
        '--dry-run', action='store_true',
    )
    c_reconcile: ArgumentParser = sub.add_parser(
        'reconcile',
        help=(
            'Scan the channel scrape queue, channel '
            'metadata, and the RSS creator inventory for '
            'cross-system drift. By default this is read-only; '
            'pass --repair for Phase 2 safe repairs.'
        ),
    )
    c_reconcile.add_argument(
        '--dry-run',
        action='store_true',
        default=True,
    )
    c_reconcile.add_argument(
        '--json',
        action='store_true',
        default=False,
    )
    c_reconcile.add_argument(
        '--sample', type=int, default=5,
        help='Up to N example members per drift class',
    )
    c_reconcile.add_argument(
        '--batch-size', type=int, default=1000,
        help='Redis SCAN/pipeline batch size',
    )
    c_reconcile.add_argument(
        '--limit', type=int, default=None,
        help=(
            'Inspect at most N candidates per scan'
        ),
    )
    c_reconcile.add_argument(
        '--repair',
        choices=sorted(REPAIR_MODES),
        default=None,
        help=(
            'Apply one Phase 2 safe repair mode before '
            'emitting the reconciliation report.'
        ),
    )
    c_reconcile.add_argument(
        '--report',
        action='store_true',
        default=False,
        help=(
            'With --repair, also run the full read-only drift scan '
            'after repairing and print its report. Without it, a '
            'repair run only prints the repair counts: the scan '
            'walks every channel and takes much longer than most '
            'repairs.'
        ),
    )
    c_reconcile.add_argument(
        '--source',
        default='reconcile',
        help='Source label written to repaired channel/RSS meta',
    )
    c_reconcile.add_argument(
        '--due-now',
        action='store_true',
        default=False,
        help='Insert repaired queue entries with score 0',
    )
    c_reconcile.add_argument(
        '--max-repairs',
        type=int,
        default=None,
        help='Stop after applying at most N repairs',
    )
    c_reconcile.add_argument(
        '--default-channel-tier',
        type=int,
        default=None,
        help=(
            'Tier for missing channel queue entries. '
            'Defaults to the second-to-last channel tier.'
        ),
    )
    c_reconcile.add_argument(
        '--default-rss-tier',
        type=int,
        default=None,
        help=(
            'Tier for RSS auto-seed entries. Defaults to '
            'the second-to-last configured RSS tier.'
        ),
    )
    c_reconcile.add_argument(
        '--spread-window-seconds',
        type=int,
        default=86400,
        help=(
            'Deterministic scheduling spread for repaired '
            'entries when --due-now is not set.'
        ),
    )
    c_reconcile.add_argument(
        '--metrics-port',
        type=int,
        default=None,
        help=(
            'Expose reconcile Prometheus metrics on this port. '
            'Use with --watch for a long-running metrics process.'
        ),
    )
    c_reconcile.add_argument(
        '--watch',
        action='store_true',
        default=False,
        help=(
            'Run reconcile repeatedly, publishing metrics after '
            'each pass. Repairs are not allowed in watch mode.'
        ),
    )
    c_reconcile.add_argument(
        '--interval-seconds',
        type=float,
        default=1800.0,
        help='Delay between --watch reconcile passes.',
    )
    c_retier: ArgumentParser = sub.add_parser(
        'retier',
        help=(
            'Recompute channel and/or RSS queue tiers from current '
            'priority definitions and stored subscriber counts. '
            'Dry-run by default; pass --apply to move entries.'
        ),
    )
    c_retier.add_argument(
        '--queue',
        choices=['channel', 'rss', 'both'],
        default='both',
    )
    c_retier.add_argument(
        '--apply',
        action='store_true',
        default=False,
    )
    c_retier.add_argument(
        '--batch-size',
        type=int,
        default=1000,
        help='Redis SCAN batch size. Default 1000.',
    )
    c_retier.add_argument(
        '--limit',
        type=int,
        default=None,
        help='Inspect at most N unique channels.',
    )
    c_requeue_topic: ArgumentParser = sub.add_parser(
        'requeue-topic',
        help=(
            'Requeue the topic channels parked in the topic state into '
            'the topic tier and flag them topic=1. Dry-run by default; '
            'pass --apply to move them.'
        ),
    )
    c_requeue_topic.add_argument(
        '--apply',
        action='store_true',
        default=False,
    )
    c_requeue_topic.add_argument(
        '--limit',
        type=int,
        default=None,
        help='Inspect at most N parked topic channels.',
    )
    c_requeue_topic.add_argument(
        '--batch-size',
        type=int,
        default=1000,
        help='Redis SCAN batch size. Default 1000.',
    )
    c_export: ArgumentParser = sub.add_parser(
        'export',
        help=(
            'Stream channel-queue members for a given state as '
            'JSON Lines (one record per line). Each record '
            'contains the member id, all available meta fields, '
            'and — for scheduled / pending_resolution — '
            'the score and tier.'
        ),
    )
    c_export.add_argument(
        'state',
        help=(
            'Which queue to export. Accepts any ChannelState '
            "value (e.g. 'scheduled', 'pending_resolution', "
            "'not_found', 'unresolved', 'terminated', "
            "'removed', 'invalid_handle', "
            "'inconsistent_identity', 'soft_unavailable', "
            "'hard_unavailable', 'topic', 'no_videos', "
            "'low_subs', 'moved')."
        ),
    )
    c_export.add_argument(
        '--tier',
        type=int,
        default=None,
        help=(
            'Only meaningful for state=scheduled. Restrict to '
            'one tier index. Omit to export every scheduled '
            'tier merged.'
        ),
    )
    c_export.add_argument(
        '--output',
        default=None,
        help=(
            'Output file path. Default: stdout. Use "-" or '
            'omit for stdout.'
        ),
    )
    c_export.add_argument(
        '--batch-size',
        type=int,
        default=1000,
        help='Redis SCAN/pipeline batch size. Default 1000.',
    )
    c_export.add_argument(
        '--limit',
        type=int,
        default=None,
        help='Stop after emitting N records.',
    )
    c_export_rss: ArgumentParser = sub.add_parser(
        'export-rss',
        help=(
            'Stream RSS-side inventory (rss:youtube:* keys) '
            'as JSON Lines. Complementary to "export": these '
            'are not part of the channel scrape queue; they '
            'are the RSS scraper\'s own state.'
        ),
    )
    c_export_rss.add_argument(
        'kind',
        choices=['creators', 'suppressed', 'tiers', 'queue'],
        help=(
            'Which RSS-side structure to export. '
            "'creators' = active inventory hash. "
            "'suppressed' = suppression hash with JSON "
            "envelopes. 'tiers' = RSS polling tier per "
            "channel. 'queue' = per-tier polling zset "
            '(score = due_time).'
        ),
    )
    c_export_rss.add_argument(
        '--tier',
        type=int,
        default=None,
        help=(
            'Only meaningful for kind=queue. Restrict to '
            'one tier index. Omit to export every '
            'rss:youtube:queue:* key merged.'
        ),
    )
    c_export_rss.add_argument(
        '--output',
        default=None,
        help=(
            'Output file path. Default: stdout. Use "-" or '
            'omit for stdout.'
        ),
    )
    c_export_rss.add_argument(
        '--batch-size',
        type=int,
        default=1000,
        help='Redis SCAN/pipeline batch size. Default 1000.',
    )
    c_export_rss.add_argument(
        '--limit',
        type=int,
        default=None,
        help='Stop after emitting N records.',
    )
    return p


# Handler registry. Subcommands register themselves
# here via module-level mutation.
_HANDLERS: dict[str, _Handler] = {}


_EPOCH_DISPLAY_FIELDS: frozenset[str] = frozenset({
    'created_at',
    'last_attempt_at',
})


def _format_epoch_datetime(raw: str) -> str:
    '''Format a Redis epoch timestamp for operator output.

    Invalid values are returned unchanged so partially-written or
    legacy meta records remain inspectable.
    '''
    try:
        value: float = float(raw)
    except (TypeError, ValueError):
        return raw
    return datetime.fromtimestamp(
        value, tz=timezone.utc,
    ).strftime('%Y-%m-%d %H:%M:%S UTC')


def _format_meta_for_output(
    meta: dict[str, str],
) -> dict[str, str]:
    formatted: dict[str, str] = dict(meta)
    for field in _EPOCH_DISPLAY_FIELDS:
        if field in formatted:
            formatted[field] = _format_epoch_datetime(
                formatted[field],
            )
    return formatted


# Redis hash mapping channel_id -> channel_handle, mirroring
# ``RedisCreatorMap``'s ``f'{platform}:creator_map'`` key. This tool is
# YouTube-only, so the platform is fixed.
_CREATOR_MAP_KEY: str = 'youtube:creator_map'


def _record_has_handle(record: dict[str, object]) -> bool:
    '''True when the record already carries a handle from its meta
    hash (``channel_handle`` or ``handle``). The meta value wins over
    the creator-map lookup, so such records are left untouched.'''
    return bool(record.get('channel_handle')) or bool(
        record.get('handle'),
    )


def _channel_id_for_handle_lookup(
    record: dict[str, object], member: str,
) -> str | None:
    '''Channel id used to look up the handle in the creator map: the
    meta ``channel_id`` when present, otherwise the id encoded in an
    ``i:`` member. Returns ``None`` for handle-keyed members that have
    no resolved channel_id.'''
    cid: object = record.get('channel_id')
    if isinstance(cid, str) and cid:
        return cid
    if member.startswith('i:') and len(member) > 2:
        return member[2:]
    return None


async def _attach_channel_handles(
    redis: aioredis.Redis,
    batch_records: list[tuple[str, dict[str, object]]],
) -> None:
    '''Enrich a batch of export records in place with a
    ``channel_handle`` resolved from the creator map.

    Only records lacking a handle are looked up (meta wins), and the
    lookup is a single batched ``HMGET`` per scan batch so large
    exports stay bounded. Records whose channel_id is absent from the
    creator map are left without a ``channel_handle`` field.
    '''
    ids: list[str] = []
    seen: set[str] = set()
    for member, record in batch_records:
        if _record_has_handle(record):
            continue
        cid: str | None = _channel_id_for_handle_lookup(record, member)
        if cid is not None and cid not in seen:
            seen.add(cid)
            ids.append(cid)
    if not ids:
        return
    values: list[str | None] = await redis.hmget(
        _CREATOR_MAP_KEY, ids,
    )
    handle_by_id: dict[str, str | None] = dict(zip(ids, values))
    for member, record in batch_records:
        if _record_has_handle(record):
            continue
        cid = _channel_id_for_handle_lookup(record, member)
        if cid is None:
            continue
        handle: str | None = handle_by_id.get(cid)
        if handle:
            record['channel_handle'] = handle


async def cmd_count(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    counts: dict[ChannelState, int] = (
        await queue.count_by_state()
    )
    if ns.state:
        try:
            state: ChannelState = (
                ChannelState(ns.state)
            )
        except ValueError:
            sys.stderr.write(
                f'unknown state: {ns.state!r}\n'
            )
            return 2
        sys.stdout.write(
            f'{counts.get(state, 0)}\n',
        )
    elif ns.tier is not None:
        per_tier: dict[int, int] = (
            await queue.count_by_tier()
        )
        sys.stdout.write(
            f'{per_tier.get(ns.tier, 0)}\n',
        )
    else:
        total: int = sum(counts.values())
        sys.stdout.write(f'{total}\n')
    return 0


async def cmd_stats(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    counts: dict[ChannelState, int] = (
        await queue.count_by_state()
    )
    sys.stdout.write(
        f'{"state":<25} {"count":>12}\n',
    )
    for s in ChannelState:
        n: int = counts.get(s, 0)
        sys.stdout.write(
            f'{s.value:<25} {n:>12}\n',
        )
    per_tier: dict[int, int] = (
        await queue.count_by_tier()
    )
    sys.stdout.write('\nscheduled tiers:\n')
    for tier, n in sorted(per_tier.items()):
        sys.stdout.write(
            f'  tier {tier}: {n}\n',
        )
    return 0


async def cmd_show(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    member: str = _normalise_key(ns.key)
    meta: dict[str, str] = (
        await queue.get_meta(member)
    )
    if not meta:
        sys.stderr.write(
            f'no channel found for {ns.key!r}\n',
        )
        return 1
    meta = _format_meta_for_output(meta)
    for field, val in meta.items():
        sys.stdout.write(f'{field:<22}{val}\n')
    return 0


async def cmd_search(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    fields: tuple[str, ...] = (
        (ns.by,) if ns.by else (
            'handle', 'channel_id', 'name',
        )
    )
    matches: list[str] = await queue.search_meta(
        ns.pattern, fields=fields,
    )
    for member in matches:
        meta: dict[str, str] = (
            await queue.get_meta(member)
        )
        handle: str = meta.get('handle', '')
        cid: str = meta.get('channel_id', '')
        state: str = meta.get('state', '')
        sys.stdout.write(
            f'{handle:<24} {cid:<24} {state}\n',
        )
    return 0


def _parse_add_entry(
    raw: str,
) -> tuple[str | None, str | None] | None:
    '''Parse one ``add`` input line. Returns
    ``(channel_id, channel_handle)`` (either may be ``None``)
    or ``None`` if the line should be skipped (blank, comment,
    unparseable JSON, or JSON with no identifying fields).

    Recognised formats:

    * Blank line / line beginning with ``#`` — skipped silently.
    * JSON object (starts with ``{``) — read ``channel_id``
      and ``channel_handle`` fields; warn and skip if neither
      is present.
    * Anything else — treated as a single bare token. UC ids
      matching :data:`YouTubeChannel.CHANNEL_ID_REGEX_MATCH` return as
      ``channel_id``; anything else returns as
      ``channel_handle`` (after stripping any leading ``@``).
    '''
    stripped: str = raw.strip()
    if not stripped or stripped.startswith('#'):
        return None
    if stripped.startswith('{'):
        try:
            obj = json.loads(stripped)
        except json.JSONDecodeError:
            sys.stderr.write(
                f'warning: skipping unparseable JSON line: '
                f'{stripped!r}\n',
            )
            return None
        if not isinstance(obj, dict):
            sys.stderr.write(
                f'warning: JSON line is not an object: '
                f'{stripped!r}\n',
            )
            return None
        cid_raw = obj.get('channel_id')
        handle_raw = obj.get('channel_handle')
        cid: str | None = (
            str(cid_raw).strip() if cid_raw else ''
        ) or None
        handle: str | None = (
            str(handle_raw).strip().removeprefix('@').strip()
            if handle_raw else ''
        ) or None
        if cid is None and handle is None:
            sys.stderr.write(
                f'warning: JSON line has neither channel_id '
                f'nor channel_handle; skipping: '
                f'{stripped!r}\n',
            )
            return None
        if (
            handle is not None
            and not is_valid_channel_handle(handle)
        ):
            sys.stderr.write(
                f'warning: channel_handle {handle!r} fails '
                f'YouTubeChannel.CHANNEL_HANDLE_REGEX; '
                f'skipping: {stripped!r}\n',
            )
            return None
        return cid, handle
    token: str = stripped.removeprefix('@').strip()
    if not token:
        return None
    if YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(token):
        return token, None
    if not is_valid_channel_handle(token):
        sys.stderr.write(
            f'warning: channel_handle {token!r} fails '
            f'YouTubeChannel.CHANNEL_HANDLE_REGEX; '
            f'skipping: {stripped!r}\n',
        )
        return None
    return None, token


def _iter_key_inputs(keys: list[str]) -> Iterator[str]:
    '''Expand the positional ``keys`` argument into input lines.

    ``-`` is replaced inline with the contents of stdin (one entry
    per line); an empty ``keys`` list reads stdin entirely. Lines
    are yielded as they are read, so a caller that stops early does
    not read the rest of stdin.
    '''
    if not keys:
        for line in sys.stdin:
            yield line.strip()
        return
    key: str
    for key in keys:
        if key == '-':
            for line in sys.stdin:
                yield line.strip()
        else:
            yield key


def _iter_add_inputs(keys: list[str]) -> Iterator[str]:
    return _iter_key_inputs(keys)


async def _resolve_member_for_add(
    identity: ChannelIdentityStore | None,
    *,
    channel_id: str | None,
    channel_handle: str | None,
) -> str | None:
    '''Compute the Redis member id that an ``add`` / ``import``
    call would target, replicating
    :func:`_enqueue_resolved_channel`'s routing.

    Returns ``i:<channel_id>`` when a valid channel_id is in
    hand (directly or via identity-store lookup of the handle),
    ``h:<handle>`` (normalised as :meth:`enqueue_unresolved`
    stores it) when only an unresolvable handle remains, or
    ``None`` when neither path applies.
    '''
    if (
        channel_id
        and YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(
            channel_id,
        )
    ):
        return f'i:{channel_id}'
    if not channel_handle:
        return None
    if identity is not None:
        cid: str | None = await identity.lookup_id_for_handle(
            channel_handle,
        )
        if cid:
            return f'i:{cid}'
    try:
        canonical: str = RedisChannelScrapeQueue._normalise_handle(
            channel_handle,
        )
    except ValueError:
        return None
    return f'h:{canonical}'


async def _classify_pre_existing(
    queue: RedisChannelScrapeQueue,
    identity: ChannelIdentityStore | None,
    *,
    channel_id: str | None,
    channel_handle: str | None,
) -> str:
    '''Pre-add classification.

    Looks up the meta hash for the member that the add/import
    flow would target and returns:

    * a :class:`ChannelState` value (e.g. ``'scheduled'``,
      ``'not_found'``) if meta has a ``state`` field
    * ``'no_state'`` — meta hash exists but no ``state`` field
    * ``'new'`` — none of the above
    * ``'invalid_input'`` — neither channel_id nor a
      resolvable handle was supplied

    Only ``'new'`` channels are added: everything else is a
    channel that is already known.
    '''
    member: str | None = await _resolve_member_for_add(
        identity,
        channel_id=channel_id,
        channel_handle=channel_handle,
    )
    if member is None:
        return 'invalid_input'
    meta: dict[str, str] = await queue.get_meta(member)
    if not meta:
        return 'new'
    state: str | None = meta.get('state')
    if state is None:
        return 'no_state'
    return state


def _ordered_classification_keys(
    counts: dict[str, int],
) -> list[str]:
    '''Sort keys for the add/import classification report.

    ChannelState values first in enum order, then synthetic
    classifications (``new``, ``no_state``, ``invalid_input``).
    Only keys with non-zero counts are returned.
    '''
    state_order: list[str] = [s.value for s in ChannelState]
    synthetic: list[str] = [
        'new', 'no_state', 'invalid_input', 'known_inventory',
        'orphan', 'duplicate_in_batch',
    ]
    ordered: list[str] = []
    for key in state_order + synthetic:
        if counts.get(key, 0) > 0:
            ordered.append(key)
    # Anything unexpected (future state values) — append.
    for key in sorted(counts.keys()):
        if (
            key not in state_order
            and key not in synthetic
            and counts[key] > 0
            and key not in ordered
        ):
            ordered.append(key)
    return ordered


def _write_classification_report(
    counts: dict[str, int],
    *,
    total: int,
    header: str,
) -> None:
    '''Emit the classification breakdown to stdout. Only the
    ``new`` inputs were added; every other one was skipped.'''
    sys.stdout.write(f'{header} {total} input(s):\n')
    skipped: int = sum(
        n for key, n in counts.items() if key != 'new'
    )
    sys.stdout.write(
        f'  added {counts.get("new", 0)}, skipped {skipped} '
        f'already known\n',
    )
    sys.stdout.write('  pre-existing states:\n')
    keys: list[str] = _ordered_classification_keys(counts)
    if not keys:
        sys.stdout.write('    (none)\n')
        return
    width: int = max(len(k) for k in keys)
    width = max(width, 24)
    for key in keys:
        sys.stdout.write(
            f'    {key:<{width}} {counts[key]:>10}\n',
        )


async def _enqueue_resolved_channel(
    queue: RedisChannelScrapeQueue,
    *,
    channel_id: str | None,
    channel_handle: str | None,
    source: str,
    priority: bool,
    identity: ChannelIdentityStore | None,
) -> None:
    '''Route one ``(channel_id, channel_handle)`` pair to the
    appropriate queue method. A well-formed ``channel_id``
    always wins; otherwise the handle is resolved via the
    identity store (when supplied) before falling back to
    ``enqueue_unresolved``.
    '''
    if channel_id and YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(
        channel_id,
    ):
        await queue.enqueue_scheduled(
            channel_id, source=source, priority=priority,
        )
        return
    if not channel_handle:
        return
    cid: str | None = None
    if identity is not None:
        cid = await identity.lookup_id_for_handle(
            channel_handle,
        )
    if cid:
        await queue.enqueue_scheduled(
            cid, source=source, priority=priority,
        )
    else:
        await queue.enqueue_unresolved(
            channel_handle,
            source=source, priority=priority,
        )


def _sigint_handler(
    stop: StopFlag,
    task: asyncio.Task[None] | None = None,
) -> Callable[[], None]:
    '''First SIGINT stops after the current batch; the next cancels.'''

    def handle() -> None:
        if stop.requested:
            if task is not None:
                task.cancel()
            return
        stop.requested = True
        sys.stderr.write(
            'stopping after the current batch; press Ctrl-C again '
            'to cancel now\n'
        )

    return handle


async def cmd_add(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
    *,
    identity: ChannelIdentityStore | None = None,
) -> int:
    '''Add channels the queue has never seen.

    Without --ids-only the positional KEYs are processed one entry
    at a time exactly as before. With --ids-only the input is a
    stream of channel IDs, one per line, run through the batched,
    resumable import.
    '''
    keys: list[str] = list(ns.keys or [])
    file_path: str | None = getattr(ns, 'file', None)
    ids_only: bool = bool(getattr(ns, 'ids_only', False))
    known_scope: str = getattr(ns, 'known_scope', None) or 'queue'
    checkpoint_path: str | None = getattr(ns, 'checkpoint', None)
    resume: bool = bool(getattr(ns, 'resume', False))
    if keys and (file_path or ids_only):
        sys.stderr.write(
            'error: --file and --ids-only cannot be combined with '
            'positional KEYs\n'
        )
        return 2
    raw: dict[str, object] = {
        'file': file_path,
        'ids_only': ids_only,
        'known_scope': known_scope,
        'checkpoint': checkpoint_path,
        'resume': resume,
    }
    try:
        settings: ChannelImportSettings = ChannelImportSettings(
            **{
                key: value for key, value in raw.items()
                if value is not None
            },
        )
    except ValidationError as error:
        sys.stderr.write(f'error: {error}\n')
        return 2
    if settings.ids_only:
        return await _add_ids_only(ns, queue, settings, redis)
    counts: dict[str, int] = {}
    total: int = 0
    raw_line: str
    for raw_line in _iter_add_inputs(keys):
        parsed: tuple[str | None, str | None] | None = (
            _parse_add_entry(raw_line)
        )
        if parsed is None:
            continue
        total += 1
        channel_id, channel_handle = parsed
        classification: str = await _classify_pre_existing(
            queue, identity,
            channel_id=channel_id,
            channel_handle=channel_handle,
        )
        counts[classification] = (
            counts.get(classification, 0) + 1
        )
        if classification != 'new':
            continue
        await _enqueue_resolved_channel(
            queue,
            channel_id=channel_id,
            channel_handle=channel_handle,
            source=ns.source,
            priority=ns.priority,
            identity=identity,
        )
    _write_classification_report(
        counts, total=total, header='processed',
    )
    return 0


_COMPRESSED_MAGIC: tuple[tuple[bytes, str], ...] = (
    (b'\x1f\x8b', 'gzip'),
    (b'BZh', 'bzip2'),
    (b'\xfd7zXZ\x00', 'xz'),
    (b'\x28\xb5\x2f\xfd', 'zstd'),
)


def _reject_unreadable_ids_file(path: str, fd: int) -> str | None:
    '''Return a message when *fd* cannot be streamed, else None.'''
    info: os.stat_result = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode):
        return (
            f'error: --file {path!r} is not a regular file; '
            f'pipe the data in instead\n'
        )
    head: bytes = os.pread(fd, 6, 0)
    magic: bytes
    name: str
    for magic, name in _COMPRESSED_MAGIC:
        if head.startswith(magic):
            return (
                f'error: --file {path!r} is {name}-compressed; '
                f'decompress it first\n'
            )
    return None


async def _add_ids_only(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    settings: ChannelImportSettings,
    redis: aioredis.Redis,
) -> int:
    '''Stream a channel-ID file or stdin through the import runner.'''
    if not isinstance(queue, RedisChannelScrapeQueue):
        sys.stderr.write(
            'error: add --ids-only needs CHANNEL_QUEUE_BACKEND=redis\n'
        )
        return 2
    path: str | None = settings.file
    stream: BinaryIO
    fd: int = -1
    if path is not None:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
        problem: str | None = _reject_unreadable_ids_file(path, fd)
        if problem is not None:
            os.close(fd)
            sys.stderr.write(problem)
            return 2
        stream = os.fdopen(fd, 'rb')
    else:
        stream = sys.stdin.buffer
    stop: StopFlag = StopFlag()
    store: CheckpointStore | None = None
    state: CheckpointState | None = None
    result: ImportResult
    loop = asyncio.get_running_loop()
    handler_installed: bool = False
    try:
        if settings.checkpoint is not None:
            store = CheckpointStore(settings.checkpoint)
            identity: FileIdentity = file_identity(
                fd, path or '<stdin>',
            )
            digest: str = backend_digest(redis, KEY_PREFIX)
            if settings.resume:
                state = store.acquire(resume=True)
                validate_resume(
                    state,
                    identity,
                    known_scope=settings.known_scope,
                    source=ns.source,
                    priority=ns.priority,
                    backend_digest=digest,
                    fd=fd,
                )
            else:
                store.acquire(resume=False)
                state = new_state(
                    identity,
                    known_scope=settings.known_scope,
                    source=ns.source,
                    priority=ns.priority,
                    backend_digest=digest,
                )
        options: ImportOptions = ImportOptions(
            known_scope=settings.known_scope,
            source=ns.source,
            priority=ns.priority,
            max_records=settings.batch_records,
            max_bytes=settings.batch_bytes,
            max_line_bytes=DEFAULT_MAX_LINE_BYTES,
            policy=StagePolicy(
                settings.attempt_timeout_seconds,
                settings.retry_window_seconds,
            ),
            progress_interval=settings.progress_interval_seconds,
        )
        loop.add_signal_handler(
            signal.SIGINT,
            _sigint_handler(stop, asyncio.current_task()),
        )
        handler_installed = True
        result = await run_id_import(
            stream,
            queue,
            options=options,
            stop=stop,
            checkpoint=store,
            state=state,
            redis=redis,
        )
    except CheckpointError as error:
        sys.stderr.write(f'error: {error}\n')
        return 2
    except CheckpointSaveError as error:
        sys.stderr.write(f'error: {error}\n')
        return 1
    except asyncio.CancelledError:
        sys.stderr.write('cancelled\n')
        return 130
    finally:
        if handler_installed:
            loop.remove_signal_handler(signal.SIGINT)
        if store is not None:
            store.release()
        if path is not None:
            stream.close()
    _write_classification_report(
        result.classifications,
        total=sum(result.classifications.values()),
        header='processed',
    )
    sys.stdout.write(
        f'  invalid {result.stats.get("invalid", 0)} line(s)\n'
    )
    if result.cumulative is not None:
        _write_classification_report(
            result.cumulative.classifications,
            total=sum(result.cumulative.classifications.values()),
            header='cumulative processed',
        )
        sys.stdout.write(
            '  (added is a lower bound on insertions by this '
            'import)\n'
        )
    return result.exit_status


async def cmd_remove(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    for raw in ns.keys:
        await queue.mark(
            _normalise_key(raw),
            state=ChannelState.REMOVED,
            note=ns.note,
        )
    return 0


async def cmd_rescrape(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    for raw in _iter_key_inputs(ns.keys):
        if not raw.strip():
            continue
        member: str = _normalise_key(raw)
        state: ChannelState | None = (
            await queue.get_state(member)
        )
        if state is None:
            sys.stderr.write(
                f'no channel found for {raw!r}\n',
            )
            continue
        await queue.force_rescrape(
            member,
            mode=ns.mode,
            source='cli',
        )
    return 0


async def cmd_mark(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    batch: bool = getattr(ns, 'batch', False)
    args: list[str] | None = getattr(ns, 'args', None)
    state_value: str | None = getattr(ns, 'state', None)
    raw_keys: list[str]
    if args is not None:
        if batch:
            if len(args) < 1:
                sys.stderr.write(
                    'usage: mark --batch STATE [KEY ...]\n',
                )
                return 2
            state_value = args[0]
            raw_keys = args[1:]
        else:
            if len(args) != 2:
                sys.stderr.write(
                    'usage: mark KEY STATE\n',
                )
                return 2
            raw_keys = [args[0]]
            state_value = args[1]
    elif batch:
        raw_keys = getattr(ns, 'keys', [])
    else:
        key_value: str | None = getattr(ns, 'key', None)
        if key_value is None or state_value is None:
            sys.stderr.write(
                'usage: mark KEY STATE\n',
            )
            return 2
        raw_keys = [key_value]

    if state_value is None:
        sys.stderr.write(
            'usage: mark KEY STATE\n',
        )
        return 2
    try:
        target: ChannelState = ChannelState(state_value)
    except ValueError:
        sys.stderr.write(
            f'unknown state: {state_value!r}\n',
        )
        return 2
    hard: bool = getattr(ns, 'hard', False)
    note: str | None = getattr(ns, 'note', None)
    if (
        hard
        and target == ChannelState.SOFT_UNAVAILABLE
    ):
        target = ChannelState.HARD_UNAVAILABLE
    for raw in _iter_key_inputs(raw_keys):
        if not raw.strip():
            continue
        member: str = _normalise_key(raw)
        await queue.mark(
            member, state=target, note=note,
        )
    return 0


async def cmd_unmark(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    member: str = _normalise_key(ns.key)
    await queue.unmark(member)
    return 0


def _read_lines(path: str) -> list[str]:
    '''Read all lines from *path* synchronously.'''
    with open(path, 'r') as fh:
        return fh.readlines()


def _parse_import_line(
    line: str,
) -> tuple[str, str] | None:
    '''Parse one channels.lst JSON line.

    Returns ``(cid, handle)`` where at most one of
    the two is non-empty, or ``None`` to skip.
    '''
    line = line.strip()
    if not line:
        return None
    try:
        rec: dict[str, str | None] = json.loads(line)
    except ValueError:
        return None
    cid_raw: str | None = rec.get('channel_id')
    handle_raw: str | None = rec.get('channel_handle')
    cid: str = (
        str(cid_raw).strip() if cid_raw else ''
    )
    handle: str = (
        str(handle_raw).lstrip('@').strip()
        if handle_raw else ''
    )
    return (cid, handle)


def _meta_subscriber_count(meta: dict[str, str]) -> int | None:
    '''The subscriber count stored in channel meta; None when absent.'''

    raw: str | None = meta.get('subscriber_count')
    if not raw:
        return None
    try:
        count: int = int(raw)
    except ValueError:
        return None
    return count if count >= 0 else None


async def _enqueue_import_record(
    cid: str,
    handle: str,
    queue: RedisChannelScrapeQueue,
    identity: ChannelIdentityStore | None,
) -> tuple[int, int]:
    '''Enqueue one record the queue has no record of; return
    ``(resolved, unresolved)``.

    A ``cid`` is only honoured when it matches the
    modern ``UC[A-Za-z0-9_-]{22}`` format. If the
    ``channel_id`` field holds a string that does not
    match (likely a legacy ``/user/<name>`` username
    that got written to the wrong field by an older
    importer), promote it to the handle slot when
    no handle is otherwise set. The scraper's resolve
    phase will then attempt to look it up via the
    InnerTube path and either bind a real channel_id
    or mark the entry as ``not_found``.
    '''
    if cid and not YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(cid):
        if not handle:
            handle = cid
        cid = ''
    if cid:
        await queue.enqueue_scheduled(cid, source='migration')
        return (1, 0)
    if not handle:
        return (0, 0)
    hit: str | None = None
    if identity is not None:
        hit = await identity.lookup_id_for_handle(
            handle,
        )
    if hit:
        await queue.enqueue_scheduled(hit, source='migration')
        return (1, 0)
    await queue.enqueue_unresolved(handle, source='migration')
    return (0, 1)


async def _clear_channel_keys(
    queue: RedisChannelScrapeQueue,
) -> None:
    sys.stderr.write(
        'replace mode: clearing '
        'youtube:' 'channel:* keys first\n',
    )
    await queue.clear_all_keys()


async def cmd_import(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
    *,
    identity: ChannelIdentityStore | None = None,
) -> int:
    '''Import channels the queue has never seen. Channels it
    already knows, terminal ones included, are skipped; use
    ``unmark`` or
    ``rescrape`` to bring one back.'''
    if ns.replace:
        await _clear_channel_keys(queue)
    added_resolved: int = 0
    added_unresolved: int = 0
    counts: dict[str, int] = {}
    total: int = 0
    for raw_line in _read_lines(ns.file):
        parsed = _parse_import_line(raw_line)
        if parsed is None:
            continue
        total += 1
        cid, handle = parsed
        # Reuse the same routing logic the enqueue uses for
        # classification so the report reflects what would be
        # checked against the queue: an empty / malformed cid
        # is promoted to the handle slot.
        cid_for_lookup: str = cid
        handle_for_lookup: str = handle
        if (
            cid_for_lookup
            and not YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(
                cid_for_lookup,
            )
        ):
            if not handle_for_lookup:
                handle_for_lookup = cid_for_lookup
            cid_for_lookup = ''
        classification: str = await _classify_pre_existing(
            queue, identity,
            channel_id=cid_for_lookup or None,
            channel_handle=handle_for_lookup or None,
        )
        counts[classification] = (
            counts.get(classification, 0) + 1
        )
        if classification != 'new':
            continue
        r, u = await _enqueue_import_record(
            cid, handle, queue, identity,
        )
        added_resolved += r
        added_unresolved += u
    sys.stdout.write(
        f'imported: {added_resolved} resolved, '
        f'{added_unresolved} unresolved\n',
    )
    _write_classification_report(
        counts, total=total, header='processed',
    )
    return 0


async def cmd_ingest_sentinels(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    prefix: str = 'channel-'
    suffix_state: list[tuple[str, ChannelState]] = [
        (
            '.json.br.not_found',
            ChannelState.NOT_FOUND,
        ),
        (
            '.json.br.unresolved',
            ChannelState.UNRESOLVED,
        ),
    ]
    moved: dict[ChannelState, int] = {}
    path: Path
    for path in AssetFileManagement.iter_marker_paths(
        ns.directory, tuple(suffix for suffix, _state in suffix_state),
    ):
        entry: str = path.name
        for suffix, state in suffix_state:
            if not entry.endswith(suffix):
                continue
            key: str = entry[
                len(prefix):-len(suffix)
            ]
            member: str = (
                f'i:{key}'
                if YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(key)
                else f'h:{key}'
            )
            await queue.mark(
                member,
                state=state,
                note='migrated from filesystem',
            )
            os.unlink(path)
            moved[state] = moved.get(state, 0) + 1
            break
    for state, n in moved.items():
        sys.stdout.write(
            f'{state.value}: {n}\n',
        )
    return 0


def _channel_tier_from_rss_tiers(
    queue: RedisChannelScrapeQueue,
    rss_tiers: list[TierConfig],
    candidates: set[int],
) -> int:
    '''Map RSS tier evidence to the highest plausible channel tier.

    An RSS tier's maximum subscriber count is one less than the
    preceding, higher-priority tier's minimum. The first RSS tier is
    unbounded above and therefore maps directly to channel tier 0.
    Multiple candidates can occur while the RSS tier hash and sorted-set
    placement are being reconciled; the highest implied count wins.
    Missing or invalid RSS tier evidence is treated as unknown and gets
    channel tier 0 so it is scraped promptly.
    '''
    index_by_tier: dict[int, int] = {
        tier.tier: index
        for index, tier in enumerate(rss_tiers)
    }
    channel_candidates: list[int] = []
    for candidate in candidates:
        index: int | None = index_by_tier.get(candidate)
        if index is None:
            continue
        if index == 0:
            channel_candidates.append(0)
            continue
        upper_bound: int = max(
            0,
            rss_tiers[index - 1].min_subscribers - 1,
        )
        channel_candidates.append(
            queue.tier_for_sub_count(upper_bound)
        )
    if not channel_candidates:
        return 0
    return min(channel_candidates)


async def cmd_backfill_rss(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    if ns.batch_size <= 0:
        sys.stderr.write('--batch-size must be > 0\n')
        return 2
    inspected: int = 0
    malformed: int = 0
    already_known: int = 0
    added: int = 0
    batch: list[str] = []
    settings: YtChannelQueueSettings = YtChannelQueueSettings()
    rss_tiers: list[TierConfig] = parse_priority_queues(
        settings.rss_priority_queues,
    )

    async def target_channel_tiers() -> list[int]:
        pipe: aioredis.client.Pipeline = (
            redis.pipeline(transaction=False)
        )
        for cid in batch:
            pipe.hget('rss:youtube:tiers', cid)
            for rss_tier in rss_tiers:
                pipe.zscore(
                    f'rss:youtube:queue:{rss_tier.tier}',
                    cid,
                )
        results: list[object] = await pipe.execute()
        group_size: int = 1 + len(rss_tiers)
        targets: list[int] = []
        for index in range(len(batch)):
            group: list[object] = results[
                index * group_size:(index + 1) * group_size
            ]
            candidates: set[int] = set()
            tier_hash_value: object = group[0]
            try:
                candidates.add(int(str(tier_hash_value)))
            except (TypeError, ValueError):
                pass
            for rss_tier, score in zip(rss_tiers, group[1:]):
                if score is not None and score is not False:
                    candidates.add(rss_tier.tier)
            targets.append(
                _channel_tier_from_rss_tiers(
                    queue,
                    rss_tiers,
                    candidates,
                )
            )
        return targets

    async def flush() -> None:
        nonlocal added, already_known, batch
        if not batch:
            return
        channel_tiers: list[int] = await target_channel_tiers()
        batch_added: int
        batch_known: int
        batch_added, batch_known = await queue.backfill_scheduled_batch(
            batch,
            channel_tiers,
            source=ns.source,
            dry_run=ns.dry_run,
        )
        added += batch_added
        already_known += batch_known
        batch = []

    cursor: int | str = 0
    while True:
        cursor, data = await redis.hscan(
            'rss:youtube:tiers',
            cursor,
            count=ns.batch_size,
        )
        for cid in data.keys():
            if ns.limit is not None and inspected >= ns.limit:
                await flush()
                sys.stdout.write(
                    f'backfill-rss: inspected={inspected} '
                    f'added={added} already_known={already_known} '
                    f'malformed={malformed}'
                    f' dry_run={str(ns.dry_run).lower()}\n',
                )
                return 0
            inspected += 1
            if not YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(cid):
                malformed += 1
                continue
            batch.append(cid)
            if len(batch) >= ns.batch_size:
                await flush()
        if cursor == 0:
            break
    await flush()
    sys.stdout.write(
        f'backfill-rss: inspected={inspected} '
        f'added={added} already_known={already_known} '
        f'malformed={malformed}'
        f' dry_run={str(ns.dry_run).lower()}\n',
    )
    return 0


async def cmd_reconcile(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    repair_mode: str | None = getattr(ns, 'repair', None)
    metrics_port: int | None = getattr(ns, 'metrics_port', None)
    watch: bool = bool(getattr(ns, 'watch', False))
    if watch and repair_mode:
        sys.stderr.write(
            '--watch cannot be combined with --repair\n',
        )
        return 2
    if metrics_port is not None:
        start_metrics_server(metrics_port)

    async def run_once() -> ReconcileReport:
        repaired: dict[str, int] = {}
        started: float = time.monotonic()
        if repair_mode:
            settings: YtChannelQueueSettings = (
                YtChannelQueueSettings()
            )
            rss_tiers: tuple[int, ...] = tuple(
                t.tier for t in parse_priority_queues(
                    settings.rss_priority_queues,
                )
            )
            repairer: ChannelQueueRepairer = (
                ChannelQueueRepairer(
                    queue,
                    redis,
                    batch_size=ns.batch_size,
                )
            )
            repaired = await repairer.repair(
                RepairOptions(
                    mode=repair_mode,
                    source=getattr(ns, 'source', 'reconcile'),
                    due_now=getattr(ns, 'due_now', False),
                    max_repairs=getattr(ns, 'max_repairs', None),
                    default_channel_tier=getattr(
                        ns, 'default_channel_tier', None,
                    ),
                    default_rss_tier=getattr(
                        ns, 'default_rss_tier', None,
                    ),
                    rss_queue_tiers=rss_tiers,
                    spread_window_seconds=getattr(
                        ns,
                        'spread_window_seconds',
                        86400,
                    ),
                )
            )
        report: ReconcileReport
        if repair_mode and not getattr(ns, 'report', False):
            report = ReconcileReport()
        else:
            auditor: ChannelQueueAuditor = ChannelQueueAuditor(
                queue,
                redis,
                batch_size=ns.batch_size,
                sample_size=ns.sample,
                limit=ns.limit,
            )
            report = await auditor.scan()
        report.dry_run = repair_mode is None
        report.repaired = repaired
        if metrics_port is not None:
            publish_reconcile_metrics(
                report,
                mode=repair_mode or 'dry-run',
                duration_seconds=time.monotonic() - started,
            )
        return report

    if watch:
        while True:
            try:
                await run_once()
            except Exception:
                record_reconcile_error('watch')
                raise
            await asyncio.sleep(
                float(getattr(ns, 'interval_seconds', 1800.0)),
            )

    report: ReconcileReport = await run_once()
    if ns.json:
        sys.stdout.write(
            json_mod.dumps(report.to_dict(), indent=2),
        )
        sys.stdout.write('\n')
        return 0
    if not report.dry_run and not report.drift:
        # A repair run without --report: only the repair counts.
        sys.stdout.write('repaired:\n')
        for mode, count in sorted(report.repaired.items()):
            sys.stdout.write(f'  {mode:<48} {count:>12}\n')
        return 0
    sys.stdout.write(
        f'{"inspected":<32} {"count":>12}\n',
    )
    for k, v in sorted(report.inspected.items()):
        sys.stdout.write(
            f'  {k:<30} {v:>12}\n',
        )
    sys.stdout.write('\ndrift:\n')
    for kind in sorted(report.drift.keys()):
        r: DriftClassReport = report.drift[kind]
        sys.stdout.write(
            f'  {kind:<48} {r.count:>12}\n',
        )
        for s in r.samples:
            sys.stdout.write(
                f'      sample: {s.member}\n',
            )
    if report.repaired:
        sys.stdout.write('\nrepaired:\n')
        for mode, count in sorted(report.repaired.items()):
            sys.stdout.write(f'  {mode:<48} {count:>12}\n')
    return 0


def _record_is_topic_channel(record: dict[str, Any]) -> bool:
    '''True when a parked state hash's record describes a topic
    channel, by its stored handle or title.'''

    if not record:
        return False
    for field in ('channel_handle', 'channel_title', 'title'):
        value: object = record.get(field)
        if isinstance(value, str) and is_topic_channel_title(value):
            return True
    return False


async def _parked_entries(
    queue: RedisChannelScrapeQueue,
    state: ChannelState,
) -> list[tuple[str, dict[str, Any]]]:
    '''The ``(member, record)`` pairs parked in *state*, collected
    before any is moved: moving members while the scan walks the hash
    could skip or repeat some of them.'''

    entries: list[tuple[str, dict[str, Any]]] = [
        (member, record)
        async for member, record in queue.iter_parked(state)
    ]
    return entries


async def _requeue_topic_member(
    queue: RedisChannelScrapeQueue,
    member: str,
    *,
    flag: bool,
    now: float,
) -> None:
    '''Move a parked channel-ID *member* into its topic tier, flagging
    it ``topic=1`` first when *flag*.'''

    meta: dict[str, str] = await queue.get_meta(member)
    if flag:
        await queue.set_meta(member, topic='1')
    await queue.unmark(
        member, score=now,
        tier=queue.topic_tier(_meta_subscriber_count(meta)),
    )


async def cmd_requeue_topic(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    '''Requeue the topic channels parked in the ``topic`` and
    ``low_subs`` states.

    Every channel-ID member of the ``topic`` state is requeued into the
    topic tier with a normal-position score; a member whose stored
    subscriber count qualifies for a higher-priority tier lands there
    instead. Those whose stored record is a topic channel are flagged
    ``topic=1`` first, so the video scraper exempts their videos from
    the privacy limits. ``low_subs`` members whose stored record is a
    topic channel are flagged and requeued the same way; the other
    ``low_subs`` members stay parked.

    Dry-run by default, like ``retier``: pass ``--apply`` to move the
    members. ``--limit`` caps the channel-ID members inspected across
    both states.
    '''

    now: float = time.time()
    inspected: int = 0
    moved: int = 0
    flagged: int = 0
    handles: int = 0
    low_subs_topic: int = 0
    entries: list[tuple[str, dict[str, Any]]] = await _parked_entries(
        queue, ChannelState.TOPIC,
    )
    for member, record in entries:
        if member.startswith('h:'):
            # A handle parked before resolution: back to resolution,
            # where it gets its channel ID (and tier) like any other.
            handles += 1
            if ns.apply:
                await queue.unmark(member, score=now)
            continue
        if not member.startswith('i:'):
            continue
        if ns.limit is not None and inspected >= ns.limit:
            break
        inspected += 1
        # Only a ' - Topic' title or display-name handle is a topic
        # channel; the rest were parked by the old '-topic' handle
        # rule and keep the privacy rules.
        is_topic: bool = _record_is_topic_channel(record)
        if is_topic:
            flagged += 1
        if ns.apply:
            await _requeue_topic_member(
                queue, member, flag=is_topic, now=now,
            )
            moved += 1
    # Topic channels the old scrapers parked as too small: the privacy
    # rules no longer apply to them.
    for member, record in await _parked_entries(
        queue, ChannelState.LOW_SUBS,
    ):
        if not member.startswith('i:') or not _record_is_topic_channel(
            record,
        ):
            continue
        if ns.limit is not None and inspected >= ns.limit:
            break
        inspected += 1
        low_subs_topic += 1
        if ns.apply:
            await _requeue_topic_member(queue, member, flag=True, now=now)
            moved += 1
    report: str = (
        f'requeue-topic: inspected={inspected} moved={moved} '
        f'flagged={flagged} handles={handles} '
        f'low_subs_topic={low_subs_topic} '
        f'dry_run={str(not ns.apply).lower()} '
        f'tier={queue.topic_tier()}'
    )
    sys.stdout.write(f'{report}\n')
    return 0


async def cmd_export(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    '''Stream queue members for a given state as JSON Lines.

    Each emitted line is a JSON object with these keys:

    * ``member`` — Redis member id (``i:UC...`` or ``h:handle``)
    * ``state`` — the requested state, lowercase
    * ``tier`` — only for ``state=scheduled``; the zset index
    * ``score`` — only for zset-backed queues (scheduled,
      pending_resolution); the member's score
    * all fields from ``HGETALL <meta_key>`` (handle,
      channel_id, name, source, created_at, last_attempt_at,
      note, etc.) — flat-merged into the top-level object
    * ``channel_handle`` — resolved from the
      ``youtube:creator_map`` (channel_id -> handle) Redis hash
      when the record has a channel_id but no handle of its own.
      Omitted when the creator map has no entry. A handle already
      present in the meta hash is left untouched.

    Use ``--output FILE`` to write to a file instead of stdout.
    '''
    state_label: str = ns.state.lower()
    try:
        state: ChannelState = ChannelState(state_label)
    except ValueError:
        sys.stderr.write(
            f'unknown state: {ns.state!r}. Valid values: '
            f'{sorted(s.value for s in ChannelState)}\n',
        )
        return 2

    # Decide which Redis keys to walk and how:
    # SCHEDULED + PENDING_RESOLUTION live in zsets (score is
    # meaningful); every other state lives in a hash.
    scan_plan: list[tuple[str, str, int | None]] = []
    if state is ChannelState.SCHEDULED:
        num_tiers: int = queue.num_tiers
        if ns.tier is not None:
            if not (0 <= ns.tier < num_tiers):
                sys.stderr.write(
                    f'--tier must be in [0, {num_tiers}); '
                    f'got {ns.tier}\n',
                )
                return 2
            scan_plan.append(
                (queue.scheduled_tier_key(ns.tier), 'zset', ns.tier),
            )
        else:
            for t in range(num_tiers):
                scan_plan.append(
                    (queue.scheduled_tier_key(t), 'zset', t),
                )
    elif state is ChannelState.PENDING_RESOLUTION:
        if ns.tier is not None:
            sys.stderr.write(
                '--tier is only meaningful for '
                'state=scheduled\n',
            )
            return 2
        scan_plan.append(
            (queue.unresolved_key(), 'zset', None),
        )
    else:
        if ns.tier is not None:
            sys.stderr.write(
                '--tier is only meaningful for '
                'state=scheduled\n',
            )
            return 2
        scan_plan.append(
            (queue.state_key(state), 'hash', None),
        )

    out_path: str | None = ns.output
    if out_path is None or out_path == '-':
        out = sys.stdout
        close_out: bool = False
    else:
        out = open(out_path, 'w', encoding='utf-8')
        close_out = True

    emitted: int = 0
    batch_size: int = max(ns.batch_size, 1)
    try:
        for key, kind, tier in scan_plan:
            if ns.limit is not None and emitted >= ns.limit:
                break
            async for record in _iter_state_members(
                queue, redis, key, kind, tier, state_label,
                batch_size,
            ):
                out.write(json.dumps(record) + '\n')
                emitted += 1
                if (
                    ns.limit is not None
                    and emitted >= ns.limit
                ):
                    break
    finally:
        if close_out:
            out.close()

    sys.stderr.write(
        f'exported {emitted} {state_label} record(s)\n',
    )
    return 0


async def _iter_state_members(
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
    key: str,
    kind: str,
    tier: int | None,
    state_label: str,
    batch_size: int,
):
    '''Yield one merged dict per member of ``key``.

    ``kind`` is ``'zset'`` (scheduled / unresolved) or
    ``'hash'`` (terminal states); the queue iterator includes the
    member's score for a zset and ``None`` for a hash.
    '''
    pairs: list[tuple[str, float | None]] = []
    async for member, score in queue.iter_key_members(
        key, kind, batch_size=batch_size,
    ):
        pairs.append((member, score))
        if len(pairs) >= batch_size:
            batch_records: list[tuple[str, dict[str, object]]] = (
                await _build_batch_records(
                    queue, redis, pairs, state_label, tier,
                )
            )
            for _member, record in batch_records:
                yield record
            pairs = []
    if not pairs:
        return
    batch_records = await _build_batch_records(
        queue, redis, pairs, state_label, tier,
    )
    for _member, record in batch_records:
        yield record


async def _build_batch_records(
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
    pairs: list[tuple[str, float | None]],
    state_label: str,
    tier: int | None,
) -> list[tuple[str, dict[str, object]]]:
    '''Build one merged export record per ``(member, score)`` pair and
    enrich the batch with creator-map handles via a single HMGET.'''
    batch_records: list[tuple[str, dict[str, object]]] = []
    for member, score in pairs:
        meta: dict[str, str] = await queue.get_meta(member)
        record: dict[str, object] = dict(
            _format_meta_for_output(meta),
        )
        record['member'] = member
        record['state'] = state_label
        if score is not None:
            record['score'] = score
        if tier is not None:
            record['tier'] = tier
        batch_records.append((member, record))
    await _attach_channel_handles(redis, batch_records)
    return batch_records


_RSS_TIER_FLAG_HINT: str = (
    '--tier is only meaningful for kind=queue\n'
)


async def _build_rss_scan_plan(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
    batch_size: int,
) -> tuple[list[tuple[str, str, int | None]], int | None]:
    '''Return ``(scan_plan, error_rc)``.

    On argument-validation failure writes to stderr and
    returns ``([], 2)``. Otherwise returns the plan and
    ``None``.
    '''
    kind: str = ns.kind
    if kind in ('creators', 'suppressed', 'tiers'):
        if ns.tier is not None:
            sys.stderr.write(_RSS_TIER_FLAG_HINT)
            return [], 2
        # The tiers hash holds one field per active channel.
        source: str = 'tiers' if kind == 'creators' else kind
        return [(f'rss:youtube:{source}', kind, None)], None
    if kind == 'queue':
        if ns.tier is not None:
            return [(
                f'rss:youtube:queue:{ns.tier}',
                kind, ns.tier,
            )], None
        return await _discover_rss_queue_tiers(
            redis, batch_size,
        ), None
    sys.stderr.write(f'unknown kind: {kind!r}\n')
    return [], 2


async def _discover_rss_queue_tiers(
    redis: aioredis.Redis,
    batch_size: int,
) -> list[tuple[str, str, int | None]]:
    '''SCAN ``rss:youtube:queue:*`` and return a scan plan
    sorted by numeric tier. Keys whose suffix isn't a valid
    int are skipped.
    '''
    tier_keys: list[tuple[int, str]] = []
    async for key in redis.scan_iter(
        match='rss:youtube:queue:*',
        count=batch_size,
    ):
        suffix: str = key.rsplit(':', 1)[-1]
        try:
            tier_keys.append((int(suffix), key))
        except ValueError:
            continue
    return [
        (key, 'queue', tier)
        for tier, key in sorted(tier_keys)
    ]


async def cmd_export_rss(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    '''Stream RSS-side inventory as JSON Lines.

    Walks one of the ``rss:youtube:*`` keys depending on
    ``ns.kind`` and emits one record per channel:

    * ``creators`` — every channel in ``rss:youtube:tiers``
      (active RSS inventory), with its handle from
      ``youtube:creator_map`` as label (null when unknown).
    * ``suppressed`` — every ``channel_id -> JSON envelope``
      from ``rss:youtube:suppressed``. The envelope's fields
      (``reason``, ``source``, ``ts``) are merged into the
      record when parseable; on parse failure the raw value
      is preserved under ``raw_value``.
    * ``tiers`` — every ``channel_id -> tier_str`` mapping
      from ``rss:youtube:tiers`` (RSS polling tier per
      channel). Tier value is also parsed to ``int`` when
      possible.
    * ``queue`` — every ``channel_id -> score`` member of
      ``rss:youtube:queue:<tier>``. Score is the next-poll
      due time. ``--tier`` pins one tier; otherwise every
      discoverable tier key is iterated.
    '''
    batch_size: int = max(ns.batch_size, 1)
    scan_plan: list[tuple[str, str, int | None]]
    err_rc: int | None
    scan_plan, err_rc = await _build_rss_scan_plan(
        ns, queue, redis, batch_size,
    )
    if err_rc is not None:
        return err_rc

    out_path: str | None = ns.output
    if out_path is None or out_path == '-':
        out = sys.stdout
        close_out: bool = False
    else:
        out = open(out_path, 'w', encoding='utf-8')
        close_out = True

    emitted: int = 0
    try:
        for key, kind, tier in scan_plan:
            if ns.limit is not None and emitted >= ns.limit:
                break
            async for record in _iter_rss_members(
                redis, key, kind, tier, batch_size,
            ):
                out.write(json.dumps(record) + '\n')
                emitted += 1
                if (
                    ns.limit is not None
                    and emitted >= ns.limit
                ):
                    break
    finally:
        if close_out:
            out.close()

    sys.stderr.write(
        f'exported {emitted} rss-{ns.kind} record(s)\n',
    )
    return 0


def _rss_tiers_record(
    channel_id: str, value: str,
) -> dict[str, object]:
    parsed: object
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = value
    return {
        'channel_id': channel_id,
        'kind': 'tiers',
        'tier': parsed,
    }


def _rss_suppressed_record(
    channel_id: str, value: str,
) -> dict[str, object]:
    record: dict[str, object] = {
        'channel_id': channel_id,
        'kind': 'suppressed',
    }
    try:
        envelope: object = json.loads(value)
    except (TypeError, ValueError):
        record['raw_value'] = value
        return record
    if not isinstance(envelope, dict):
        record['raw_value'] = value
        return record
    for k_field, v_field in envelope.items():
        if k_field in record:
            continue
        record[k_field] = v_field
    return record


_RSS_HASH_BUILDERS: dict[
    str, Callable[[str, str], dict[str, object]],
] = {
    'tiers': _rss_tiers_record,
    'suppressed': _rss_suppressed_record,
}


async def _iter_rss_members(
    redis: aioredis.Redis,
    key: str,
    kind: str,
    tier: int | None,
    batch_size: int,
):
    '''Yield one dict per channel in the RSS key.

    Shape depends on ``kind``; per-kind builders live in
    ``_RSS_HASH_BUILDERS`` (for the hash-backed inventories)
    and inline for ``creators`` (which adds the handles) and
    ``queue`` (which is a zset).
    '''
    if kind == 'queue':
        async for record in _iter_rss_queue(
            redis, key, tier, batch_size,
        ):
            yield record
        return
    if kind == 'creators':
        async for record in _iter_rss_creators(redis, key, batch_size):
            yield record
        return
    builder: Callable[
        [str, str], dict[str, object],
    ] = _RSS_HASH_BUILDERS[kind]
    async for record in _iter_rss_hash(
        redis, key, builder, batch_size,
    ):
        yield record


async def _iter_rss_creators(
    redis: aioredis.Redis,
    key: str,
    batch_size: int,
):
    cursor: int = 0
    while True:
        cursor, items_map = await redis.hscan(
            key, cursor=cursor, count=batch_size,
        )
        channel_ids: list[str] = list(items_map)
        labels: list[str | None] = (
            await redis.hmget(_CREATOR_MAP_KEY, channel_ids)
            if channel_ids else []
        )
        for channel_id, label in zip(channel_ids, labels):
            yield {
                'channel_id': channel_id,
                'kind': 'creators',
                'label': label,
            }
        if cursor == 0:
            return


async def _iter_rss_queue(
    redis: aioredis.Redis,
    key: str,
    tier: int | None,
    batch_size: int,
):
    cursor: int = 0
    while True:
        cursor, items = await redis.zscan(
            key, cursor=cursor, count=batch_size,
        )
        for channel_id, score in items:
            yield {
                'channel_id': channel_id,
                'kind': 'queue',
                'tier': tier,
                'score': float(score),
            }
        if cursor == 0:
            return


async def _iter_rss_hash(
    redis: aioredis.Redis,
    key: str,
    builder: Callable[[str, str], dict[str, object]],
    batch_size: int,
):
    cursor: int = 0
    while True:
        cursor, items_map = await redis.hscan(
            key, cursor=cursor, count=batch_size,
        )
        for channel_id, value in items_map.items():
            yield builder(channel_id, value)
        if cursor == 0:
            return


async def _scan_channel_placements(
    queue: RedisChannelScrapeQueue,
    tier_keys: list[tuple[int, str]],
    batch_size: int,
) -> list[tuple[str, int, float]]:
    '''Snapshot one placement per member before any mutation starts.'''
    placements: dict[str, tuple[int, float]] = {}
    for tier, key in tier_keys:
        async for member, score in queue.iter_key_members(
            key, 'zset', batch_size=batch_size,
        ):
            placements.setdefault(
                member, (tier, float(score or 0.0)),
            )
    return [
        (member, tier, score)
        for member, (tier, score) in placements.items()
    ]


async def _scan_rss_placements(
    redis: aioredis.Redis,
    tier_keys: list[tuple[int, str]],
    batch_size: int,
) -> list[tuple[str, int, float]]:
    '''Snapshot one placement per RSS member before any mutation.'''
    placements: dict[str, tuple[int, float]] = {}
    for tier, key in tier_keys:
        cursor: int = 0
        while True:
            cursor, items = await redis.zscan(
                key, cursor=cursor, count=batch_size,
            )
            for member, score in items:
                placements.setdefault(
                    member, (tier, float(score)),
                )
            if cursor == 0:
                break
    return [
        (member, tier, score)
        for member, (tier, score) in placements.items()
    ]


async def _move_rss_member(
    redis: aioredis.Redis,
    source_key: str,
    target_key: str,
    tiers_key: str,
    tier_field: str,
    new_tier: int,
    member: str,
) -> float | None:
    '''Atomically move a still-scheduled RSS member, preserving its
    score.

    WATCH prevents a worker claim between the read and write from
    resurrecting an in-flight member.
    '''
    watched_keys: list[str] = list(dict.fromkeys(
        [source_key, target_key],
    ))
    while True:
        async with redis.pipeline(
            transaction=True,
        ) as pipe:
            try:
                await pipe.watch(*watched_keys)
                scores: list[float | None] = [
                    await pipe.zscore(key, member)
                    for key in watched_keys
                ]
                current_scores: list[float] = [
                    float(score)
                    for score in scores
                    if score is not None
                ]
                if not current_scores:
                    await pipe.unwatch()
                    return None
                score: float = min(current_scores)
                pipe.multi()
                for key in watched_keys:
                    pipe.zrem(key, member)
                pipe.zadd(target_key, {member: score})
                pipe.hset(
                    tiers_key,
                    tier_field,
                    str(new_tier),
                )
                await pipe.execute()
                return score
            except WatchError:
                continue


def _subscriber_count_from_data(
    data: dict,
) -> int | None:
    count: object = data.get('subscriber_count')
    if isinstance(count, int) and not isinstance(count, bool) and count >= 0:
        return count
    return None


async def _read_local_subscriber_count(
    fm: AssetFileManagement,
    channel_id: str,
) -> tuple[int | None, str | None]:
    '''Return the newest subscriber count in the channel's local
    records, complete and partial, and where it was found.'''
    record: LocalChannelRecord
    async for record in iter_local_channel_records(fm, channel_id):
        count: int | None = _subscriber_count_from_data(record.data)
        if count is not None:
            return count, 'uploaded' if record.uploaded else 'current'
    return None, None


class _RetierSubscriberCounts:
    def __init__(
        self,
        settings: YtChannelQueueSettings,
        queue: RedisChannelScrapeQueue,
        redis: aioredis.Redis,
    ) -> None:
        self._settings: YtChannelQueueSettings = settings
        self._queue: RedisChannelScrapeQueue = queue
        self._redis: aioredis.Redis = redis
        self._fm: AssetFileManagement = AssetFileManagement(
            settings.channel_data_directory,
        )
        self._client: ExchangeClient | None = None
        self._client_setup_attempted: bool = False
        self._cache: dict[
            str, tuple[int | None, str | None]
        ] = {}

    async def resolve(
        self,
        channel_id: str,
    ) -> tuple[int | None, str | None]:
        cached: tuple[int | None, str | None] | None = (
            self._cache.get(channel_id)
        )
        if cached is not None:
            return cached
        meta: dict[str, str] = await self._queue.get_meta(
            f'i:{channel_id}',
        )
        raw_count: str | None = meta.get('subscriber_count')
        count: int | None = None
        if raw_count is not None:
            try:
                parsed_count: int = int(raw_count)
                if parsed_count >= 0:
                    count = parsed_count
            except ValueError:
                pass
        result: tuple[int | None, str | None] = (
            (count, 'redis')
            if count is not None
            else await _read_local_subscriber_count(
                self._fm, channel_id,
            )
        )
        if result[0] is None:
            result = await self._read_api(channel_id)
        if result[0] is not None and result[1] != 'redis':
            await self._queue.set_meta(
                f'i:{channel_id}',
                subscriber_count=str(result[0]),
            )
        self._cache[channel_id] = result
        return result

    async def _read_api(
        self,
        channel_id: str,
    ) -> tuple[int | None, str | None]:
        if self._client is None:
            if self._client_setup_attempted:
                return None, None
            self._client_setup_attempted = True
            try:
                self._client = await ExchangeClient.setup(
                    self._settings.api_key_id or '',
                    self._settings.api_key_secret or '',
                    self._settings.exchange_url,
                )
            except Exception:
                return None, None
        identifier: str | None = await self._redis.hget(
            _CREATOR_MAP_KEY, channel_id,
        )
        identifier = identifier or channel_id
        url: str = (
            f'{self._client.exchange_url.rstrip("/")}'
            f'{ExchangeClient.GET_CONTENT_API}'
            f'/youtube/channel/{quote(identifier, safe="@")}'
        )
        try:
            response: Response = await self._client.get(url)
            if response.status_code != 200:
                return None, None
            data: object = response.json()
            if not isinstance(data, dict):
                return None, None
            count: int | None = _subscriber_count_from_data(data)
            if count is None:
                return None, None
            return count, 'api'
        except Exception:
            return None, None

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()


async def cmd_retier(
    ns: Namespace,
    queue: RedisChannelScrapeQueue,
    redis: aioredis.Redis,
) -> int:
    '''Recompute scheduled queue tiers from subscriber counts.'''
    settings: YtChannelQueueSettings = YtChannelQueueSettings()
    if not settings.channel_data_directory:
        sys.stderr.write(
            'YOUTUBE_CHANNEL_DATA_DIR is required for retier\n',
        )
        return 2

    resolver: _RetierSubscriberCounts = _RetierSubscriberCounts(
        settings, queue, redis,
    )
    batch_size: int = max(ns.batch_size, 1)
    inspected: int = 0
    inspected_ids: set[str] = set()
    seen_placements: set[str] = set()
    moved: dict[str, dict[tuple[int, int], int]] = {
        'channel': {},
        'rss': {},
    }

    def select_channel(channel_id: str) -> bool:
        nonlocal inspected
        if channel_id in inspected_ids:
            return True
        if ns.limit is not None and inspected >= ns.limit:
            return False
        inspected_ids.add(channel_id)
        inspected += 1
        return True

    channel_tier_keys: list[tuple[int, str]] = []
    channel_placements: list[tuple[str, int, float]] = []
    if ns.queue in ('channel', 'both'):
        channel_tier_keys = (
            await queue.scan_scheduled_tier_keys(
                batch_size=batch_size,
            )
        )
        channel_placements = await _scan_channel_placements(
            queue, channel_tier_keys, batch_size,
        )

    rss_tier_keys: list[tuple[int, str]] = []
    rss_placements: list[tuple[str, int, float]] = []
    rss_tiers: list[TierConfig] = []
    if ns.queue in ('rss', 'both'):
        rss_tiers = parse_priority_queues(
            settings.rss_priority_queues,
        )
        rss_scan_plan: list[tuple[str, str, int | None]] = (
            await _discover_rss_queue_tiers(
                redis, batch_size,
            )
        )
        rss_tier_keys = [
            (tier, key)
            for key, _, tier in rss_scan_plan
            if tier is not None
        ]
        rss_placements = await _scan_rss_placements(
            redis, rss_tier_keys, batch_size,
        )

    channel_ids: set[str] = {
        member[2:] if member.startswith('i:') else member
        for member, _, _ in channel_placements
    }
    channel_ids.update(
        channel_id for channel_id, _, _ in rss_placements
    )
    total: int = len(channel_ids)
    if ns.limit is not None:
        total = min(total, ns.limit)

    def write_status() -> None:
        move_parts: list[str] = []
        for queue_name in ('channel', 'rss'):
            if ns.queue not in (queue_name, 'both'):
                continue
            transitions: dict[tuple[int, int], int] = moved[queue_name]
            details: str = ','.join(
                f'{old_tier}->{new_tier}:{count}'
                for (old_tier, new_tier), count in sorted(
                    transitions.items(),
                )
            )
            move_parts.append(
                f'{queue_name}[{details or "none"}]'
            )
        remaining: int = max(total - inspected, 0)
        sys.stderr.write(
            f'\r\033[Kretier processed={inspected} '
            f'remaining={remaining} '
            f'moved={" ".join(move_parts)}',
        )
        sys.stderr.flush()

    def record_move(
        queue_name: str,
        old_tier: int,
        new_tier: int,
    ) -> None:
        transition: tuple[int, int] = (old_tier, new_tier)
        transitions: dict[tuple[int, int], int] = moved[queue_name]
        transitions[transition] = transitions.get(transition, 0) + 1

    try:
        for member, old_tier, _score in channel_placements:
            placement_key: str = f'channel:{member}'
            if placement_key in seen_placements:
                continue
            seen_placements.add(placement_key)
            if not member.startswith('i:'):
                if select_channel(member):
                    write_status()
                continue
            channel_id: str = member[2:]
            if not select_channel(channel_id):
                continue
            subscriber_count: int | None
            subscriber_count, _ = await resolver.resolve(
                channel_id,
            )
            if subscriber_count is None:
                write_status()
                continue
            channel_meta: dict[str, str] = await queue.get_meta(
                member,
            )
            new_tier: int = (
                queue.topic_tier(subscriber_count)
                if channel_meta.get('topic') == '1'
                else queue.tier_for_sub_count(subscriber_count)
            )
            if new_tier == old_tier:
                write_status()
                continue
            was_applied: bool = False
            if ns.apply:
                moved_score: float | None = (
                    await queue.move_scheduled_member(
                        old_tier,
                        new_tier,
                        tier_field=channel_id,
                        new_tier=new_tier,
                        member=member,
                    )
                )
                if moved_score is not None:
                    was_applied = True
            if not ns.apply or was_applied:
                record_move('channel', old_tier, new_tier)
            write_status()

        for channel_id, old_tier, _score in rss_placements:
            placement_key = f'rss:{channel_id}'
            if placement_key in seen_placements:
                continue
            seen_placements.add(placement_key)
            if not select_channel(channel_id):
                continue
            subscriber_count, _ = await resolver.resolve(
                channel_id,
            )
            if subscriber_count is None:
                write_status()
                continue
            new_tier = tier_for_subscriber_count(
                rss_tiers, subscriber_count,
            )
            if new_tier == old_tier:
                write_status()
                continue
            was_applied = False
            if ns.apply:
                moved_score = await _move_rss_member(
                    redis,
                    f'rss:youtube:queue:{old_tier}',
                    f'rss:youtube:queue:{new_tier}',
                    'rss:youtube:tiers',
                    channel_id,
                    new_tier,
                    channel_id,
                )
                if moved_score is not None:
                    was_applied = True
            if not ns.apply or was_applied:
                record_move('rss', old_tier, new_tier)
            write_status()
    finally:
        await resolver.close()

    write_status()
    sys.stderr.write('\n')
    return 0


_HANDLERS['count'] = cmd_count
_HANDLERS['stats'] = cmd_stats
_HANDLERS['show'] = cmd_show
_HANDLERS['search'] = cmd_search
_HANDLERS['add'] = cmd_add
_HANDLERS['remove'] = cmd_remove
_HANDLERS['rescrape'] = cmd_rescrape
_HANDLERS['mark'] = cmd_mark
_HANDLERS['unmark'] = cmd_unmark
_HANDLERS['import'] = cmd_import
_HANDLERS['ingest-sentinels'] = cmd_ingest_sentinels
_HANDLERS['backfill-rss'] = cmd_backfill_rss
_HANDLERS['reconcile'] = cmd_reconcile
_HANDLERS['retier'] = cmd_retier
_HANDLERS['requeue-topic'] = cmd_requeue_topic
_HANDLERS['export'] = cmd_export
_HANDLERS['export-rss'] = cmd_export_rss


async def main_async(argv: list[str]) -> int:
    parser: ArgumentParser = _build_parser()
    ns: Namespace = parser.parse_args(argv)
    if not ns.command or ns.command not in _HANDLERS:
        sys.stderr.write(
            f'unknown or missing command: '
            f'{ns.command!r}\n'
        )
        raise SystemExit(2)
    settings: YtChannelQueueSettings = (
        YtChannelQueueSettings()
    )
    redis: aioredis.Redis = redis_from_url(
        settings.redis_dsn,
        component='yt-channel-queue-cli',
        decode_responses=True,
        max_connections=1,
    )
    queue: ChannelScrapeQueue = channel_queue_from_settings(
        ChannelScrapeQueueSettings(), redis,
    )
    try:
        if not isinstance(queue, RedisChannelScrapeQueue):
            needs_replace: bool = (
                ns.command == 'import'
                and bool(getattr(ns, 'replace', False))
            )
            if ns.command in _REDIS_ONLY_COMMANDS or needs_replace:
                sys.stderr.write(
                    f'{ns.command} needs '
                    f'CHANNEL_QUEUE_BACKEND=redis\n'
                )
                return 2
        return await _HANDLERS[ns.command](ns, queue, redis)
    except RedisConnectionError as exc:
        sys.stderr.write(
            f'redis connection failed: {exc}\n'
        )
        return 1
    finally:
        await redis.aclose()


def main() -> None:
    raise SystemExit(
        asyncio.run(main_async(sys.argv[1:])),
    )


if __name__ == '__main__':
    main()
