#!/usr/bin/env python3
'''Operator CLI for the video scrape queue.

See docs/superpowers/specs/2026-05-18-video-scrape-queue-design.md
for the vocabulary.
'''

from __future__ import annotations

import argparse
import asyncio
import csv
import dataclasses
import json
import os
import re
import sys
from pathlib import Path
from typing import Awaitable, Callable, Iterator

import httpx2 as httpx  # ExchangeClient raises httpx2 exception classes
import redis.asyncio as aioredis
from pydantic import AliasChoices, Field
from pydantic_settings import (
    BaseSettings,
    SettingsConfigDict,
)

from scrape_exchange.exchange_client import ExchangeClient
from scrape_exchange.backlog_server_queue import BacklogServerUnsupported
from scrape_exchange.redis_client import redis_from_url
from scrape_exchange.scrape_api import get_data_by_param
from scrape_exchange.video_queue_factory import make_video_scrape_queue
from scrape_exchange.video_scrape_queue import (
    VideoScrapeQueue,
    VideoScrapeQueueSettings,
    VideoState,
)


_VIDEO_ID_RE: re.Pattern[str] = re.compile(
    r'^[A-Za-z0-9_-]{11}$',
)
_ENQUEUE_POLICY_BATCH_SIZE: int = 1_000


_Handler = Callable[
    [argparse.Namespace, VideoScrapeQueue],
    Awaitable[int],
]


class YtVideoQueueSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file='.env',
        env_file_encoding='utf-8',
        populate_by_name=True,
        extra='ignore',
    )
    redis_dsn: str = Field(
        default='redis://localhost:6379/0',
    )
    # Mirror the field names used by ScraperSettings / VideoSettings
    # so the CLI reads the same .env entries the scraper does. Used
    # by the four-source 'scraped before' check (see the design at
    # docs/superpowers/specs/2026-06-05-video-queue-force-rescrape-design.md).
    exchange_url: str = Field(
        default='https://scrape.exchange',
        validation_alias=AliasChoices(
            'EXCHANGE_URL', 'exchange_url',
        ),
    )
    api_key_id: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'API_KEY_ID', 'api_key_id',
        ),
    )
    api_key_secret: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'API_KEY_SECRET', 'api_key_secret',
        ),
    )
    schema_version: str = Field(
        default='0.0.2',
        validation_alias=AliasChoices(
            'SCHEMA_VERSION', 'schema_version',
        ),
    )


def _add_enqueue_policy_flags(
    parser: argparse.ArgumentParser,
) -> None:
    '''Register the shared skip/force flags on add and import.'''
    parser.add_argument(
        '--force', action='store_true',
        help=(
            'scrape regardless of whether the video was already '
            'scraped before (revives terminal records and tags '
            'them so the scraper scrapes them again)'
        ),
    )
    parser.add_argument(
        '--no-remote-check', action='store_true',
        help=(
            'skip the scrape.exchange API existence check (the '
            'expensive per-id lookup); use only the queue\'s '
            'upload and terminal state to decide'
        ),
    )
    parser.add_argument('--channel-id', default=None)
    parser.add_argument('--channel-handle', default=None)
    parser.add_argument('--channel-url', default=None)
    parser.add_argument(
        '--channel-is-verified',
        action='store_true',
        default=None,
    )


def _build_parser() -> argparse.ArgumentParser:
    p: argparse.ArgumentParser = (
        argparse.ArgumentParser(
            prog='yt_video_queue',
        )
    )
    sub = p.add_subparsers(dest='command')
    sub.required = False
    c_count = sub.add_parser('count')
    c_count.add_argument('--state')
    sub.add_parser('stats')
    c_show = sub.add_parser('show')
    c_show.add_argument('video_id')

    c_add = sub.add_parser('add')
    c_add.add_argument('video_ids', nargs='*')
    c_add.add_argument(
        '--file', metavar='FILE',
        help='file with one video_id per line',
    )
    c_add.add_argument('--source', default='cli')
    _add_enqueue_policy_flags(c_add)

    c_remove = sub.add_parser('remove')
    c_remove.add_argument('video_ids', nargs='+')
    c_remove.add_argument('--note', default=None)

    c_rescrape = sub.add_parser('rescrape')
    c_rescrape.add_argument('video_ids', nargs='+')

    c_mark = sub.add_parser('mark')
    c_mark.add_argument('video_id')
    c_mark.add_argument(
        'state',
        help='one of: unavailable, failed, removed, too_old',
    )
    c_mark.add_argument('--note', default=None)

    c_unmark = sub.add_parser('unmark')
    c_unmark.add_argument('video_id')

    c_import = sub.add_parser('import')
    c_import.add_argument(
        'file', metavar='FILE',
        help=(
            'text, CSV, or JSONL file containing video_ids'
        ),
    )
    c_import.add_argument('--source', default='migration')
    _add_enqueue_policy_flags(c_import)

    c_ingest = sub.add_parser('ingest-sentinels')
    c_ingest.add_argument(
        'directory', nargs='?',
        default='/data/videos',
    )

    c_search = sub.add_parser('search')
    c_search.add_argument('pattern')
    c_search.add_argument(
        '--by',
        choices=['last_error', 'source'],
    )

    return p


async def cmd_count(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    counts: dict[VideoState, int] = (
        await queue.count_by_state()
    )
    if ns.state:
        try:
            state: VideoState = VideoState(ns.state)
        except ValueError:
            sys.stderr.write(
                f'unknown state: {ns.state!r}\n',
            )
            return 2
        sys.stdout.write(
            f'{counts.get(state, 0)}\n',
        )
    else:
        total: int = sum(counts.values())
        sys.stdout.write(f'{total}\n')
    return 0


async def cmd_stats(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    counts: dict[VideoState, int] = (
        await queue.count_by_state()
    )
    sys.stdout.write(
        f'{"state":<15} {"count":>12}\n',
    )
    for s in VideoState:
        n: int = counts.get(s, 0)
        sys.stdout.write(
            f'{s.value:<15} {n:>12}\n',
        )
    return 0


async def cmd_show(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    meta: dict[str, str] = (
        await queue.get_meta(ns.video_id)
    )
    if not meta:
        sys.stderr.write(
            f'no video found for {ns.video_id!r}\n',
        )
        return 1
    for field, val in meta.items():
        sys.stdout.write(f'{field:<22}{val}\n')
    return 0


def _parse_video_ids(text: str) -> list[str]:
    '''Return valid video_ids from newline-delimited text.

    Blank lines and lines starting with '#' are skipped.
    Lines that don't match the video_id pattern are warned
    to stderr and skipped.
    '''
    ids: list[str] = []
    for raw in text.splitlines():
        vid: str = raw.strip()
        if not vid or vid.startswith('#'):
            continue
        if not _VIDEO_ID_RE.match(vid):
            sys.stderr.write(
                f'skipping invalid video_id: {vid!r}\n',
            )
            continue
        ids.append(vid)
    return ids


def _read_import_video_ids(path: Path) -> list[str]:
    '''Read video_ids from a text, CSV, or JSONL file.'''
    suffix: str = path.suffix.lower()
    if suffix == '.csv':
        candidates: list[str] = []
        with path.open(newline='', encoding='utf-8') as file:
            for row in csv.reader(file):
                if row:
                    candidates.append(row[0])
        return _parse_video_ids('\n'.join(candidates))

    if suffix in {'.jsonl', '.ndjson'}:
        candidates = []
        with path.open(encoding='utf-8') as file:
            for line_number, raw in enumerate(file, start=1):
                if not raw.strip():
                    continue
                try:
                    record: object = json.loads(raw)
                except json.JSONDecodeError as exc:
                    sys.stderr.write(
                        f'skipping invalid JSONL line '
                        f'{line_number}: {exc.msg}\n',
                    )
                    continue
                if not isinstance(record, dict):
                    sys.stderr.write(
                        f'skipping JSONL line {line_number}: '
                        'expected an object\n',
                    )
                    continue
                video_id: object = record.get('video_id')
                if not isinstance(video_id, str):
                    sys.stderr.write(
                        f'skipping JSONL line {line_number}: '
                        'missing string video_id\n',
                    )
                    continue
                candidates.append(video_id)
        return _parse_video_ids('\n'.join(candidates))

    return _parse_video_ids(path.read_text(encoding='utf-8'))


# Cheap -> expensive order for the 'scraped before' sources.
_API_CHECK_CONCURRENCY: int = 8


@dataclasses.dataclass
class _ScrapedBeforeSources:
    '''Collaborators for the 'scraped before' check.

    ``exchange_client`` may be ``None`` when that source is
    unavailable (fail-open). ``warnings`` lists the skipped sources
    for the operator.
    '''

    exchange_client: ExchangeClient | None
    warnings: list[str]


@dataclasses.dataclass
class FilterResult:
    survivors: list[str]
    processed: int
    duplicates: int
    already_scraped: dict[str, int]


@dataclasses.dataclass
class EnqueueReport:
    processed: int = 0
    added: int = 0
    duplicates: int = 0
    forced: bool = False
    revived: int = 0
    forced_pending: int = 0
    already_scraped: dict[str, int] = dataclasses.field(
        default_factory=lambda: {
            'uploaded': 0, 'scraped': 0, 'terminal': 0, 'api': 0,
        },
    )

    def add(self, other: 'EnqueueReport') -> None:
        self.processed += other.processed
        self.added += other.added
        self.duplicates += other.duplicates
        self.revived += other.revived
        self.forced_pending += other.forced_pending
        self.forced = self.forced or other.forced
        for key, value in other.already_scraped.items():
            self.already_scraped[key] = (
                self.already_scraped.get(key, 0) + value
            )


def _chunks(
    items: list[str], size: int = _ENQUEUE_POLICY_BATCH_SIZE,
) -> Iterator[list[str]]:
    for i in range(0, len(items), size):
        yield items[i:i + size]


async def _build_sources(
    settings: 'YtVideoQueueSettings', *, remote_check: bool,
) -> _ScrapedBeforeSources:
    '''Construct the 'scraped before' collaborators from settings.

    Missing credentials disable the API source (fail-open) and append
    a warning rather than failing.
    '''
    warnings: list[str] = []
    exchange_client: ExchangeClient | None = None
    if remote_check:
        if settings.api_key_id and settings.api_key_secret:
            try:
                exchange_client = await ExchangeClient.setup(
                    settings.api_key_id,
                    settings.api_key_secret,
                    settings.exchange_url,
                )
            except Exception as exc:
                warnings.append(
                    f'api check skipped: auth failed: {exc}',
                )
                exchange_client = None
            else:
                if not exchange_client.authenticated_username:
                    warnings.append(
                        'api check skipped: no uploader '
                        'username in JWT',
                    )
        else:
            warnings.append(
                'api check skipped: API_KEY_ID/API_KEY_SECRET '
                'not set',
            )
    return _ScrapedBeforeSources(
        exchange_client=exchange_client,
        warnings=warnings,
    )


async def _source_done(
    video_ids: list[str], queue: VideoScrapeQueue,
) -> tuple[list[str], int, int]:
    '''Source 1: upload state from the video queue. Returns the ids
    still to check, and how many were uploaded and how many scraped
    but not yet uploaded. The queue's API fallback stays off: source
    4 is this tool's own API check.'''
    if not video_ids:
        return [], 0, 0
    try:
        done: dict[str, bool] = await queue.done_many(
            video_ids, api_fallback=False,
        )
        uploaded: dict[str, bool] = await queue.uploaded_many(
            video_ids, api_fallback=False,
        )
    except Exception:
        return list(video_ids), 0, 0  # fail-open
    pending: list[str] = []
    uploaded_hits: int = 0
    scraped_hits: int = 0
    for vid in video_ids:
        if uploaded.get(vid) is True:
            uploaded_hits += 1
        elif done.get(vid) is True:
            scraped_hits += 1
        else:
            pending.append(vid)
    return pending, uploaded_hits, scraped_hits


async def _source_terminal(
    video_ids: list[str], queue: VideoScrapeQueue,
) -> tuple[list[str], int, int]:
    '''Source 2: terminal queue state (queued -> duplicate).'''
    pending: list[str] = []
    terminal_hits: int = 0
    duplicates: int = 0
    for vid in video_ids:
        try:
            state: VideoState | None = await queue.get_state(vid)
        except Exception:
            state = None
        if state is not None and (
            state in VideoState.terminal_states()
        ):
            terminal_hits += 1
        elif state == VideoState.QUEUED:
            duplicates += 1
        else:
            pending.append(vid)
    return pending, terminal_hits, duplicates


async def _source_api(
    video_ids: list[str],
    *,
    exchange_client: ExchangeClient | None,
    schema_version: str,
    remote_check: bool,
    concurrency: int,
) -> tuple[list[str], list[str]]:
    '''Source 4: scrape.exchange API existence, scoped to our
    uploader. A 200 means we already uploaded it; 404 means not;
    any other error fails open (treated as not scraped). Returns the
    ids still pending and the ids the API confirmed.'''
    enabled: bool = (
        remote_check
        and exchange_client is not None
        and bool(exchange_client.authenticated_username)
    )
    if not enabled or not video_ids:
        return list(video_ids), []
    assert exchange_client is not None
    username: str = exchange_client.authenticated_username or ''
    sem: asyncio.Semaphore = asyncio.Semaphore(concurrency)

    async def _exists(vid: str) -> bool | None:
        async with sem:
            try:
                await get_data_by_param(
                    exchange_client,
                    username=username,
                    platform='youtube',
                    entity='video',
                    version=schema_version,
                    platform_content_id=vid,
                )
                return True
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 404:
                    return False
                return None
            except Exception:
                return None

    results: list[bool | None] = await asyncio.gather(
        *[_exists(vid) for vid in video_ids],
    )
    pending: list[str] = []
    confirmed: list[str] = []
    for vid, found in zip(video_ids, results):
        if found is True:
            confirmed.append(vid)
        else:
            pending.append(vid)
    return pending, confirmed


async def _filter_already_scraped(
    video_ids: list[str],
    *,
    queue: VideoScrapeQueue,
    exchange_client: ExchangeClient | None,
    schema_version: str,
    remote_check: bool,
    concurrency: int = _API_CHECK_CONCURRENCY,
) -> FilterResult:
    '''Partition *video_ids* into survivors (to enqueue) and ids
    already scraped before, checking sources cheap -> expensive and
    short-circuiting per id. Unavailable sources are skipped
    (fail-open).
    '''
    already: dict[str, int] = {
        'uploaded': 0, 'scraped': 0, 'terminal': 0, 'api': 0,
    }
    processed: int = len(video_ids)

    pending: list[str]
    pending, already['uploaded'], already['scraped'] = (
        await _source_done(video_ids, queue)
    )
    pending, already['terminal'], duplicates = (
        await _source_terminal(pending, queue)
    )
    confirmed: list[str]
    pending, confirmed = await _source_api(
        pending,
        exchange_client=exchange_client,
        schema_version=schema_version,
        remote_check=remote_check,
        concurrency=concurrency,
    )
    already['api'] = len(confirmed)
    if confirmed:
        # Record what the API confirmed, so the queue answers for
        # these ids from now on. Best effort: a failure only costs a
        # later API lookup.
        try:
            await queue.mark_uploaded(confirmed)
        except Exception as exc:  # noqa: BLE001
            sys.stderr.write(
                f'warning: recording {len(confirmed)} uploaded ids '
                f'failed: {exc}\n',
            )

    return FilterResult(
        survivors=pending,
        processed=processed,
        duplicates=duplicates,
        already_scraped=already,
    )


async def _run_enqueue_policy(
    video_ids: list[str],
    *,
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
    settings: 'YtVideoQueueSettings',
) -> EnqueueReport:
    '''Shared add/import logic: --force re-scrapes regardless;
    otherwise filter out already-scraped ids before enqueuing.'''
    force: bool = bool(getattr(ns, 'force', False))
    remote_check: bool = not bool(
        getattr(ns, 'no_remote_check', False),
    )
    source: str = getattr(ns, 'source', 'cli')
    channel_kwargs: dict = {
        key: value
        for key, value in {
            'channel_id': getattr(ns, 'channel_id', None),
            'channel_handle': getattr(ns, 'channel_handle', None),
            'channel_url': getattr(ns, 'channel_url', None),
            'channel_is_verified': getattr(
                ns, 'channel_is_verified', None,
            ),
        }.items()
        if value is not None
    }

    if force:
        outcomes: dict[str, int] = {
            'added': 0, 'revived': 0, 'forced_pending': 0,
        }
        for vid in video_ids:
            result: str = await queue.force_enqueue(
                vid, source=source, **channel_kwargs,
            )
            if result in outcomes:
                outcomes[result] += 1
        return EnqueueReport(
            processed=len(video_ids),
            forced=True,
            added=outcomes['added'],
            revived=outcomes['revived'],
            forced_pending=outcomes['forced_pending'],
        )

    sources: _ScrapedBeforeSources = await _build_sources(
        settings, remote_check=remote_check,
    )
    try:
        for warning in sources.warnings:
            sys.stderr.write(f'warning: {warning}\n')
        total_report: EnqueueReport = EnqueueReport()
        for batch in _chunks(video_ids):
            filtered: FilterResult = await _filter_already_scraped(
                batch,
                queue=queue,
                exchange_client=sources.exchange_client,
                schema_version=settings.schema_version,
                remote_check=remote_check,
            )
            added: int = 0
            duplicates: int = filtered.duplicates
            for vid in filtered.survivors:
                if await queue.enqueue(
                    vid, source=source, **channel_kwargs,
                ):
                    added += 1
                else:
                    duplicates += 1
            total_report.add(EnqueueReport(
                processed=filtered.processed,
                added=added,
                duplicates=duplicates,
                already_scraped=filtered.already_scraped,
            ))
        return total_report
    finally:
        if sources.exchange_client is not None:
            try:
                await sources.exchange_client.aclose()
            except Exception:
                pass


def _write_enqueue_status(
    label: str, report: EnqueueReport,
) -> None:
    if report.forced:
        sys.stdout.write(
            f'{label}: processed={report.processed} '
            f'added={report.added} revived={report.revived} '
            f'forced_pending={report.forced_pending} (force)\n',
        )
        return
    a: dict[str, int] = report.already_scraped
    total: int = (
        a['uploaded'] + a['scraped'] + a['terminal'] + a['api']
    )
    sys.stdout.write(
        f'{label}: processed={report.processed} '
        f'already_scraped={total} '
        f'(uploaded={a["uploaded"]} scraped={a["scraped"]} '
        f'terminal={a["terminal"]} api={a["api"]}) '
        f'duplicates={report.duplicates} added={report.added}\n',
    )


async def cmd_add(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    video_ids: list[str] = list(ns.video_ids)
    if getattr(ns, 'file', None):
        text: str = await asyncio.to_thread(
            Path(ns.file).read_text,
        )
        video_ids.extend(_parse_video_ids(text))
    if not sys.stdin.isatty():
        text = await asyncio.to_thread(sys.stdin.read)
        video_ids.extend(_parse_video_ids(text))
    if not video_ids:
        sys.stderr.write('no video_ids provided\n')
        return 2
    report: EnqueueReport = await _run_enqueue_policy(
        video_ids, ns=ns, queue=queue,
        settings=YtVideoQueueSettings(),
    )
    _write_enqueue_status('add', report)
    return 0


async def cmd_remove(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    for vid in ns.video_ids:
        await queue.mark(
            vid, state=VideoState.REMOVED,
            note=ns.note,
        )
    return 0


async def cmd_rescrape(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    for vid in ns.video_ids:
        state: VideoState | None = (
            await queue.get_state(vid)
        )
        if state is None:
            sys.stderr.write(
                f'no video found for {vid!r}\n',
            )
            continue
        if state in VideoState.terminal_states():
            await queue.unmark(vid)
    return 0


async def cmd_mark(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    try:
        target: VideoState = VideoState(ns.state)
    except ValueError:
        sys.stderr.write(
            f'unknown state: {ns.state!r}\n',
        )
        return 2
    await queue.mark(
        ns.video_id, state=target, note=ns.note,
    )
    return 0


async def cmd_unmark(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    await queue.unmark(ns.video_id)
    return 0


async def cmd_ingest_sentinels(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    # Legacy filename pattern:
    # video-(min|dlp|yt)-<video_id>.json.br.<suffix>
    prefix_re: re.Pattern[str] = re.compile(
        r'^video-(?:min|dlp|yt)-'
        r'(?P<vid>[A-Za-z0-9_-]{11})'
        r'\.json\.br\.'
        r'(?P<suffix>invalid|not_found|unresolved)$',
    )
    moved: int = 0
    for entry in os.listdir(ns.directory):
        path: str = os.path.join(
            ns.directory, entry,
        )
        if not os.path.isfile(path):
            continue
        m: re.Match[str] | None = prefix_re.match(
            entry,
        )
        if m is None:
            continue
        video_id: str = m.group('vid')
        await queue.mark(
            video_id,
            state=VideoState.FAILED,
            last_error=(
                f'migrated from {m.group("suffix")}'
            ),
            note='migrated from filesystem',
        )
        os.unlink(path)
        moved += 1
    sys.stdout.write(f'ingested: {moved}\n')
    return 0


async def cmd_search(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    fields: tuple[str, ...] = (
        (ns.by,) if ns.by
        else ('last_error', 'source')
    )
    matches: list[str] = await queue.search_meta(
        ns.pattern, fields=fields,
    )
    for vid in matches:
        sys.stdout.write(f'{vid}\n')
    return 0


async def cmd_import(
    ns: argparse.Namespace,
    queue: VideoScrapeQueue,
) -> int:
    video_ids: list[str] = await asyncio.to_thread(
        _read_import_video_ids, Path(ns.file),
    )
    if not video_ids:
        _write_enqueue_status('import', EnqueueReport(processed=0))
        return 0
    report: EnqueueReport = await _run_enqueue_policy(
        video_ids, ns=ns, queue=queue,
        settings=YtVideoQueueSettings(),
    )
    _write_enqueue_status('import', report)
    return 0


_HANDLERS: dict[str, _Handler] = {}

_HANDLERS['count'] = cmd_count
_HANDLERS['stats'] = cmd_stats
_HANDLERS['show'] = cmd_show
_HANDLERS['add'] = cmd_add
_HANDLERS['remove'] = cmd_remove
_HANDLERS['rescrape'] = cmd_rescrape
_HANDLERS['mark'] = cmd_mark
_HANDLERS['unmark'] = cmd_unmark
_HANDLERS['import'] = cmd_import
_HANDLERS['ingest-sentinels'] = cmd_ingest_sentinels
_HANDLERS['search'] = cmd_search


async def main_async(argv: list[str]) -> int:
    parser: argparse.ArgumentParser = _build_parser()
    ns: argparse.Namespace = parser.parse_args(argv)
    if not ns.command or ns.command not in _HANDLERS:
        sys.stderr.write(
            f'unknown or missing command: '
            f'{ns.command!r}\n'
        )
        raise SystemExit(2)
    settings: YtVideoQueueSettings = (
        YtVideoQueueSettings()
    )
    redis: aioredis.Redis = redis_from_url(
        settings.redis_dsn,
        component='yt-video-queue-cli',
        decode_responses=True,
        max_connections=1,
    )
    queue: VideoScrapeQueue = make_video_scrape_queue(
        platform='youtube',
        redis=redis,
        settings=VideoScrapeQueueSettings(),
        component='yt-video-queue-cli',
    )
    try:
        return await _HANDLERS[ns.command](
            ns, queue,
        )
    except BacklogServerUnsupported:
        sys.stderr.write(
            f'{ns.command} is not supported when '
            f'BACKLOG_SERVER_DSN is set\n',
        )
        return 2
    finally:
        await redis.aclose()


def main() -> None:
    raise SystemExit(
        asyncio.run(main_async(sys.argv[1:])),
    )


if __name__ == '__main__':
    main()
