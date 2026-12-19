'''
Eligibility and migration helpers for the temporary YouTube rescrape
subscriber floor.

Pure decision helpers are shared by the channel and RSS scrapers. The
asynchronous migration check confirms that the scraper account's copy
of a channel record has moved to a numbered storage volume on
scrape.exchange, using Dragonfly as a positive-only cache.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import SplitResult, urlsplit

from prometheus_client import Counter

from ..channel_scrape_queue import ChannelState
from .privacy import parse_count

__all__ = [
    'UNKNOWN_MIGRATION_DELAY_SECONDS',
    'MigrationResult',
    'below_rescrape_floor',
    'check_channel_migration',
    'has_scrape_history',
    'historical_subscribers',
    'is_numbered_volume_url',
    'migration_set_key',
    'needs_migration_check',
    'normalize_exchange_origin',
    'record_rescrape_outcome',
]

YOUTUBE_RESCRAPE_TOTAL: Counter = Counter(
    'youtube_rescrape_total',
    'Rescrape sub-scraper deferral outcomes by scraper and outcome.',
    ['scraper', 'outcome'],
)

YOUTUBE_RESCRAPE_MIGRATION_TOTAL: Counter = Counter(
    'youtube_rescrape_migration_total',
    'Migration lookup outcomes by scraper and outcome.',
    ['scraper', 'reason'],
)

_VOLUME_SEGMENT: re.Pattern[str] = re.compile(r'^data-[0-9]{2}$')
_LAYOUT_SEGMENTS: frozenset[str] = frozenset({'v1', 'v2'})
# Percent-encoded traversal / separator ambiguity: ``%2e``/``%2E``
# (dot), ``%2f``/``%2F`` (slash), ``%5c``/``%5C`` (backslash) and
# ``%25`` (an encoded percent, the double-encoding vector). Such a
# segment looks innocuous raw but resolves to ``.``, ``..``, ``/`` or
# ``\`` once decoded, so a numbered-volume URL must never carry one.
_ENCODED_AMBIGUITY: re.Pattern[str] = re.compile(
    r'%(?:2e|2f|5c|25)', re.IGNORECASE,
)
_INVALID_PERCENT_ESCAPE: re.Pattern[str] = re.compile(
    r'%(?![0-9a-fA-F]{2})',
)
_PAGE_SIZE: int = 100
UNKNOWN_MIGRATION_DELAY_SECONDS: int = 604800
# Overall deadline for one migration check (Dragonfly lookup + every
# API page together including rate limiter waits + cache write). The
# cap is deliberately short relative to the 600s RSS claim and the
# ordinary channel lease so a stalled lookup never blocks a scrape.
_MIGRATION_TIMEOUT_SECONDS: float = 5.0


def record_rescrape_outcome(scraper: str, outcome: str) -> None:
    '''Count one rescrape deferral outcome for *scraper*.'''
    YOUTUBE_RESCRAPE_TOTAL.labels(
        scraper=scraper, outcome=outcome,
    ).inc()


def record_migration_outcome(scraper: str, reason: str) -> None:
    '''Count one migration lookup outcome for *scraper*.'''
    YOUTUBE_RESCRAPE_MIGRATION_TOTAL.labels(
        scraper=scraper, reason=reason,
    ).inc()


def below_rescrape_floor(count: int | None, floor: int) -> bool:
    '''True when *count* is a measured positive count below *floor*.

    Zero or negative floors disable the gate. A missing, zero or
    negative count is not a measured positive count.
    '''
    if floor <= 0 or count is None:
        return False
    return 0 < count < floor


def _valid_timestamp(value: str | None) -> bool:
    '''True when *value* is a parseable positive timestamp.'''
    if value is None or value == '':
        return False
    try:
        return float(value) > 0
    except (TypeError, ValueError):
        return False


def _positive_counter(value: str | None) -> bool | None:
    '''Interpret ``successful_scrapes``.

    Returns ``True`` for a positive counter, ``False`` for an explicit
    zero or a malformed value (give the first completion the benefit
    of the doubt), and ``None`` when the field is absent.
    '''
    if value is None:
        return None
    try:
        return int(value) > 0
    except (TypeError, ValueError):
        return False


def has_scrape_history(
    meta: Mapping[str, str | None] | None,
    *,
    allow_parked: bool = False,
) -> bool:
    """Whether channel state records a previous scrape or recheck."""
    if not meta:
        return False
    state: str | None = meta.get('state')
    if allow_parked and state == ChannelState.LOW_SUBS.value:
        return True
    if state != ChannelState.SCHEDULED.value:
        return False
    if _valid_timestamp(meta.get('checked_at')):
        return True
    counter: bool | None = _positive_counter(meta.get('successful_scrapes'))
    if counter is not None:
        return counter
    return _valid_timestamp(meta.get('last_attempt_at'))


def historical_subscribers(
    meta: Mapping[str, str | None] | None,
    *,
    allow_parked: bool = False,
) -> int | None:
    """The measured positive subscriber count from an established history."""
    if meta is None or not has_scrape_history(meta, allow_parked=allow_parked):
        return None
    count: int | None = parse_count(meta.get('subscriber_count'))
    return count if count is not None and count > 0 else None


def needs_migration_check(
    meta: Mapping[str, str | None] | None,
    *,
    floor: int,
    allow_parked: bool = False,
) -> bool:
    '''True when *meta* is a previously scraped small channel.'''
    if floor <= 0:
        return False
    count: int | None = historical_subscribers(
        meta, allow_parked=allow_parked,
    )
    return below_rescrape_floor(count, floor)


def normalize_exchange_origin(exchange_url: str) -> str:
    '''The canonical origin used in the migration cache key.

    Always ``https``, lowercased host, default port 443 removed, and no
    path, query or trailing slash.
    '''
    parts: SplitResult = urlsplit(exchange_url.strip())
    host: str = (parts.hostname or '').lower()
    port: int | None = parts.port
    if port is not None and port != 443:
        return f'https://{host}:{port}'
    return f'https://{host}'


def migration_set_key(exchange_url: str, username: str) -> str:
    '''The Dragonfly set holding migrated channel IDs for one account.

    The origin and username are encoded as a JSON array so a username
    containing the separator cannot collide with another account.
    '''
    origin: str = normalize_exchange_origin(exchange_url)
    encoded: str = json.dumps(
        [origin, username], separators=(',', ':'),
    )
    return f'youtube:channel:migrated:numbered:v1:{encoded}'


def is_numbered_volume_url(data_url: object) -> bool:
    '''True when *data_url* names a record on a numbered volume.

    Requires an HTTP(S) URL with a host whose raw path is
    ``/data-NN/(v1|v2)/<asset>``, with no empty, ``.``, ``..`` or
    percent-encoded traversal/separator segments (``%2e``, ``%2f``,
    ``%5c``, ``%25``). Raw backslashes and invalid percent escapes
    are rejected. Malformed input — a non-string, an invalid
    bracketed host or port, whitespace or control characters, a
    missing host or a non-HTTP(S) scheme — returns False instead of
    raising.
    '''
    if not isinstance(data_url, str) or not data_url:
        return False
    if '\\' in data_url or _INVALID_PERCENT_ESCAPE.search(data_url):
        return False
    if any(
        character.isspace() or not character.isprintable()
        for character in data_url
    ):
        return False
    try:
        parts: SplitResult = urlsplit(data_url)
        # ``hostname`` and ``port`` raise ValueError on invalid
        # bracketed hosts and out-of-range or non-numeric ports.
        scheme: str = parts.scheme.lower()
        host: str | None = parts.hostname
        port: int | None = parts.port
    except ValueError:
        return False
    if scheme not in ('http', 'https'):
        return False
    if not host:
        return False
    if port == 0:
        # Port 0 is reserved and cannot name a real service.
        return False
    path: str = parts.path
    if not path.startswith('/'):
        return False
    if _ENCODED_AMBIGUITY.search(path):
        return False
    segments: list[str] = path.split('/')[1:]
    if len(segments) < 3:
        return False
    if any(
        segment == '' or segment in ('.', '..')
        for segment in segments
    ):
        return False
    if not _VOLUME_SEGMENT.fullmatch(segments[0]):
        return False
    if segments[1] not in _LAYOUT_SEGMENTS:
        return False
    return True


def _has_legacy_path(url: object) -> bool:
    if not isinstance(url, str):
        return False
    try:
        return urlsplit(url).path.startswith(('/data/v1/', '/data/v2/'))
    except ValueError:
        return False


@dataclass(frozen=True)
class MigrationResult:
    '''Outcome of one migration lookup for a channel.'''

    outcome: str
    exchange_exists: bool | None = None
    reason: str = 'unknown'
    has_legacy_path: bool = False

    def should_defer(self, *, count_missing: bool) -> bool:
        """Missing counts require a confirmed legacy path."""
        if count_missing:
            return self.has_legacy_path
        return self.outcome != 'migrated'


def _node_is_channel_record(
    node: Any, channel_id: str, username: str,
) -> bool:
    '''True when *node* is the scraper account's YouTube channel
    record for *channel_id*.'''
    platform: Any = getattr(node.platform, 'value', node.platform)
    return (
        str(platform).lower() == 'youtube'
        and node.entity == 'channel'
        and node.platform_content_id == channel_id
        and node.username == username
    )


async def _lookup_account_records(
    client: Any, channel_id: str, username: str,
) -> MigrationResult:
    '''Page the content endpoint and classify the account's records.'''
    import httpx2

    from ..scrape_api import (
        GetDataResponseModel,
        QueryResponseModel,
        get_data_by_content,
    )

    after: str | None = None
    seen_cursors: set[str] = set()
    account_data_urls: list[object] = []
    any_nodes: bool = False
    first_page: bool = True
    page: QueryResponseModel[GetDataResponseModel]
    while True:
        try:
            page = await get_data_by_content(
                client,
                platform='youtube',
                entity='channel',
                platform_content_id=channel_id,
                after=after,
                first=_PAGE_SIZE,
                retries=0,
                # Migration only: a node whose data_url is missing or
                # non-string must count as unnumbered rather than
                # failing the whole response's validation.
                data_url_required=False,
            )
        except httpx2.HTTPStatusError as exc:
            status: int = exc.response.status_code
            if status == 404 and first_page:
                return MigrationResult(
                    outcome='not_migrated',
                    exchange_exists=False,
                    reason='not_migrated',
                )
            # 429/503 and any other status stay unknown: the scrapers
            # always defer by the fixed one-week constant, so a server
            # Retry-After hint no longer influences scheduling.
            return MigrationResult(
                outcome='unknown',
                reason='lookup_error',
            )
        except Exception:  # noqa: BLE001 - any lookup failure is unknown
            return MigrationResult(
                outcome='unknown', reason='lookup_error',
            )
        edges: list[Any] = list(page.edges)
        if edges:
            any_nodes = True
        for edge in edges:
            node: Any = edge.node
            if _node_is_channel_record(node, channel_id, username):
                account_data_urls.append(node.data_url)
        if first_page and not edges and not page.page_info.has_next_page:
            return MigrationResult(
                outcome='not_migrated',
                exchange_exists=False,
                reason='not_migrated',
            )
        first_page = False
        if not page.page_info.has_next_page:
            break
        cursor: str | None = page.page_info.end_cursor
        if not cursor or cursor in seen_cursors:
            return MigrationResult(
                outcome='unknown', reason='lookup_error',
            )
        seen_cursors.add(cursor)
        after = cursor
    if not account_data_urls:
        return MigrationResult(
            outcome='not_migrated',
            exchange_exists=any_nodes,
            reason='not_migrated',
        )
    if all(
        is_numbered_volume_url(url) for url in account_data_urls
    ):
        return MigrationResult(
            outcome='migrated',
            exchange_exists=True,
            reason='migrated',
        )
    return MigrationResult(
        outcome='not_migrated',
        exchange_exists=True,
        reason='not_migrated',
        has_legacy_path=any(
            _has_legacy_path(url) for url in account_data_urls
        ),
    )


def _migration_deadline(client: Any) -> float:
    '''The overall budget for one migration check, in seconds.

    Capped at ``_MIGRATION_TIMEOUT_SECONDS``; a shorter, positive
    numeric ``client.timeout.read`` (an httpx read timeout) narrows
    it further. A missing or non-numeric value keeps the cap.
    '''
    budget: float = _MIGRATION_TIMEOUT_SECONDS
    read: object = getattr(
        getattr(client, 'timeout', None), 'read', None,
    )
    try:
        value: float = float(read)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return budget
    if 0 < value < budget:
        return value
    return budget


async def check_channel_migration(
    client: Any,
    redis: Any | None,
    channel_id: str,
    *,
    scraper: str,
    write_cache: bool = True,
) -> MigrationResult:
    '''Check whether the scraper account's record is on a numbered
    storage volume.

    A Dragonfly set membership hit returns ``migrated`` without an API
    call. Confirmed API migrations are persisted with ``SADD``; no
    negative or error is ever stored. Cache read errors fall back to
    the API and cache write errors do not block the confirmed scrape.

    The whole check -- the Dragonfly membership read, every API page
    together including rate limiter waits, and the ``SADD`` write --
    runs under a single deadline. A timeout before confirmation is an
    ``unknown``/``lookup_error`` result with no partial page cached;
    a timeout while writing the positive cache keeps the confirmed
    ``migrated`` result and counts ``cache_write_error``. External
    cancellation is propagated unchanged.
    '''
    username: str | None = getattr(
        client, 'authenticated_username', None,
    )
    if not username:
        record_migration_outcome(scraper, 'unavailable_identity')
        return MigrationResult(
            outcome='unknown', reason='unavailable_identity',
        )
    exchange_url: str = str(getattr(client, 'exchange_url', ''))
    key: str = migration_set_key(exchange_url, username)
    result: MigrationResult = MigrationResult(
        outcome='unknown', reason='lookup_error',
    )
    confirmed: bool = False
    try:
        async with asyncio.timeout(_migration_deadline(client)):
            if redis is not None:
                try:
                    member: Any = await redis.sismember(key, channel_id)
                    if member:
                        record_migration_outcome(scraper, 'cache_hit')
                        return MigrationResult(
                            outcome='migrated', reason='cache_hit',
                        )
                except Exception:  # noqa: BLE001 - fall back to the API
                    record_migration_outcome(scraper, 'cache_read_error')
            result = await _lookup_account_records(
                client, channel_id, username,
            )
            record_migration_outcome(scraper, result.reason)
            if (
                result.outcome == 'migrated'
                and redis is not None
                and write_cache
            ):
                confirmed = True
                try:
                    await redis.sadd(key, channel_id)
                except Exception:  # noqa: BLE001 - the scrape may proceed
                    record_migration_outcome(scraper, 'cache_write_error')
            return result
    except TimeoutError:
        if confirmed:
            record_migration_outcome(scraper, 'cache_write_error')
            return result
        record_migration_outcome(scraper, 'lookup_error')
        return MigrationResult(
            outcome='unknown', reason='lookup_error',
        )
