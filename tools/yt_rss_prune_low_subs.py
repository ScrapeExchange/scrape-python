'''Remove below-threshold channels from the YouTube RSS queue.

One-shot operator tool for the RSS creator queue in Dragonfly
(``rss:youtube:*``). It walks every tier sorted set, reads each
channel's subscriber count through :class:`ChannelStateReader` (the
same view the RSS tier logic uses through ``lookup_channel_counts``)
and parks the channels below ``CHANNEL_MIN_SUBSCRIBERS`` in the
terminal ``low_subs`` state.

Parking, not a bare ``ZREM``: the RSS queue's orphan recovery
re-enqueues any member that is in the tiers hash but in no tier queue,
so a plain removal is undone on the next recovery pass.
``RedisCreatorQueue.park_low_subs()`` records ``scrape_status`` =
``low_subs`` with the measured count and adds the member to the
``excluded`` set, which recovery respects.

A channel whose stored count is missing is left alone unless
``--include-unknown`` is passed, and a topic channel is never removed
(it is exempt from the privacy limits). Dry run by default; pass
``--apply`` to change the queue.
'''

import asyncio
import json
import logging
import sys
from dataclasses import asdict, dataclass, field
from typing import Any

from pydantic import AliasChoices, Field, SecretStr, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict
from redis.exceptions import RedisError

from scrape_exchange.channel_scrape_queue import (
    ChannelScrapeQueueSettings,
)
from scrape_exchange.channel_state_reader import (
    ChannelStateReader,
    ChannelStateUnavailable,
    channel_state_reader_from_settings,
)
from scrape_exchange.creator_queue import (
    YOUTUBE_NAMES_KEY,
    RedisCreatorQueue,
)
from scrape_exchange.env_files import ENV_FILES
from scrape_exchange.youtube.privacy import parse_count
from scrape_exchange.youtube.settings import (
    DEFAULT_CHANNEL_MIN_SUBSCRIBERS,
)

_LOGGER: logging.Logger = logging.getLogger(__name__)

# Key namespace of the YouTube RSS creator queue (RedisCreatorQueue
# default for YouTube).
RSS_KEY_PREFIX: str = 'rss:youtube'
PLATFORM: str = 'youtube'
KEY_NAMESPACE: str = 'rss'
WORKER_ID: str = 'yt-rss-prune-low-subs'


@dataclass
class PruneReport:
    '''Counters of one prune pass.'''

    mode: str
    threshold: int
    queue_keys: list[str] = field(default_factory=list)
    scanned: int = 0
    below_threshold: int = 0
    parked: int = 0
    kept: int = 0
    unknown: int = 0
    topic_exempt: int = 0
    by_tier: dict[int, int] = field(default_factory=dict)


class PruneSettings(BaseSettings):
    '''Tool configuration; CLI flags > environment > .env > defaults.'''

    model_config = SettingsConfigDict(
        env_file=ENV_FILES,
        env_file_encoding='utf-8',
        extra='ignore',
        cli_parse_args=True,
        cli_kebab_case=True,
        cli_implicit_flags=True,
        hide_input_in_errors=True,
    )

    redis_dsn: SecretStr = Field(
        validation_alias=AliasChoices('REDIS_DSN', 'redis_dsn'),
        description='Dragonfly/Redis URL holding the RSS queue',
    )
    threshold: int = Field(
        default=DEFAULT_CHANNEL_MIN_SUBSCRIBERS,
        ge=0,
        validation_alias=AliasChoices(
            'CHANNEL_MIN_SUBSCRIBERS', 'channel_min_subscribers',
        ),
        description=(
            'Subscriber count below which a channel is parked as '
            'low_subs; defaults to CHANNEL_MIN_SUBSCRIBERS (10). 0 '
            'disables the tool.'
        ),
    )
    apply: bool = Field(
        default=False,
        description='Apply the removals; omitted means a dry run',
    )
    include_unknown: bool = Field(
        default=False,
        description=(
            'Also park channels whose subscriber count is not stored '
            'in the channel queue meta'
        ),
    )
    limit: int = Field(
        default=0,
        ge=0,
        description='Maximum members to inspect; 0 scans every tier',
    )
    batch_size: int = Field(
        default=500,
        ge=1,
        le=5000,
        description='ZSCAN page size and meta reads per pipeline',
    )
    pause_seconds: float = Field(
        default=0.0,
        ge=0,
        allow_inf_nan=False,
        description='Pause between ZSCAN pages to limit server load',
    )
    output_file: str | None = Field(
        default=None,
        description='Optional JSONL audit file of the parked channels',
    )


def _as_bool(value: Any) -> bool:
    '''Parse a Redis meta flag (``'1'``, ``b'1'``, ``'true'``).'''
    if value is None:
        return False
    if isinstance(value, bytes):
        value = value.decode('utf-8', errors='replace')
    return str(value).strip().casefold() in ('1', 'true', 'yes')


async def _tier_queue_keys(
    redis: Any, key_prefix: str,
) -> dict[int, str]:
    '''Tier number -> sorted-set key for every tier queue present.

    Discovered with ``SCAN`` rather than the configured tier spec so
    a stale or renamed tier key is still visited.
    '''
    keys: dict[int, str] = {}
    async for key in redis.scan_iter(
        match=f'{key_prefix}:queue:*', count=1000,
    ):
        suffix: str = key.rsplit(':', 1)[-1]
        try:
            tier: int = int(suffix)
        except ValueError:
            continue
        keys[tier] = key
    return dict(sorted(keys.items()))


async def _read_meta(
    reader: ChannelStateReader, channel_ids: list[str],
) -> list[dict[str, str | None] | None]:
    '''``{subscriber_count, topic}`` for each id, one lookup.

    A ``None`` row means the channel has no record at all, which is
    how an unknown count is distinguished from a stored 0.
    '''
    result: dict[str, dict[str, str | None] | None] = await reader.lookup(
        channel_ids, ('subscriber_count', 'topic'),
    )
    return [result.get(channel_id) for channel_id in channel_ids]


async def prune_queue(
    redis: Any,
    queue: RedisCreatorQueue,
    *,
    reader: ChannelStateReader,
    threshold: int,
    apply: bool,
    include_unknown: bool = False,
    limit: int = 0,
    batch_size: int = 500,
    pause_seconds: float = 0.0,
    key_prefix: str = RSS_KEY_PREFIX,
) -> tuple[PruneReport, list[dict[str, Any]]]:
    '''Park the RSS-queued channels below *threshold* subscribers.

    :param redis: Dragonfly/Redis client (``decode_responses=True``).
    :param queue: the RSS ``RedisCreatorQueue`` used to park members.
    :param reader: the channel state reader for the configured backend.
    :param threshold: subscriber count below which a channel goes to
        ``low_subs``; 0 disables the tool.
    :param apply: when False nothing is written.
    :param include_unknown: park members with no stored count too.
    :param limit: maximum members inspected across all tiers; 0 = all.
    :param batch_size: ZSCAN page size.
    :param pause_seconds: pause between pages.
    :param key_prefix: RSS queue key prefix.
    :returns: the counters and the parked-channel records.
    '''
    report: PruneReport = PruneReport(
        mode='apply' if apply else 'dry-run', threshold=threshold,
    )
    parked: list[dict[str, Any]] = []
    tier_keys: dict[int, str] = await _tier_queue_keys(
        redis, key_prefix,
    )
    report.queue_keys = list(tier_keys.values())
    # park_low_subs() -> exclude() drops the member from every key in
    # _key_queues, which only populate() normally fills.
    queue.use_queue_keys(list(tier_keys.values()))

    stop: bool = False
    for tier, key in tier_keys.items():
        cursor: int = 0
        while not stop:
            cursor, page = await redis.zscan(
                key, cursor, count=batch_size,
            )
            channel_ids: list[str] = [member for member, _ in page]
            if channel_ids:
                rows: list[dict[str, str | None] | None] = (
                    await _read_meta(reader, channel_ids)
                )
                for channel_id, values in zip(channel_ids, rows):
                    if limit and report.scanned >= limit:
                        stop = True
                        break
                    report.scanned += 1
                    report.by_tier[tier] = (
                        report.by_tier.get(tier, 0) + 1
                    )
                    subscriber_count: int | None = parse_count(
                        None if values is None
                        else values.get('subscriber_count'),
                    )
                    if values is not None and _as_bool(
                        values.get('topic'),
                    ):
                        report.topic_exempt += 1
                        report.kept += 1
                        continue
                    if subscriber_count is None:
                        if not include_unknown:
                            report.unknown += 1
                            report.kept += 1
                            continue
                    elif subscriber_count >= threshold:
                        report.kept += 1
                        continue
                    report.below_threshold += 1
                    parked.append({
                        'channel_id': channel_id,
                        'tier': tier,
                        'subscriber_count': subscriber_count,
                        'applied': apply,
                    })
                    if apply:
                        await queue.park_low_subs(
                            channel_id, subscriber_count,
                            worker_id=WORKER_ID,
                        )
                        report.parked += 1
            if cursor == 0:
                break
            if pause_seconds:
                await asyncio.sleep(pause_seconds)
        _LOGGER.info(
            'Tier %d: inspected %d members',
            tier, report.by_tier.get(tier, 0),
        )
        if stop:
            break
    return report, parked


def _write_audit(path: str, parked: list[dict[str, Any]]) -> None:
    '''Write one JSON line per parked channel.'''
    with open(path, 'w', encoding='utf-8') as handle:
        for entry in parked:
            handle.write(json.dumps(entry, sort_keys=True))
            handle.write('\n')


async def run(settings: PruneSettings) -> int:
    '''Prune the queue and print the JSON summary.'''
    queue: RedisCreatorQueue = RedisCreatorQueue(
        settings.redis_dsn.get_secret_value(),
        worker_id=WORKER_ID,
        platform=PLATFORM,
        key_namespace=KEY_NAMESPACE,
        names_key=YOUTUBE_NAMES_KEY,
    )
    redis: Any = queue.redis_client
    reader: ChannelStateReader = channel_state_reader_from_settings(
        ChannelScrapeQueueSettings(), redis,
    )
    try:
        report, parked = await prune_queue(
            redis,
            queue,
            reader=reader,
            threshold=settings.threshold,
            apply=settings.apply,
            include_unknown=settings.include_unknown,
            limit=settings.limit,
            batch_size=settings.batch_size,
            pause_seconds=settings.pause_seconds,
        )
        if settings.output_file:
            _write_audit(settings.output_file, parked)
            _LOGGER.info(
                'Wrote %d records to %s',
                len(parked), settings.output_file,
            )
        summary: dict[str, Any] = asdict(report)
        summary['records_total'] = len(parked)
        print(json.dumps(summary, sort_keys=True))
    finally:
        await redis.aclose()
    return 0


def main() -> int:
    '''Entry point; returns a process exit code.'''
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s %(levelname)s %(message)s',
        stream=sys.stderr,
    )
    try:
        settings: PruneSettings = PruneSettings()
    except ValidationError as exc:
        print(f'Invalid settings: {exc}', file=sys.stderr)
        return 2
    try:
        return asyncio.run(run(settings))
    except ChannelStateUnavailable as exc:
        print(
            f'Channel state unavailable: {exc}',
            file=sys.stderr,
        )
        return 1
    except RedisError as exc:
        print(f'Redis error: {exc}', file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == '__main__':
    sys.exit(main())
