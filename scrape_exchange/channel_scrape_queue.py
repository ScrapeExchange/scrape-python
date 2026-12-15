'''Redis-backed work queue for the channel scraper.

Implements the ChannelScrapeQueue(ABC) interface described in
docs/superpowers/specs/2026-05-18-channel-scrape-queue-design.md
and ADR 0001. v1 ships RedisChannelScrapeQueue only; a
FileChannelScrapeQueue is planned for v2.
'''

import enum
import hashlib
import json
import logging
import math
import random
import time
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from typing import Any, Literal, Self

import redis.asyncio as aioredis
from prometheus_client import Counter
from redis.exceptions import WatchError
from pydantic import Field
from pydantic_settings import (
    BaseSettings,
    SettingsConfigDict,
)

from scrape_exchange.env_files import ENV_FILES

KEY_PREFIX: str = 'youtube:channel'

# Redis set of channel IDs the channel re-check moved out of
# ``low_subs``; the video re-check releases their ``.low_subs``
# videos. It lives here so the queue can write it without importing
# the re-check module (which imports this one).
LOW_SUBS_RELEASED_KEY: str = f'{KEY_PREFIX}:low_subs_released'


def low_subs_released_key() -> str:
    '''Redis key of the set of channels released from ``low_subs``.'''
    return LOW_SUBS_RELEASED_KEY

_LOGGER: logging.Logger = logging.getLogger(__name__)

# Default SCAN page size for the member iterators. Redis falls back to
# 10 per round trip without a COUNT hint, far too few for hashes with
# millions of members.
SCAN_PAGE_SIZE: int = 1000

# A worker heals a scheduled member that was popped without channel
# metadata, so drift left by older enqueue paths stays visible.
CHANNEL_META_STATE_HEALED: Counter = Counter(
    'channel_meta_state_healed_total',
    'Scheduled channel members healed with missing state metadata.',
)

# Inventory keys are defined here rather than imported from another
# module: channel_queue_reconcile imports this module (a cycle), and
# youtube/derived_metadata pulls in HTTP and exchange-client code the
# CLI and the worker must not depend on.
KnownScope = Literal['queue', 'inventories']

INVENTORY_KEYS: tuple[tuple[str, Literal['hash', 'set']], ...] = (
    ('youtube:creator_map', 'hash'),
    ('rss:youtube:creators', 'hash'),
    ('rss:youtube:suppressed', 'hash'),
    ('rss:youtube:tiers', 'hash'),
    ('youtube:channel_country', 'hash'),
    ('youtube:channel_no_country', 'hash'),
    ('youtube:channels_with_category_counts', 'set'),
)


def _encoded_command_len(*parts: str) -> int:
    '''RESP byte length of one command with *parts* arguments.'''
    total: int = len(f'*{len(parts)}\r\n')
    part: str
    for part in parts:
        total += len(f'${len(part)}\r\n')
        total += len(part) + 2
    return total

# Channel meta field set (to a unix timestamp) once a scrape has paged
# every video, short and live broadcast of the channel to the end.
# Until it is set, every re-scrape pages all tabs without stopping at
# already-known IDs; afterwards re-scrapes may stop early.
VIDEO_IDS_ENUMERATED_FIELD: str = 'video_ids_enumerated_at'
# Channel meta field holding, while a full listing of the channel's
# videos is unfinished, a JSON object mapping each listed tab to the
# continuation token its listing resumes from ('' once the tab is
# listed). Deleted when the listing completes.
LISTING_RESUME_FIELD: str = 'listing_resume'

#: Longest ``listing_resume`` blob channel-server stores, in bytes
#: (``blobs.rs`` ``LISTING_RESUME_CAP``). A channel's continuation token
#: grows by about 3.3 bytes per page and a page holds 30 videos, so a
#: million-video channel needs roughly 110 KiB and a five-million-video
#: one roughly 550 KiB; 1 MiB covers more than nine million videos and
#: only a handful of channels ever reach it.
LISTING_RESUME_MAX_BYTES: int = 1024 * 1024

# Video listing status of an active (``scheduled``) channel, counted per
# tier in the ``youtube:channel:listing_counts`` hash:
#   complete      - a scrape paged every tab to the end
#   partial       - scraped, but no scrape has listed every video yet
#   pre_tracking  - last scraped before scrape progress was tracked
#   never_scraped - no scrape has completed yet
LISTING_STATUSES: tuple[str, ...] = (
    'complete', 'partial', 'pre_tracking', 'never_scraped',
)
# Meta field holding the ``<tier>:<status>`` bucket the channel is
# currently counted in, so each recount knows what to decrement.
LISTING_BUCKET_FIELD: str = 'listing_bucket'
# Meta fields that decide the listing status.
_LISTING_FIELDS: frozenset[str] = frozenset({
    'state', 'successful_scrapes', VIDEO_IDS_ENUMERATED_FIELD,
    'last_attempt_at',
})


def _parked_record(raw: str | None) -> dict[str, Any]:
    '''The JSON record of a parked member; ``{}`` when it is missing,
    not JSON or not a JSON object.'''
    if not raw:
        return {}
    try:
        record: Any = json.loads(raw)
    except ValueError:
        return {}
    return record if isinstance(record, dict) else {}


_RECOUNT_LISTING_LUA: str = '''
-- Move one channel to its current listing bucket in the counts hash.
-- KEYS[1] = meta hash, KEYS[2] = tier map, KEYS[3] = listing counts
-- ARGV[1] = member, ARGV[2] = meta field holding the counted bucket
-- The bucket is recomputed from the current meta every time, so the
-- counts self-correct on the channel's next recount even if an
-- earlier write was not followed by one.
local bucket = ''
if string.sub(ARGV[1], 1, 2) == 'i:' then
    local f = redis.call('HMGET', KEYS[1], 'state',
        'successful_scrapes', 'video_ids_enumerated_at',
        'last_attempt_at')
    if f[1] == 'scheduled' then
        local tier = redis.call('HGET', KEYS[2], string.sub(ARGV[1], 3))
        if not tier then tier = '0' end
        local status
        if f[3] and f[3] ~= '' then
            status = 'complete'
        elseif not f[2] then
            if f[4] then
                status = 'pre_tracking'
            else
                status = 'never_scraped'
            end
        elseif f[2] == '0' then
            status = 'never_scraped'
        else
            status = 'partial'
        end
        bucket = tier .. ':' .. status
    end
end
local old = redis.call('HGET', KEYS[1], ARGV[2]) or ''
if old == bucket then return 0 end
if old ~= '' then redis.call('HINCRBY', KEYS[3], old, -1) end
if bucket ~= '' then
    redis.call('HINCRBY', KEYS[3], bucket, 1)
    redis.call('HSET', KEYS[1], ARGV[2], bucket)
else
    redis.call('HDEL', KEYS[1], ARGV[2])
end
return 1
'''


@dataclass(frozen=True)
class ChannelScrapeProgress:
    '''Durable successful-scrape cadence, shared across the fleet.'''

    successful_scrapes: int
    next_full_scrape: int

    @property
    def full_scrape_due(self) -> bool:
        return self.successful_scrapes + 1 >= self.next_full_scrape


_COMPLETE_SCRAPE_LUA: str = '''
-- Compare the snapshot before committing progress and scheduling together.
-- KEYS: metadata, tier map, then every scheduled tier.
-- ARGV: id, expected count, new count, next full, tier, interval, now,
--   missing-subscriber base, missing-subscriber cap (the catch-all
--   tier's interval), retries for a channel that never had a count.
-- A negative tier means the scrape found no subscriber count; the
-- interval argument is then ignored. A channel with a stored count
-- above 0 keeps its tier and is retried with a delay computed from the
-- base, the cap and the stored missing_subscriber_attempts. A channel
-- without one moves to the catch-all tier and, once it has used its
-- retries, is scheduled normally with its count marked not public.
local state = redis.call('HGET', KEYS[1], 'state')
if state ~= 'scheduled' then return 0 end
if redis.call('HGET', KEYS[1], 'successful_scrapes') ~= ARGV[2] then
    return 0
end
local completed_tier = tonumber(ARGV[5])
local tier = completed_tier
local schedule_interval = tonumber(ARGV[6])
local missing_after = -1
local not_public = 0
if tier < 0 then
    local stored = tonumber(redis.call('HGET', KEYS[1],
        'subscriber_count'))
    local counted = stored ~= nil and stored > 0
    local attempts = tonumber(redis.call('HGET', KEYS[1],
        'missing_subscriber_attempts')) or 0
    local base = tonumber(ARGV[8])
    local cap = tonumber(ARGV[9])
    if counted then
        tier = tonumber(redis.call('HGET', KEYS[2], ARGV[1])) or 0
        if tier < 0 or tier >= #KEYS - 2 then tier = 0 end
    else
        tier = #KEYS - 3
    end
    local known_not_public = redis.call('HEXISTS', KEYS[1],
        'subscriber_count_not_public') == 1
    if not counted
        and (known_not_public or attempts >= tonumber(ARGV[10])) then
        not_public = 1
        schedule_interval = cap
        redis.call('HSET', KEYS[1],
            'subscriber_count_not_public', ARGV[7])
        redis.call('HDEL', KEYS[1], 'missing_subscriber_attempts',
            'force_rescrape_mode', 'force_requested_at', 'force_source')
    else
        -- Clamp only the exponent so 2 ^ n stays finite.
        local delay = base * (2 ^ math.min(attempts, 20))
        if cap < 0 then
            delay = -1
        elseif base > 0 and cap >= 0 and delay > cap then
            delay = cap
        end
        schedule_interval = delay
        missing_after = redis.call('HINCRBY', KEYS[1],
            'missing_subscriber_attempts', 1)
        redis.call('HSET', KEYS[1],
            'last_subscriber_count_missing_at', ARGV[7],
            'force_rescrape_mode', 'metadata',
            'force_requested_at', ARGV[7],
            'force_source', 'missing_subscriber_count')
    end
end
local member = 'i:' .. ARGV[1]
for k = 3, #KEYS do redis.call('ZREM', KEYS[k], member) end
if schedule_interval >= 0 then
    redis.call('ZADD', KEYS[3 + tier],
        tonumber(ARGV[7]) + schedule_interval, member)
end
redis.call('HSET', KEYS[2], ARGV[1], tostring(tier))
redis.call('HSET', KEYS[1],
    'successful_scrapes', ARGV[3], 'next_full_scrape', ARGV[4],
    'last_attempt_at', ARGV[7])
redis.call('HDEL', KEYS[1], 'unavailable_attempts', 'partial_attempts')
if completed_tier >= 0 then
    redis.call('HDEL', KEYS[1], 'missing_subscriber_attempts',
        'subscriber_count_not_public')
    return 1
end
return {1, schedule_interval, missing_after, not_public}
'''


_MARK_PARTIAL_LUA: str = '''
-- Reschedule a channel whose scrape was written but partial.
-- KEYS: metadata, tier map, then every scheduled tier.
-- ARGV: id, expected successful_scrapes ('' to skip the check),
--   max retries, retry score, now, last error.
-- Returns -1 when the state changed during the scrape (a terminal
-- mark, or another scrape committed): the queue is left alone.
-- Returns 0 when the retries are used up, else 1.
if redis.call('HGET', KEYS[1], 'state') ~= 'scheduled' then
    return -1
end
if ARGV[2] ~= ''
        and redis.call('HGET', KEYS[1], 'successful_scrapes') ~= ARGV[2]
then
    return -1
end
local attempts = redis.call('HINCRBY', KEYS[1], 'partial_attempts', 1)
if attempts > tonumber(ARGV[3]) then return 0 end
local tier = tonumber(redis.call('HGET', KEYS[2], ARGV[1])) or 0
if tier < 0 or tier >= #KEYS - 2 then tier = 0 end
local member = 'i:' .. ARGV[1]
for k = 3, #KEYS do redis.call('ZREM', KEYS[k], member) end
redis.call('ZADD', KEYS[3 + tier], tonumber(ARGV[4]), member)
redis.call('HSET', KEYS[1],
    'last_attempt_at', ARGV[5], 'last_partial_error', ARGV[6])
return 1
'''


_REQUEUE_INTERRUPTED_LUA: str = '''
-- Put back a channel whose scrape was interrupted after it was popped.
-- KEYS: metadata, tier map, then every scheduled tier.
-- ARGV: id, score.
-- Does nothing (returns 0) when the state changed meanwhile (e.g. a
-- terminal mark) or the channel is already in a scheduled tier.
if redis.call('HGET', KEYS[1], 'state') ~= 'scheduled' then return 0 end
local member = 'i:' .. ARGV[1]
for k = 3, #KEYS do
    if redis.call('ZSCORE', KEYS[k], member) then return 0 end
end
local tier = tonumber(redis.call('HGET', KEYS[2], ARGV[1])) or 0
if tier < 0 or tier >= #KEYS - 2 then tier = 0 end
redis.call('ZADD', KEYS[3 + tier], tonumber(ARGV[2]), member)
return 1
'''


_LUA_BACKFILL_RSS_CREATORS: str = '''
-- KEYS[1] = tiers hash
-- KEYS[2..S+1] = scheduled queue of every tier
-- KEYS[S+2..S+T+1] = terminal-state hashes
-- KEYS[S+T+2..] = meta hash of each channel, in ARGV pair order
-- ARGV[1] = scheduled key count (S)
-- ARGV[2] = terminal hash count (T)
-- ARGV[3] = source
-- ARGV[4] = created_at unix seconds
-- ARGV[5..N] = channel ID, target channel tier pairs
local added = 0
local skipped = 0
local scheduled_count = tonumber(ARGV[1])
local terminal_count = tonumber(ARGV[2])
local scheduled_start = 2
local terminal_start = scheduled_start + scheduled_count
local meta_start = terminal_start + terminal_count
for i = 5, #ARGV, 2 do
    local cid = ARGV[i]
    local tier = tonumber(ARGV[i + 1]) or 0
    local meta_key = KEYS[meta_start + math.floor((i - 5) / 2)]
    local member = 'i:' .. cid
    local exists = false
    for k = scheduled_start, terminal_start - 1 do
        if redis.call('ZSCORE', KEYS[k], member) then
            exists = true
            break
        end
    end
    if not exists then
        for k = terminal_start, terminal_start + terminal_count - 1 do
            if redis.call('HEXISTS', KEYS[k], member) == 1 then
                exists = true
                break
            end
        end
    end
    if exists then
        skipped = skipped + 1
    else
        if tier == nil or tier < 0 or tier >= scheduled_count then
            tier = 0
        end
        local scheduled_key = KEYS[scheduled_start + tier]
        local zadded = redis.call(
            'ZADD', scheduled_key, 'NX', 0, member
        )
        if zadded == 1 then
            redis.call('HSET', KEYS[1], cid, tostring(tier))
            redis.call(
                'HSET', meta_key,
                'channel_id', cid,
                'source', ARGV[3],
                'created_at', ARGV[4],
                'state', 'scheduled'
            )
            added = added + 1
        else
            skipped = skipped + 1
        end
    end
end
return {added, skipped}
'''

_FIX_UNPUBLISHED_LUA: str = '''
-- Move one channel that is stuck retrying a subscriber count YouTube
-- does not publish into the catch-all tier, marked not public.
-- KEYS[1] = source scheduled zset, KEYS[2] = catch-all scheduled zset,
-- KEYS[3] = tier map, KEYS[4] = meta hash
-- ARGV[1] = member, ARGV[2] = channel id, ARGV[3] = new score,
-- ARGV[4] = catch-all tier, ARGV[5] = now
-- A channel a worker has popped, or whose retry flag a scrape has
-- cleared meanwhile, is left alone.
if not redis.call('ZSCORE', KEYS[1], ARGV[1]) then return 0 end
if redis.call('HGET', KEYS[4], 'force_source')
        ~= 'missing_subscriber_count' then
    return 0
end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
redis.call('HSET', KEYS[3], ARGV[2], ARGV[4])
redis.call('HSET', KEYS[4], 'subscriber_count_not_public', ARGV[5])
redis.call('HDEL', KEYS[4], 'missing_subscriber_attempts',
    'force_rescrape_mode', 'force_requested_at', 'force_source')
return 1
'''


@dataclass(frozen=True)
class ChannelTierConfig:
    '''Configuration for one channel-queue priority tier.

    :param tier: 0-based tier index; 0 = highest priority
        (shortest re-scrape interval).
    :param min_subscribers: Minimum subscriber count for
        channels to qualify for this tier. 0 marks the
        catch-all lowest-priority tier.
    :param interval_seconds: Seconds between re-scrapes;
        ``-1`` means drop the channel from the queue after
        one successful scrape (no respawn).
    '''

    tier: int
    min_subscribers: int
    interval_seconds: int


def awaiting_first_full_scrape(
    state: str | None,
    successful_scrapes: str | None,
    last_attempt_at: str | None,
) -> bool:
    '''
    Whether a channel known to the channel queue has not completed a
    first full scrape, from its meta hash fields.

    ``successful_scrapes == '0'`` means the scrape-progress counter was
    initialised but no scrape completed. A missing counter with a
    recorded attempt is a channel scraped before progress tracking
    existed, when every scrape enumerated the whole channel, so it
    counts as fully scraped. A channel without a meta hash (*state* is
    None) is unknown to the channel queue and returns False.

    :param state: the meta ``state`` field
    :param successful_scrapes: the meta ``successful_scrapes`` field
    :param last_attempt_at: the meta ``last_attempt_at`` field
    :returns: True when the first full scrape is still outstanding
    :raises: (none)
    '''

    if state is None:
        return False
    if successful_scrapes is None:
        return last_attempt_at is None
    return successful_scrapes == '0'


def _positive_count(value: str | None) -> bool:
    '''Whether a stored subscriber count is a number above 0. A
    missing, empty or 0 count means the channel never had one.'''
    try:
        return value is not None and int(value) > 0
    except ValueError:
        return False


def parse_channel_priority_queues(
    spec: str,
) -> list[ChannelTierConfig]:
    '''Parse a tier spec string into ``ChannelTierConfig``s.

    Format mirrors the RSS scraper's ``RSS_PRIORITY_QUEUES``:
    ``interval_seconds:min_subscribers`` pairs separated by
    commas, ordered from highest to lowest priority. Channel
    intervals are in *days* (not hours, unlike RSS) so the
    ``-1`` "no-respawn" sentinel survives as an integer.

    Example::

        parse_channel_priority_queues(
            '7:1000000,30:100000,'
            '90:10000,180:1000,365:0'
        )

    The last tier must have ``min_subscribers=0`` so every
    channel maps to some tier.

    :raises ValueError: On malformed input or a missing
        ``min_subscribers=0`` catch-all.
    '''

    tiers: list[ChannelTierConfig] = []
    for tier_num, pair in enumerate(spec.split(',')):
        parts: list[str] = pair.strip().split(':')
        if len(parts) != 2:
            raise ValueError(
                f'Invalid tier pair {pair!r}; expected '
                f'interval_days:min_subscribers',
            )
        if int(parts[0]) > 0:
            interval_seconds: int = int(parts[0]) * 24 * 60 * 60
        else:
            interval_seconds = -1
        min_subscribers: int = int(parts[1])
        tiers.append(ChannelTierConfig(
            tier=tier_num,
            min_subscribers=min_subscribers,
            interval_seconds=interval_seconds,
        ))
    if not tiers:
        raise ValueError(
            'channel_priority_queues must define at least '
            'one tier',
        )
    if tiers[-1].min_subscribers != 0:
        raise ValueError(
            'last tier must have min_subscribers=0 '
            '(catch-all); got '
            f'{tiers[-1].min_subscribers}',
        )
    return tiers


def parse_channel_priority_weights(
    spec: str,
    tiers: list[ChannelTierConfig],
) -> list[float]:
    '''Parse the per-tier pop weights for ``pop_scheduled``.

    *spec* is a comma-separated list of positive numbers, one per
    tier in *tiers*, e.g. ``'10,5,2,1,0.5,0.1'``. An empty *spec*
    defaults every tier to ``1 / interval_days``, so tiers that
    must be refreshed more often get a larger share of the scrape
    capacity. Tiers with the ``-1`` no-respawn interval default to
    weight ``1.0``.

    :raises ValueError: when the number of weights does not match
        the number of tiers or a weight is not a positive number.
    '''

    if not spec.strip():
        return [
            86400 / tier.interval_seconds
            if tier.interval_seconds > 0 else 1.0
            for tier in tiers
        ]
    parts: list[str] = [part.strip() for part in spec.split(',')]
    if len(parts) != len(tiers):
        raise ValueError(
            f'channel_priority_weights has {len(parts)} weights '
            f'but channel_priority_queues defines {len(tiers)} '
            f'tiers',
        )
    weights: list[float] = []
    part: str
    for part in parts:
        try:
            weight: float = float(part)
        except ValueError as exc:
            raise ValueError(
                f'Invalid channel priority weight {part!r}',
            ) from exc
        if not math.isfinite(weight) or weight <= 0:
            raise ValueError(
                f'Channel priority weight must be a finite number '
                f'> 0, got {part!r}',
            )
        weights.append(weight)
    return weights


_POP_SCHEDULED_LUA: str = '''
-- KEYS: tier_queue_key
-- ARGV: now, batch
local members = redis.call(
    'ZRANGEBYSCORE', KEYS[1], 0, ARGV[1],
    'LIMIT', 0, ARGV[2]
)
if #members > 0 then
    redis.call('ZREM', KEYS[1], unpack(members))
end
return members
'''

_PROMOTE_LUA: str = '''
-- KEYS[1] = meta of the channel ID member
-- KEYS[2] = meta of the unresolved handle member
-- KEYS[3] = unresolved ZSET
-- KEYS[4] = target scheduled tier ZSET
-- KEYS[5..4+S] = every scheduled tier ZSET, tier 0 first
-- KEYS[5+S..#KEYS] = every terminal-state hash
-- ARGV[1] = channel ID member, ARGV[2] = handle member
-- ARGV[3] = channel_id, ARGV[4] = canonical handle
-- ARGV[5] = S, ARGV[6..] = carried field/value pairs
local meta = KEYS[1]
local old_meta = KEYS[2]
local unresolved = KEYS[3]
local target = KEYS[4]
local member = ARGV[1]
local old_member = ARGV[2]
local channel_id = ARGV[3]
local handle = ARGV[4]
local tiers = tonumber(ARGV[5])

redis.call('ZREM', unresolved, old_member)
redis.call('DEL', old_meta)

local function is_existing()
    if redis.call('HEXISTS', meta, 'state') == 1 then
        return true
    end
    for i = 5, 4 + tiers do
        if redis.call('ZSCORE', KEYS[i], member) then
            return true
        end
    end
    for i = 5 + tiers, #KEYS do
        if redis.call('HEXISTS', KEYS[i], member) == 1 then
            return true
        end
    end
    return false
end

if is_existing() then
    redis.call('HSETNX', meta, 'handle', handle)
    return 'existing'
end
redis.call('ZADD', target, 'NX', 0, member)
redis.call('HSET', meta, 'channel_id', channel_id,
           'handle', handle, 'state', 'scheduled')
for i = 6, #ARGV, 2 do
    redis.call('HSETNX', meta, ARGV[i], ARGV[i + 1])
end
return 'promoted'
'''

_REAP_LUA: str = '''
-- KEYS[1] = soft_unavailable hash
-- KEYS[2] = queue:scheduled:0 ZSET
-- ARGV[1] = member
if redis.call('HDEL', KEYS[1], ARGV[1]) == 1 then
    redis.call('ZADD', KEYS[2], 0, ARGV[1])
    return 1
end
return 0
'''

_UNMARK_LUA: str = '''
-- KEYS[1] = meta hash
-- KEYS[2] = target queue (unresolved or scheduled:<tier>)
-- KEYS[3] = tier map
-- KEYS[4..] = terminal state hashes
-- ARGV[1] = member
-- ARGV[2] = target state value
-- ARGV[3] = target score (as string, will be converted)
-- ARGV[4] = scheduled tier to record ('' keeps the stored tier)
local member = ARGV[1]
local target_state = ARGV[2]
local target_score = tonumber(ARGV[3])
local target_tier = ARGV[4]

for i = 4, #KEYS do
    redis.call('HDEL', KEYS[i], member)
end
if target_tier ~= '' then
    redis.call('HSET', KEYS[3], string.sub(member, 3), target_tier)
end
redis.call('ZADD', KEYS[2], target_score, member)
redis.call('HSET', KEYS[1], 'state', target_state)
redis.call(
    'HDEL', KEYS[1],
    'unavailable_attempts', 'resolve_attempts'
)
return 1
'''

_MARK_LUA: str = '''
-- KEYS[1] = meta hash
-- KEYS[2] = target state hash
-- KEYS[3] = unresolved queue
-- KEYS[4..S+3] = scheduled queues
-- KEYS[S+4..] = terminal state hashes
-- ARGV[1] = member
-- ARGV[2] = state value
-- ARGV[3] = record JSON
-- ARGV[4] = scheduled queue count (S)
local member = ARGV[1]
local state = ARGV[2]
local record = ARGV[3]
local scheduled_count = tonumber(ARGV[4])
local terminal_start = 4 + scheduled_count

for i = 3, terminal_start - 1 do
    redis.call('ZREM', KEYS[i], member)
end
for i = terminal_start, #KEYS do
    redis.call('HDEL', KEYS[i], member)
end
redis.call('HSET', KEYS[2], member, record)
redis.call('HSET', KEYS[1], 'state', state)
return 1
'''

_FORCE_RESCRAPE_LUA: str = '''
-- KEYS[1] = meta hash
-- KEYS[2] = target queue
-- KEYS[3] = unresolved queue
-- KEYS[4..S+3] = scheduled queues
-- KEYS[S+4..S+T+3] = terminal state hashes
-- ARGV[1] = member
-- ARGV[2] = target state
-- ARGV[3] = target score
-- ARGV[4] = mode ('default', 'full', 'metadata')
-- ARGV[5] = source
-- ARGV[6] = now
-- ARGV[7] = scheduled queue count
-- ARGV[8] = terminal hash count
local member = ARGV[1]
local target_state = ARGV[2]
local target_score = tonumber(ARGV[3])
local mode = ARGV[4]
local source = ARGV[5]
local now = ARGV[6]
local scheduled_count = tonumber(ARGV[7])
local terminal_count = tonumber(ARGV[8])
local scheduled_start = 4
local terminal_start = scheduled_start + scheduled_count

redis.call('ZREM', KEYS[3], member)
for k = scheduled_start, terminal_start - 1 do
    redis.call('ZREM', KEYS[k], member)
end
for k = terminal_start, terminal_start + terminal_count - 1 do
    redis.call('HDEL', KEYS[k], member)
end
redis.call('ZADD', KEYS[2], target_score, member)
redis.call('HSET', KEYS[1], 'state', target_state)
if string.sub(member, 1, 2) == 'i:' then
    redis.call('HSETNX', KEYS[1], 'channel_id', string.sub(member, 3))
elseif string.sub(member, 1, 2) == 'h:' then
    redis.call('HSETNX', KEYS[1], 'handle', string.sub(member, 3))
end
redis.call(
    'HDEL', KEYS[1],
    'unavailable_attempts',
    'resolve_attempts',
    'not_found_attempts',
    'force_rescrape_mode',
    'force_requested_at',
    'force_source'
)
if mode ~= 'default' then
    redis.call(
        'HSET', KEYS[1],
        'force_rescrape_mode', mode,
        'force_requested_at', now,
        'force_source', source
    )
end
return 1
'''


_ENQUEUE_SCHEDULED_LUA: str = '''
-- KEYS[1] = meta hash
-- KEYS[2] = target scheduled queue
-- ARGV[1] = member
-- ARGV[2] = score
-- ARGV[3] = channel_id
-- ARGV[4] = source
-- ARGV[5] = created_at
-- ARGV[6] = initial state
-- ARGV[7..] = terminal state values
-- Refuses to enqueue a member parked in a terminal state: discovery
-- must not reschedule removed/terminated channels. The state read
-- and the queue/meta writes are one atomic script, so a state that
-- changes concurrently with this enqueue is either fully honoured
-- or fully ignored.
local state = redis.call('HGET', KEYS[1], 'state')
if state then
    for i = 7, #ARGV do
        if state == ARGV[i] then
            return 0
        end
    end
end
redis.call('ZADD', KEYS[2], 'NX', ARGV[2], ARGV[1])
redis.call('HSETNX', KEYS[1], 'channel_id', ARGV[3])
redis.call('HSETNX', KEYS[1], 'source', ARGV[4])
redis.call('HSETNX', KEYS[1], 'created_at', ARGV[5])
redis.call('HSETNX', KEYS[1], 'state', ARGV[6])
return 1
'''


_ADMIT_NEW_LUA: str = '''
-- KEYS[1] = meta hash
-- KEYS[2] = tier map hash
-- KEYS[3] = target scheduled queue (tier 0)
-- KEYS[4..3+S] = every scheduled queue, tier 0 first
-- KEYS[4+S..#KEYS] = every terminal-state hash
-- ARGV[1] = member, ARGV[2] = channel_id
-- ARGV[3] = score, ARGV[4] = source, ARGV[5] = created_at
-- ARGV[6] = initial state, ARGV[7] = S
local function type_of(key)
    local reply = redis.call('TYPE', key)
    if type(reply) == 'table' then
        return reply['ok']
    end
    return reply
end

local meta = KEYS[1]
local target = KEYS[3]
local member = ARGV[1]
local channel_id = ARGV[2]
local scheduled = ARGV[6]
local tiers = tonumber(ARGV[7])

local meta_type = type_of(meta)
if meta_type ~= 'none' and meta_type ~= 'hash' then
    return redis.error_reply('WRONGTYPE meta key is not a hash')
end
local target_type = type_of(target)
if target_type ~= 'none' and target_type ~= 'zset' then
    return redis.error_reply('WRONGTYPE tier queue is not a sorted set')
end
local state = redis.call('HGET', meta, 'state')
if state then
    return state
end
if redis.call('EXISTS', meta) == 1 then
    return 'no_state'
end
for i = 4, 3 + tiers do
    if redis.call('ZSCORE', KEYS[i], member) then
        return 'orphan'
    end
end
for i = 4 + tiers, #KEYS do
    if redis.call('HEXISTS', KEYS[i], member) == 1 then
        return 'orphan'
    end
end
if redis.call('HEXISTS', KEYS[2], channel_id) == 1 then
    return 'orphan'
end
redis.call('ZADD', target, 'NX', ARGV[3], member)
redis.call('HSET', meta,
    'channel_id', channel_id, 'source', ARGV[4],
    'created_at', ARGV[5], 'state', scheduled)
return 'new'
'''

_ENQUEUE_NEW_LUA: str = '''
-- KEYS[1] = meta hash
-- KEYS[2] = target scheduled queue
-- ARGV[1] = member
-- ARGV[2] = score
-- ARGV[3] = channel_id
-- ARGV[4] = source
-- ARGV[5] = created_at
-- ARGV[6] = initial state
-- ARGV[7..] = terminal state values
-- Enqueue only a channel the queue has never seen. Any meta hash
-- means it is already queued, being scraped (popped from its zset),
-- pending, or terminal; none of those may be touched by discovery.
local state = redis.call('HGET', KEYS[1], 'state')
if state then
    for i = 7, #ARGV do
        if state == ARGV[i] then
            return 'terminal'
        end
    end
    return 'known'
end
if redis.call('EXISTS', KEYS[1]) == 1 then
    return 'known'
end
redis.call('ZADD', KEYS[2], 'NX', ARGV[2], ARGV[1])
redis.call('HSET', KEYS[1],
    'channel_id', ARGV[3], 'source', ARGV[4],
    'created_at', ARGV[5], 'state', ARGV[6])
return 'enqueued'
'''


class ChannelState(str, enum.Enum):
    PENDING_RESOLUTION = 'pending_resolution'
    SCHEDULED = 'scheduled'
    NOT_FOUND = 'not_found'
    INVALID_HANDLE = 'invalid_handle'
    INCONSISTENT_IDENTITY = 'inconsistent_identity'
    TERMINATED = 'terminated'
    UNRESOLVED = 'unresolved'
    REMOVED = 'removed'
    SOFT_UNAVAILABLE = 'soft_unavailable'
    HARD_UNAVAILABLE = 'hard_unavailable'
    TOPIC = 'topic'
    NO_VIDEOS = 'no_videos'
    LOW_SUBS = 'low_subs'
    # YouTube redirects the channel ID to another channel ID.
    MOVED = 'moved'

    @classmethod
    def terminal_states(
        cls,
    ) -> frozenset[Self]:
        return frozenset({
            cls.NOT_FOUND,
            cls.INVALID_HANDLE,
            cls.INCONSISTENT_IDENTITY,
            cls.TERMINATED,
            cls.UNRESOLVED,
            cls.REMOVED,
            cls.SOFT_UNAVAILABLE,
            cls.HARD_UNAVAILABLE,
            cls.TOPIC,
            cls.NO_VIDEOS,
            cls.LOW_SUBS,
            cls.MOVED,
        })


class ChannelScrapeQueueSettings(BaseSettings):
    # Standalone settings — does not inherit from
    # ``ScraperSettings`` because the queue is also
    # consumed by ``yt_channel_queue.py`` (CLI) which has
    # no need for scraper-level config.
    model_config = SettingsConfigDict(
        env_file=ENV_FILES,
        env_file_encoding='utf-8',
        extra='ignore',
    )

    channel_queue_backend: Literal['redis', 'server'] = Field(
        default='redis',
        description=(
            'Where channel scrape state is stored. "redis" keeps it '
            'in the Redis/Dragonfly keys the scraper has always used. '
            '"server" reads and writes it through channel-server, the '
            'dedicated channel state service. Set this on every '
            'scraper and tool that reads or writes channel state, and '
            'keep them on the same value.'
        ),
    )
    channel_server_dsn: str | None = Field(
        default=None,
        description=(
            'Address of channel-server, e.g. '
            '"redis://localhost:6391/0". Only used when '
            'CHANNEL_QUEUE_BACKEND is "server". Ask the operator for '
            'the address of the channel state service; it is not the '
            'same server as the main Redis/Dragonfly.'
        ),
    )

    channel_priority_queues: str = Field(
        default='7:1000000,30:100000,90:10000,180:1000,365:0',
        description=(
            'Comma-separated tier spec '
            '"interval_days:min_subscribers", highest '
            'priority first. -1 in the interval means drop '
            'the channel from the queue after one '
            'successful scrape. The last tier must have '
            'min_subscribers=0 (catch-all). Mirrors the '
            'RSS scraper\'s RSS_PRIORITY_QUEUES, but in days.'
        ),
    )
    channel_priority_weights: str = Field(
        default='',
        description=(
            'Comma-separated pop weights, one per tier in '
            'channel_priority_queues. Each pop picks a tier with '
            'due channels with probability proportional to its '
            'weight. Empty means 1/interval_days per tier.'
        ),
    )
    channel_reschedule_jitter: float = Field(
        default=0.1,
        ge=0.0,
        le=0.5,
        description=(
            'Spread re-scrapes of a tier so channels scraped '
            'together do not all come due together again. After '
            'a successful scrape the next one is scheduled at a '
            'random point between (1 - jitter) * interval and '
            'the tier interval, never later. 0 disables it.'
        ),
    )
    channel_queue_resolve_batch: int = Field(default=25)
    channel_queue_scrape_batch: int = Field(default=50)
    channel_queue_idle_poll_seconds: float = Field(
        default=2.0,
    )
    channel_resolve_max_attempts: int = Field(default=5)
    channel_resolve_backoff_seconds: int = Field(
        default=300,
    )
    channel_unavailable_hard_threshold: int = Field(
        default=3,
    )
    channel_not_found_terminal_threshold: int = Field(
        default=3,
    )
    channel_not_found_retry_seconds: int = Field(
        default=3600,
    )
    channel_missing_subscriber_retry_seconds: int = Field(
        default=24 * 60 * 60,
        gt=0,
        description=(
            'Delay before retrying a successful channel scrape '
            'that did not return a subscriber count.'
        ),
    )
    channel_unavailable_soft_retry_seconds: int = Field(
        default=7 * 86400,
        description=(
            'Delay before retrying a channel whose scrape found no '
            'content. Most of these are abandoned or empty channels, so '
            'a retry costs a scrape slot whenever it comes due; a week '
            'keeps them out of the way without giving up on them.'
        ),
    )
    channel_partial_retry_seconds: int = Field(
        default=6 * 3600,
        gt=0,
        description=(
            'Delay before retrying a channel whose scrape was written '
            'but partial (part of its content could not be fetched).'
        ),
    )
    channel_partial_max_retries: int = Field(
        default=3,
        ge=0,
        description=(
            'Consecutive partial scrapes retried after '
            'channel_partial_retry_seconds; the next one counts as a '
            'successful scrape and is scheduled by its tier.'
        ),
    )
    channel_unpublished_subscriber_retries: int = Field(
        default=1,
        ge=0,
        description=(
            'Retries for a channel that never had a subscriber count '
            '(none stored, or 0) when a scrape finds none. After '
            'these the count is treated as not public and the channel '
            'is scheduled normally in the catch-all tier.'
        ),
    )
    channel_soft_reap_interval_seconds: int = Field(
        default=60,
    )


class DelayedReleaseUnsupported(Exception):
    '''The channel-server does not support delayed release, or its
    capability could not be verified. The caller must not defer work
    and must stop claiming until the server supports it.'''


class ChannelScrapeQueue(ABC):
    '''Abstract work queue for the channel scraper.

    v1 scaffold: only ``enqueue_unresolved`` is declared.
    Additional abstract methods are introduced in later
    tasks (see plan: docs/superpowers/plans/
    2026-05-18-channel-scrape-queue.md).
    '''

    #: Backend name: ``'redis'`` today, ``'server'`` for the
    #: channel-state server client.
    backend: str

    @property
    @abstractmethod
    def num_tiers(self) -> int:
        '''Number of configured scheduled priority tiers.'''

    @abstractmethod
    async def enqueue_unresolved(
        self,
        handle: str,
        *,
        source: str,
        priority: bool = False,
    ) -> None: ...

    @abstractmethod
    async def enqueue_scheduled(
        self,
        channel_id: str,
        *,
        source: str,
        priority: bool = False,
    ) -> bool:
        '''Enqueue for scheduled scraping; ``False`` when the member
        sits in a terminal state and was left alone.'''

    @abstractmethod
    async def enqueue_new(
        self,
        channel_id: str,
        *,
        source: str,
    ) -> str:
        '''Enqueue only a channel the queue has never seen; returns
        ``'enqueued'``, ``'known'`` or ``'terminal'``.'''

    @abstractmethod
    async def pop_unresolved(
        self, batch: int,
    ) -> list[str]: ...

    @abstractmethod
    async def pop_scheduled(
        self, batch: int, *, now: float,
    ) -> list[str]: ...

    @abstractmethod
    async def get_scrape_progress(
        self, channel_id: str, *, existing: bool,
    ) -> ChannelScrapeProgress: ...

    @abstractmethod
    async def touch(self, channel_id: str) -> bool:
        '''Renew the scrape lease when the backend has one. The Redis
        backend has no leases, so it always returns ``True``.'''

    @abstractmethod
    async def promote_to_scheduled(
        self, handle: str, channel_id: str,
    ) -> str: ...

    @abstractmethod
    async def update_tier(
        self,
        channel_id: str,
        *,
        sub_count: int | None,
        now: float,
        progress: ChannelScrapeProgress | None = None,
        full_scrape: bool = False,
        topic: bool = False,
    ) -> bool | None: ...

    @abstractmethod
    async def retry_missing_subscriber_count(
        self,
        *,
        channel_id: str,
        now: float,
    ) -> None: ...

    @abstractmethod
    async def requeue_with_backoff(
        self,
        key: str,
        *,
        seconds: int,
        now: float,
        unresolved: bool = False,
    ) -> None: ...

    @abstractmethod
    async def mark(
        self,
        member: str,
        *,
        state: ChannelState,
        note: str | None = None,
        last_error: str | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None: ...

    @abstractmethod
    async def mark_soft_unavailable(
        self,
        channel_id: str,
        *,
        last_error: str | None,
    ) -> None: ...

    @abstractmethod
    async def mark_partial(
        self,
        channel_id: str,
        *,
        last_error: str | None,
        now: float,
        progress: ChannelScrapeProgress | None = None,
    ) -> bool | None: ...

    @abstractmethod
    async def requeue_interrupted(
        self, channel_id: str, *, now: float,
    ) -> bool: ...

    @abstractmethod
    async def defer_scheduled(
        self, channel_id: str, *, delay_seconds: int,
    ) -> bool:
        '''Return a popped scheduled channel to its stored tier due
        after *delay_seconds* from now. Returns whether the claim was
        rescheduled; stale claims and changed states are left alone.'''

    async def require_delayed_release(self) -> None:
        '''Raise :class:`DelayedReleaseUnsupported` when this queue
        cannot honour :meth:`defer_scheduled`. Backends without a
        capability check are a no-op.'''

    @abstractmethod
    async def mark_not_found_confirmed(
        self,
        member: str,
        *,
        last_error: str | None,
    ) -> bool: ...

    @abstractmethod
    async def unmark(
        self, member: str, *, score: float | None = None,
        tier: int | None = None,
    ) -> None: ...

    @abstractmethod
    async def force_rescrape(
        self,
        member: str,
        *,
        mode: str,
        source: str = 'cli',
        now: float | None = None,
    ) -> None: ...

    @abstractmethod
    async def clear_force_rescrape(
        self, member: str,
    ) -> None: ...

    @abstractmethod
    async def reap_soft_unavailable(
        self, *, now: float,
    ) -> int: ...

    @abstractmethod
    async def get_state(
        self, member: str,
    ) -> ChannelState | None: ...

    @abstractmethod
    async def in_state(
        self, member: str, state: ChannelState,
    ) -> bool: ...

    @abstractmethod
    async def get_meta(
        self, member: str,
    ) -> dict[str, str]: ...

    @abstractmethod
    async def set_meta(
        self, member: str, **fields: str,
    ) -> None: ...

    @abstractmethod
    def tier_for_sub_count(self, sub_count: int) -> int: ...

    @abstractmethod
    def topic_tier(self, sub_count: int | None = None) -> int: ...

    @abstractmethod
    async def count_listing(self) -> dict[tuple[int, str], int]: ...

    @abstractmethod
    async def mark_low_subs_released(self, channel_id: str) -> None: ...

    @abstractmethod
    def iter_parked(
        self, state: ChannelState, *, page_size: int = SCAN_PAGE_SIZE,
    ) -> AsyncIterator[tuple[str, dict[str, Any]]]:
        '''The ``(member, record)`` pairs parked in *state*, fetched
        *page_size* at a time.

        Moving members while the backend walks its pages could skip or
        repeat some of them, so every caller that moves members must
        first collect the iterator into a list.
        '''

    @abstractmethod
    async def top_parked(
        self,
        state: ChannelState,
        n: int,
        *,
        checked_before: float,
    ) -> list[tuple[str, dict[str, Any]]]:
        '''Up to *n* parked records due for a re-check, in the same
        order as ``low_subs_recheck.select_due``: never-checked first,
        then the largest subscriber count, unknown counts last.'''

    @abstractmethod
    def iter_scheduled(
        self, tier: int, *, page_size: int = SCAN_PAGE_SIZE,
    ) -> AsyncIterator[tuple[str, float]]:
        '''The ``(member, due)`` pairs in the scheduled queue of
        *tier*, fetched *page_size* at a time.'''

    @abstractmethod
    async def update_parked_record(
        self, member: str, state: ChannelState, fields: dict[str, Any],
    ) -> bool: ...

    @abstractmethod
    async def delete_meta(
        self, member: str, *fields: str,
    ) -> None: ...

    @abstractmethod
    async def members_present(
        self, members: list[str], *, active_only: bool = False,
    ) -> set[str]:
        '''The *members* that have channel queue state.

        Present means scheduled, unresolved or parked in a terminal
        state; with ``active_only`` only scheduled or unresolved
        counts. This does not read the meta hash's ``state`` field:
        reconcile exists to find drift between the two.
        '''

    @abstractmethod
    async def get_meta_fields(
        self, members: list[str], fields: list[str],
    ) -> dict[str, dict[str, str | None]]:
        '''Per member, the value of each of *fields* (``None`` when
        absent).'''

    @abstractmethod
    async def count_by_state(
        self,
    ) -> dict[ChannelState, int]: ...

    @abstractmethod
    async def count_by_tier(
        self,
    ) -> dict[int, int]: ...

    @abstractmethod
    async def search_meta(
        self,
        pattern: str,
        fields: tuple[str, ...] = (
            'handle', 'channel_id', 'name',
        ),
    ) -> list[str]: ...


class RedisChannelScrapeQueue(ChannelScrapeQueue):
    '''Redis-backed implementation of ChannelScrapeQueue.

    All keys live under the ``youtube:channel:*`` namespace
    (see the project Redis-key convention). Methods provide
    atomic semantics via Lua scripts where state transitions
    cross multiple keys.
    '''

    backend: str = 'redis'

    def __init__(
        self,
        redis: aioredis.Redis,
        settings: ChannelScrapeQueueSettings,
        rng: random.Random | None = None,
    ) -> None:
        self._redis: aioredis.Redis = redis
        self._settings: ChannelScrapeQueueSettings = (
            settings
        )
        self._tiers: list[ChannelTierConfig] = (
            parse_channel_priority_queues(
                settings.channel_priority_queues,
            )
        )
        self._tier_weights: list[float] = (
            parse_channel_priority_weights(
                settings.channel_priority_weights, self._tiers,
            )
        )
        self._rng: random.Random = rng or random.Random()
        self._recount_script: Any = redis.register_script(
            _RECOUNT_LISTING_LUA,
        )
        self._promote_script: Any = redis.register_script(
            _PROMOTE_LUA,
        )
        self._admit_script: Any = redis.register_script(
            _ADMIT_NEW_LUA,
        )

    @property
    def num_tiers(self) -> int:
        '''Number of configured scheduled priority tiers.'''
        return len(self._tiers)

    def scheduled_tier_key(self, tier: int) -> str:
        '''Redis key of *tier*'s scheduled sorted set.'''
        return self._k_scheduled(tier)

    def scheduled_tier_keys(self) -> list[str]:
        '''Redis keys of every scheduled tier, tier 0 first.'''
        return self._k_all_scheduled()

    def state_key(self, state: ChannelState) -> str:
        '''Redis key of the hash holding *state*'s parked records.'''
        return self._k_state(state)

    def unresolved_key(self) -> str:
        '''Redis key of the unresolved sorted set.'''
        return self._k_unresolved()

    async def iter_key_members(
        self,
        key: str,
        kind: str,
        *,
        batch_size: int,
    ) -> AsyncIterator[tuple[str, float | None]]:
        '''Yield ``(member, score)`` for a channel queue key.

        *kind* is ``'zset'`` (scheduled / unresolved; the score is
        included) or ``'hash'`` (terminal states; the score is
        ``None``). SCAN pages of *batch_size* are walked to the end.
        '''
        cursor: int = 0
        while True:
            if kind == 'zset':
                cursor, items = await self._redis.zscan(
                    key, cursor=cursor, count=batch_size,
                )
                for member, score in items:
                    yield member, float(score)
            else:
                cursor, items_map = await self._redis.hscan(
                    key, cursor=cursor, count=batch_size,
                )
                for member in items_map.keys():
                    yield member, None
            if cursor == 0:
                return

    async def clear_all_keys(self) -> None:
        '''Delete every key in the channel queue namespace.'''
        async for key in self._redis.scan_iter(
            match=f'{KEY_PREFIX}:*',
        ):
            await self._redis.delete(key)

    async def scan_scheduled_tier_keys(
        self, *, batch_size: int,
    ) -> list[tuple[int, str]]:
        '''The scheduled tier keys that exist, sorted by tier number.'''
        tier_keys: list[tuple[int, str]] = []
        async for key in self._redis.scan_iter(
            match=f'{KEY_PREFIX}:queue:scheduled:*',
            count=batch_size,
        ):
            suffix: str = key.rsplit(':', 1)[-1]
            try:
                tier_keys.append((int(suffix), key))
            except ValueError:
                continue
        return sorted(tier_keys)

    async def backfill_scheduled_batch(
        self,
        batch: list[str],
        tiers: list[int],
        *,
        source: str,
        dry_run: bool,
    ) -> tuple[int, int]:
        '''Add the not-yet-known channels in *batch* to the scheduled
        queue, each in its target tier from *tiers*.

        Returns ``(added, already_known)``. In *dry_run* nothing is
        written and the counts are computed by checking the scheduled
        and terminal keys.
        '''
        scheduled_keys: list[str] = self._k_all_scheduled()
        terminal_keys: list[str] = self._k_terminal_states()
        if dry_run:
            pipe: aioredis.client.Pipeline = (
                self._redis.pipeline(transaction=False)
            )
            for cid in batch:
                member: str = f'i:{cid}'
                for key in scheduled_keys:
                    pipe.zscore(key, member)
                for key in terminal_keys:
                    pipe.hexists(key, member)
            results: list[object] = await pipe.execute()
            group_size: int = len(scheduled_keys) + len(terminal_keys)
            added: int = 0
            already_known: int = 0
            for i in range(0, len(results), group_size):
                group: list[object] = results[i:i + group_size]
                exists: bool = any(
                    value is not None and value is not False
                    for value in group
                )
                if exists:
                    already_known += 1
                else:
                    added += 1
            return added, already_known
        meta_keys: list[str] = [
            self._k_meta(f'i:{cid}') for cid in batch
        ]
        raw: list[int] = await self._redis.eval(
            _LUA_BACKFILL_RSS_CREATORS,
            1 + len(scheduled_keys) + len(terminal_keys)
            + len(meta_keys),
            self._k_tiers(),
            *scheduled_keys,
            *terminal_keys,
            *meta_keys,
            str(len(scheduled_keys)),
            str(len(terminal_keys)),
            source,
            str(int(time.time())),
            *(
                value
                for cid, tier in zip(batch, tiers)
                for value in (cid, str(tier))
            ),
        )
        return int(raw[0]), int(raw[1])

    async def move_scheduled_member(
        self,
        source_tier: int,
        target_tier: int,
        *,
        tier_field: str,
        new_tier: int,
        member: str,
    ) -> float | None:
        '''Atomically move a still-scheduled *member* between tiers,
        preserving its score, and record the new tier.

        WATCH prevents a worker claim between the read and write from
        resurrecting an in-flight member. Returns the preserved score,
        or ``None`` when the member is no longer scheduled.
        '''
        source_key: str = self._k_scheduled(source_tier)
        target_key: str = self._k_scheduled(target_tier)
        tiers_key: str = self._k_tiers()
        watched_keys: list[str] = list(dict.fromkeys(
            [source_key, target_key],
        ))
        while True:
            async with self._redis.pipeline(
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
                    await self.recount_listing(member)
                    return score
                except WatchError:
                    continue

    def _weighted_tier_order(self) -> list[int]:
        '''Return all tier indexes in a random order where each
        tier's chance of coming first is proportional to its weight
        (Efraimidis-Spirakis weighted sampling without replacement).
        '''
        keys: list[tuple[float, int]] = [
            (self._rng.random() ** (1.0 / weight), tier)
            for tier, weight in enumerate(self._tier_weights)
        ]
        keys.sort(reverse=True)
        return [tier for _, tier in keys]

    def _jittered_interval(self, interval: int) -> int:
        '''Scale a tier *interval* (seconds) by a random factor in
        ``[1 - channel_reschedule_jitter, 1]`` so the next scrape is
        never later than the configured interval. Negative intervals
        (no-respawn) and a jitter of 0 return *interval* unchanged.
        '''
        jitter: float = self._settings.channel_reschedule_jitter
        if interval <= 0 or jitter <= 0:
            return interval
        factor: float = self._rng.uniform(1.0 - jitter, 1.0)
        return min(interval, int(interval * factor))

    def _tier_for_sub_count(self, sub_count: int) -> int:
        '''Map a subscriber count to a tier index.

        Walks the parsed tier list in order; the first tier
        whose ``min_subscribers`` threshold is reached wins.
        Falls back to the last tier (the catch-all) if no
        threshold matches.
        '''
        for cfg in self._tiers:
            if sub_count >= cfg.min_subscribers:
                return cfg.tier
        return self._tiers[-1].tier

    def topic_tier(self, sub_count: int | None = None) -> int:
        '''The scheduled tier of a topic channel.

        The tier one above the catch-all, unless a known subscriber
        count puts the channel in a higher-priority tier. A missing
        count is not a demotion: it maps to the topic tier.
        '''
        topic_index: int = max(len(self._tiers) - 2, 0)
        if sub_count is None:
            return topic_index
        return min(topic_index, self._tier_for_sub_count(sub_count))

    async def touch(self, channel_id: str) -> bool:
        '''The Redis queue holds no leases, so a touch is always a
        successful no-op.'''
        return True

    async def mark_low_subs_released(self, channel_id: str) -> None:
        '''Record that *channel_id* left ``low_subs`` so the video
        re-check releases its ``.low_subs`` videos.'''
        await self._redis.sadd(LOW_SUBS_RELEASED_KEY, channel_id)

    def _k_unresolved(self) -> str:
        return f'{KEY_PREFIX}:queue:unresolved'

    def _k_scheduled(self, tier: int) -> str:
        return f'{KEY_PREFIX}:queue:scheduled:{tier}'

    def _k_meta(self, member: str) -> str:
        return f'{KEY_PREFIX}:meta:{member}'

    def _k_state(self, state: ChannelState) -> str:
        return f'{KEY_PREFIX}:{state.value}'

    def _k_tiers(self) -> str:
        return f'{KEY_PREFIX}:tiers'

    def _k_all_scheduled(self) -> list[str]:
        '''The scheduled queue of every tier, tier 0 first.'''
        return [self._k_scheduled(t) for t in range(len(self._tiers))]

    def _k_terminal_states(self) -> list[str]:
        '''The hash of every terminal state, in a fixed order.'''
        return [
            self._k_state(state)
            for state in sorted(
                ChannelState.terminal_states(),
                key=lambda state: state.value,
            )
        ]

    def _k_listing_counts(self) -> str:
        return f'{KEY_PREFIX}:listing_counts'

    async def recount_listing(self, *members: str) -> None:
        '''Bring the listing-status counts in step with *members*.

        Call after every write that can change a channel's state,
        tier, scrape progress or enumeration timestamp. Each member is
        recounted atomically from its current meta, so the call need
        not be part of the write it follows.
        '''
        if not members:
            return
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        member: str
        for member in members:
            await self._recount_script(
                keys=[
                    self._k_meta(member), self._k_tiers(),
                    self._k_listing_counts(),
                ],
                args=[member, LISTING_BUCKET_FIELD],
                client=pipe,
            )
        await pipe.execute()

    async def count_listing(self) -> dict[tuple[int, str], int]:
        '''Active channels per ``(tier, listing status)``.'''
        raw: dict[str, str] = await self._redis.hgetall(
            self._k_listing_counts(),
        )
        out: dict[tuple[int, str], int] = {}
        key: str
        value: str
        for key, value in raw.items():
            tier_str: str
            status: str
            tier_str, _, status = key.partition(':')
            try:
                out[(int(tier_str), status)] = int(value)
            except ValueError:
                continue
        return out

    @staticmethod
    def _normalise_handle(handle: str) -> str:
        '''Strip whitespace then a leading ``@``, then
        whitespace again. Raises ``ValueError`` if the
        result is empty.'''
        canonical: str = (
            handle.strip().removeprefix('@').strip()
        )
        if not canonical:
            raise ValueError('empty handle')
        return canonical

    async def enqueue_unresolved(
        self,
        handle: str,
        *,
        source: str,
        priority: bool = False,
    ) -> None:
        canonical: str = self._normalise_handle(handle)
        member: str = f'h:{canonical}'
        now: float = time.time()
        score: float = 0.0 if priority else now
        meta_key: str = self._k_meta(member)
        queue_key: str = self._k_unresolved()
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=True)
        )
        pipe.zadd(queue_key, {member: score}, nx=True)
        pipe.hsetnx(meta_key, 'handle', canonical)
        pipe.hsetnx(meta_key, 'source', source)
        pipe.hsetnx(
            meta_key, 'created_at', str(int(now)),
        )
        pipe.hsetnx(
            meta_key,
            'state',
            ChannelState.PENDING_RESOLUTION.value,
        )
        await pipe.execute()

    async def enqueue_scheduled(
        self,
        channel_id: str,
        *,
        source: str,
        priority: bool = False,
    ) -> bool:
        '''Atomically enqueue *channel_id* unless it sits in a
        terminal state (``removed``, ``terminated``, ...): the state
        read and the queue/meta writes are one Lua script, so a
        concurrent terminal marking cannot produce a split record of
        queued-but-removed. Returns ``True`` when enqueued,
        ``False`` when skipped as terminal.
        '''
        if not channel_id.startswith('UC'):
            raise ValueError(
                f'channel_id must start with UC: '
                f'{channel_id!r}'
            )
        member: str = f'i:{channel_id}'
        now: float = time.time()
        tier_str: str | None = await self._redis.hget(
            self._k_tiers(), channel_id,
        )
        tier: int = int(tier_str) if tier_str else 0
        score: float = 0.0 if priority else now
        queue_key: str = self._k_scheduled(tier)
        meta_key: str = self._k_meta(member)
        enqueued: int = await self._redis.eval(
            _ENQUEUE_SCHEDULED_LUA,
            2, meta_key, queue_key,
            member,
            str(score),
            channel_id,
            source,
            str(int(now)),
            ChannelState.SCHEDULED.value,
            *[
                state.value
                for state in ChannelState.terminal_states()
            ],
        )
        if enqueued:
            await self.recount_listing(member)
        return bool(enqueued)

    async def enqueue_new(
        self,
        channel_id: str,
        *,
        source: str,
    ) -> str:
        '''Atomically enqueue *channel_id* for scheduled scraping only
        when the queue has no record of it.

        Unlike :meth:`enqueue_scheduled`, a channel that is already
        queued, being scraped (popped from its zset, meta still
        ``scheduled``), pending or terminal is left untouched, so
        discovery cannot cause duplicate scrapes or re-schedule
        channels.

        :returns: ``'enqueued'``, ``'known'`` or ``'terminal'``
        :raises ValueError: when *channel_id* is not a ``UC`` id
        '''
        if not channel_id.startswith('UC'):
            raise ValueError(
                f'channel_id must start with UC: {channel_id!r}'
            )
        member: str = f'i:{channel_id}'
        now: float = time.time()
        result: str | bytes = await self._redis.eval(
            _ENQUEUE_NEW_LUA,
            2, self._k_meta(member), self._k_scheduled(0),
            member,
            str(now),
            channel_id,
            source,
            str(int(now)),
            ChannelState.SCHEDULED.value,
            *[
                state.value
                for state in ChannelState.terminal_states()
            ],
        )
        outcome: str = (
            result.decode() if isinstance(result, bytes) else result
        )
        if outcome == 'enqueued':
            await self.recount_listing(member)
        return outcome

    def admission_request_bytes(self, channel_id: str) -> int:
        '''RESP bytes one channel ID costs in a precheck or admission.

        The larger of the seven precheck commands and the admission
        script call, which sends 20 keys (19 unique) and the ARGV
        list. The score, source and created_at arguments are sized
        with one-character placeholders, so the batch record cap,
        not this estimate, bounds the batches in practice.
        '''
        precheck: int = 0
        key: str
        kind: str
        for key, kind in INVENTORY_KEYS:
            command: str = 'HEXISTS' if kind == 'hash' else 'SISMEMBER'
            precheck += _encoded_command_len(
                command, key, channel_id,
            )
        member: str = f'i:{channel_id}'
        tiers: list[str] = self._k_all_scheduled()
        admit_keys: list[str] = self._admit_keys(member, tiers)
        admission: int = _encoded_command_len(
            'EVALSHA',
            hashlib.sha1(_ADMIT_NEW_LUA.encode()).hexdigest(),
            str(len(admit_keys)),
            *admit_keys,
            member, channel_id, '0', '', '0',
            ChannelState.SCHEDULED.value,
            str(len(tiers)),
        )
        return max(precheck, admission)

    def _admit_keys(self, member: str, tiers: list[str]) -> list[str]:
        '''The KEYS list of the admission script, in order.'''
        return [
            self._k_meta(member),
            self._k_tiers(),
            self._k_scheduled(0),
            *tiers,
            *self._k_terminal_states(),
        ]

    async def precheck_inventories(
        self,
        channel_ids: Sequence[str],
    ) -> set[str]:
        '''Return the channel IDs already present in any inventory.'''
        hits: set[str] = set()
        if not channel_ids:
            return hits
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        key: str
        kind: str
        channel_id: str
        for key, kind in INVENTORY_KEYS:
            for channel_id in channel_ids:
                if kind == 'hash':
                    pipe.hexists(key, channel_id)
                else:
                    pipe.sismember(key, channel_id)
        replies: list[Any] = await pipe.execute(
            raise_on_error=True,
        )
        index: int = 0
        for _key, _kind in INVENTORY_KEYS:
            for channel_id in channel_ids:
                if replies[index]:
                    hits.add(channel_id)
                index += 1
        return hits

    async def enqueue_new_many(
        self,
        channel_ids: Sequence[str],
        *,
        source: str,
        priority: bool,
    ) -> dict[str, str]:
        '''Admit every channel ID the queue has never seen.

        One Lua script call per unique ID, all in one pipeline, so a
        batch is one round trip. The result maps each unique ID to
        ``'new'``, a terminal or non-terminal state value, ``'no_state'``
        or ``'orphan'``; only ``'new'`` writes anything.
        '''
        unique: list[str] = list(dict.fromkeys(channel_ids))
        now: float = time.time()
        score: str = '0' if priority else str(now)
        created_at: str = str(int(now))
        tiers: list[str] = self._k_all_scheduled()
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        channel_id: str
        for channel_id in unique:
            member: str = f'i:{channel_id}'
            await self._admit_script(
                keys=self._admit_keys(member, tiers),
                args=[
                    member,
                    channel_id,
                    score,
                    source,
                    created_at,
                    ChannelState.SCHEDULED.value,
                    str(len(tiers)),
                ],
                client=pipe,
            )
        results: list[Any] = await pipe.execute(
            raise_on_error=True,
        )
        outcomes: dict[str, str] = {}
        raw: Any
        for index, channel_id in enumerate(unique):
            raw = results[index]
            outcomes[channel_id] = (
                raw.decode() if isinstance(raw, bytes) else str(raw)
            )
        return outcomes

    async def pop_unresolved(
        self, batch: int,
    ) -> list[str]:
        queue_key: str = self._k_unresolved()
        raw: list[tuple[str, float]] = (
            await self._redis.zpopmin(queue_key, batch)
        )
        return [
            member.removeprefix('h:')
            for member, _score in raw
        ]

    async def promote_to_scheduled(
        self, handle: str, channel_id: str,
    ) -> str:
        '''Promote an unresolved handle onto its channel ID.

        Returns ``'promoted'`` for a channel the queue has not seen
        and ``'existing'`` for a channel ID that is already stateful,
        already scheduled in a tier, or already in a terminal state.
        An existing channel keeps its state, tier and score; only a
        new one is scheduled, in the tier from the tier map. Fields
        from the handle record are copied only into fields the channel
        record does not already have. The unresolved member and its
        metadata are removed in both cases.
        '''
        if not channel_id.startswith('UC'):
            raise ValueError(
                f'channel_id must start with UC: '
                f'{channel_id!r}'
            )
        canonical: str = self._normalise_handle(handle)
        old_member: str = f'h:{canonical}'
        new_member: str = f'i:{channel_id}'
        old_meta: str = self._k_meta(old_member)
        new_meta: str = self._k_meta(new_member)
        tier_str: str | None = await self._redis.hget(
            self._k_tiers(), channel_id,
        )
        tier: int = int(tier_str) if tier_str else 0
        # Read old meta to migrate fields. This isn't
        # in the transaction (no MULTI guarantees on
        # reads), but the destination side IS atomic.
        fields: dict[str, str] = (
            await self._redis.hgetall(old_meta)
        )
        forced: dict[str, str] = {
            'channel_id': channel_id,
            'handle': canonical,
            'state': ChannelState.SCHEDULED.value,
        }
        carried: dict[str, str] = {
            key: value for key, value in fields.items()
            if key not in forced
        }
        keys: list[str] = [
            new_meta, old_meta, self._k_unresolved(),
            self._k_scheduled(tier),
            *self._k_all_scheduled(),
            *self._k_terminal_states(),
        ]
        args: list[str] = [
            new_member, old_member, channel_id, canonical,
            str(len(self._k_all_scheduled())),
        ]
        field: str
        value: str
        for field, value in carried.items():
            args.extend([field, value])
        outcome: str = await self._promote_script(
            keys=keys, args=args,
        )
        await self.recount_listing(new_member)
        return outcome

    async def pop_scheduled(
        self, batch: int, *, now: float,
    ) -> list[str]:
        '''Pop up to *batch* due channel IDs.

        Tiers are visited in a weighted random order (see
        ``channel_priority_weights``) instead of strict priority, so
        a large backlog in one tier cannot starve the others. A tier
        without due channels passes its turn to the next tier in the
        order. Workers pop one channel at a time, so over many pops
        each tier with due work gets a share proportional to its
        weight.
        '''
        out: list[str] = []
        remaining: int = batch
        tier: int
        for tier in self._weighted_tier_order():
            if remaining <= 0:
                break
            members: list[str] = await self._redis.eval(
                _POP_SCHEDULED_LUA,
                1,
                self._k_scheduled(tier),
                str(now),
                str(remaining),
            )
            if not members:
                continue
            out.extend(
                m.removeprefix('i:') for m in members
            )
            remaining -= len(members)
        return out

    async def get_scrape_progress(
        self, channel_id: str, *, existing: bool,
    ) -> ChannelScrapeProgress:
        '''Initialize once before scraping, including before any failure.

        Existing channels start with an initial-scrape baseline; their
        tenth successful refresh after rollout performs full enumeration.

        The same transaction heals a popped member that lost its
        metadata: ``state``, ``channel_id`` and ``created_at`` are
        written with HSETNX, so a normal record is left untouched.
        Without the state the scrape commit cannot reschedule the
        channel.
        '''
        key: str = self._k_meta(f'i:{channel_id}')
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.hsetnx(
                key, 'state', ChannelState.SCHEDULED.value,
            )
            pipe.hsetnx(key, 'channel_id', channel_id)
            pipe.hsetnx(
                key, 'created_at', str(int(time.time())),
            )
            pipe.hsetnx(key, 'successful_scrapes', '1' if existing else '0')
            pipe.hsetnx(key, 'next_full_scrape', '11' if existing else '1')
            pipe.hmget(key, ['successful_scrapes', 'next_full_scrape'])
            results: list[Any] = await pipe.execute()
        state_reply: int = int(results[0])
        if state_reply == 1:
            _LOGGER.warning(
                f'Healed stateless scheduled channel member {channel_id}',
                extra={'channel_id': channel_id},
            )
            CHANNEL_META_STATE_HEALED.inc()
        await self.recount_listing(f'i:{channel_id}')
        return ChannelScrapeProgress(
            successful_scrapes=int(results[-1][0]),
            next_full_scrape=int(results[-1][1]),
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
        if progress is not None:
            # A topic channel's tier comes from the topic rule even
            # without a count, so the script's missing-subscriber branch
            # is skipped: there is nothing to retry for.
            completed_tier: int = (
                self.topic_tier(sub_count) if topic
                else (
                    self._tier_for_sub_count(sub_count)
                    if sub_count is not None else -1
                )
            )
            # On a miss the Lua script computes the backoff delay from
            # the base, the cap and the stored attempt count, and ignores
            # this interval.
            completed_interval: int = (
                self._jittered_interval(
                    self._tiers[completed_tier].interval_seconds,
                )
                if completed_tier >= 0 else -1
            )
            next_full: int = progress.next_full_scrape
            if full_scrape and progress.full_scrape_due:
                # Multiple forced metadata scrapes may leave us overdue.
                while next_full <= progress.successful_scrapes + 1:
                    next_full += 10
            keys: list[str] = [
                self._k_meta(f'i:{channel_id}'), self._k_tiers(),
                *[self._k_scheduled(tier.tier) for tier in self._tiers],
            ]
            result: Any = await self._redis.execute_command(
                'EVAL', _COMPLETE_SCRAPE_LUA, len(keys), *keys,
                channel_id, str(progress.successful_scrapes),
                str(progress.successful_scrapes + 1), str(next_full),
                str(completed_tier),
                str(completed_interval),
                str(int(now)),
                str(self._settings
                    .channel_missing_subscriber_retry_seconds),
                str(self._tiers[-1].interval_seconds),
                str(self._settings
                    .channel_unpublished_subscriber_retries),
            )
            await self.recount_listing(f'i:{channel_id}')
            if isinstance(result, list):
                ok: int = int(result[0])
                delay: float = float(result[1])
                attempts: int = int(result[2])
                if int(result[3]):
                    _LOGGER.info(
                        'Subscriber count not public',
                        extra={
                            'channel_id': channel_id,
                            'next_scrape_seconds': delay,
                        },
                    )
                else:
                    _LOGGER.info(
                        'Scheduling missing-subscriber retry',
                        extra={
                            'channel_id': channel_id,
                            'missing_subscriber_attempts': attempts,
                            'retry_delay_seconds': delay,
                        },
                    )
                return bool(ok)
            return bool(result)
        if sub_count is None and not topic:
            await self.retry_missing_subscriber_count(
                channel_id=channel_id, now=now,
            )
            return
        member: str = f'i:{channel_id}'
        # If an operator (or scrape-phase auto-mark) put
        # this channel into a terminal state while the
        # scrape that produced this call was in flight,
        # do not override that decision. Caller's fresh
        # scrape data is dropped on the floor — that's
        # the correct policy: operator intent wins.
        current: ChannelState | None = (
            await self.get_state(member)
        )
        if (
            current is not None
            and current in ChannelState.terminal_states()
        ):
            return
        new_tier: int = (
            self.topic_tier(sub_count) if topic
            else self._tier_for_sub_count(sub_count or 0)
        )
        interval: int = self._jittered_interval(
            self._tiers[new_tier].interval_seconds,
        )
        old_tier_str: str | None = (
            await self._redis.hget(
                self._k_tiers(), channel_id,
            )
        )
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=True)
        )
        if (
            old_tier_str is not None
            and int(old_tier_str) != new_tier
        ):
            pipe.zrem(
                self._k_scheduled(int(old_tier_str)),
                member,
            )
        pipe.hset(
            self._k_tiers(), channel_id, str(new_tier),
        )
        if interval < 0:
            pipe.zrem(
                self._k_scheduled(new_tier), member,
            )
        else:
            pipe.zadd(
                self._k_scheduled(new_tier),
                {member: now + float(interval)},
            )
        pipe.hset(
            self._k_meta(member),
            mapping={
                'state': ChannelState.SCHEDULED.value,
                'last_attempt_at': str(int(now)),
            },
        )
        pipe.hdel(
            self._k_meta(member),
            'unavailable_attempts',
            'partial_attempts',
            'missing_subscriber_attempts',
            'subscriber_count_not_public',
        )
        await pipe.execute()
        await self.recount_listing(member)

    async def retry_missing_subscriber_count(
        self,
        *,
        channel_id: str,
        now: float,
    ) -> None:
        '''Schedule a channel whose scrape found no subscriber count.

        A missing count is unknown data, not evidence that the channel
        belongs in the zero-subscriber catch-all tier. A channel with a
        stored count above 0 keeps its current tier and gets a delayed
        metadata refresh. The channel has already been popped, so this
        transition must explicitly put it back. Missing metadata does
        not require repeating a completed video enumeration.

        The retry delay backs off exponentially:
        ``min(base * 2 ** attempts, cap)``, where ``base`` is
        ``channel_missing_subscriber_retry_seconds`` and ``cap`` is the
        catch-all tier interval; ``missing_subscriber_attempts`` counts
        consecutive misses and is incremented on every retry. A negative
        catch-all interval drops the channel from the schedule.

        A channel that never had a count (none stored, or 0) moves to
        the catch-all tier. Once it has used
        ``channel_unpublished_subscriber_retries`` retries, YouTube is
        taken not to publish its count: it is scheduled at the
        catch-all interval and marked ``subscriber_count_not_public``.
        '''
        member: str = f'i:{channel_id}'
        current: ChannelState | None = await self.get_state(member)
        if (
            current is not None
            and current in ChannelState.terminal_states()
        ):
            return
        meta_key: str = self._k_meta(member)
        stored_raw: str | None
        attempts_raw: str | None
        not_public_raw: str | None
        stored_raw, attempts_raw, not_public_raw = await self._redis.hmget(
            meta_key, [
                'subscriber_count', 'missing_subscriber_attempts',
                'subscriber_count_not_public',
            ],
        )
        counted: bool = _positive_count(stored_raw)
        attempts: int = int(attempts_raw) if attempts_raw else 0
        tier: int = len(self._tiers) - 1
        if counted:
            tier = await self._stored_tier(channel_id)
        cap: int = self._tiers[-1].interval_seconds
        # A channel already known not to publish its count gets no
        # retry: its retry counter was cleared when it was marked.
        not_public: bool = not counted and (
            not_public_raw is not None
            or attempts
            >= self._settings.channel_unpublished_subscriber_retries
        )
        delay: float
        if cap < 0:
            delay = -1.0
        elif not_public:
            delay = float(cap)
        else:
            base: int = (
                self._settings
                .channel_missing_subscriber_retry_seconds
            )
            exponent: int = min(attempts, 20)
            delay = min(float(base) * (2.0 ** exponent), float(cap))
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=True)
        )
        for candidate_tier in range(len(self._tiers)):
            pipe.zrem(
                self._k_scheduled(candidate_tier), member,
            )
        pipe.hset(self._k_tiers(), channel_id, str(tier))
        if delay >= 0:
            pipe.zadd(
                self._k_scheduled(tier),
                {member: now + delay},
            )
        if not_public:
            pipe.hset(
                meta_key,
                mapping={
                    'state': ChannelState.SCHEDULED.value,
                    'last_attempt_at': str(int(now)),
                    'subscriber_count_not_public': str(int(now)),
                },
            )
            pipe.hdel(
                meta_key, 'unavailable_attempts',
                'missing_subscriber_attempts', 'force_rescrape_mode',
                'force_requested_at', 'force_source',
            )
        else:
            pipe.hset(
                meta_key,
                mapping={
                    'state': ChannelState.SCHEDULED.value,
                    'last_attempt_at': str(int(now)),
                    'last_subscriber_count_missing_at': str(int(now)),
                    'force_rescrape_mode': 'metadata',
                    'force_requested_at': str(int(now)),
                    'force_source': 'missing_subscriber_count',
                },
            )
            pipe.hdel(meta_key, 'unavailable_attempts')
            pipe.hincrby(meta_key, 'missing_subscriber_attempts', 1)
        results: list[Any] = await pipe.execute()
        await self.recount_listing(member)
        if not_public:
            _LOGGER.info(
                'Subscriber count not public',
                extra={
                    'channel_id': channel_id,
                    'next_scrape_seconds': delay,
                },
            )
            return
        _LOGGER.info(
            'Scheduling missing-subscriber retry',
            extra={
                'channel_id': channel_id,
                'missing_subscriber_attempts': int(results[-1]),
                'retry_delay_seconds': delay,
            },
        )

    async def _stored_tier(self, channel_id: str) -> int:
        '''The channel's tier from the tier map; 0 when it is missing
        or out of range.'''
        tier_str: str | None = await self._redis.hget(
            self._k_tiers(), channel_id,
        )
        if tier_str is None:
            return 0
        try:
            candidate: int = int(tier_str)
        except ValueError:
            return 0
        return candidate if 0 <= candidate < len(self._tiers) else 0

    async def requeue_with_backoff(
        self,
        key: str,
        *,
        seconds: int,
        now: float,
        unresolved: bool = False,
    ) -> None:
        new_score: float = now + float(seconds)
        if unresolved:
            canonical: str = self._normalise_handle(key)
            await self._redis.zadd(
                self._k_unresolved(),
                {f'h:{canonical}': new_score},
                xx=True,
            )
            return
        member: str = f'i:{key}'
        tier_str: str | None = await self._redis.hget(
            self._k_tiers(), key,
        )
        tier: int = int(tier_str) if tier_str else 0
        await self._redis.zadd(
            self._k_scheduled(tier),
            {member: new_score},
            xx=True,
        )

    async def mark_soft_unavailable(
        self,
        channel_id: str,
        *,
        last_error: str | None,
    ) -> None:
        member: str = f'i:{channel_id}'
        meta_key: str = self._k_meta(member)
        new_count: int = await self._redis.hincrby(
            meta_key, 'unavailable_attempts', 1,
        )
        threshold: int = (
            self._settings
            .channel_unavailable_hard_threshold
        )
        now: float = time.time()
        if new_count >= threshold:
            await self.mark(
                member,
                state=ChannelState.HARD_UNAVAILABLE,
                last_error=last_error,
                extra={'retries_done': new_count - 1},
            )
            return
        retry_seconds: int = (
            self._settings
            .channel_unavailable_soft_retry_seconds
        )
        await self.mark(
            member,
            state=ChannelState.SOFT_UNAVAILABLE,
            last_error=last_error,
            extra={
                'next_retry_at': int(
                    now + retry_seconds,
                ),
            },
        )

    async def mark_partial(
        self,
        channel_id: str,
        *,
        last_error: str | None,
        now: float,
        progress: ChannelScrapeProgress | None = None,
    ) -> bool | None:
        '''Retry a channel whose scrape was written but partial.

        Reschedules the popped channel in its stored tier after
        ``channel_partial_retry_seconds`` and counts the consecutive
        partial scrape in ``partial_attempts``. Unlike
        :meth:`mark_soft_unavailable` it never moves the channel toward
        ``hard_unavailable``: its data was delivered.

        Like :meth:`update_tier` it leaves the queue alone when the
        channel's state changed during the scrape: a terminal mark
        (e.g. an operator removal) or, with *progress*, another scrape
        that committed meanwhile.

        :returns: True when rescheduled; False once
            ``channel_partial_max_retries`` retries are used up, so the
            caller handles the scrape as a success (:meth:`update_tier`
            clears ``partial_attempts``); None when superseded.
        '''
        member: str = f'i:{channel_id}'
        keys: list[str] = [
            self._k_meta(member), self._k_tiers(),
            *[self._k_scheduled(tier.tier) for tier in self._tiers],
        ]
        result: int = int(await self._redis.execute_command(
            'EVAL', _MARK_PARTIAL_LUA, len(keys), *keys,
            channel_id,
            str(progress.successful_scrapes) if progress else '',
            str(self._settings.channel_partial_max_retries),
            str(now + self._settings.channel_partial_retry_seconds),
            str(int(now)),
            last_error or '',
        ))
        if result < 0:
            return None
        if result == 0:
            return False
        await self.recount_listing(member)
        return True

    async def _put_back_scheduled(
        self, channel_id: str, *, score: float,
    ) -> bool:
        '''Return a popped channel to its stored tier due at *score*.

        The Lua script leaves a changed state or an already-scheduled
        member untouched.
        '''
        keys: list[str] = [
            self._k_meta(f'i:{channel_id}'), self._k_tiers(),
            *[self._k_scheduled(tier.tier) for tier in self._tiers],
        ]
        result: int = int(await self._redis.execute_command(
            'EVAL', _REQUEUE_INTERRUPTED_LUA, len(keys), *keys,
            channel_id, str(score),
        ))
        return result == 1

    async def requeue_interrupted(
        self, channel_id: str, *, now: float,
    ) -> bool:
        '''Put a popped channel whose scrape was interrupted (its
        worker was cancelled) back into its stored tier, due *now*.

        Popping takes the channel out of every scheduled tier, and only
        the end of its scrape puts it back; without this an interrupted
        scrape leaves it scheduled in its metadata but in no tier.

        :returns: False, changing nothing, when the channel's state
            changed meanwhile or it is already in a scheduled tier.
        '''
        return await self._put_back_scheduled(channel_id, score=now)

    async def require_delayed_release(self) -> None:
        '''The Redis backend supports delayed release natively.'''

    async def defer_scheduled(
        self, channel_id: str, *, delay_seconds: int,
    ) -> bool:
        '''Return a popped channel to its stored tier due after
        *delay_seconds*, using the guarded interrupted-requeue script.'''
        return await self._put_back_scheduled(
            channel_id, score=time.time() + delay_seconds,
        )

    async def mark_not_found_confirmed(
        self,
        member: str,
        *,
        last_error: str | None,
    ) -> bool:
        '''Record a not-found observation.

        Returns True only when the configured confirmation
        threshold is reached and the member is moved into the
        terminal ``not_found`` state. Until then the member is
        requeued for a retry.
        '''
        if not (
            member.startswith('i:')
            or member.startswith('h:')
        ):
            raise ValueError(
                f'member must have h: or i: prefix: '
                f'{member!r}'
            )
        meta_key: str = self._k_meta(member)
        new_count: int = await self._redis.hincrby(
            meta_key, 'not_found_attempts', 1,
        )
        threshold: int = (
            self._settings
            .channel_not_found_terminal_threshold
        )
        if new_count >= threshold:
            await self.mark(
                member,
                state=ChannelState.NOT_FOUND,
                last_error=last_error,
                extra={'retries_done': new_count - 1},
            )
            return True
        now: float = time.time()
        retry_at: float = (
            now
            + float(
                self._settings
                .channel_not_found_retry_seconds
            )
        )
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=True)
        )
        if member.startswith('i:'):
            channel_id: str = member[2:]
            tier_str: str | None = await self._redis.hget(
                self._k_tiers(), channel_id,
            )
            tier: int = int(tier_str) if tier_str else 0
            pipe.zadd(
                self._k_scheduled(tier),
                {member: retry_at},
            )
            state: ChannelState = ChannelState.SCHEDULED
        else:
            pipe.zadd(
                self._k_unresolved(),
                {member: retry_at},
            )
            state = ChannelState.PENDING_RESOLUTION
        pipe.hset(
            meta_key,
            mapping={
                'state': state.value,
                'last_error': last_error or '',
                'last_not_found_at': str(int(now)),
                'next_retry_at': str(int(retry_at)),
            },
        )
        await pipe.execute()
        await self.recount_listing(member)
        return False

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
                f'mark target must be terminal, got '
                f'{state.value!r}'
            )
        now: float = time.time()
        record: dict[str, Any] = {
            'ts': int(now),
            'last_error': last_error,
            'note': note,
        }
        if extra:
            record.update(extra)
        meta_key: str = self._k_meta(member)
        state_key: str = self._k_state(state)
        scheduled_keys: list[str] = self._k_all_scheduled()
        terminal_keys: list[str] = self._k_terminal_states()
        await self._redis.eval(
            _MARK_LUA,
            3 + len(scheduled_keys) + len(terminal_keys),
            meta_key,
            state_key,
            self._k_unresolved(),
            *scheduled_keys,
            *terminal_keys,
            member,
            state.value,
            json.dumps(record),
            str(len(scheduled_keys)),
        )
        await self.recount_listing(member)

    async def unmark(
        self, member: str, *, score: float | None = None,
        tier: int | None = None,
    ) -> None:
        '''Requeue a member that sits in a terminal state.

        *tier* is the scheduled tier to place an ``i:`` member in. It is
        written to the tier map by the same script, so the member cannot
        land in a tier the queue does not record for it. Without it the
        stored tier is used, defaulting to 0.
        '''
        if member.startswith('h:'):
            target_queue: str = self._k_unresolved()
            target_state: ChannelState = (
                ChannelState.PENDING_RESOLUTION
            )
            target_score: float = time.time()
        elif member.startswith('i:'):
            channel_id: str = member[2:]
            effective_tier: int = tier if tier is not None else 0
            if tier is None:
                tier_str: str | None = (
                    await self._redis.hget(
                        self._k_tiers(), channel_id,
                    )
                )
                effective_tier = int(tier_str) if tier_str else 0
            target_queue = self._k_scheduled(effective_tier)
            target_state = ChannelState.SCHEDULED
            target_score = 0.0
        else:
            raise ValueError(
                f'member must have h: or i: prefix: '
                f'{member!r}'
            )
        # Optional explicit due-time, used by the revival repair to
        # spread a large cohort instead of making them all due now.
        if score is not None:
            target_score = score
        terminal_keys: list[str] = self._k_terminal_states()
        await self._redis.eval(
            _UNMARK_LUA,
            3 + len(terminal_keys),
            self._k_meta(member),
            target_queue,
            self._k_tiers(),
            *terminal_keys,
            member,
            target_state.value,
            str(target_score),
            # The tier map is keyed by channel ID: a handle member
            # goes to the unresolved queue and has no tier.
            str(tier) if tier is not None and member.startswith('i:')
            else '',
        )
        await self.recount_listing(member)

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
        if member.startswith('h:'):
            target_queue: str = self._k_unresolved()
            target_state: ChannelState = (
                ChannelState.PENDING_RESOLUTION
            )
        elif member.startswith('i:'):
            channel_id: str = member[2:]
            tier_str: str | None = (
                await self._redis.hget(
                    self._k_tiers(), channel_id,
                )
            )
            tier: int = int(tier_str) if tier_str else 0
            target_queue = self._k_scheduled(tier)
            target_state = ChannelState.SCHEDULED
        else:
            raise ValueError(
                f'member must have h: or i: prefix: '
                f'{member!r}'
            )
        forced_at: float = time.time() if now is None else now
        scheduled_keys: list[str] = self._k_all_scheduled()
        terminal_keys: list[str] = self._k_terminal_states()
        await self._redis.eval(
            _FORCE_RESCRAPE_LUA,
            3 + len(scheduled_keys) + len(terminal_keys),
            self._k_meta(member),
            target_queue,
            self._k_unresolved(),
            *scheduled_keys,
            *terminal_keys,
            member,
            target_state.value,
            '0',
            mode,
            source,
            str(int(forced_at)),
            str(len(scheduled_keys)),
            str(len(terminal_keys)),
        )
        await self.recount_listing(member)

    async def clear_force_rescrape(
        self, member: str,
    ) -> None:
        await self._redis.hdel(
            self._k_meta(member),
            'force_rescrape_mode',
            'force_requested_at',
            'force_source',
        )

    async def reap_soft_unavailable(
        self, *, now: float,
    ) -> int:
        soft_key: str = self._k_state(
            ChannelState.SOFT_UNAVAILABLE,
        )
        items: dict[str, str] = (
            await self._redis.hgetall(soft_key)
        )
        reaped: int = 0
        for member, raw in items.items():
            try:
                record: dict[str, Any] = (
                    json.loads(raw)
                )
            except (TypeError, ValueError):
                continue
            next_retry: float = float(
                record.get('next_retry_at', 0),
            )
            if next_retry > now:
                continue
            # Look up the tier so we re-queue at the
            # right priority (not always tier 0).
            channel_id: str = member.removeprefix('i:')
            tier_str: str | None = (
                await self._redis.hget(
                    self._k_tiers(), channel_id,
                )
            )
            tier: int = (
                int(tier_str) if tier_str else 0
            )
            moved: int = await self._redis.eval(
                _REAP_LUA,
                2,
                soft_key,
                self._k_scheduled(tier),
                member,
            )
            if moved == 1:
                reaped += 1
                await self._redis.hset(
                    self._k_meta(member),
                    'state',
                    ChannelState.SCHEDULED.value,
                )
                await self.recount_listing(member)
        return reaped

    async def get_state(
        self, member: str,
    ) -> ChannelState | None:
        raw: str | None = await self._redis.hget(
            self._k_meta(member), 'state',
        )
        if raw is None:
            return None
        try:
            return ChannelState(raw)
        except ValueError:
            return None

    async def in_state(
        self, member: str, state: ChannelState,
    ) -> bool:
        current: ChannelState | None = (
            await self.get_state(member)
        )
        return current == state

    async def get_meta(
        self, member: str,
    ) -> dict[str, str]:
        return await self._redis.hgetall(
            self._k_meta(member),
        )

    async def set_meta(
        self, member: str, **fields: str,
    ) -> None:
        if fields:
            await self._redis.hset(
                self._k_meta(member),
                mapping=fields,
            )
            if _LISTING_FIELDS.intersection(fields):
                await self.recount_listing(member)

    def tier_for_sub_count(self, sub_count: int) -> int:
        '''The scheduled tier for a channel with *sub_count*
        subscribers.'''
        return self._tier_for_sub_count(sub_count)

    async def iter_parked(
        self, state: ChannelState, *, page_size: int = SCAN_PAGE_SIZE,
    ) -> AsyncIterator[tuple[str, dict[str, Any]]]:
        '''Yield the ``(member, record)`` pairs parked in *state*,
        walking HSCAN pages lazily. A missing, non-JSON or non-object
        value yields ``{}``.

        Moving members while HSCAN walks the hash could skip or repeat
        some of them, so every caller that moves members must first
        collect the iterator into a list.
        '''
        member: str
        raw: str | None
        async for member, raw in self._redis.hscan_iter(
            self._k_state(state), count=page_size,
        ):
            yield member, _parked_record(raw)

    async def top_parked(
        self,
        state: ChannelState,
        n: int,
        *,
        checked_before: float,
    ) -> list[tuple[str, dict[str, Any]]]:
        '''Up to *n* parked records due for a re-check, in the order of
        ``low_subs_recheck.select_due``: never-checked first, then the
        largest subscriber count, unknown counts last.'''
        # Deferred imports: low_subs_recheck imports this module.
        from .youtube.low_subs_recheck import _as_timestamp
        from .youtube.privacy import parse_count

        pairs: list[tuple[str, dict[str, Any]]] = [
            (member, record)
            async for member, record in self.iter_parked(state)
        ]
        due: list[tuple[str, dict[str, Any]]] = []
        member: str
        record: dict[str, Any]
        for member, record in pairs:
            checked: float | None = _as_timestamp(
                record.get('checked_at'),
            )
            if checked is None or checked <= checked_before:
                due.append((member, record))
        due.sort(key=lambda pair: (
            _as_timestamp(pair[1].get('checked_at')) is not None,
            parse_count(pair[1].get('subscriber_count')) is None,
            -(parse_count(pair[1].get('subscriber_count')) or 0),
        ))
        return due[:n]

    async def iter_scheduled(
        self, tier: int, *, page_size: int = SCAN_PAGE_SIZE,
    ) -> AsyncIterator[tuple[str, float]]:
        '''Yield the ``(member, due)`` pairs in *tier*'s scheduled
        sorted set, walking ZSCAN pages lazily.'''
        member: str
        score: float
        async for member, score in self._redis.zscan_iter(
            self._k_scheduled(tier), count=page_size,
            score_cast_func=float,
        ):
            yield member, float(score)

    async def update_parked_record(
        self, member: str, state: ChannelState, fields: dict[str, Any],
    ) -> bool:
        '''Merge *fields* into the JSON record of *member* in the
        *state* hash. Returns False, writing nothing, when *member* is
        not parked in *state*. A record that is not a JSON object is
        replaced by *fields*.

        Read-modify-write, not atomic: for one-shot maintenance tools,
        not for the scrape hot path.'''
        key: str = self._k_state(state)
        raw: str | None = await self._redis.hget(key, member)
        if raw is None:
            return False
        record: Any
        try:
            record = json.loads(raw)
        except ValueError:
            record = {}
        if not isinstance(record, dict):
            record = {}
        record.update(fields)
        await self._redis.hset(key, member, json.dumps(record))
        return True

    async def delete_meta(
        self, member: str, *fields: str,
    ) -> None:
        if fields:
            await self._redis.hdel(self._k_meta(member), *fields)
            if _LISTING_FIELDS.intersection(fields):
                await self.recount_listing(member)

    async def members_present(
        self, members: list[str], *, active_only: bool = False,
    ) -> set[str]:
        '''The members with a scheduled tier score, an unresolved
        score or (unless *active_only*) a terminal state hash entry.

        One non-transactional pipeline per call.
        '''
        if not members:
            return set()
        terminal_ordered: list[ChannelState] = sorted(
            ChannelState.terminal_states(),
            key=lambda s: s.value,
        )
        num_tiers: int = len(self._tiers)
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        member: str
        for member in members:
            for tier in range(num_tiers):
                pipe.zscore(self._k_scheduled(tier), member)
            if not active_only:
                for state in terminal_ordered:
                    pipe.hexists(self._k_state(state), member)
            pipe.zscore(self._k_unresolved(), member)
        results: list[object] = await pipe.execute()
        width: int = num_tiers + 1
        if not active_only:
            width += len(terminal_ordered)
        present: set[str] = set()
        for index, member in enumerate(members):
            group: list[object] = results[
                index * width:(index + 1) * width
            ]
            # ZSCORE returns 0.0 for a score-zero member; only
            # None (or False from HEXISTS) means absent.
            if any(
                value is not None and value is not False
                for value in group
            ):
                present.add(member)
        return present

    async def get_meta_fields(
        self, members: list[str], fields: list[str],
    ) -> dict[str, dict[str, str | None]]:
        '''Per member, the value of each of *fields* (``None`` when
        absent), read with one HMGET per member in a single pipeline.'''
        out: dict[str, dict[str, str | None]] = {
            member: {field: None for field in fields}
            for member in members
        }
        if not members or not fields:
            return out
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        member: str
        for member in members:
            pipe.hmget(self._k_meta(member), fields)
        rows: list[list[str | None]] = await pipe.execute()
        values: list[str | None]
        for member, values in zip(members, rows):
            field: str
            for field, value in zip(fields, values):
                out[member][field] = value
        return out

    async def count_by_state(
        self,
    ) -> dict[ChannelState, int]:
        # Stable sorted list of terminal states so
        # pipeline result positions line up.
        terminal_ordered: list[ChannelState] = sorted(
            ChannelState.terminal_states(),
            key=lambda s: s.value,
        )
        num_tiers: int = len(self._tiers)
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        pipe.zcard(self._k_unresolved())
        for t in range(num_tiers):
            pipe.zcard(self._k_scheduled(t))
        for s in terminal_ordered:
            pipe.hlen(self._k_state(s))
        results: list[int] = await pipe.execute()
        out: dict[ChannelState, int] = {}
        out[ChannelState.PENDING_RESOLUTION] = (
            results[0]
        )
        out[ChannelState.SCHEDULED] = sum(
            results[1:1 + num_tiers],
        )
        for s, n in zip(
            terminal_ordered,
            results[1 + num_tiers:],
        ):
            out[s] = n
        return out

    async def count_by_tier(
        self,
    ) -> dict[int, int]:
        num_tiers: int = len(self._tiers)
        pipe: aioredis.client.Pipeline = (
            self._redis.pipeline(transaction=False)
        )
        for t in range(num_tiers):
            pipe.zcard(self._k_scheduled(t))
        results: list[int] = await pipe.execute()
        return {
            t: results[t] for t in range(num_tiers)
        }

    @staticmethod
    def _any_field_matches(
        vals: list[str | None],
        pattern: str,
    ) -> bool:
        import fnmatch
        return any(
            v is not None
            and fnmatch.fnmatchcase(v, pattern)
            for v in vals
        )

    async def search_meta(
        self,
        pattern: str,
        fields: tuple[str, ...] = (
            'handle', 'channel_id', 'name',
        ),
    ) -> list[str]:
        out: list[str] = []
        cursor: int = 0
        while True:
            cursor, keys = await self._redis.scan(
                cursor=cursor,
                match=f'{KEY_PREFIX}:meta:*',
                count=500,
            )
            if keys:
                pipe: aioredis.client.Pipeline = (
                    self._redis.pipeline(
                        transaction=False,
                    )
                )
                for k in keys:
                    pipe.hmget(k, *fields)
                values: list[list[str | None]] = (
                    await pipe.execute()
                )
                for key, vals in zip(keys, values):
                    if self._any_field_matches(
                        vals, pattern,
                    ):
                        member: str = key.split(
                            ':meta:', 1,
                        )[1]
                        out.append(member)
            if cursor == 0:
                break
        return out


def channel_queue_from_settings(
    settings: ChannelScrapeQueueSettings,
    redis: aioredis.Redis,
) -> ChannelScrapeQueue:
    '''The channel scrape queue for the configured backend.

    ``redis`` is the caller's main Redis client: it serves the
    ``redis`` backend and stays the home of ``h:`` members and of the
    tier map for the ``server`` backend. The ``server`` backend opens
    its own client from ``CHANNEL_SERVER_DSN``.
    '''
    if settings.channel_queue_backend == 'redis':
        return RedisChannelScrapeQueue(redis, settings)
    # Deferred: the server module imports this one for its base class.
    from .backlog_channel_queue import BacklogChannelScrapeQueue
    from .channel_state_reader import (
        channel_server_client_from_settings,
    )

    server: aioredis.Redis = channel_server_client_from_settings(settings)
    return BacklogChannelScrapeQueue(server, redis, settings)
