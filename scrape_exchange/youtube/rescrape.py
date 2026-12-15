'''
Eligibility helpers for the temporary YouTube rescrape subscriber floor.

Pure functions shared by the channel and RSS scrapers. A channel
qualifies for the migration check only when it has established prior
history and a measured positive subscriber count below the configured
floor.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

from collections.abc import Mapping

from ..channel_scrape_queue import ChannelState
from .privacy import parse_count

__all__ = [
    'below_rescrape_floor',
    'historical_subscribers',
    'needs_migration_check',
]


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


def historical_subscribers(
    meta: Mapping[str, str | None] | None,
    *,
    allow_parked: bool = False,
) -> int | None:
    '''The measured subscriber count when history is established.

    Established history requires either a positive
    ``successful_scrapes`` counter, a legacy record (present state,
    missing counter and a recorded attempt), or, when *allow_parked* is
    true, a measured ``low_subs`` parked record. A missing state, an
    explicit zero counter, a malformed counter, or a missing,
    malformed or non-positive count yields ``None``.
    '''
    if not meta:
        return None
    count: int | None = parse_count(meta.get('subscriber_count'))
    if count is None or count <= 0:
        return None
    state: str | None = meta.get('state')
    if not state:
        return None
    if allow_parked and state == ChannelState.LOW_SUBS.value:
        return count
    if state != ChannelState.SCHEDULED.value:
        return None
    counter: bool | None = _positive_counter(
        meta.get('successful_scrapes'),
    )
    if counter is not None:
        return count if counter else None
    # Missing counter: legacy records with a recorded attempt count as
    # prior history; a missing attempt does not.
    if _valid_timestamp(meta.get('last_attempt_at')):
        return count
    return None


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
