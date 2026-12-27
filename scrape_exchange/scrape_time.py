'''
The time of a scrape, as stored in ``scraped_timestamp``.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

from datetime import UTC, datetime, timedelta

# How much newer one scrape time must be than another before the
# difference cannot come from the clocks of two hosts.
CLOCK_MARGIN: timedelta = timedelta(minutes=10)

_EPOCH: datetime = datetime(1970, 1, 1, tzinfo=UTC)
# Anything older comes from a clock that was not set. It also keeps
# every version at 16 digits.
_EARLIEST: datetime = datetime(2020, 1, 1, tzinfo=UTC)


def parse_scraped_at(value: object) -> datetime | None:
    '''*value*, an ISO 8601 string or a datetime, as a scrape time, or
    ``None`` if it is not a usable one.'''
    scraped_at: datetime
    if isinstance(value, datetime):
        scraped_at = value
    elif isinstance(value, str):
        try:
            scraped_at = datetime.fromisoformat(value)
        except ValueError:
            return None
    else:
        return None
    if scraped_at.tzinfo is None or scraped_at < _EARLIEST:
        return None
    return scraped_at


def to_version(scraped_at: datetime) -> int:
    '''*scraped_at* in microseconds since 1970.'''
    return (scraped_at - _EPOCH) // timedelta(microseconds=1)
