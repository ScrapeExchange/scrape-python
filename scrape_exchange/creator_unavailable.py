'''Soft and hard unavailable creators, shared by the creator scrapers.

A creator whose profile does not exist is retried a few times, further
apart each time (``soft_unavailable``). After that it leaves the queue
(``hard_unavailable``) until an operator requeues it with the
``scrape-queue`` tool. A circuit breaker keeps creators soft while
missing profiles look like a problem with the platform or the proxies.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import math
from typing import Any, Self

from pydantic import Field, model_validator

from scrape_exchange.creator_queue import (
    HARD_UNAVAILABLE,
    SOFT_UNAVAILABLE,
    MissResult,
    RedisCreatorQueue,
)
from scrape_exchange.scraper_metrics import METRIC_CREATOR_UNAVAILABLE
from scrape_exchange.settings import ScraperSettings
from scrape_exchange.unavailable_breaker import UnavailableBreaker

HELD_BACK: str = 'held_back'
# How often a scraper counts its creators by scrape status. That reads
# every state record, and hard unavailable creators keep theirs.
STATE_COUNT_INTERVAL_SECONDS: float = 24 * 60 * 60


def parse_retry_intervals(spec: str) -> list[float]:
    '''Parse comma-separated seconds, e.g. ``86400,604800``.'''
    try:
        intervals: list[float] = [
            float(part) for part in spec.split(',')
        ]
    except ValueError as exc:
        raise ValueError(
            'Unavailable retry intervals must be comma-separated seconds',
        ) from exc
    if any(not math.isfinite(value) or value <= 0 for value in intervals):
        raise ValueError('Unavailable retry intervals must be positive')
    return intervals


class CreatorUnavailableSettings(ScraperSettings):
    '''Settings for missing creators. Each scraper's own environment
    prefix applies, if it has one.'''

    creator_unavailable_retry_intervals: str = Field(
        default='86400,604800',
        description=(
            'Seconds to wait after the first, second, ... time in a row '
            'that a profile is missing. The miss after the last one '
            'takes the creator out of the queue.'
        ),
    )
    creator_unavailable_breaker_window: int = Field(
        default=200, ge=1,
        description='Recent creator outcomes the breaker looks at.',
    )
    creator_unavailable_breaker_min_samples: int = Field(
        default=50, ge=1,
        description='Outcomes needed before the breaker can open.',
    )
    creator_unavailable_breaker_threshold: float = Field(
        default=0.2, gt=0, lt=1, allow_inf_nan=False,
        description=(
            'Share of missing profiles among previously scraped creators '
            'that holds back removals.'
        ),
    )
    creator_unavailable_breaker_overall_threshold: float = Field(
        default=0.8, gt=0, lt=1, allow_inf_nan=False,
        description=(
            'Share of missing profiles among all outcomes that holds back '
            'removals.'
        ),
    )

    @model_validator(mode='after')
    def validate_unavailable(self) -> Self:
        parse_retry_intervals(self.creator_unavailable_retry_intervals)
        if (self.creator_unavailable_breaker_min_samples
                > self.creator_unavailable_breaker_window):
            raise ValueError(
                'Breaker minimum samples must not exceed its window',
            )
        return self


def build_breaker(
    settings: CreatorUnavailableSettings, platform: str, worker_id: str,
) -> UnavailableBreaker:
    '''The breaker for one process. Also publishes the miss counters at
    zero, so that the first misses show up as an increase.'''
    for state in (SOFT_UNAVAILABLE, HELD_BACK, HARD_UNAVAILABLE):
        METRIC_CREATOR_UNAVAILABLE.labels(platform=platform, state=state)
    return UnavailableBreaker(
        window=settings.creator_unavailable_breaker_window,
        min_samples=settings.creator_unavailable_breaker_min_samples,
        threshold=settings.creator_unavailable_breaker_threshold,
        overall_threshold=(
            settings.creator_unavailable_breaker_overall_threshold
        ),
        platform=platform,
        worker_id=worker_id,
    )


async def record_miss(
    queue: RedisCreatorQueue,
    username: str,
    claim: str,
    settings: CreatorUnavailableSettings,
    platform: str,
    *,
    breaker: UnavailableBreaker | None,
    previously_scraped: bool,
    jitter_fraction: float,
    error: str,
    worker_id: str,
    proxy_ip: str = '',
    evidence: dict[str, Any] | None = None,
) -> MissResult:
    '''Record that the profile of a claimed creator does not exist.

    The miss goes into *breaker* before the decision, so the one that
    opens the breaker cannot itself remove a creator.
    '''
    if breaker is not None:
        breaker.record(
            previously_scraped=previously_scraped, unavailable=True,
        )
    result: MissResult = await queue.record_unavailable(
        username,
        claim,
        parse_retry_intervals(settings.creator_unavailable_retry_intervals),
        allow_hard=breaker is None or not breaker.is_open,
        jitter_fraction=jitter_fraction,
        error=error,
        worker_id=worker_id,
        proxy_ip=proxy_ip,
        evidence=evidence,
    )
    if result.availability is not None:
        METRIC_CREATOR_UNAVAILABLE.labels(
            platform=platform,
            state=HELD_BACK if result.held_back else result.availability,
        ).inc()
    return result
