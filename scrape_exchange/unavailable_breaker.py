'''Circuit breaker against mass removal of creators.

A creator whose profile is missing several times in a row leaves the
queue. If a platform or proxy starts reporting every profile as missing,
every creator would follow. The breaker watches recent outcomes and,
while misses look systemic, tells the scraper to keep retrying instead
of removing.

Two triggers, each over its own rolling window:

* known: outcomes for creators scraped successfully before; a profile
  that was readable and is now missing is the sharpest signal.
* overall: all outcomes, with a much higher threshold, for when
  never-scraped imports dominate the window.
'''

import logging
from collections import deque

from scrape_exchange.scraper_metrics import (
    METRIC_CREATOR_UNAVAILABLE_BREAKER_OPEN,
)

_LOGGER: logging.Logger = logging.getLogger(__name__)


def _share(window: deque[bool]) -> float:
    return sum(window) / len(window) if window else 0.0


class UnavailableBreaker:
    '''Per-process breaker; see the module docstring.'''

    def __init__(
        self, window: int, min_samples: int, threshold: float,
        overall_threshold: float, platform: str, worker_id: str,
    ) -> None:
        self._platform: str = platform
        self._min_samples: int = min_samples
        self._threshold: float = threshold
        self._overall_threshold: float = overall_threshold
        self._worker_id: str = worker_id
        self._known: deque[bool] = deque(maxlen=window)
        self._all: deque[bool] = deque(maxlen=window)
        self._open: bool = False
        METRIC_CREATOR_UNAVAILABLE_BREAKER_OPEN.labels(
            platform=platform, worker_id=worker_id,
        ).set(0)

    def _trigger(self) -> str | None:
        if (len(self._known) >= self._min_samples
                and _share(self._known) > self._threshold):
            return 'known'
        if (len(self._all) >= self._min_samples
                and _share(self._all) > self._overall_threshold):
            return 'overall'
        return None

    @property
    def is_open(self) -> bool:
        return self._trigger() is not None

    def record(self, *, previously_scraped: bool, unavailable: bool) -> None:
        '''Add one creator outcome and log any open/close transition.'''
        self._all.append(unavailable)
        if previously_scraped:
            self._known.append(unavailable)
        trigger: str | None = self._trigger()
        now_open: bool = trigger is not None
        if now_open == self._open:
            return
        self._open = now_open
        METRIC_CREATOR_UNAVAILABLE_BREAKER_OPEN.labels(
            platform=self._platform, worker_id=self._worker_id,
        ).set(1 if now_open else 0)
        extra: dict[str, object] = {
            'platform': self._platform,
            'scraper': f'{self._platform}_creator',
            'worker_id': self._worker_id, 'trigger': trigger,
            'known_share': round(_share(self._known), 3),
            'known_samples': len(self._known),
            'overall_share': round(_share(self._all), 3),
            'overall_samples': len(self._all),
        }
        if now_open:
            _LOGGER.error(
                'Missing profiles look systemic; holding back creator '
                'removals',
                extra=extra,
            )
        else:
            _LOGGER.warning(
                'Share of missing profiles back to normal; creator '
                'removals resume',
                extra=extra,
            )
