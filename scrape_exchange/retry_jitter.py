'''Jitter for creator retry and cooldown delays.

Two shapes:

* :func:`jittered_retry_delay` spreads a delay symmetrically
  (``base ± base * fraction``) so retries of many creators don't line
  up.
* :func:`delay_after` only ever lengthens a delay, by at least one
  second, for retries that must land strictly after something else
  that waits ``base`` seconds (for example a worker's own sleep).
'''

import random

ModuleRandom = type(random)


def _uniform(
    low: float, high: float, rng: random.Random | None,
) -> float:
    source: random.Random | ModuleRandom = rng if rng is not None else random
    return source.uniform(low, high)


def jittered_retry_delay(
    base_seconds: float,
    jitter_fraction: float,
    rng: random.Random | None = None,
) -> float:
    '''Apply bounded symmetric jitter to a retry/cooldown delay.'''
    base: float = max(float(base_seconds), 0.0)
    fraction: float = max(float(jitter_fraction), 0.0)
    if base == 0.0 or fraction == 0.0:
        return base
    spread: float = base * fraction
    return max(0.0, base + _uniform(-spread, spread, rng))


def delay_after(
    base_seconds: float,
    jitter_fraction: float,
    rng: random.Random | None = None,
) -> float:
    '''Return a delay at least one second longer than *base_seconds*.

    Adds ``max(1, uniform(0, base * fraction))``.
    '''
    base: float = max(float(base_seconds), 0.0)
    fraction: float = max(float(jitter_fraction), 0.0)
    extra: float = (
        _uniform(0.0, base * fraction, rng) if base and fraction else 0.0
    )
    return base + max(1.0, extra)
