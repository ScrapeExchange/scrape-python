#!/usr/bin/env python3
'''Scrape public OnlyFans creator metadata without logging in.'''

import asyncio
import logging
import signal
from asyncio import sleep
from contextlib import AsyncExitStack
from time import monotonic
from typing import Any
from uuid import uuid4

from playwright.async_api import BrowserContext

from scrape_exchange.asset_names import (
    creator_filename,
    creator_prefix_rankings,
    creator_username_prefixes,
    is_creator_name_file,
)
from scrape_exchange.async_scope import run_async
from scrape_exchange.browser_tmpdir import isolate_browser_tmpdir
from scrape_exchange.connectivity import log_failure
from scrape_exchange.creator_queue import RedisCreatorQueue
from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.freshness import (
    FreshnessIndex,
    freshness_index,
    save_scrape,
)
from scrape_exchange.logging import configure_logging
from scrape_exchange.metrics_server import start_metrics_server
from scrape_exchange.onlyfans.onlyfans_browser import (
    ProfileBlockedError,
    ProfileUnavailableError,
    anonymous_browser,
    fetch_profile,
)
from scrape_exchange.onlyfans.onlyfans_creator import (
    OnlyFansCreator,
    normalize_creator,
)
from scrape_exchange.onlyfans.onlyfans_rate_limiter import OnlyFansRateLimiter
from scrape_exchange.onlyfans.settings import (
    OnlyFansScraperSettings,
    parse_like_priority_queues,
)
from scrape_exchange.onlyfans.unavailable_breaker import UnavailableBreaker
from scrape_exchange.proxy_loader import proxy_file_label
from scrape_exchange.retry_jitter import delay_after, jittered_retry_delay
from scrape_exchange.scraper_metrics import (
    METRIC_FILES_WITHOUT_STABLE_ID,
    METRIC_SCRAPE_FAILURES,
    METRIC_SCRAPE_QUEUE_SIZE,
    METRIC_SCRAPE_RECORDS_WRITTEN,
    METRIC_SCRAPE_RETRIES,
    METRIC_SCRAPES_COMPLETED,
    METRIC_WORKER_SLEEP_SECONDS,
    observe_scrape,
)
from scrape_exchange.scraper_supervisor import (
    METRIC_CONCURRENCY,
    METRIC_NUM_PROCESSES,
)
from scrape_exchange.util import extract_proxy_ip, extract_proxy_port
from scrape_exchange.wait_tracking import ScrapeTimer

_LOGGER: logging.Logger = logging.getLogger(__name__)
PREFIX_RANKINGS: dict[str, list[str]] = creator_prefix_rankings('onlyfans')
USERNAME_PREFIXES: tuple[str, ...] = creator_username_prefixes('onlyfans')
QUEUE_POLL_SECONDS: float = 60
LABELS: dict[str, str] = {
    'platform': 'onlyfans', 'scraper': 'onlyfans_creator', 'entity': 'creator',
}


def record_outcome(
    outcome: str, timer: ScrapeTimer, settings: OnlyFansScraperSettings,
    proxy: str | None,
) -> None:
    labels: dict[str, str] = {
        **LABELS, 'api': 'browser', 'worker_id': str(settings.worker_id),
    }
    proxy_labels: dict[str, str] = {
        'proxy_ip': extract_proxy_ip(proxy) if proxy else 'none',
        'proxy_port': extract_proxy_port(proxy) if proxy else 'none',
        'proxy_file': proxy_file_label(proxy or ''),
    }
    if outcome == 'scraped':
        METRIC_SCRAPES_COMPLETED.labels(
            **labels, **proxy_labels, channel_status='none',
        ).inc()
    elif outcome != 'claim_lost':
        METRIC_SCRAPE_FAILURES.labels(
            **labels, **proxy_labels, reason=outcome,
        ).inc()
    observe_scrape(
        timer,
        **labels,
        outcome=('success' if outcome == 'scraped' else
                 'claim_lost' if outcome == 'claim_lost' else 'failure'),
        innertube_calls='none',
    )


async def worker_sleep(
    delay: float, settings: OnlyFansScraperSettings, owner: str,
) -> None:
    # Do not publish the UUID used for Redis claim ownership in labels.
    worker_id: str = f'{settings.worker_id}:{owner.rsplit(":", 1)[-1]}'
    METRIC_WORKER_SLEEP_SECONDS.labels(
        platform='onlyfans', scraper='onlyfans_creator', worker_id=worker_id,
    ).set(delay)
    try:
        await sleep(delay)
    finally:
        METRIC_WORKER_SLEEP_SECONDS.labels(
            platform='onlyfans', scraper='onlyfans_creator',
            worker_id=worker_id,
        ).set(0)


def build_queue(
    settings: OnlyFansScraperSettings, worker_id: str,
) -> RedisCreatorQueue:
    if not settings.redis_dsn:
        raise ValueError('Queue mode requires REDIS_DSN')
    queue: RedisCreatorQueue = RedisCreatorQueue(
        settings.redis_dsn, worker_id, 'onlyfans', key_namespace='scrape',
    )
    queue._tiers = parse_like_priority_queues(settings.creator_priority_queues)
    queue._key_queues = queue._build_queue_keys(queue._tiers)
    return queue


async def _owns_claim(
    queue: RedisCreatorQueue, username: str, owner: str,
) -> bool:
    return await queue.claim_owner(username) == owner


async def _retry_creator(
    username: str, queue: RedisCreatorQueue, settings: OnlyFansScraperSettings,
    owner: str, exc: Exception, *, startup: bool = False,
    startup_backoff_seconds: float = 0.0, removal_allowed: bool = True,
    breaker: UnavailableBreaker | None = None,
    previously_scraped: bool = False,
) -> str:
    '''Reschedule or retire a creator after a failed scrape.

    404/410 profiles are re-checked a day apart and excluded after
    ``creator_unavailable_max_attempts`` consecutive misses. Exclusion,
    not ``remove()``: orphan recovery would re-queue a removed member.
    The outcome is recorded in *breaker* before the removal decision, so
    the 404 that opens the breaker cannot itself retire a creator.
    '''
    if not await _owns_claim(queue, username, owner):
        return 'claim_lost'
    fraction: float = settings.creator_retry_jitter_fraction
    unavailable: bool = (
        isinstance(exc, ProfileUnavailableError) and not startup
    )
    if breaker is not None and not startup:
        breaker.record(
            previously_scraped=previously_scraped, unavailable=unavailable,
        )
        removal_allowed = removal_allowed and not breaker.is_open
    evidence: dict[str, Any] = {}
    removed: bool = False
    count: int = 0
    outcome: str
    delay: float = 0.0
    if unavailable:
        state: dict[str, Any] = await queue.get_scrape_state(username)
        count = int(state.get('unavailable_count') or 0) + 1
        status: str = 'unavailable'
        if count >= settings.creator_unavailable_max_attempts:
            if removal_allowed:
                removed = True
                outcome = 'unavailable_removed'
            else:
                outcome = 'unavailable_deferred'
        else:
            outcome = 'unavailable'
        evidence['unavailable_count'] = 0 if removed else count
        delay = jittered_retry_delay(
            settings.creator_unavailable_retry_interval_seconds, fraction,
        )
    elif isinstance(exc, ProfileBlockedError) and not startup:
        status = outcome = 'rate_limit'
        evidence['unavailable_count'] = 0
        delay = delay_after(
            max(settings.creator_retry_interval_seconds,
                settings.blocked_cooldown_seconds),
            fraction,
        )
    elif startup:
        status = outcome = 'failed'
        delay = delay_after(startup_backoff_seconds, fraction)
    else:
        status = outcome = 'failed'
        evidence['unavailable_count'] = 0
        delay = jittered_retry_delay(
            settings.creator_retry_interval_seconds, fraction,
        )
    await queue.record_scrape_failure(
        username, status=status, error=type(exc).__name__, worker_id=owner,
        evidence=evidence or None,
    )
    if not await _owns_claim(queue, username, owner):
        return 'claim_lost'
    if removed:
        await queue.exclude(username)
    else:
        await queue.reschedule_in(username, delay)
        METRIC_SCRAPE_RETRIES.labels(
            **LABELS, api='browser', reason=outcome,
        ).inc()
    retry_text: str = 'removed from queue' if removed else (
        f'retry in {delay:.0f}s'
    )
    log_failure(
        _LOGGER, exc,
        f'Creator @{username}: {outcome}; {retry_text}',
        extra={**LABELS, 'username': username, 'reason': outcome,
               'retry_seconds': None if removed else delay,
               'removed': removed,
               'unavailable_count': count if unavailable else None,
               'error_type': type(exc).__name__,
               'worker_id': str(settings.worker_id)},
    )
    return outcome


class CreatorPersistenceError(Exception):
    '''Saving a scraped creator failed (disk); not the creator's fault.'''


async def process_queued_creator(
    username: str, context: BrowserContext, queue: RedisCreatorQueue,
    fm: AssetFileManagement, settings: OnlyFansScraperSettings,
    limiter: OnlyFansRateLimiter, proxy: str | None, owner: str,
    breaker: UnavailableBreaker | None = None,
) -> str:
    if not await _owns_claim(queue, username, owner):
        return 'claim_lost'
    previously_scraped: bool = False
    try:
        async with asyncio.timeout(settings.profile_timeout_seconds + 30):
            if breaker is not None:
                prior: dict[str, Any] = await queue.get_scrape_state(username)
                previously_scraped = bool(prior.get('last_success_at'))
            await queue.record_scrape_attempt(username, worker_id=owner)
            creator: OnlyFansCreator = await fetch_profile(
                context, username, limiter, proxy, settings,
            )
            if not await _owns_claim(queue, username, owner):
                return 'claim_lost'
            try:
                await save_creator(
                    creator, fm,
                    index=freshness_index(settings, LABELS['scraper']),
                )
            except OSError as exc:
                raise CreatorPersistenceError(type(exc).__name__) from exc
            if not await _owns_claim(queue, username, owner):
                return 'claim_lost'
            evidence: dict[str, Any] = {'user_id': creator.user_id}
            if creator.like_count is not None:
                await queue.update_tier(username, creator.like_count)
                evidence['last_like_count'] = creator.like_count
            await queue.record_scrape_success(
                username, follower_count=None, worker_id=owner,
                evidence=evidence,
            )
            if not await _owns_claim(queue, username, owner):
                return 'claim_lost'
            await queue.release(username)
        if breaker is not None:
            breaker.record(
                previously_scraped=previously_scraped, unavailable=False,
            )
        _LOGGER.info(
            f'Saved and rescheduled creator @{username}',
            extra={**LABELS, 'username': username,
                   'worker_id': str(settings.worker_id)},
        )
        return 'scraped'
    except CreatorPersistenceError:
        raise
    except Exception as exc:  # noqa: BLE001 - retain failed queue work
        return await _retry_creator(
            username, queue, settings, owner, exc, breaker=breaker,
            previously_scraped=previously_scraped,
        )


STARTUP_BACKOFF_CAP: int = 4
# Consecutive per-creator failures that suggest a dead proxy or network
# rather than bad creators; from here on the worker backs off.
FAILURE_STREAK_BEFORE_BACKOFF: int = 3


def startup_backoff_seconds(
    settings: OnlyFansScraperSettings, failures: int,
) -> float:
    '''Worker sleep after *failures* consecutive browser start-ups.'''
    factor: int = min(2 ** max(failures - 1, 0), STARTUP_BACKOFF_CAP)
    return settings.creator_retry_interval_seconds * factor


async def _sleep_since(
    started: float, delay: float, settings: OnlyFansScraperSettings,
    owner: str,
) -> None:
    '''Sleep until *delay* seconds after *started* (``monotonic()``).

    The creator's retry was scheduled at *started*; time spent closing
    the browser since then must not push the wake-up past it.
    '''
    await worker_sleep(
        max(0.0, delay - (monotonic() - started)), settings, owner,
    )


async def queue_worker(
    proxies: list[str | None], queue: RedisCreatorQueue,
    fm: AssetFileManagement, settings: OnlyFansScraperSettings,
    limiter: OnlyFansRateLimiter, owner: str,
    breaker: UnavailableBreaker | None = None,
) -> None:
    '''Poll due work; keep at most one anonymous browser per async task.

    A failure that belongs to one creator only reschedules that creator;
    the worker moves straight on. Only rate limits, worker-level
    failures (browser start-up, Redis or disk errors) and a streak of
    per-creator failures (a dead proxy or network) pause the worker.
    '''
    index: int = 0
    context: BrowserContext | None = None
    current_proxy: str | None = None
    startup_failures: int = 0
    failure_streak: int = 0
    async with AsyncExitStack() as stack:
        while True:
            batch: list[tuple[str, str, float]] = await queue.claim_batch(
                1, owner, claim_ttl=settings.creator_claim_ttl_seconds,
            )
            if not batch:
                await worker_sleep(QUEUE_POLL_SECONDS, settings, owner)
                continue
            username: str = batch[0][0]
            proxy: str | None = proxies[index % len(proxies)]
            index += 1
            timer: ScrapeTimer = ScrapeTimer.start()
            outcome: str
            if context is None or current_proxy != proxy:
                try:
                    # anonymous_browser bounds launch with Playwright's
                    # own timeout; this is a safety net with a margin so
                    # it does not cancel a Playwright call mid-flight.
                    async with asyncio.timeout(
                        settings.browser_timeout_seconds + 30,
                    ):
                        await stack.aclose()
                        context = None
                        context = await stack.enter_async_context(
                            anonymous_browser(proxy, settings),
                        )
                    current_proxy = proxy
                    startup_failures = 0
                except Exception as exc:  # noqa: BLE001 - browser startup
                    startup_failures += 1
                    backoff: float = startup_backoff_seconds(
                        settings, startup_failures,
                    )
                    outcome = await _retry_creator(
                        username, queue, settings, owner, exc,
                        startup=True, startup_backoff_seconds=backoff,
                    )
                    scheduled: float = monotonic()
                    record_outcome(outcome, timer, settings, proxy)
                    await stack.aclose()
                    context = None
                    await _sleep_since(scheduled, backoff, settings, owner)
                    continue
            try:
                outcome = await process_queued_creator(
                    username, context, queue, fm, settings, limiter,
                    proxy, owner, breaker=breaker,
                )
            except Exception as exc:  # noqa: BLE001 - persistence failures
                # Profile errors are handled inside process_queued_creator;
                # this is Redis failing or the creator file not saving.
                # Leave the claim to expire so orphan recovery re-queues
                # the creator.
                _LOGGER.error(
                    f'Creator @{username}: processing failed; '
                    'leaving claim to expire',
                    extra={**LABELS, 'username': username,
                           'error_type': type(exc).__name__,
                           'worker_id': str(settings.worker_id)},
                )
                record_outcome('failed', timer, settings, proxy)
                await stack.aclose()
                context = None
                await worker_sleep(
                    settings.creator_retry_interval_seconds, settings, owner,
                )
                continue
            scheduled = monotonic()
            record_outcome(outcome, timer, settings, proxy)
            if outcome == 'failed':
                failure_streak += 1
            elif outcome != 'claim_lost':
                failure_streak = 0
            if outcome in ('scraped', 'claim_lost'):
                continue
            # A failed page may leave the browser in a bad state.
            await stack.aclose()
            context = None
            if outcome == 'rate_limit':
                await _sleep_since(
                    scheduled,
                    max(settings.creator_retry_interval_seconds,
                        settings.blocked_cooldown_seconds),
                    settings, owner,
                )
            elif failure_streak >= FAILURE_STREAK_BEFORE_BACKOFF:
                await _sleep_since(
                    scheduled,
                    startup_backoff_seconds(
                        settings,
                        failure_streak - FAILURE_STREAK_BEFORE_BACKOFF + 1,
                    ),
                    settings, owner,
                )


async def _queue_maintenance(queue: RedisCreatorQueue) -> None:
    while True:
        await queue.scan_and_recover_orphans_with_fleet_lock(
            lock_ttl_seconds=int(QUEUE_POLL_SECONDS),
        )
        METRIC_SCRAPE_QUEUE_SIZE.labels(
            platform='onlyfans', scraper='onlyfans_creator', entity='creator',
            state='queued', worker_id='',
        ).set(await queue.queue_size())
        await sleep(QUEUE_POLL_SECONDS)


async def run_daemon(settings: OnlyFansScraperSettings) -> None:
    instance: str = f'{settings.worker_id}:{uuid4().hex}'
    queue: RedisCreatorQueue = build_queue(settings, instance)
    limiter: OnlyFansRateLimiter | None = None
    loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
    task: asyncio.Task[Any] | None = asyncio.current_task()
    if task is not None:
        loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        limiter = OnlyFansRateLimiter(settings)
        fm: AssetFileManagement = AssetFileManagement(
            str(settings.creator_data_directory),
            prefix_rankings=PREFIX_RANKINGS,
            username_prefixes=USERNAME_PREFIXES,
        )
        proxies: list[str | None] = list(settings.proxies) or [None]
        count: int = min(settings.concurrency, len(proxies))
        breaker: UnavailableBreaker = UnavailableBreaker(
            window=settings.creator_unavailable_breaker_window,
            min_samples=settings.creator_unavailable_breaker_min_samples,
            threshold=settings.creator_unavailable_breaker_threshold,
            overall_threshold=(
                settings.creator_unavailable_breaker_overall_threshold
            ),
            worker_id=str(settings.worker_id),
        )
        async with asyncio.TaskGroup() as group:
            group.create_task(_queue_maintenance(queue))
            index: int
            for index in range(count):
                group.create_task(queue_worker(
                    proxies[index::count], queue, fm, settings, limiter,
                    f'{instance}:{index}', breaker=breaker,
                ))
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
        try:
            if limiter is not None:
                await limiter.aclose()
        finally:
            await queue._redis.aclose()


def load_creators(settings: OnlyFansScraperSettings) -> list[str]:
    '''Validate the whole batch before opening a browser or writing files.'''
    if bool(settings.username) == bool(settings.creator_file):
        raise ValueError('Provide exactly one of --username or --creator-file')
    rows: list[str] = (
        [settings.username] if settings.username else
        settings.creator_file.read_text(encoding='utf-8').splitlines()
        if settings.creator_file else []
    )
    creators: list[str] = []
    seen: set[str] = set()
    number: int
    row: str
    for number, row in enumerate(rows, start=1):
        if not row.strip() or row.lstrip().startswith('#'):
            continue
        try:
            username: str = normalize_creator(row)
        except ValueError:
            raise ValueError(
                f'Invalid creator on input line {number}',
            ) from None
        if username not in seen:
            seen.add(username)
            creators.append(username)
    if not creators:
        raise ValueError('No creators in input')
    return creators


async def save_creator(
    creator: OnlyFansCreator, fm: AssetFileManagement, *,
    index: FreshnessIndex | None = None,
) -> None:
    '''Write *creator* to disk.

    :param index: tells other hosts about the saved scrape.
    '''
    filename: str = creator_filename(
        'onlyfans', creator.user_id, creator.username,
    )
    await save_scrape(
        fm, filename, creator.to_dict(), platform='onlyfans',
        entity='creator', index=index,
    )
    if is_creator_name_file(filename):
        METRIC_FILES_WITHOUT_STABLE_ID.labels(**LABELS).inc()
    METRIC_SCRAPE_RECORDS_WRITTEN.labels(**LABELS).inc()


async def scrape_creators(
    creators: list[str], settings: OnlyFansScraperSettings,
) -> int:
    '''Use every configured proxy, with a bounded number of async tasks.'''
    proxies: list[str | None] = list(settings.proxies) or [None]
    limiter: OnlyFansRateLimiter = OnlyFansRateLimiter(settings)
    fm: AssetFileManagement = AssetFileManagement(
        str(settings.creator_data_directory),
        prefix_rankings=PREFIX_RANKINGS,
        username_prefixes=USERNAME_PREFIXES,
    )
    semaphore: asyncio.Semaphore = asyncio.Semaphore(settings.concurrency)

    async def scrape_batch(proxy: str | None, batch: list[str]) -> int:
        failed: int = 0
        completed: int = 0
        if not batch:
            return 0
        async with semaphore:
            try:
                async with anonymous_browser(proxy, settings) as context:
                    username: str
                    for username in batch:
                        timer: ScrapeTimer = ScrapeTimer.start()
                        outcome: str = 'cancelled'
                        try:
                            creator: OnlyFansCreator = await fetch_profile(
                                context, username, limiter, proxy, settings,
                            )
                            await save_creator(
                                creator, fm, index=freshness_index(
                                    settings, LABELS['scraper'],
                                ),
                            )
                            outcome = 'scraped'
                            _LOGGER.info(
                                f'Saved creator @{username}',
                                extra={**LABELS, 'username': username},
                            )
                        except ProfileBlockedError:
                            outcome = 'rate_limit'
                            _LOGGER.warning(
                                'Public access blocked; stopping this proxy '
                                'batch after applying the shared cooldown',
                                extra={**LABELS, 'username': username,
                                       'reason': 'rate_limit',
                                       'worker_id': str(settings.worker_id)},
                            )
                            return failed + len(batch) - completed
                        except Exception as exc:  # noqa: BLE001 - batch errors
                            outcome = 'failed'
                            # Raw browser errors can contain proxy credentials.
                            log_failure(
                                _LOGGER, exc,
                                f'Creator @{username} failed: '
                                f'{type(exc).__name__}',
                                extra={**LABELS, 'username': username,
                                       'error_type': type(exc).__name__,
                                       'worker_id': str(settings.worker_id)},
                            )
                            failed += 1
                        finally:
                            if outcome != 'cancelled':
                                record_outcome(
                                    outcome, timer, settings, proxy,
                                )
                        completed += 1
            except Exception as exc:  # noqa: BLE001 - redact browser failures
                log_failure(
                    _LOGGER, exc,
                    f'Browser batch failed: {type(exc).__name__}',
                )
                return failed + len(batch) - completed
        return failed

    try:
        results: list[int] = await asyncio.gather(*(
            scrape_batch(proxy, creators[index::len(proxies)])
            for index, proxy in enumerate(proxies)
        ))
        return sum(results)
    finally:
        await limiter.aclose()


def main() -> None:
    try:
        settings: OnlyFansScraperSettings = OnlyFansScraperSettings()
    except Exception as exc:  # noqa: BLE001 - redact configuration secrets
        # Validation errors can echo secrets supplied through proxy settings.
        print(
            f'Invalid configuration ({type(exc).__name__}). '
            'Check input and proxy settings; use --help for options.',
        )
        raise SystemExit(2) from None
    try:
        creators: list[str] | None = (
            load_creators(settings)
            if settings.username or settings.creator_file else None
        )
        if creators is None and not settings.redis_dsn:
            raise ValueError('Set REDIS_DSN for the OnlyFans creator queue')
    except ValueError as exc:
        print(str(exc))
        raise SystemExit(2) from None
    except OSError:
        print('Could not read creator file; check --creator-file')
        raise SystemExit(2) from None
    configure_logging(
        level=settings.log_level, filename=settings.log_file,
        log_format=settings.log_format,
    )
    if settings.metrics_port is not None:
        start_metrics_server(settings.metrics_port)
        _LOGGER.info(
            'Prometheus metrics available',
            extra={**LABELS, 'metrics_port': settings.metrics_port},
        )
    config_labels: dict[str, str] = {
        'platform': 'onlyfans', 'scraper': 'onlyfans_creator',
        'role': 'worker', 'worker_id': str(settings.worker_id),
    }
    concurrency: int = min(settings.concurrency, len(settings.proxies) or 1)
    METRIC_NUM_PROCESSES.labels(**config_labels).set(1)
    METRIC_CONCURRENCY.labels(**config_labels).set(concurrency)
    _LOGGER.info(
        'Scraper worker started',
        extra={**config_labels, 'concurrency': concurrency,
               'proxies_count': len(settings.proxies),
               'metrics_port': settings.metrics_port,
               'mode': 'queue' if creators is None else 'batch'},
    )
    try:
        if creators is None:
            # Daemon mode only: one-off batch runs may share a slot id
            # with another run on the same host.
            isolate_browser_tmpdir(
                config_labels['scraper'], config_labels['worker_id'],
            )
            run_async(run_daemon(settings))
            return
        failed: int = run_async(scrape_creators(creators, settings))
    except asyncio.CancelledError:
        return
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    except Exception as exc:  # noqa: BLE001 - safe CLI error boundary
        _LOGGER.error(f'Scraper failed: {type(exc).__name__}')
        raise SystemExit(1) from None
    _LOGGER.info(f'Scraped {len(creators) - failed}/{len(creators)} creators')
    if failed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
