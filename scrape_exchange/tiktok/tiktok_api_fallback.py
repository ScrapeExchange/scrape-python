'''
Look up creators that the anonymous profile page hides.

TikTok answers the profile page of some existing accounts with status
209002 (``restricted``). Its ``/api/user/detail/`` endpoint still
returns their profile to a signed-out browser. :class:`ApiFallback`
asks that endpoint through one browser on one proxy of its own.

One consumer task owns the browser. Callers wait for their answer, but
never past their deadline, whatever the browser is doing. The browser
starts on the first lookup, is replaced when it gets old, and is
closed after a request that did not finish, so a late answer cannot
reach the next lookup.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import contextlib
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol

from scrape_exchange.rate_limiter import RateLimitWaitExceeded
from scrape_exchange.tiktok.tiktok_error_classification import (
    classify_tiktok_error,
)
from scrape_exchange.tiktok.tiktok_metrics import API_FALLBACK_TOTAL
from scrape_exchange.tiktok.tiktok_rate_limiter import TikTokRateLimiter
from scrape_exchange.tiktok.tiktok_response_validation import (
    ENDPOINT_USER_DETAIL,
    ResponseOutcome,
    TikTokResponseValidationError,
)
from scrape_exchange.tiktok.tiktok_session_pool import (
    _ensure_camoufox_runtime_libs,
    _load_camoufox,
    _run_with_deadline,
    _to_session_proxy,
)
from scrape_exchange.tiktok.tiktok_types import TikTokCallType
from scrape_exchange.wait_tracking import waiting

_LOGGER: logging.Logger = logging.getLogger(__name__)

USER_DETAIL_URL: str = 'https://www.tiktok.com/api/user/detail/'

# Lookups waiting or running at once; more are refused.
MAX_ADMITTED: int = 3
# Longest a caller waits for its answer.
LOOKUP_DEADLINE_SECONDS: float = 300.0
MAX_TRIES: int = 2
REQUEST_TIMEOUT_SECONDS: float = 50.0
LAUNCH_TIMEOUT_SECONDS: float = 120.0
CLOSE_TIMEOUT_SECONDS: float = 20.0
# After this many failed lookups in a row the browser is closed and
# lookups are refused for a while, doubling up to the maximum.
FAILURE_LIMIT: int = 5
COOLDOWN_SECONDS: float = 300.0
COOLDOWN_MAX_SECONDS: float = 3600.0


class FallbackOutcome(StrEnum):
    '''How one lookup ended (the metric label).'''

    SUCCESS = 'success'
    MISSING = 'missing'
    BLOCKED = 'blocked'
    BUSY = 'busy'
    TIMEOUT = 'timeout'
    BROWSER_DOWN = 'browser_down'
    UNUSABLE = 'unusable'


class ApiFallbackError(TikTokResponseValidationError):
    '''The lookup gave no answer, so the creator is still known only
    as restricted. Says nothing about the account.'''

    def __init__(self, result: FallbackOutcome) -> None:
        super().__init__(
            f'TikTok API lookup gave no answer: {result.value}',
            outcome=ResponseOutcome.RESTRICTED,
            endpoint=ENDPOINT_USER_DETAIL,
        )
        self.result: FallbackOutcome = result


class LookupBrowser(Protocol):
    '''A browser that can ask the user-detail endpoint.'''

    async def fetch(self, username: str) -> tuple[int | None, dict]:
        '''Send one request; return its HTTP status and body.'''

    async def close(self) -> None:
        '''Close the browser.'''


class CamoufoxLookupBrowser:
    '''One Camoufox browser with one TikTok page.'''

    def __init__(self, api: Any) -> None:
        self._api: Any = api

    @classmethod
    async def open(
        cls, proxy: str, scraper_label: str, worker_id: str,
    ) -> CamoufoxLookupBrowser:
        '''Launch the browser on *proxy*. Closes it again when the
        launch fails or is cancelled.'''
        proxy_options: dict[str, str] | None = _to_session_proxy(proxy)
        await asyncio.to_thread(_ensure_camoufox_runtime_libs)
        api_class, apply_env, launch_options = _load_camoufox()
        # Looks up the proxy's location over the network, blocking.
        options: dict[str, Any] = await asyncio.to_thread(
            launch_options, proxy_options,
        )
        apply_env(options.get('env') or {})
        # TikTokApi logs whole response bodies as errors.
        api: Any = api_class(logging_level=logging.CRITICAL)
        api.set_metrics_context(scraper_label, worker_id)
        browser: CamoufoxLookupBrowser = cls(api)
        try:
            await api.create_sessions(
                num_sessions=1,
                browser='firefox',
                executable_path=str(options['executable_path']),
                override_browser_args=options.get('args'),
                firefox_user_prefs=(
                    options.get('firefox_user_prefs') or {}
                ),
                proxies=[proxy_options],
                sleep_after=2,
                timeout=60000,
            )
        except BaseException:
            await browser.close()
            raise
        return browser

    async def fetch(self, username: str) -> tuple[int | None, dict]:
        body: dict = await self._api.make_request(
            url=USER_DETAIL_URL,
            params={'secUid': '', 'uniqueId': username},
            retries=1,
        )
        return self._api.last_http_status, body

    async def close(self) -> None:
        # stop_playwright still runs when closing the page fails.
        with contextlib.suppress(Exception):
            await self._api.close_sessions()
        with contextlib.suppress(Exception):
            await self._api.stop_playwright()


class _TryFailed(Exception):
    def __init__(self, result: FallbackOutcome) -> None:
        super().__init__(result.value)
        self.result: FallbackOutcome = result


class _Expired(Exception):
    '''The caller's deadline passed before a request was sent.'''


@dataclass
class _Lookup:
    username: str
    deadline: float
    answer: asyncio.Future


class ApiFallback[T]:
    '''
    Answers lookups one at a time through one browser.

    :param open_browser: launches the browser.
    :param parse: turns ``(body, username, http status)`` into the
        result; raises TikTokResponseValidationError with outcome
        ``final`` when the account is gone, any error when the answer
        cannot be used.
    :param max_age_seconds: replace a browser older than this, because
        its memory use grows; 0 keeps it.
    '''

    def __init__(
        self,
        proxy: str,
        rate_limiter: TikTokRateLimiter,
        open_browser: Callable[[], Awaitable[LookupBrowser]],
        parse: Callable[[dict, str, int | None], T],
        *,
        platform: str,
        scraper_label: str,
        worker_id: str,
        max_age_seconds: float = 0.0,
    ) -> None:
        self._proxy: str = proxy
        self._rate_limiter: TikTokRateLimiter = rate_limiter
        self._open_browser: Callable[
            [], Awaitable[LookupBrowser]
        ] = open_browser
        self._parse: Callable[[dict, str, int | None], T] = parse
        self._labels: dict[str, str] = {
            'platform': platform,
            'scraper': scraper_label,
            'worker_id': worker_id,
        }
        self._max_age_seconds: float = max_age_seconds
        self._pending: asyncio.Queue[_Lookup] = asyncio.Queue()
        self._admitted: int = 0
        self._consumer: asyncio.Task | None = None
        self._closed: bool = False
        self._browser: LookupBrowser | None = None
        self._browser_opened: float = 0.0
        # A launch that did not finish in time. No other launch starts
        # until it has ended.
        self._launch: asyncio.Task | None = None
        self._cleanups: set[asyncio.Task] = set()
        self._failures: int = 0
        self._cooldowns: int = 0
        self._cooldown_until: float = 0.0

    async def lookup(self, username: str, max_seconds: float) -> T:
        '''
        Return the parsed profile of *username*.

        :param max_seconds: wait no longer than this, nor longer than
            ``LOOKUP_DEADLINE_SECONDS``.
        :raises TikTokResponseValidationError: the account is gone.
        :raises ApiFallbackError: there is no answer.
        '''
        try:
            result: T = await self._lookup(username, max_seconds)
        except ApiFallbackError as exc:
            self._count(exc.result)
            raise
        except TikTokResponseValidationError:
            self._count(FallbackOutcome.MISSING)
            raise
        self._count(FallbackOutcome.SUCCESS)
        return result

    def _count(self, result: FallbackOutcome) -> None:
        API_FALLBACK_TOTAL.labels(
            outcome=result.value, **self._labels,
        ).inc()

    async def _lookup(self, username: str, max_seconds: float) -> T:
        now: float = time.monotonic()
        seconds: float = min(LOOKUP_DEADLINE_SECONDS, max_seconds)
        if self._closed or now < self._cooldown_until:
            raise ApiFallbackError(FallbackOutcome.BROWSER_DOWN)
        if seconds <= 0:
            raise ApiFallbackError(FallbackOutcome.TIMEOUT)
        if self._admitted >= MAX_ADMITTED:
            raise ApiFallbackError(FallbackOutcome.BUSY)
        if self._consumer is None:
            self._consumer = asyncio.create_task(self._consume())
        lookup: _Lookup = _Lookup(
            username, now + seconds,
            asyncio.get_running_loop().create_future(),
        )
        self._admitted += 1
        try:
            self._pending.put_nowait(lookup)
            with waiting():
                done, _ = await asyncio.wait(
                    {lookup.answer}, timeout=seconds,
                )
            if not done:
                raise ApiFallbackError(FallbackOutcome.TIMEOUT)
            return lookup.answer.result()
        finally:
            self._admitted -= 1
            # The consumer skips a lookup nobody waits for.
            lookup.answer.cancel()

    async def _consume(self) -> None:
        while True:
            lookup: _Lookup = await self._pending.get()
            if lookup.answer.done():
                continue
            result: T | None = None
            error: Exception | None = None
            try:
                result = await self._serve(lookup)
            except TikTokResponseValidationError as exc:
                error = exc
            except Exception as exc:
                _LOGGER.warning(
                    'TikTok API lookup crashed',
                    extra={
                        'username': lookup.username,
                        'error': f'{type(exc).__name__}: {exc}',
                    },
                )
                await self._drop_browser()
                error = ApiFallbackError(FallbackOutcome.BROWSER_DOWN)
                await self._failed()
            if lookup.answer.done():
                continue
            if error is not None:
                lookup.answer.set_exception(error)
            else:
                lookup.answer.set_result(result)

    async def _serve(self, lookup: _Lookup) -> T:
        result: FallbackOutcome = FallbackOutcome.TIMEOUT
        for _ in range(MAX_TRIES):
            try:
                answer: T = await self._try(lookup)
            except _Expired:
                # Nothing was sent: no evidence against the browser.
                raise ApiFallbackError(
                    FallbackOutcome.TIMEOUT,
                ) from None
            except _TryFailed as exc:
                result = exc.result
                continue
            except TikTokResponseValidationError:
                # A "gone" answer is an answer.
                self._worked()
                raise
            self._worked()
            return answer
        await self._failed()
        raise ApiFallbackError(result)

    async def _try(self, lookup: _Lookup) -> T:
        '''One request. Raises _TryFailed when it may be repeated.'''
        browser: LookupBrowser = await self._ready_browser(lookup)
        await self._take_token(TikTokCallType.CREATOR_API, lookup)
        status: int | None
        body: dict
        try:
            status, body = await _run_with_deadline(
                browser.fetch(lookup.username), REQUEST_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            result: FallbackOutcome = self._request_failure(exc)
            self._log_try(lookup, result, exc)
            if result is not FallbackOutcome.BLOCKED:
                # Its page may still deliver the answer later.
                await self._drop_browser()
            raise _TryFailed(result) from exc
        try:
            return self._parse(body, lookup.username, status)
        except Exception as exc:
            if (
                isinstance(exc, TikTokResponseValidationError)
                and exc.outcome is ResponseOutcome.FINAL
            ):
                raise
            result = (
                FallbackOutcome.BLOCKED
                if classify_tiktok_error(exc) == 'rate_limit'
                else FallbackOutcome.UNUSABLE
            )
            self._log_try(lookup, result, exc)
            raise _TryFailed(result) from exc

    @staticmethod
    def _request_failure(exc: Exception) -> FallbackOutcome:
        if isinstance(exc, TimeoutError):
            return FallbackOutcome.TIMEOUT
        if classify_tiktok_error(exc) == 'rate_limit':
            return FallbackOutcome.BLOCKED
        return FallbackOutcome.BROWSER_DOWN

    def _log_try(
        self, lookup: _Lookup, result: FallbackOutcome, exc: Exception,
    ) -> None:
        _LOGGER.info(
            'TikTok API lookup request failed',
            extra={
                'username': lookup.username,
                'outcome': result.value,
                'error': f'{type(exc).__name__}: {exc}'[:300],
            },
        )

    async def _take_token(
        self, call_type: TikTokCallType, lookup: _Lookup,
    ) -> None:
        '''Wait for the rate limiter, but not past the deadline.'''
        remaining: float = lookup.deadline - time.monotonic()
        if remaining <= 0 or lookup.answer.done():
            raise _Expired
        try:
            await self._rate_limiter.acquire(
                call_type, proxy=self._proxy, max_wait=remaining,
            )
        except RateLimitWaitExceeded as exc:
            raise _Expired from exc
        if time.monotonic() >= lookup.deadline or lookup.answer.done():
            raise _Expired

    async def _ready_browser(self, lookup: _Lookup) -> LookupBrowser:
        if self._browser is not None and (
            0 < self._max_age_seconds
            < time.monotonic() - self._browser_opened
        ):
            await self._drop_browser()
        if self._browser is not None:
            return self._browser
        if self._launch is not None and not self._launch.done():
            raise _TryFailed(FallbackOutcome.BROWSER_DOWN)
        await self._take_token(TikTokCallType.BOOTSTRAP, lookup)
        launch: asyncio.Task = asyncio.ensure_future(
            self._open_browser(),
        )
        self._launch = launch
        done: set[asyncio.Task] = set()
        try:
            done, _ = await asyncio.wait(
                {launch}, timeout=LAUNCH_TIMEOUT_SECONDS,
            )
        finally:
            if not done:
                launch.add_done_callback(self._discard_launch)
        if not done:
            _LOGGER.warning('TikTok API lookup browser did not start')
            raise _TryFailed(FallbackOutcome.BROWSER_DOWN)
        self._launch = None
        try:
            self._browser = launch.result()
        except Exception as exc:
            _LOGGER.warning(
                'TikTok API lookup browser failed to start',
                extra={'error': f'{type(exc).__name__}: {exc}'[:300]},
            )
            raise _TryFailed(FallbackOutcome.BROWSER_DOWN) from exc
        self._browser_opened = time.monotonic()
        _LOGGER.info('TikTok API lookup browser started')
        return self._browser

    def _discard_launch(self, launch: asyncio.Task) -> None:
        '''Close a browser that came up too late to be used.'''
        if launch.cancelled() or launch.exception() is not None:
            return
        cleanup: asyncio.Task = asyncio.ensure_future(
            self._close_browser(launch.result()),
        )
        self._cleanups.add(cleanup)
        cleanup.add_done_callback(self._cleanups.discard)

    @staticmethod
    async def _close_browser(browser: LookupBrowser) -> None:
        try:
            async with asyncio.timeout(CLOSE_TIMEOUT_SECONDS):
                await browser.close()
        except Exception as exc:
            _LOGGER.warning(
                'TikTok API lookup browser did not close',
                extra={'error': type(exc).__name__},
            )

    async def _drop_browser(self) -> None:
        browser: LookupBrowser | None = self._browser
        self._browser = None
        if browser is not None:
            await self._close_browser(browser)

    def _worked(self) -> None:
        self._failures = 0
        self._cooldowns = 0

    async def _failed(self) -> None:
        '''Count a failed lookup; cool down after too many.'''
        self._failures += 1
        if self._failures < FAILURE_LIMIT:
            return
        seconds: float = min(
            COOLDOWN_SECONDS * 2 ** self._cooldowns,
            COOLDOWN_MAX_SECONDS,
        )
        self._failures = 0
        # Enough doublings to reach the maximum.
        self._cooldowns = min(self._cooldowns + 1, 10)
        self._cooldown_until = time.monotonic() + seconds
        _LOGGER.warning(
            'TikTok API lookups keep failing; pausing them',
            extra={'cooldown_seconds': seconds},
        )
        await self._drop_browser()

    async def close(self) -> None:
        '''Stop the consumer and close every browser.'''
        self._closed = True
        tasks: list[asyncio.Task] = [
            task for task in (self._consumer, self._launch)
            if task is not None
        ]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=CLOSE_TIMEOUT_SECONDS)
        await self._drop_browser()
        # Lets a launch that just ended register its cleanup.
        await asyncio.sleep(0)
        if self._cleanups:
            await asyncio.wait(set(self._cleanups))
