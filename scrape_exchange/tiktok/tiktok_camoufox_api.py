'''
CamoufoxTikTokApi — a TikTokApi subclass that runs both the signer
check and the data fetch in Camoufox's *main* world.

Camoufox isolates page scripts from the main world. TikTokApi waits
for ``window.byted_acrawler`` (a main-world global) and then fetches
data with the page's ``fetch``, which the live site's webmssdk hooks
to sign the request (``X-Bogus``, ``X-Gnarly``). Run in Camoufox's
*isolated* world (the default for ``page.evaluate``), the signer is
invisible, so the wait never ends, and the fetch bypasses the hook,
so TikTok returns an empty ``userInfo``. The overrides below move
execution into the main world (Camoufox's ``mw:`` prefix) to restore
correct, fully-signed requests.

This module imports TikTokApi at import time (the ``tiktok`` extra);
import it lazily from callers that must stay usable without the
extra.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import contextlib
import json
import os
import random
import re
import threading
import time
from collections.abc import Callable
from typing import Any

from camoufox import launch_options
from playwright.async_api import Error as PlaywrightError
from playwright.async_api import async_playwright
from TikTokApi import TikTokApi
from TikTokApi.api.comment import Comment
from TikTokApi.api.hashtag import Hashtag
from TikTokApi.api.playlist import Playlist
from TikTokApi.api.search import Search
from TikTokApi.api.sound import Sound
from TikTokApi.api.trending import Trending
from TikTokApi.api.user import User
from TikTokApi.api.video import Video
from TikTokApi.helpers import random_choice
from TikTokApi.tiktok import (
    TikTokPlaywrightSession,
    stealth_async,
    urlparse,
)

from scrape_exchange.tiktok.tiktok_rate_limiter import TikTokRateLimiter
from scrape_exchange.tiktok.tiktok_error_classification import (
    classify_tiktok_error,
)
from scrape_exchange.tiktok.tiktok_metrics import (
    API_CALL_DURATION_SECONDS,
    API_CALL_TOTAL,
)
from scrape_exchange.tiktok.tiktok_response_validation import (
    ResponseOutcome,
    http_outcome,
    raise_for_outcome,
)
from scrape_exchange.tiktok.tiktok_types import TikTokCallType

# Firefox raises this when an in-flight navigation is superseded by
# another one. TikTok's own client-side routing fires between the two
# bootstrap gotos, so the second goto's request is aborted — the page
# is still navigating to TikTok, so this is not a real failure.
_NAV_SUPERSEDED_MARKER: str = 'NS_BINDING_ABORTED'


async def _bootstrap_goto(page: Any, url: str) -> None:
    '''
    Navigate to *url*, tolerating ``NS_BINDING_ABORTED`` (a navigation
    superseded by TikTok's client-side routing). The subsequent
    ``wait_for_load_state`` gates readiness; any other navigation
    error (connection refused, navigation timeout, …) propagates and
    fails the session, excluding the proxy.
    '''
    try:
        await page.goto(url)
    except PlaywrightError as exc:
        if _NAV_SUPERSEDED_MARKER not in str(exc):
            raise


def camoufox_launch_options(proxy: dict | None) -> dict:
    '''
    Build Camoufox launch options with the anti-detect config
    validated against TikTok:

    - ``geoip=True`` aligns timezone/locale/WebRTC with the proxy
      exit (or this host's public IP when ``proxy`` is None);
    - ``main_world_eval=True`` enables the ``mw:`` prefix the
      signing/fetch overrides rely on;
    - ``block_webgl=False`` keeps Camoufox's WebGL fingerprint config;
      WebGL itself only works when the returned
      ``firefox_user_prefs`` reach Firefox (``TIKTOK_BROWSER_WEBGL``);
    - ``humanize=True`` for realistic input timing.

    Returns the dict to splat into the Firefox launch
    (``executable_path``/``args``); its ``env`` entry must be staged
    with :func:`apply_camoufox_env` before launching.
    '''
    return launch_options(
        headless=True,
        geoip=True,
        proxy=proxy,
        main_world_eval=True,
        block_webgl=False,
        humanize=True,
    )


def apply_camoufox_env(env: dict) -> None:
    '''
    Stage Camoufox's launch config in the process environment.

    Camoufox passes its fingerprint/geoip config through chunked
    ``CAMOU_CONFIG_*`` env vars, which the Firefox subprocess
    inherits. Because ``os.environ`` is process-global but each proxy
    gets its own geo-distinct browser, the previous proxy's
    ``CAMOU_CONFIG_*`` chunks are cleared before the new ones are set
    — otherwise one proxy's geo/fingerprint leaks onto another's
    browser. Callers must serialize bootstraps so set→launch is not
    interleaved.
    '''
    stale: list[str] = [
        key for key in os.environ
        if key.startswith('CAMOU_CONFIG_')
    ]
    for key in stale:
        del os.environ[key]
    for key, value in env.items():
        os.environ[key] = str(value)


TIKTOK_URL: str = 'https://www.tiktok.com'

# Pages navigated to when the signer is not yet present; mirrors the
# retry targets TikTokApi itself uses.
_TRY_URLS: list[str] = [
    'https://www.tiktok.com/foryou',
    TIKTOK_URL,
    'https://www.tiktok.com/@tiktok',
]

# Main-world fetch poll: how many reads, and the gap between them.
_FETCH_POLL_ATTEMPTS: int = 60
_FETCH_POLL_INTERVAL_SECONDS: float = 0.5


# The poll read prefixes the body with '<status>\x01'.
_STATUS_PREFIX_RE: re.Pattern[str] = re.compile(r'^(\d+|null)\x01')


class TikTokBotDetectionError(RuntimeError):
    '''TikTok returned a block page or an intentionally empty payload.'''


def _check_bot_detection_response(body: str) -> None:
    stripped: str = body.lstrip()
    if not stripped:
        raise TikTokBotDetectionError(
            'TikTok bot detection: empty response body',
        )
    if stripped.startswith('<'):
        raise TikTokBotDetectionError(
            'TikTok bot detection: HTML response body',
        )
    try:
        payload: object = json.loads(body)
    except json.JSONDecodeError:
        return
    if not isinstance(payload, dict):
        return
    user_info: object = payload.get('userInfo')
    if not isinstance(user_info, dict):
        return
    user: object = user_info.get('user')
    if isinstance(user, dict) and not user:
        raise TikTokBotDetectionError(
            'TikTok bot detection: empty userInfo payload',
        )


def _endpoint_label(url: str) -> str:
    path: str = urlparse(url).path.lower()
    if '/user/detail' in path:
        return 'user_info'
    if '/post/item_list' in path:
        return 'user_videos'
    if '/item/detail' in path or '/item/list' in path:
        return 'video_info'
    if '/challenge/detail' in path:
        return 'hashtag_info'
    if '/challenge/item_list' in path:
        return 'hashtag_videos'
    if '/repost/item_list' in path:
        return 'repost_videos'
    return 'unknown'


# Limit for one video page fetch. Above the 30 s connect plus 60 s read
# limits TikTokApi sets on a proxied request, below the watchdog's
# 180 s work timeout.
VIDEO_PAGE_TIMEOUT_SECONDS: float = 100.0


async def _run_in_daemon_thread[T](func: Callable[[], T]) -> T:
    '''
    Run blocking *func* in a thread of its own and wait for it.

    Unlike ``asyncio.to_thread``, a stuck call neither takes a slot of
    the small shared executor nor delays process exit. When the caller
    is cancelled the thread runs on and its result is dropped.
    '''
    loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
    future: asyncio.Future[T] = loop.create_future()

    def finish(result: T | None, error: BaseException | None) -> None:
        if future.done():
            return
        if error is not None:
            future.set_exception(error)
        else:
            future.set_result(result)

    def work() -> None:
        result: T | None = None
        error: BaseException | None = None
        try:
            result = func()
        except BaseException as exc:
            error = exc
        # RuntimeError: the loop closed before the call returned.
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(finish, result, error)

    threading.Thread(
        target=work, name='tiktok-video-page', daemon=True,
    ).start()
    return await future


class _PageFetchParent:
    '''
    Stands in for the API while ``Video.info`` runs in a thread.

    Playwright objects may only be used on the loop that made them, so
    this keeps the cookies for the caller to apply there.
    '''

    def __init__(self, api: Any, index: int, session: Any) -> None:
        self._api: Any = api
        self._picked: tuple[int, Any] = (index, session)
        self.cookies: list[dict] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self._api, name)

    def _get_session(self, **_: Any) -> tuple[int, Any]:
        return self._picked

    async def _pick_session(self, **_: Any) -> tuple[int, Any]:
        return self._picked

    async def set_session_cookies(
        self, session: Any, cookies: list[dict],
    ) -> None:
        self.cookies = cookies


class ThreadedVideo(Video):
    '''
    A Video whose ``info`` is rate limited and does not block the
    event loop.

    TikTokApi 7.6.0 fetches the page with ``requests`` inside the
    coroutine, so one slow proxy would stall every task in the process.
    '''

    async def info(self, **kwargs: Any) -> dict:
        # Before the time limit starts: waiting for a token is normal.
        await self.parent.take_request_token()
        index: int
        session: Any
        index, session = self.parent._get_session(**kwargs)
        parent: _PageFetchParent = _PageFetchParent(
            self.parent, index, session,
        )
        # A separate object, so an abandoned fetch cannot change self.
        page: Video = Video(id=self.id)
        page.parent = parent
        page.url = self.url
        try:
            async with asyncio.timeout(VIDEO_PAGE_TIMEOUT_SECONDS):
                result: dict = await _run_in_daemon_thread(
                    lambda: asyncio.run(page.info(**kwargs)),
                )
        except TimeoutError as exc:
            raise TimeoutError(
                'video page fetch timeout: no answer within '
                f'{VIDEO_PAGE_TIMEOUT_SECONDS:g} s',
            ) from exc
        vars(self).update({
            name: value for name, value in vars(page).items()
            if name != 'parent'
        })
        await self.parent.set_session_cookies(session, parent.cookies)
        return result


class CamoufoxTikTokApi(TikTokApi):
    '''TikTokApi that signs and fetches in Camoufox's main world.'''

    # True when create_sessions got a driver owned by someone else.
    _shared_playwright: bool = False

    def set_rate_limiter(
        self,
        rate_limiter: TikTokRateLimiter,
        proxy: str,
        call_type: TikTokCallType = TikTokCallType.API,
    ) -> None:
        '''Bind every API fetch to one proxy-affine rate bucket.'''
        self._rate_limiter = rate_limiter
        self._rate_limit_proxy = proxy
        self._rate_limit_call_type = call_type

    async def take_request_token(self) -> None:
        '''Wait for a token from the bound bucket; no-op when no
        rate limiter is bound.'''
        rate_limiter: TikTokRateLimiter | None = getattr(
            self, '_rate_limiter', None,
        )
        if rate_limiter is not None:
            await rate_limiter.acquire(
                self._rate_limit_call_type,
                proxy=self._rate_limit_proxy,
            )

    def set_metrics_context(
        self, scraper_label: str, worker_id: str,
    ) -> None:
        self._scraper_label = scraper_label
        self._worker_id = worker_id

    def _owned_entity(
        self, entity_type: type, *args: Any, **kwargs: Any,
    ) -> Any:
        '''Create an entity whose requests stay on this API instance.

        TikTokApi's entity classes keep ``parent`` as a class
        variable. Constructing another API therefore redirects all
        existing entities to the newest API and browser session.
        An instance attribute shadows that global class variable.
        '''
        entity: Any = entity_type(*args, **kwargs)
        entity.parent = self
        return entity

    def user(self, *args: Any, **kwargs: Any) -> Any:
        return self._owned_entity(User, *args, **kwargs)

    def video(self, *args: Any, **kwargs: Any) -> Any:
        return self._owned_entity(ThreadedVideo, *args, **kwargs)

    def sound(self, *args: Any, **kwargs: Any) -> Any:
        return self._owned_entity(Sound, *args, **kwargs)

    def hashtag(self, *args: Any, **kwargs: Any) -> Any:
        return self._owned_entity(Hashtag, *args, **kwargs)

    def comment(self, *args: Any, **kwargs: Any) -> Any:
        return self._owned_entity(Comment, *args, **kwargs)

    def trending(self, *args: Any, **kwargs: Any) -> Any:
        return self._owned_entity(Trending, *args, **kwargs)

    def search(self, *args: Any, **kwargs: Any) -> Any:
        return self._owned_entity(Search, *args, **kwargs)

    def playlist(self, *args: Any, **kwargs: Any) -> Any:
        return self._owned_entity(Playlist, *args, **kwargs)

    async def create_sessions(
        self,
        num_sessions: int = 5,
        headless: bool = True,
        ms_tokens: list[str] | None = None,
        proxies: list | None = None,
        sleep_after: int = 1,
        starting_url: str = TIKTOK_URL,
        context_options: dict | None = None,
        override_browser_args: list | None = None,
        cookies: list[dict] | None = None,
        suppress_resource_load_types: list[str] | None = None,
        browser: str = 'chromium',
        executable_path: str | None = None,
        timeout: int = 30000,
        firefox_user_prefs: dict[str, Any] | None = None,
        playwright: Any | None = None,
    ) -> None:
        '''
        TikTokApi 7.6.0 launches Firefox with only ``headless``,
        ``args``, ``proxy`` and ``executable_path``, so the
        ``firefox_user_prefs`` Camoufox builds (WebGL, autoplay) never
        reach the browser, and it starts a Playwright driver (a ~75 MiB
        Node.js process) per instance. With *firefox_user_prefs* or a
        shared *playwright* driver, launch Firefox here; otherwise
        defer to TikTokApi. A shared driver is left running by
        :meth:`stop_playwright`; its owner stops it.

        TikTokApi's own session recovery is off on both paths: the
        session pool replaces failed sessions, and it must keep each
        browser on its own proxy and launch config.
        '''
        if browser != 'firefox' or (
            firefox_user_prefs is None and playwright is None
        ):
            await super().create_sessions(
                num_sessions=num_sessions,
                headless=headless,
                ms_tokens=ms_tokens,
                proxies=proxies,
                sleep_after=sleep_after,
                starting_url=starting_url,
                context_options=context_options or {},
                override_browser_args=override_browser_args,
                cookies=cookies,
                suppress_resource_load_types=suppress_resource_load_types,
                browser=browser,
                executable_path=executable_path,
                timeout=timeout,
                enable_session_recovery=False,
            )
            return
        self._session_recovery_enabled = False
        self._shared_playwright = playwright is not None
        self.playwright = (
            playwright if playwright is not None
            else await async_playwright().start()
        )
        self.browser = await self.playwright.firefox.launch(
            headless=headless,
            args=override_browser_args,
            proxy=random_choice(proxies),
            executable_path=executable_path,
            firefox_user_prefs=firefox_user_prefs,
        )
        await asyncio.gather(
            *(
                self._TikTokApi__create_session(
                    proxy=random_choice(proxies),
                    ms_token=random_choice(ms_tokens),
                    url=starting_url,
                    context_options=context_options or {},
                    sleep_after=sleep_after,
                    cookies=random_choice(cookies),
                    suppress_resource_load_types=(
                        suppress_resource_load_types
                    ),
                    timeout=timeout,
                )
                for _ in range(num_sessions)
            )
        )

    async def close_sessions(self) -> None:
        '''Close every session, then the browser and, unless it is
        shared, the Playwright driver.'''
        for session in self.sessions:
            await session.page.close()
            await session.context.close()
        self.sessions.clear()
        await self.stop_playwright()

    async def stop_playwright(self) -> None:
        '''Close the browser and stop the Playwright driver unless it
        was handed in shared. Safe to call more than once.'''
        browser: Any | None = getattr(self, 'browser', None)
        self.browser = None
        if browser is not None:
            await browser.close()
        driver: Any | None = getattr(self, 'playwright', None)
        self.playwright = None
        if driver is not None and not self._shared_playwright:
            await driver.stop()

    async def _TikTokApi__create_session(
        self,
        url: str = TIKTOK_URL,
        ms_token: str | None = None,
        proxy: dict | None = None,
        context_options: dict | None = None,
        sleep_after: int = 1,
        cookies: dict | None = None,
        suppress_resource_load_types: list[str] | None = None,
        timeout: int = 30000,
        page_factory: Any | None = None,
        browser_context_factory: Any | None = None,
        replaces: Any | None = None,
    ) -> None:
        '''
        TikTokApi 7.6.0 waits for ``networkidle`` during bootstrap.
        TikTok often keeps background requests open, especially behind
        slower proxies, so Camoufox sessions use ``domcontentloaded``
        as the readiness gate and let msToken capture / API calls prove
        the session is usable.

        TikTokApi passes the last three arguments on every call.
        :meth:`create_sessions` offers no factories and turns session
        recovery off, so they are always None here.
        '''
        context_options = context_options or {}
        context: Any | None = None
        page: Any | None = None
        try:
            if ms_token is not None:
                cookies = dict(cookies or {})
                cookies['msToken'] = ms_token

            context = await self.browser.new_context(
                proxy=proxy, **context_options,
            )
            if cookies is not None:
                formatted_cookies: list[dict[str, str]] = [
                    {
                        'name': k,
                        'value': v,
                        'domain': urlparse(url).netloc,
                        'path': '/',
                    }
                    for k, v in cookies.items()
                    if v is not None
                ]
                await context.add_cookies(formatted_cookies)
            page = await context.new_page()
            await stealth_async(page)

            request_headers: dict | None = None

            def handle_request(request: Any) -> None:
                nonlocal request_headers
                request_headers = request.headers

            page.once('request', handle_request)

            if suppress_resource_load_types is not None:
                await page.route(
                    '**/*',
                    lambda route, request: (
                        route.abort()
                        if request.resource_type
                        in suppress_resource_load_types
                        else route.continue_()
                    ),
                )

            page.set_default_navigation_timeout(timeout)
            await _bootstrap_goto(page, url)
            await _bootstrap_goto(page, url)

            x, y = random.randint(0, 50), random.randint(0, 50)
            a, b = random.randint(1, 50), random.randint(100, 200)

            await page.mouse.move(x, y)
            await page.wait_for_load_state('domcontentloaded')
            await page.mouse.move(a, b)

            session = TikTokPlaywrightSession(
                context,
                page,
                ms_token=ms_token,
                proxy=proxy,
                headers=request_headers,
                base_url=url,
            )

            if ms_token is None:
                await asyncio.sleep(sleep_after)
                cookies = await self.get_session_cookies(session)
                ms_token = cookies.get('msToken')
                session.ms_token = ms_token
                if ms_token is None:
                    self.logger.info(
                        'Failed to get msToken on session index '
                        f'{len(self.sessions)}, you should consider '
                        'specifying ms_tokens',
                    )
            self.sessions.append(session)
            await self._TikTokApi__set_session_params(session)
        except Exception as exc:
            self.logger.error(f'Failed to create session: {exc}')
            if page is not None:
                await page.close()
            if context is not None:
                await context.close()
            raise

    async def _wait_for_page_signing(self, session: Any) -> None:
        '''
        Wait for the signer in the main world, where it lives. Every
        ``make_request`` calls this before its fetch; TikTokApi's own
        version looks in the isolated world and never finds it.
        Retries by navigating to a real TikTok page until the signer
        is present.
        '''
        for _ in range(5):
            ready: Any = await session.page.evaluate(
                'mw:typeof window.byted_acrawler !== "undefined" '
                '&& typeof window.byted_acrawler.frontierSign '
                '=== "function"',
            )
            if ready:
                return
            await session.page.goto(random.choice(_TRY_URLS))
        raise TimeoutError('window.byted_acrawler never appeared')

    async def generate_x_bogus(self, url: str, **kwargs: Any) -> Any:
        '''
        Evaluate ``byted_acrawler.frontierSign`` in the main world.
        ``make_request`` no longer calls this (the page's own hooked
        ``fetch`` signs); ``sign_url`` still does.
        '''
        _, session = self._get_session(**kwargs)
        await self._wait_for_page_signing(session)
        return await session.page.evaluate(
            f'mw:window.byted_acrawler.frontierSign('
            f'{json.dumps(url)})',
        )

    last_http_status: int | None = None

    @staticmethod
    def _split_status(res: Any) -> tuple[int | None, Any]:
        '''Split the status prefix the kickoff script puts in front
        of the body; a result without the prefix has no status.'''
        try:
            if not isinstance(res, str):
                return None, res
            match: re.Match[str] | None = _STATUS_PREFIX_RE.match(res)
            if match is None:
                return None, res
            raw: str = match.group(1)
            status: int | None = int(raw) if raw.isdigit() else None
            return status, res[match.end():]
        except Exception:
            # Never let status parsing break a fetch.
            return None, res

    async def run_fetch_script(
        self, url: str, headers: dict, **kwargs: Any,
    ) -> Any:
        '''
        Run the data fetch in the main world so webmssdk's hooked
        ``fetch`` injects ``X-Gnarly``. Camoufox's ``mw:`` does not
        await promises, so the fetch is kicked off (stashing its
        result/error on main-world globals) and then polled with
        synchronous ``mw:`` reads.
        '''
        endpoint: str = _endpoint_label(url)
        scraper: str = getattr(self, '_scraper_label', 'tiktok')
        worker_id: str = getattr(self, '_worker_id', '0')
        await self.take_request_token()
        self.last_http_status = None
        # Time the call only, not the rate-limiter wait.
        started: float = time.monotonic()
        try:
            _, session = self._get_session(**kwargs)
            page = session.page
            url_js: str = json.dumps(url)
            headers_js: str = json.dumps(headers)
            await page.evaluate(
                'mw:((u,h)=>{window.__ttr=null;window.__tte=null;'
                'window.__tts=null;'
                'fetch(u,{method:"GET",headers:h})'
                '.then(r=>{window.__tts=r.status;return r.text();})'
                '.then(t=>{window.__ttr=t;})'
                '.catch(e=>{window.__tte=String(e);});return true;})'
                f'({url_js},{headers_js})',
            )
            for _ in range(_FETCH_POLL_ATTEMPTS):
                err: Any = await page.evaluate('mw:window.__tte')
                if err:
                    raise RuntimeError(
                        f'main-world fetch failed: {err}',
                    )
                res: Any = await page.evaluate(
                    'mw:window.__ttr===null?null:'
                    'window.__tts+"\\u0001"+window.__ttr',
                )
                if res is not None:
                    self.last_http_status, res = self._split_status(res)
                    # Unknown status (None) is not an error; a known
                    # non-2xx one is, before the body is judged.
                    raise_for_outcome(
                        http_outcome(self.last_http_status)
                        or ResponseOutcome.OK,
                        endpoint,
                        self.last_http_status,
                    )
                    _check_bot_detection_response(res)
                    API_CALL_TOTAL.labels(
                        platform='tiktok',
                        scraper=scraper,
                        endpoint=endpoint,
                        outcome='success',
                        worker_id=worker_id,
                    ).inc()
                    return res
                await asyncio.sleep(_FETCH_POLL_INTERVAL_SECONDS)
            raise TimeoutError('main-world fetch timed out')
        except Exception as exc:
            API_CALL_TOTAL.labels(
                platform='tiktok',
                scraper=scraper,
                endpoint=endpoint,
                outcome=classify_tiktok_error(exc),
                worker_id=worker_id,
            ).inc()
            raise
        finally:
            API_CALL_DURATION_SECONDS.labels(
                platform='tiktok',
                scraper=scraper,
                endpoint=endpoint,
                worker_id=worker_id,
            ).observe(time.monotonic() - started)
