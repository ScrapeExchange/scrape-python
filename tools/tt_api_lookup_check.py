'''
Check whether TikTok's API returns creators that the anonymous
profile page hides (status 209002, ``restricted``) through one proxy.

Opens one browser on one proxy, asks ``/api/user/detail/`` for each
username at a fixed pace, and prints one JSON line per request and a
summary. Nothing is saved or uploaded, and the creator queue and the
shared rate limiter are not used. Pick a proxy no scraper is using.

Configuration comes from environment variables, a .env file or the
command line (pydantic-settings), for example::

    PROXY_FILES=proxies.txt uv run python \\
        tools/tt_api_lookup_check.py --usernames-file names.txt

The file holds one TikTok username per line. By default the last
proxy in the list is used; select another with ``--proxy-index``.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import json
import logging
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any, Awaitable, Callable

from pydantic import AliasChoices, Field

from scrape_exchange.tiktok.settings import TikTokScraperSettings
from scrape_exchange.tiktok.tiktok_error_classification import (
    classify_tiktok_error,
)
from scrape_exchange.tiktok.tiktok_response_validation import (
    ResponseOutcome,
    internal_status,
    validate_user_detail,
)
from scrape_exchange.tiktok.tiktok_session_pool import (
    _load_camoufox,
    _to_session_proxy,
)
from scrape_exchange.util import extract_proxy_ip

USER_DETAIL_URL: str = 'https://www.tiktok.com/api/user/detail/'

FOUND: str = 'found'
MISSING: str = 'missing'
RESTRICTED: str = 'restricted'
UNUSABLE: str = 'unusable'
# Outcomes that answer the question; anything else is tried again.
ANSWERS: frozenset[str] = frozenset({FOUND, MISSING, RESTRICTED})

Fetch = Callable[[str], Awaitable[tuple[int | None, dict]]]
Sleep = Callable[[float], Awaitable[None]]


class LookupCheckSettings(TikTokScraperSettings):
    '''Configuration for ``tt_api_lookup_check.py``.'''

    usernames_file: str = Field(
        validation_alias=AliasChoices(
            'CHECK_USERNAMES_FILE', 'usernames_file',
        ),
        description='File with one TikTok username per line.',
    )
    limit: int = Field(
        default=50, ge=1,
        validation_alias=AliasChoices('CHECK_LIMIT', 'limit'),
        description='Maximum number of usernames to look up.',
    )
    interval_seconds: float = Field(
        default=60.0, ge=1.0,
        validation_alias=AliasChoices(
            'CHECK_INTERVAL_SECONDS', 'interval_seconds',
        ),
        description='Seconds between the starts of two requests.',
    )
    max_tries: int = Field(
        default=2, ge=1,
        validation_alias=AliasChoices('CHECK_MAX_TRIES', 'max_tries'),
        description='Maximum requests per username.',
    )
    max_failures: int = Field(
        default=10, ge=1,
        validation_alias=AliasChoices(
            'CHECK_MAX_FAILURES', 'max_failures',
        ),
        description='Stop after this many failed requests in a row.',
    )
    proxy_index: int = Field(
        default=-1,
        validation_alias=AliasChoices(
            'CHECK_PROXY_INDEX', 'proxy_index',
        ),
        description=(
            'Position of the proxy in the configured list, from 0. '
            'Negative numbers count from the end.'
        ),
    )


def read_usernames(path: str, limit: int) -> list[str]:
    '''The first *limit* distinct usernames in the file.'''
    lines: list[str] = Path(path).read_text().splitlines()
    names: list[str] = [line.strip().lstrip('@') for line in lines]
    return list(dict.fromkeys(name for name in names if name))[:limit]


def judge(
    username: str, http_status: int | None, body: dict,
) -> tuple[str, dict[str, Any]]:
    '''Return the outcome of one answer and the details to report.'''
    verdict: ResponseOutcome = validate_user_detail(http_status, body)
    details: dict[str, Any] = {'status': internal_status(body)}
    if verdict is ResponseOutcome.FINAL:
        return MISSING, details
    if verdict is ResponseOutcome.RESTRICTED:
        return RESTRICTED, details
    if verdict is not ResponseOutcome.OK:
        return verdict.value, details
    info: dict[str, Any] = body['userInfo']
    followers: Any = (
        info.get('statsV2') or info.get('stats') or {}
    ).get('followerCount')
    details['followers'] = followers
    details['private'] = bool(info['user'].get('privateAccount'))
    returned: str = str(info['user'].get('uniqueId') or '')
    if returned.lower() != username.lower() or followers is None:
        return UNUSABLE, details
    return FOUND, details


async def run_check(
    usernames: list[str],
    fetch: Fetch,
    *,
    interval_seconds: float,
    max_tries: int,
    max_failures: int,
    sleep: Sleep = asyncio.sleep,
) -> dict[str, Any]:
    '''Look up every username, one request at a time.'''
    final: Counter[str] = Counter()
    requests: Counter[str] = Counter()
    seconds: list[float] = []
    failures: int = 0
    last_start: float | None = None
    for username in usernames:
        outcome: str = UNUSABLE
        for attempt in range(1, max_tries + 1):
            if last_start is not None:
                elapsed: float = time.monotonic() - last_start
                await sleep(max(0.0, interval_seconds - elapsed))
            last_start = time.monotonic()
            details: dict[str, Any] = {}
            try:
                status, body = await fetch(username)
                outcome, details = judge(username, status, body)
            except Exception as exc:
                outcome = classify_tiktok_error(exc)
                details = {'error': f'{type(exc).__name__}: {exc}'[:160]}
            took: float = time.monotonic() - last_start
            seconds.append(took)
            requests[outcome] += 1
            print(json.dumps({
                'username': username, 'attempt': attempt,
                'outcome': outcome, 'seconds': round(took, 2), **details,
            }), flush=True)
            failures = 0 if outcome in ANSWERS else failures + 1
            if outcome in ANSWERS or failures >= max_failures:
                break
        final[outcome] += 1
        if failures >= max_failures:
            break
    return {
        'creators': sum(final.values()),
        'answered': sum(final[name] for name in ANSWERS),
        'outcomes': dict(final),
        'requests': dict(requests),
        'mean_seconds': round(sum(seconds) / max(len(seconds), 1), 2),
        'stopped_early': failures >= max_failures,
    }


async def check(settings: LookupCheckSettings) -> dict[str, Any]:
    '''Open the browser, run the lookups and close it again.'''
    usernames: list[str] = read_usernames(
        settings.usernames_file, settings.limit,
    )
    proxy: str = list(settings.proxies)[settings.proxy_index]
    proxy_options: dict[str, str] | None = _to_session_proxy(proxy)
    print(json.dumps({
        'proxy': extract_proxy_ip(proxy), 'usernames': len(usernames),
    }), flush=True)
    api_class, apply_env, launch_options = _load_camoufox()
    options: dict[str, Any] = await asyncio.to_thread(
        launch_options, proxy_options,
    )
    apply_env(options.get('env') or {})
    api: Any = api_class(logging_level=logging.CRITICAL)
    try:
        await asyncio.wait_for(api.create_sessions(
            num_sessions=1,
            browser='firefox',
            executable_path=str(options['executable_path']),
            override_browser_args=options.get('args'),
            firefox_user_prefs=options.get('firefox_user_prefs') or {},
            proxies=[proxy_options],
            sleep_after=2,
            timeout=60000,
        ), 180)

        async def fetch(username: str) -> tuple[int | None, dict]:
            body: dict = await asyncio.wait_for(api.make_request(
                url=USER_DETAIL_URL,
                params={'secUid': '', 'uniqueId': username},
                retries=1,
            ), 50)
            return api.last_http_status, body

        return await run_check(
            usernames, fetch,
            interval_seconds=settings.interval_seconds,
            max_tries=settings.max_tries,
            max_failures=settings.max_failures,
        )
    finally:
        await api.close_sessions()


def main() -> None:
    '''Entry point.'''
    try:
        settings: LookupCheckSettings = LookupCheckSettings()
        summary: dict[str, Any] = asyncio.run(check(settings))
    except (OSError, ValueError, IndexError) as exc:
        print(f'error: {exc}', file=sys.stderr)
        sys.exit(2)
    print(json.dumps({'summary': summary}))


if __name__ == '__main__':
    main()
