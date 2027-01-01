'''
Classify TikTok-stack exceptions into a small fixed taxonomy
shared with the YouTube failure metric. Mirrors
``_classify_yt_dlp_error`` in ``tools/yt_video_scrape.py``.

The classifier is a flat ordered list of
``(reason, [substring, ...])``. The first reason whose
substring list contains a substring of the lowercased error
string wins. Anything that matches no entry is ``other``.

All substrings MUST be pre-lowercased; an assertion at module
import enforces this so a regression caught in tests rather
than silently mis-classifying.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

from .tiktok_response_validation import (
    ResponseOutcome,
    TikTokResponseValidationError,
)


class TikTokLocalError(RuntimeError):
    '''Our own file write or queue call failed (not TikTok).'''


_ERROR_PATTERNS: list[tuple[str, list[str]]] = [
    ('rate_limit', [
        'emptyresponseexception',
        'tiktok bot detection',
        "detecting you're a bot",
        'tiktokexception.__init__() missing',
        'html response body',
        'empty response body',
        'http 429',
        'too many requests',
        'captcha',
        'verify_security',
        'rate limit',
    ]),
    ('unavailable', [
        'user not found',
        'video not available',
        'video does not exist',
        'private account',
        'account not found',
    ]),
    ('auth', [
        'ms_token rejected',
        'invalid ms_token',
        'session expired',
    ]),
    ('signing', [
        'signer.js',
        'failed to sign',
        'failed to acquire signature',
    ]),
    ('transient', [
        'invalid tiktok profile identity response',
        'invalid tiktok video list response',
        'tiktok profile http error',
        'timeout',
        'connection reset',
        'connection refused',
        # requests, which Video.info() sends through the proxy.
        'max retries exceeded',
        'connection aborted',
        'connection broken',
        'browser has been closed',
        'navigation timeout',
        'page crash',
    ]),
]


# Defensive invariant: every substring must already be lowercase.
for _reason, _subs in _ERROR_PATTERNS:
    for _s in _subs:
        assert _s == _s.lower(), (
            f'{_reason!r}: pattern {_s!r} is not lowercase'
        )


def _classify_validation_error(
    exc: TikTokResponseValidationError,
) -> str:
    outcome: ResponseOutcome = exc.outcome
    if outcome == ResponseOutcome.SOFT_BLOCK:
        return 'rate_limit'
    if outcome == ResponseOutcome.HTTP_ERROR:
        if exc.http_status in (403, 429):
            # TikTok answers blocks with 403 as well as 429.
            return 'rate_limit'
        return 'transient'
    if outcome == ResponseOutcome.FINAL:
        return 'unavailable'
    if outcome == ResponseOutcome.RESTRICTED:
        return 'restricted'
    return 'transient'


def classify_tiktok_error(exc: BaseException) -> str:
    '''Return one of: rate_limit, unavailable, restricted, auth,
    signing, transient, local, other.

    Typed exceptions are mapped first; the substring table is only
    the fallback for untyped ones.'''
    if isinstance(exc, TikTokResponseValidationError):
        return _classify_validation_error(exc)
    if isinstance(exc, TikTokLocalError):
        return 'local'
    msg: str = str(exc).lower()
    for reason, subs in _ERROR_PATTERNS:
        for sub in subs:
            if sub in msg:
                return reason
    return 'other'
