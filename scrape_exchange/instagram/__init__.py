'''
Instagram scraping package.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

from scrape_exchange.instagram.instagram_creator import (
    InstagramBioLink,
    InstagramCreator,
    InstagramProfileData,
)
from scrape_exchange.instagram.instagram_error_classification import (
    classify_instagram_error,
)
from scrape_exchange.instagram.instagram_rate_limiter import (
    InstagramCallType,
    InstagramRateLimiter,
)

# The session pool needs Playwright and Camoufox. Load it on first use
# so the models can be imported without them, e.g. by scrape_upload in
# its browserless image (Dockerfile-upload).
_LAZY_SESSION_POOL_NAMES: frozenset[str] = frozenset({
    'InstagramSessionPool',
    'SessionUnavailable',
})


def __getattr__(name: str) -> object:
    if name in _LAZY_SESSION_POOL_NAMES:
        from scrape_exchange.instagram import instagram_session_pool
        return getattr(instagram_session_pool, name)
    raise AttributeError(
        f'module {__name__!r} has no attribute {name!r}'
    )


__all__: list[str] = [
    'InstagramCallType',
    'InstagramBioLink',
    'InstagramCreator',
    'InstagramProfileData',
    'InstagramRateLimiter',
    'InstagramSessionPool',
    'SessionUnavailable',
    'classify_instagram_error',
]
