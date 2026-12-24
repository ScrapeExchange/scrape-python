'''Classify exceptions caused by outbound network connectivity.

Scrapers reach social-media platforms through proxies, so timeouts,
refused or reset connections, DNS failures and proxy errors are routine
and are already retried and counted in metrics. They are logged at
DEBUG so they do not drown out failures that need attention. Use
:func:`connectivity_log_level` to pick the level for a failure log line.

Only the platform-facing traffic is meant here: failures talking to
Redis or the scrape.exchange API keep their own, louder, logging.
'''

import errno
import logging
import re
import socket
import ssl

import httpx
from camoufox.exceptions import InvalidIP
from curl_cffi.requests import exceptions as curl_exceptions
from playwright.async_api import Error as PlaywrightError
from playwright.async_api import TimeoutError as PlaywrightTimeoutError
from yt_dlp.utils import YoutubeDLError

_CONNECTIVITY_TYPES: tuple[type[BaseException], ...] = (
    TimeoutError,
    ConnectionError,
    ssl.SSLError,
    socket.gaierror,
    httpx.TimeoutException,
    httpx.NetworkError,
    httpx.ProxyError,
    httpx.RemoteProtocolError,
    curl_exceptions.ConnectionError,
    curl_exceptions.Timeout,
    curl_exceptions.ProxyError,
    curl_exceptions.SSLError,
    curl_exceptions.DNSError,
    curl_exceptions.ChunkedEncodingError,
    curl_exceptions.IncompleteRead,
    PlaywrightTimeoutError,
    # Camoufox's public-IP lookup through the proxy failed.
    InvalidIP,
)

_NETWORK_ERRNOS: frozenset[int] = frozenset({
    errno.ECONNREFUSED, errno.ECONNRESET, errno.ECONNABORTED,
    errno.ETIMEDOUT, errno.ENETUNREACH, errno.ENETDOWN,
    errno.ENETRESET, errno.EHOSTUNREACH, errno.EHOSTDOWN, errno.EPIPE,
})

# Chromium (net::ERR_*) and Firefox/Camoufox (NS_ERROR_*) navigation
# errors that mean the network or proxy failed. Deliberately excludes
# net::ERR_ABORTED / NS_BINDING_ABORTED: those follow our own
# route.abort() calls.
_BROWSER_NETWORK_ERROR: re.Pattern[str] = re.compile(
    r'net::ERR_(?:PROXY|TUNNEL|SOCKS|CONNECTION|NAME_NOT_RESOLVED|'
    r'TIMED_OUT|INTERNET_DISCONNECTED|NETWORK|ADDRESS_UNREACHABLE|'
    r'EMPTY_RESPONSE|SSL)'
    r'|NS_ERROR_(?:NET_|PROXY_|CONNECTION_REFUSED|UNKNOWN_HOST|'
    r'UNKNOWN_PROXY_HOST|OFFLINE)'
    r'|Target page, context or browser has been closed',
)

# Lower-case substrings of yt-dlp error messages for network failures.
_YT_DLP_NETWORK_PATTERNS: tuple[str, ...] = (
    'timed out',
    'unable to connect to proxy',
    'tunnel connection failed',
    'connection reset',
    'connection refused',
    'connection aborted',
    'remote end closed connection',
    'network is unreachable',
    'name or service not known',
    'temporary failure in name resolution',
    'sslerror',
    'ssl:',
    'incompleteread',
)


def _is_connectivity_error_single(exc: BaseException) -> bool:
    if isinstance(exc, _CONNECTIVITY_TYPES):
        return True
    if isinstance(exc, OSError) and exc.errno in _NETWORK_ERRNOS:
        return True
    if isinstance(exc, PlaywrightError):
        return bool(_BROWSER_NETWORK_ERROR.search(str(exc)))
    if isinstance(exc, YoutubeDLError):
        lowered: str = str(exc).lower()
        return any(
            pattern in lowered for pattern in _YT_DLP_NETWORK_PATTERNS
        )
    return False


def is_connectivity_error(exc: BaseException) -> bool:
    '''True when *exc*, or an exception in its cause/context chain, is
    an outbound network or proxy failure.'''
    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if _is_connectivity_error_single(current):
            return True
        current = current.__cause__ or current.__context__
    return False


def connectivity_log_level(
    exc: BaseException, default: int = logging.WARNING,
) -> int:
    '''DEBUG for connectivity failures, otherwise *default*.'''
    if is_connectivity_error(exc):
        return logging.DEBUG
    return default


def log_failure(
    logger: logging.Logger, error: BaseException, msg: str, /,
    *args: object, level: int = logging.WARNING, **kwargs: object,
) -> None:
    '''Log *msg* at DEBUG when *error* is a connectivity failure, else
    at *level*.

    Dispatches to ``logger.debug``/``logger.warning``/... rather than
    ``logger.log`` so the ``exc=`` keyword and ``extra`` sanitising
    installed by :mod:`scrape_exchange.logging` apply, and the record
    points at the caller, not at this helper.
    '''
    chosen: int = connectivity_log_level(error, level)
    name: str = logging.getLevelName(chosen).lower()
    method = getattr(logger, name, None)
    stacklevel: int = int(kwargs.pop('stacklevel', 1)) + 1
    if method is None:
        logger.log(chosen, msg, *args, stacklevel=stacklevel, **kwargs)
        return
    method(msg, *args, stacklevel=stacklevel, **kwargs)
