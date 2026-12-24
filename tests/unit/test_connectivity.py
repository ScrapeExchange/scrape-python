'''Tests for scrape_exchange.connectivity.'''

import errno
import logging
import socket
import ssl
import unittest

import httpx
from camoufox.exceptions import InvalidIP
from curl_cffi.requests import exceptions as curl_exceptions
from playwright._impl._errors import TargetClosedError
from playwright.async_api import Error as PlaywrightError
from playwright.async_api import TimeoutError as PlaywrightTimeoutError
from yt_dlp.utils import DownloadError

from scrape_exchange.connectivity import (
    connectivity_log_level,
    is_connectivity_error,
)


class TestIsConnectivityError(unittest.TestCase):
    def test_timeouts_are_connectivity(self) -> None:
        exc: BaseException
        for exc in (
            TimeoutError(), socket.timeout(),
            httpx.ReadTimeout('read'), PlaywrightTimeoutError('slow'),
        ):
            with self.subTest(exc=type(exc).__name__):
                self.assertTrue(is_connectivity_error(exc))

    def test_network_and_proxy_errors_are_connectivity(self) -> None:
        exc: BaseException
        for exc in (
            ConnectionResetError(), ConnectionRefusedError(),
            socket.gaierror(-2, 'Name or service not known'),
            ssl.SSLError('bad handshake'),
            OSError(errno.ENETUNREACH, 'Network is unreachable'),
            httpx.ConnectError('refused'), httpx.ProxyError('407'),
            httpx.RemoteProtocolError('Server disconnected'),
            curl_exceptions.ProxyError('proxy'),
            curl_exceptions.Timeout('timeout'),
            curl_exceptions.ConnectionError('conn'),
            curl_exceptions.DNSError('dns'),
            TargetClosedError(),
            InvalidIP('Failed to get IP address'),
            PlaywrightError('net::ERR_PROXY_CONNECTION_FAILED at ...'),
            PlaywrightError('NS_ERROR_PROXY_CONNECTION_REFUSED'),
            PlaywrightError('NS_ERROR_NET_TIMEOUT'),
            DownloadError('ERROR: Unable to connect to proxy'),
            DownloadError('ERROR: [Errno 104] Connection reset by peer'),
            DownloadError('ERROR: The read operation timed out'),
        ):
            with self.subTest(exc=f'{type(exc).__name__}: {exc}'):
                self.assertTrue(is_connectivity_error(exc))

    def test_wrapped_network_error_is_connectivity(self) -> None:
        try:
            try:
                raise ConnectionResetError('reset')
            except ConnectionResetError as inner:
                raise RuntimeError('fetch failed') from inner
        except RuntimeError as outer:
            self.assertTrue(is_connectivity_error(outer))

    def test_other_errors_are_not_connectivity(self) -> None:
        exc: BaseException
        for exc in (
            ValueError('bad payload'), KeyError('x'),
            OSError(errno.ENOSPC, 'No space left on device'),
            PermissionError(), FileNotFoundError(),
            OSError(errno.EADDRNOTAVAIL, 'Cannot assign address'),
            httpx.UnsupportedProtocol('ftp'),
            PlaywrightError('Execution context was destroyed'),
            DownloadError('ERROR: This video is private'),
            RuntimeError('Profile request failed (HTTP 500)'),
        ):
            with self.subTest(exc=f'{type(exc).__name__}: {exc}'):
                self.assertFalse(is_connectivity_error(exc))


class TestConnectivityLogLevel(unittest.TestCase):
    def test_connectivity_errors_log_at_debug(self) -> None:
        self.assertEqual(
            connectivity_log_level(TimeoutError()), logging.DEBUG,
        )

    def test_other_errors_keep_the_default_level(self) -> None:
        self.assertEqual(
            connectivity_log_level(ValueError()), logging.WARNING,
        )
        self.assertEqual(
            connectivity_log_level(ValueError(), logging.ERROR),
            logging.ERROR,
        )


if __name__ == '__main__':
    unittest.main()
