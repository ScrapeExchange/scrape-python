'''The wait between attempts to reach a server that does not answer.

All tasks that share a client share one :class:`ReconnectBackoff`, so
that they do not all reconnect at once while the server is stuck.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import logging
import random
import time

_LOGGER: logging.Logger = logging.getLogger(__name__)

FIRST_WAIT_SECONDS: float = 1.0
MAX_WAIT_SECONDS: float = 32.0


def _monotonic() -> float:
    return time.monotonic()


def _jitter(low: float, high: float) -> float:
    return random.uniform(low, high)


async def _sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


class ReconnectBackoff:
    '''Doubles the wait after each failure, from 1 to 32 seconds, until
    the server answers.

    Only an answer resets the wait. A stuck server still accepts
    connections, so a connection says nothing.
    '''

    def __init__(self, server: str) -> None:
        '''
        :param server: name of the server, for the log.
        '''
        self._server: str = server
        self._wait: float = 0.0
        self._failed_at: float = float('-inf')
        self._retry_at: float = float('-inf')

    async def wait(self) -> float:
        '''Wait until the next attempt is due.

        :returns: when the attempt starts, for :meth:`failed`.
        '''
        remaining: float = self._retry_at - _monotonic()
        if remaining > 0:
            await _sleep(remaining)
        return _monotonic()

    def failed(self, started: float) -> None:
        '''Record that an attempt got no answer.

        :param started: the result of :meth:`wait`. Attempts that were
            already under way at the last failure do not add to the
            wait.
        '''
        if started <= self._failed_at:
            return
        now: float = _monotonic()
        self._wait = min(
            max(self._wait * 2, FIRST_WAIT_SECONDS), MAX_WAIT_SECONDS,
        )
        self._failed_at = now
        # Keeps processes from coming back at the same moment.
        self._retry_at = now + _jitter(self._wait / 2, self._wait)
        _LOGGER.info(
            'Server does not answer; waiting before the next attempt',
            extra={'server': self._server, 'wait_seconds': self._wait},
        )

    def succeeded(self) -> None:
        '''Record that the server answered, even with an error.'''
        self._wait = 0.0
        self._retry_at = float('-inf')
