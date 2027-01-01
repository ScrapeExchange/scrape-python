'''
Unit tests: ``CamoufoxTikTokApi.video().info()`` fetches the page off
the event loop and touches the browser session only on the loop.
'''

import asyncio
import json
import threading
import time
import unittest
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from requests.cookies import RequestsCookieJar
from TikTokApi.exceptions import InvalidResponseException
from TikTokApi.tiktok import TikTokPlaywrightSession

from scrape_exchange.connectivity import is_connectivity_error
from scrape_exchange.tiktok import classify_tiktok_error
from scrape_exchange.tiktok import tiktok_camoufox_api as module
from scrape_exchange.tiktok.tiktok_types import TikTokCallType

VIDEO_ID: str = '7106686413101468970'
_GET: str = 'TikTokApi.api.video.requests.get'


def _response(status: int = 200) -> MagicMock:
    state: dict[str, Any] = {'__DEFAULT_SCOPE__': {'webapp.video-detail': {
        'itemInfo': {'itemStruct': {
            'id': VIDEO_ID,
            'author': {
                'uniqueId': 'someone', 'id': '1', 'secUid': 'sec',
            },
        }},
    }}}
    response: MagicMock = MagicMock()
    response.status_code = status
    response.text = (
        '<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__" '
        f'type="application/json">{json.dumps(state)}</script>'
    )
    response.cookies = RequestsCookieJar()
    response.cookies.set('tt', 'value', domain='.tiktok.com', path='/')
    return response


class TestThreadedVideo(unittest.IsolatedAsyncioTestCase):

    def _api(self) -> module.CamoufoxTikTokApi:
        api: module.CamoufoxTikTokApi = module.CamoufoxTikTokApi()
        api.sessions.append(TikTokPlaywrightSession(
            context=MagicMock(), page=MagicMock(), headers={},
        ))
        self.addCleanup(api.sessions.clear)
        api.set_session_cookies = AsyncMock()
        return api

    @staticmethod
    def _video(api: module.CamoufoxTikTokApi) -> Any:
        video: Any = api.video(id=VIDEO_ID)
        video.url = f'https://www.tiktok.com/@_/video/{VIDEO_ID}'
        return video

    async def test_result_fields_and_cookies(self) -> None:
        api: module.CamoufoxTikTokApi = self._api()
        threads: list[int] = []

        async def set_cookies(session: Any, cookies: list) -> None:
            threads.append(threading.get_ident())
            self.assertIs(session, api.sessions[0])
            self.assertEqual(cookies[0]['name'], 'tt')

        api.set_session_cookies = set_cookies
        video: Any = self._video(api)
        with patch(_GET, return_value=_response()):
            result: dict = await video.info()
        self.assertEqual(result['id'], VIDEO_ID)
        self.assertEqual(video.as_dict, result)
        self.assertEqual(video.author.username, 'someone')
        self.assertIs(video.parent, api)
        self.assertIs(video.author.parent, api)
        self.assertEqual(threads, [threading.get_ident()])

    async def test_slow_fetches_do_not_block_the_loop(self) -> None:
        # Each fetch waits for the other, so this only finishes when
        # the two run side by side.
        barrier: threading.Barrier = threading.Barrier(2, timeout=5)

        def get(*_: Any, **__: Any) -> MagicMock:
            barrier.wait()
            return _response()

        with patch(_GET, side_effect=get):
            results: list[dict] = await asyncio.gather(
                self._video(self._api()).info(),
                self._video(self._api()).info(),
            )
        self.assertEqual([r['id'] for r in results], [VIDEO_ID] * 2)

    async def test_fetch_waits_for_a_video_token(self) -> None:
        api: module.CamoufoxTikTokApi = self._api()
        granted: asyncio.Event = asyncio.Event()
        limiter: MagicMock = MagicMock()

        async def acquire(*_: Any, **__: Any) -> None:
            await granted.wait()

        limiter.acquire = AsyncMock(side_effect=acquire)
        proxy: str = 'http://p:8080'
        api.set_rate_limiter(limiter, proxy, TikTokCallType.VIDEO_API)
        with (
            patch(_GET, return_value=_response()) as get,
            # The wait for a token does not count against the limit.
            patch.object(module, 'VIDEO_PAGE_TIMEOUT_SECONDS', 0.5),
        ):
            task: asyncio.Task = asyncio.create_task(
                self._video(api).info(),
            )
            await asyncio.sleep(0.7)
            get.assert_not_called()
            granted.set()
            await task
            get.assert_called_once()
        limiter.acquire.assert_awaited_once_with(
            TikTokCallType.VIDEO_API, proxy=proxy,
        )

    async def test_library_error_reaches_the_caller(self) -> None:
        api: module.CamoufoxTikTokApi = self._api()
        with patch(_GET, return_value=_response(429)):
            with self.assertRaises(InvalidResponseException) as ctx:
                await self._video(api).info()
        self.assertEqual(ctx.exception.error_code, 429)
        api.set_session_cookies.assert_not_awaited()

    async def test_stuck_fetch_times_out_as_transient(self) -> None:
        api: module.CamoufoxTikTokApi = self._api()
        release: threading.Event = threading.Event()
        self.addCleanup(release.set)

        def get(*_: Any, **__: Any) -> MagicMock:
            release.wait(5)
            return _response()

        video: Any = self._video(api)
        started: float = time.monotonic()
        with (
            patch(_GET, side_effect=get),
            patch.object(module, 'VIDEO_PAGE_TIMEOUT_SECONDS', 0.05),
            self.assertRaises(TimeoutError) as ctx,
        ):
            await video.info()
        self.assertLess(time.monotonic() - started, 2)
        self.assertEqual(
            classify_tiktok_error(ctx.exception), 'transient',
        )
        self.assertTrue(is_connectivity_error(ctx.exception))
        api.set_session_cookies.assert_not_awaited()
        # The late answer is dropped.
        release.set()
        await asyncio.sleep(0.1)
        self.assertFalse(hasattr(video, 'author'))

    async def test_cancel_returns_at_once(self) -> None:
        release: threading.Event = threading.Event()
        entered: threading.Event = threading.Event()
        self.addCleanup(release.set)

        def get(*_: Any, **__: Any) -> MagicMock:
            entered.set()
            release.wait(5)
            return _response()

        with patch(_GET, side_effect=get):
            task: asyncio.Task = asyncio.create_task(
                self._video(self._api()).info(),
            )
            while not entered.is_set():
                await asyncio.sleep(0.01)
            task.cancel()
            started: float = time.monotonic()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertLess(time.monotonic() - started, 2)


if __name__ == '__main__':
    unittest.main()
