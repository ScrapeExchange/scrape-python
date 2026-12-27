'''
Readers of a channel's local records also find ``channel-partial-``
files, which hold only the fields a scrape could fetch, unless they need
a complete record.
'''

import os
import tempfile
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

from scrape_exchange.brotli import brotli_write_async
from scrape_exchange.file_management import (
    AssetFileManagement,
    CHANNEL_FILE_PREFIX,
    CHANNEL_PARTIAL_FILE_PREFIX,
    CHANNEL_RSS_FILE_PREFIX,
)
from scrape_exchange.youtube.youtube_channel import YouTubeChannel
from tools import yt_backfill_channel_category_country as backfill
from tools import yt_channel_queue
from tools import yt_channel_scrape as scraper

CHANNEL_ID: str = 'UCexample'
FULL: str = f'{CHANNEL_FILE_PREFIX}{CHANNEL_ID}.json.br'
PARTIAL: str = f'{CHANNEL_PARTIAL_FILE_PREFIX}{CHANNEL_ID}.json.br'
RSS: str = f'{CHANNEL_RSS_FILE_PREFIX}{CHANNEL_ID}.json.br'


class TestChannelPartialReaders(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self) -> None:
        tmp: tempfile.TemporaryDirectory = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.fm: AssetFileManagement = AssetFileManagement(tmp.name)

    async def _write(
        self, filename: str, *, mtime: float, uploaded: bool = False,
        **fields: object,
    ) -> None:
        # Not with write_file(), which removes older copies.
        path: Path = (
            self.fm.uploaded_dir if uploaded else self.fm.base_dir
        ) / filename
        await brotli_write_async(
            path, {'channel_id': CHANNEL_ID, **fields},
        )
        os.utime(path, (mtime, mtime))

    async def _counts(self) -> tuple[object, object]:
        '''What the scraper's and the queue's reader return.'''
        return (
            await scraper._local_subscribers(self.fm, CHANNEL_ID),
            await yt_channel_queue._read_local_subscriber_count(
                self.fm, CHANNEL_ID,
            ),
        )

    async def _union(self) -> set[str]:
        channel: YouTubeChannel = YouTubeChannel(
            'example', channel_id=CHANNEL_ID, with_download_client=False,
        )
        channel.video_ids = {'new'}
        await scraper._union_previous_video_ids(
            self.fm, channel,
            scraper.ExchangeVideoIds(
                AsyncMock(), 'https://scrape.exchange', CHANNEL_ID,
                known=set(),
            ),
        )
        return channel.video_ids

    async def test_union_reads_full_and_partial_pending_and_uploaded(
        self,
    ) -> None:
        await self._write(FULL, mtime=1, uploaded=True, video_ids=['a'])
        await self._write(PARTIAL, mtime=2, uploaded=True, video_ids=['b'])
        await self._write(FULL, mtime=3, video_ids=['c'])
        await self._write(PARTIAL, mtime=4, video_ids=['d'])
        self.assertEqual(await self._union(), {'new', 'a', 'b', 'c', 'd'})

    async def test_union_skips_unreadable_file(self) -> None:
        await self._write(FULL, mtime=1, video_ids=['a'])
        (self.fm.base_dir / PARTIAL).write_bytes(b'not brotli')
        self.assertEqual(await self._union(), {'new', 'a'})

    async def test_subscribers_from_newer_partial(self) -> None:
        await self._write(FULL, mtime=1000, subscriber_count=500)
        await self._write(PARTIAL, mtime=2000, subscriber_count=300)
        self.assertEqual(
            await self._counts(), ((True, 300), (300, 'current')),
        )

    async def test_subscribers_from_newer_uploaded_partial(self) -> None:
        await self._write(FULL, mtime=1000, subscriber_count=500)
        await self._write(
            PARTIAL, mtime=2000, uploaded=True, subscriber_count=300,
        )
        self.assertEqual(
            await self._counts(), ((True, 300), (300, 'uploaded')),
        )

    async def test_subscribers_skip_partial_without_count(self) -> None:
        await self._write(FULL, mtime=1000, subscriber_count=500)
        await self._write(PARTIAL, mtime=2000)
        self.assertEqual(
            await self._counts(), ((True, 500), (500, 'current')),
        )

    async def test_subscribers_known_without_any_count(self) -> None:
        await self._write(PARTIAL, mtime=1000)
        self.assertEqual(
            await self._counts(), ((True, None), (None, None)),
        )

    async def test_record_uploaded_while_reading_is_found(self) -> None:
        await self._write(PARTIAL, mtime=1000, subscriber_count=300)
        pending: Path = self.fm.base_dir / PARTIAL
        real_open: Callable[..., Any] = open

        def upload_first(path: Any, *args: Any, **kwargs: Any) -> Any:
            # The uploader wins the race for the pending file.
            if Path(path) == pending and pending.exists():
                pending.rename(self.fm.uploaded_dir / PARTIAL)
            return real_open(path, *args, **kwargs)

        # Path.read_bytes() uses the second name.
        with (
            patch('builtins.open', upload_first),
            patch('io.open', upload_first),
        ):
            counts: object = await scraper._local_subscribers(
                self.fm, CHANNEL_ID,
            )
        self.assertEqual(counts, (True, 300))

    async def test_backfill_scan_reads_full_files_only(self) -> None:
        name: str
        for name in (FULL, PARTIAL, RSS):
            await self._write(name, mtime=1000, channel_handle='example')
        found: list[str | None] = [
            evidence.filename
            async for evidence in backfill.iter_local_channels(
                self.fm, channel_ids=None,
            )
        ]
        self.assertEqual(found, [FULL])


if __name__ == '__main__':
    unittest.main()
