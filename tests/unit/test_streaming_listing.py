'''Tests for the chunked, resumable directory listing.'''

import os
import random
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from scrape_exchange import streaming_listing
from scrape_exchange.streaming_listing import (
    PendingFiles,
    StreamingListing,
    scan_matching_files,
)


def _touch(directory: str, *names: str) -> None:
    for name in names:
        Path(directory, name).write_text('x')


class _FailingIterator:
    '''scandir stand-in whose iteration fails with OSError.'''

    def __init__(self) -> None:
        self.closed: bool = False

    def __iter__(self) -> '_FailingIterator':
        return self

    def __next__(self) -> os.DirEntry:
        raise OSError('directory read failed')

    def close(self) -> None:
        self.closed = True


class TestStreamingListing(unittest.IsolatedAsyncioTestCase):

    async def test_returns_all_files_in_chunks_then_ends_pass(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _touch(tmp, 'a', 'b', 'c', 'd', 'e')
            listing: StreamingListing = StreamingListing(tmp, chunk_size=2)
            seen: list[str] = []
            ended: bool = False
            calls: int = 0
            while not ended:
                names, ended = await listing.next_chunk()
                seen.extend(names)
                calls += 1
            listing.close()

        self.assertEqual(sorted(seen), ['a', 'b', 'c', 'd', 'e'])
        self.assertLessEqual(calls, 4)

    async def test_next_call_after_pass_end_starts_new_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _touch(tmp, 'a')
            listing: StreamingListing = StreamingListing(tmp, chunk_size=10)
            first, ended = await listing.next_chunk()
            self.assertTrue(ended)
            _touch(tmp, 'b')
            second, ended_again = await listing.next_chunk()
            listing.close()

        self.assertEqual(first, ['a'])
        self.assertEqual(sorted(second), ['a', 'b'])
        self.assertTrue(ended_again)

    async def test_skips_directories(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _touch(tmp, 'a')
            os.mkdir(os.path.join(tmp, 'uploaded'))
            os.mkdir(os.path.join(tmp, '.bulk'))
            listing: StreamingListing = StreamingListing(tmp)
            names, _ended = await listing.next_chunk()
            listing.close()

        self.assertEqual(names, ['a'])

    async def test_close_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _touch(tmp, 'a', 'b')
            listing: StreamingListing = StreamingListing(tmp, chunk_size=1)
            await listing.next_chunk()
            listing.close()
            listing.close()

    async def test_read_error_closes_iterator_and_reraises(self) -> None:
        iterator: _FailingIterator = _FailingIterator()
        listing: StreamingListing = StreamingListing('.', chunk_size=10)
        listing._iterator = iterator
        with self.assertRaises(OSError):
            await listing.next_chunk()

        self.assertTrue(iterator.closed)
        self.assertIsNone(listing._iterator)


def _is_asset(name: str) -> bool:
    return name.endswith('.json.br')


class TestScanMatchingFiles(unittest.TestCase):

    def setUp(self) -> None:
        directory: tempfile.TemporaryDirectory = (
            tempfile.TemporaryDirectory()
        )
        self.addCleanup(directory.cleanup)
        self.tmp: str = directory.name

    def test_counts_only_matching_regular_files(self) -> None:
        _touch(self.tmp, 'asset-1.json.br', 'asset-2.json.br', 'x.tmp')
        os.mkdir(os.path.join(self.tmp, 'uploaded'))
        self.assertEqual(scan_matching_files(self.tmp, _is_asset).count, 2)

    def test_reports_oldest_match(self) -> None:
        names: list[str] = ['a.json.br', 'b.json.br', 'c.json.br', 'old']
        _touch(self.tmp, *names)
        name: str
        mtime: int
        for name, mtime in zip(names, (300, 200, 400, 100), strict=True):
            os.utime(Path(self.tmp, name), (mtime, mtime))
        self.assertEqual(
            scan_matching_files(self.tmp, _is_asset),
            PendingFiles(count=3, oldest_mtime=200.0),
        )

    def test_empty_directory(self) -> None:
        self.assertEqual(
            scan_matching_files(self.tmp, _is_asset),
            PendingFiles(count=0, oldest_mtime=None),
        )

    def test_samples_whole_listing(self) -> None:
        names: set[str] = {f'{number}.json.br' for number in range(20)}
        _touch(self.tmp, *names)
        read: list[str] = []

        def mtime(entry: os.DirEntry) -> float:
            read.append(entry.name)
            return 1.0

        random.seed(1)
        with mock.patch.object(streaming_listing, '_mtime', mtime):
            pending: PendingFiles = scan_matching_files(
                self.tmp, _is_asset, age_sample=5,
            )
            self.assertEqual(pending.count, 20)
            self.assertEqual(len(read), 5)
            self.assertEqual(len(set(read)), 5)
            for _ in range(200):
                scan_matching_files(self.tmp, _is_asset, age_sample=5)
        self.assertEqual(set(read), names)

    def test_skips_vanished_file(self) -> None:
        _touch(self.tmp, 'a.json.br', 'gone.json.br')
        os.utime(Path(self.tmp, 'a.json.br'), (300, 300))

        def vanish(name: str) -> bool:
            # Removed after the scan listed it, before its mtime is read.
            Path(self.tmp, 'gone.json.br').unlink(missing_ok=True)
            return _is_asset(name)

        self.assertEqual(
            scan_matching_files(self.tmp, vanish).oldest_mtime, 300.0,
        )


if __name__ == '__main__':
    unittest.main()
