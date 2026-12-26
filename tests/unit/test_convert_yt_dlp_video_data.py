'''Unit tests for tools/convert_yt_dlp_video_data.py.'''

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from scrape_exchange.brotli import brotli_read
from scrape_exchange.youtube.youtube_video import YouTubeVideo
from tools import convert_yt_dlp_video_data as converter

VIDEO_ID: str = 'dQw4w9WgXcQ'


class TestProcessOne(unittest.TestCase):

    def setUp(self) -> None:
        tmp: tempfile.TemporaryDirectory = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.info: Path = Path(tmp.name) / 'in.json'
        self.info.write_text(json.dumps({'id': VIDEO_ID}))
        self.output: Path = Path(tmp.name) / 'out'
        self.output.mkdir()
        self.target: Path = self.output / f'video-dlp-{VIDEO_ID}.json.br'

    def _process(self, overwrite: bool) -> str:
        def convert(info: dict) -> YouTubeVideo:
            # The scraper writes its file after the converter looked.
            self.target.write_bytes(b'scraped')
            return YouTubeVideo(video_id=info['id'])

        with patch.object(converter.YouTubeVideo, 'from_yt_dlp', convert):
            return converter._process_one(
                self.info, self.output, MagicMock(), overwrite, False,
            )

    def test_converter_keeps_file_created_meanwhile(self) -> None:
        self.assertEqual(self._process(overwrite=False), 'skipped')
        self.assertEqual(self.target.read_bytes(), b'scraped')

    def test_overwrite_replaces_file(self) -> None:
        self.assertEqual(self._process(overwrite=True), 'written')
        self.assertEqual(brotli_read(self.target)['video_id'], VIDEO_ID)


if __name__ == '__main__':
    unittest.main()
