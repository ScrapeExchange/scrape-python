'''The channel tools and the low_subs re-check reach channel state only
through the ChannelScrapeQueue interface, never its private Redis
attributes or literal channel Redis keys.
'''

import re
import unittest
from pathlib import Path

_FILES: tuple[str, ...] = (
    'tools/yt_channel_queue.py',
    'scrape_exchange/youtube/low_subs_recheck.py',
    'tools/yt_rss_prune_low_subs.py',
    'tools/yt_channel_scrape.py',
    'tools/yt_video_scrape.py',
)

_PATTERNS: tuple[str, ...] = (
    r'queue\._',
    r'\.recount_listing\(',
    r'_build_queue_keys',
    r'_tier_for_sub_count',
    r"'youtube:channel:",
    r'LOW_SUBS_RELEASED_KEY',
)

_ROOT: Path = Path(__file__).resolve().parents[2]


class TestNoPrivateChannelKeys(unittest.TestCase):

    def test_no_private_channel_keys(self) -> None:
        relative: str
        for relative in _FILES:
            path: Path = _ROOT / relative
            text: str = path.read_text(encoding='utf-8')
            pattern: str
            for pattern in _PATTERNS:
                with self.subTest(file=relative, pattern=pattern):
                    match: re.Match[str] | None = re.search(
                        pattern, text,
                    )
                    if match is None:
                        continue
                    line: int = text.count(
                        '\n', 0, match.start(),
                    ) + 1
                    self.fail(
                        f'{relative}:{line}: matches {pattern}',
                    )


if __name__ == '__main__':
    unittest.main()
