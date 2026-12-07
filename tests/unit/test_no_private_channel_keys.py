'''The channel tools and the low_subs re-check reach channel state only
through the ChannelScrapeQueue interface, never its private Redis
attributes or literal channel Redis keys.

Reconcile keeps a few Redis-only checks and repairs; a match is allowed
inside a function whose ``def`` line ends with ``# redis-only``.
'''

import ast
import re
import unittest
from pathlib import Path

_FILES: tuple[str, ...] = (
    'tools/yt_channel_queue.py',
    'scrape_exchange/youtube/low_subs_recheck.py',
    'tools/yt_rss_prune_low_subs.py',
    'tools/yt_channel_scrape.py',
    'tools/yt_video_scrape.py',
    'scrape_exchange/channel_queue_reconcile.py',
)

_PATTERNS: tuple[str, ...] = (
    r'queue\._',
    r'\.recount_listing\(',
    r'_build_queue_keys',
    r'_tier_for_sub_count',
    r"'youtube:channel:",
    r'LOW_SUBS_RELEASED_KEY',
)

_MARKER: str = '# redis-only'

_ROOT: Path = Path(__file__).resolve().parents[2]


def _redis_only_spans(text: str) -> list[tuple[int, int]]:
    '''The line spans of functions whose ``def`` line ends with the
    ``# redis-only`` marker, found with ``ast``.'''
    lines: list[str] = text.splitlines()
    spans: list[tuple[int, int]] = []
    node: ast.AST
    for node in ast.walk(ast.parse(text)):
        if not isinstance(
            node, (ast.FunctionDef, ast.AsyncFunctionDef),
        ):
            continue
        header: str = lines[node.lineno - 1]
        if not header.rstrip().endswith(_MARKER):
            continue
        end: int = node.end_lineno or node.lineno
        spans.append((node.lineno, end))
    return spans


def _inside(spans: list[tuple[int, int]], line: int) -> bool:
    start: int
    end: int
    for start, end in spans:
        if start <= line <= end:
            return True
    return False


class TestNoPrivateChannelKeys(unittest.TestCase):

    def test_no_private_channel_keys(self) -> None:
        relative: str
        for relative in _FILES:
            path: Path = _ROOT / relative
            text: str = path.read_text(encoding='utf-8')
            allowed: list[tuple[int, int]] = _redis_only_spans(text)
            pattern: str
            for pattern in _PATTERNS:
                with self.subTest(file=relative, pattern=pattern):
                    match: re.Match[str]
                    for match in re.finditer(pattern, text):
                        line: int = text.count(
                            '\n', 0, match.start(),
                        ) + 1
                        if _inside(allowed, line):
                            continue
                        self.fail(
                            f'{relative}:{line}: matches {pattern}',
                        )


if __name__ == '__main__':
    unittest.main()
