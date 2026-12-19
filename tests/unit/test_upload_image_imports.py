'''The uploader image (Dockerfile-upload) leaves out the browser and
data-frame packages: tools/scrape_upload.py must not import them.'''

from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

REPO_ROOT: Path = Path(__file__).resolve().parents[2]

# Removed from the image by Dockerfile-upload.
LEFT_OUT: tuple[str, ...] = (
    'camoufox', 'playwright', 'TikTokApi',
    'pandas', 'pyarrow', 'numpy', 'country_converter',
)


def _loaded_after(statement: str) -> set[str]:
    '''Top-level module names loaded by *statement* in a fresh
    interpreter.'''
    code: str = (
        f'import sys, json\n{statement}\n'
        'print(json.dumps(sorted({m.split(".")[0] for m in sys.modules})))'
    )
    env: dict[str, str] = dict(os.environ, PYTHONPATH=str(REPO_ROOT))
    out: str = subprocess.run(
        [sys.executable, '-c', code], cwd=REPO_ROOT, env=env,
        check=True, capture_output=True, text=True,
    ).stdout
    return set(json.loads(out.splitlines()[-1]))


class TestUploadImageImports(unittest.TestCase):

    def test_scrape_upload_skips_left_out_packages(self) -> None:
        loaded: set[str] = _loaded_after('import tools.scrape_upload')
        self.assertEqual(sorted(loaded & set(LEFT_OUT)), [])

    def test_instagram_session_pool_still_importable(self) -> None:
        from scrape_exchange.instagram import (
            InstagramSessionPool,
            SessionUnavailable,
        )
        from scrape_exchange.instagram.instagram_session_pool import (
            InstagramSessionPool as Direct,
        )
        self.assertIs(InstagramSessionPool, Direct)
        self.assertTrue(issubclass(SessionUnavailable, Exception))

    def test_instagram_unknown_attribute_raises(self) -> None:
        import scrape_exchange.instagram as instagram
        with self.assertRaises(AttributeError):
            getattr(instagram, 'NoSuchThing')


if __name__ == '__main__':
    unittest.main()
