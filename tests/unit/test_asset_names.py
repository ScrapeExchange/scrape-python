'''
Unit tests for the creator filenames in scrape_exchange.asset_names.
'''

import unittest

from scrape_exchange.asset_names import (
    creator_filename,
    is_creator_name_file,
    safe_stable_id,
)
from tools.scrape_upload import descriptor_for, is_upload_file


class TestCreatorFilename(unittest.TestCase):

    def test_creator_filename_uses_stable_id(self) -> None:
        self.assertEqual(
            creator_filename('tiktok', 'MS4wLjABAAAA_x-1', 'alex'),
            'tiktok-creatorid-MS4wLjABAAAA_x-1.json.br',
        )

    def test_unusable_id_falls_back_to_username(self) -> None:
        value: object
        for value in (None, '', '../x', 'a/b', 'a.b', 'x' * 129, 12, 'a\n'):
            with self.subTest(value=value):
                self.assertIsNone(safe_stable_id(value))
                self.assertEqual(
                    creator_filename('instagram', value, 'alex'),
                    'instagram-creatorname-alex.json.br',
                )

    def test_longest_id_is_accepted(self) -> None:
        self.assertEqual(safe_stable_id('x' * 128), 'x' * 128)

    def test_prefixes_match_uploader(self) -> None:
        platform: str
        stable_id: str | None
        for platform in ('tiktok', 'instagram', 'twitch', 'onlyfans'):
            for stable_id in ('123', None):
                with self.subTest(platform=platform, stable_id=stable_id):
                    name: str = creator_filename(platform, stable_id, 'alex')
                    self.assertTrue(is_upload_file(
                        name, descriptor_for(platform, 'creator'),
                    ))
                    self.assertEqual(
                        is_creator_name_file(name), stable_id is None,
                    )


if __name__ == '__main__':
    unittest.main()
