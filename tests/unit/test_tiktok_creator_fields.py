'''Tests for web-only TikTok creator fields and their upload schema.'''

import json
import unittest
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator

from scrape_exchange.tiktok.tiktok_creator import TikTokCreator
from tools import scrape_upload


_SCHEMA_PATH: Path = (
    Path(__file__).parent.parent
    / 'collateral'
    / 'drand-tiktok-creator-schema.json'
)
_USER: dict = {
    'uniqueId': 'testcreator',
    'secUid': 'sec_test',
    'id': '123',
    'stats': {},
}
_BIO_LINK: str = 'https://scrape.exchange/profile'


class TestTikTokCreatorFields(unittest.TestCase):

    def _creator(self, **fields: object) -> TikTokCreator:
        return TikTokCreator.from_api(
            {**_USER, **fields},
            scraped_timestamp=datetime(2026, 4, 30, tzinfo=timezone.utc),
        )

    def test_bio_link_parsed(self) -> None:
        creator: TikTokCreator = self._creator(bioLink={'link': _BIO_LINK})
        self.assertEqual(creator.bio_link, _BIO_LINK)

    def test_commerce_user_parsed(self) -> None:
        creator: TikTokCreator = self._creator(
            commerceUserInfo={'commerceUser': True},
        )
        self.assertIs(creator.commerce_user, True)

    def test_tt_seller_parsed(self) -> None:
        creator: TikTokCreator = self._creator(ttSeller=False)
        self.assertIs(creator.tt_seller, False)

    def test_missing_blocks_leave_fields_none(self) -> None:
        creator: TikTokCreator = self._creator()
        self.assertIsNone(creator.bio_link)
        self.assertIsNone(creator.commerce_user)
        self.assertIsNone(creator.tt_seller)

    def test_null_and_non_dict_blocks_leave_fields_none(self) -> None:
        block: object
        for block in (None, 'unexpected', []):
            with self.subTest(block=block):
                creator: TikTokCreator = self._creator(
                    bioLink=block, commerceUserInfo=block, ttSeller=None,
                )
                self.assertIsNone(creator.bio_link)
                self.assertIsNone(creator.commerce_user)
                self.assertIsNone(creator.tt_seller)

    def test_empty_bio_link_is_none(self) -> None:
        creator: TikTokCreator = self._creator(bioLink={'link': ''})
        self.assertIsNone(creator.bio_link)

    def test_record_with_fields_validates_against_schema(self) -> None:
        record: dict = self._creator(
            bioLink={'link': _BIO_LINK},
            commerceUserInfo={'commerceUser': False},
            ttSeller=True,
        ).to_dict()
        schema: dict = json.loads(_SCHEMA_PATH.read_text())
        Draft202012Validator(schema).validate(record)
        self.assertEqual(record['bio_link'], _BIO_LINK)
        self.assertIs(record['commerce_user'], False)
        self.assertIs(record['tt_seller'], True)

    def test_record_without_fields_validates_against_schema(self) -> None:
        record: dict = self._creator().to_dict()
        schema: dict = json.loads(_SCHEMA_PATH.read_text())
        Draft202012Validator(schema).validate(record)
        self.assertNotIn('bio_link', record)
        self.assertNotIn('commerce_user', record)
        self.assertNotIn('tt_seller', record)

    def test_uploader_tiktok_creator_schema_version_is_0_0_1(self) -> None:
        descriptor: scrape_upload.AssetDescriptor = (
            scrape_upload.ASSET_DESCRIPTORS[('tiktok', 'creator')]
        )
        self.assertEqual(descriptor.schema_version, '0.0.1')
