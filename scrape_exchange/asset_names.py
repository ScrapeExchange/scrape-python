'''
Filename prefixes of creator assets, by platform.

A creator file is named after the platform's stable account ID when the
scrape returned one, and after the username otherwise. Usernames can
change hands, so a file that is named after one says nothing about which
account it holds.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

_PLATFORMS: tuple[str, ...] = (
    'tiktok', 'instagram', 'twitch', 'onlyfans',
)

# ``<platform>-creatorid-<account ID>.json.br``
CREATOR_ID_PREFIXES: dict[str, str] = {
    platform: f'{platform}-creatorid-' for platform in _PLATFORMS
}
# ``<platform>-creatorname-<username>.json.br``
CREATOR_NAME_PREFIXES: dict[str, str] = {
    platform: f'{platform}-creatorname-' for platform in _PLATFORMS
}
