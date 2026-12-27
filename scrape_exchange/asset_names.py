'''
Filenames of creator assets, by platform.

A creator file is named after the platform's stable account ID when the
scrape returned one, and after the username otherwise. Usernames can
change hands, so a file that is named after one says nothing about which
account it holds.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import re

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
# ``<platform>-creator-<username>.json.br``, no longer written.
_OLD_CREATOR_PREFIXES: dict[str, str] = {
    platform: f'{platform}-creator-' for platform in _PLATFORMS
}

_STABLE_ID: re.Pattern[str] = re.compile(r'[A-Za-z0-9_-]{1,128}')


def safe_stable_id(value: object) -> str | None:
    '''*value* if it can be used as an account ID in a filename.'''
    if isinstance(value, str) and _STABLE_ID.fullmatch(value):
        return value
    return None


def creator_filename(
    platform: str, stable_id: object, username: str,
) -> str:
    '''The name of the file for a scraped creator: by account ID, or by
    username if *stable_id* is missing or unusable.'''
    safe_id: str | None = safe_stable_id(stable_id)
    if safe_id is None:
        return f'{CREATOR_NAME_PREFIXES[platform]}{username}.json.br'
    return f'{CREATOR_ID_PREFIXES[platform]}{safe_id}.json.br'


def is_creator_name_file(filename: str) -> bool:
    '''Whether :func:`creator_filename` had no usable account ID.'''
    return filename.startswith(tuple(CREATOR_NAME_PREFIXES.values()))


def creator_prefix_rankings(platform: str) -> dict[str, list[str]]:
    '''``prefix_rankings`` for a creator directory: only a file named by
    account ID may replace older copies of itself.'''
    return {'creator': [CREATOR_ID_PREFIXES[platform]]}


def creator_username_prefixes(platform: str) -> tuple[str, ...]:
    '''``username_prefixes`` for a creator directory.'''
    return (
        _OLD_CREATOR_PREFIXES[platform], CREATOR_NAME_PREFIXES[platform],
    )
