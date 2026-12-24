'''
Configuration for the TikTok scraper package.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

from typing import Any

from pydantic import AliasChoices, Field

from ..settings import ScraperSettings


class TikTokScraperSettings(ScraperSettings):
    '''
    Tool configuration for TikTok scrapers. Inherits proxies,
    redis_dsn, rate_limiter_state_dir, worker_id, log_*, api_key_*,
    and exchange_url from ScraperSettings.
    '''

    creator_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'TIKTOK_CREATOR_DATA_DIR', 'creator_data_directory',
        ),
        description='Directory for scraped TikTok creator data',
    )
    video_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'TIKTOK_VIDEO_DATA_DIR', 'video_data_directory',
        ),
        description='Directory for scraped TikTok video data',
    )
    hashtag_data_directory: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'TIKTOK_HASHTAG_DATA_DIR', 'hashtag_data_directory',
        ),
        description='Directory for scraped TikTok hashtag data',
    )
    session_state_dir: str = Field(
        default='/tmp/scrape_exchange/tiktok',
        validation_alias=AliasChoices(
            'TIKTOK_SESSION_STATE_DIR', 'session_state_dir',
        ),
        description=(
            'Persists ms_tokens and Chromium profile dirs '
            'per proxy.'
        ),
    )
    ms_token_ttl_seconds: int = Field(
        default=14400,
        validation_alias=AliasChoices(
            'TIKTOK_MS_TOKEN_TTL', 'ms_token_ttl_seconds',
        ),
        description='Refresh ms_token after this many seconds',
    )
    ms_token_refresh_fraction: float = Field(
        default=0.9,
        validation_alias=AliasChoices(
            'TIKTOK_MS_TOKEN_REFRESH_FRACTION',
            'ms_token_refresh_fraction',
        ),
        description=(
            'Actively refresh an ms_token once its age exceeds '
            'this fraction of ms_token_ttl_seconds.'
        ),
    )
    ms_token_refresh_interval_seconds: int = Field(
        default=300,
        validation_alias=AliasChoices(
            'TIKTOK_MS_TOKEN_REFRESH_INTERVAL',
            'ms_token_refresh_interval_seconds',
        ),
        description=(
            'Seconds between ms_token refresh passes.'
        ),
    )
    session_bootstrap_timeout_ms: int = Field(
        default=90000,
        validation_alias=AliasChoices(
            'TIKTOK_SESSION_BOOTSTRAP_TIMEOUT',
            'session_bootstrap_timeout_ms',
        ),
        description=(
            'Milliseconds to wait for TikTokApi/Camoufox session '
            'startup navigation before excluding the proxy.'
        ),
    )
    suppress_resource_types: str = Field(
        default='media',
        validation_alias=AliasChoices(
            'TIKTOK_SUPPRESS_RESOURCE_TYPES', 'suppress_resource_types',
        ),
        description=(
            'Comma-separated Playwright resource types the TikTok '
            'session pages never load, to save browser memory, e.g. '
            '"media" or "media,font". Empty loads everything. '
            'Blocking images is reported to trigger bot detection.'
        ),
    )

    browser_webgl: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'TIKTOK_BROWSER_WEBGL', 'browser_webgl',
        ),
        description=(
            'Give TikTok session browsers working WebGL by applying '
            "Camoufox's WebGL prefs. Without them WebGL is unavailable, "
            'which bot detection may notice; with them each browser '
            'uses roughly 75-140 MiB more memory.'
        ),
    )

    browser_max_age_seconds: float = Field(
        default=2700.0,
        ge=0,
        validation_alias=AliasChoices(
            'TIKTOK_BROWSER_MAX_AGE', 'browser_max_age_seconds',
        ),
        description=(
            'Replace a TikTok session browser once it is this many '
            'seconds old (+/-10% jitter), keeping its ms_token, because '
            'browsers grow from ~0.7 to ~1.5 GiB within an hour. Checked '
            'on each ms_token refresh pass, one browser per pass. '
            '0 disables.'
        ),
    )

    session_probe_enabled: bool = Field(
        default=False,
        validation_alias=AliasChoices(
            'TIKTOK_SESSION_PROBE_ENABLED', 'session_probe_enabled',
        ),
        description=(
            'Before a new TikTok browser session serves work (at '
            'startup, on a rebuild and when a browser is recycled), '
            'make one real request with it against a known creator '
            '(TIKTOK_CREATOR_SESSION_PROBE_USERNAMES) or video '
            '(TIKTOK_VIDEO_SESSION_PROBE_IDS). A session TikTok '
            'soft-blocks is then dropped instead of failing quietly. '
            'If every session fails at startup all are kept, since '
            'the probe itself is then suspect. Probe requests use '
            'rate-limit tokens but are not counted as scrapes.'
        ),
    )
    session_probe_timeout_seconds: float = Field(
        default=60.0,
        gt=0,
        validation_alias=AliasChoices(
            'TIKTOK_SESSION_PROBE_TIMEOUT_SECONDS',
            'session_probe_timeout_seconds',
        ),
        description=(
            'Seconds one session probe may take, all targets '
            'included, before the session counts as failed.'
        ),
    )

    @staticmethod
    def split_comma_list(value: Any) -> Any:
        '''Accept a comma-separated string for a ``list[str]`` field
        (env, .env file or command line); strips blanks.'''
        if isinstance(value, str):
            return [
                item.strip() for item in value.split(',')
                if item.strip()
            ]
        return value

    @property
    def suppress_resource_type_list(self) -> list[str]:
        return [
            kind.strip() for kind in self.suppress_resource_types.split(',')
            if kind.strip()
        ]

    bulk_batch_size: int = Field(
        default=1000,
        validation_alias=AliasChoices(
            'BULK_BATCH_SIZE', 'bulk_batch_size',
        ),
        description='Maximum records per bulk-upload batch',
    )
    bulk_max_batch_bytes: int = Field(
        default=7 * 1024 ** 3,
        validation_alias=AliasChoices(
            'BULK_MAX_BATCH_BYTES', 'bulk_max_batch_bytes',
        ),
        description='Soft byte cap for one bulk-upload batch',
    )
    bulk_progress_timeout_seconds: float = Field(
        default=1800.0,
        validation_alias=AliasChoices(
            'BULK_PROGRESS_TIMEOUT', 'bulk_progress_timeout',
        ),
        description=(
            'Max seconds to wait on the bulk-upload progress '
            'WebSocket for a terminal status.'
        ),
    )
