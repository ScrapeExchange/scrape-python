#!/usr/bin/env python3
'''Move legacy .low_subs/.invalid payloads into marked/ (dry-run default).'''

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from scrape_exchange.file_management import (
    AssetFileManagement,
    FailedMarkerMigration,
)


class MigrationSettings(BaseSettings):
    '''Explicit directories, optional bounded sample, opt-in writes.'''

    model_config = SettingsConfigDict(
        env_prefix='FAILED_MARKER_MIGRATION_',
        cli_parse_args=True,
        cli_implicit_flags=True,
        cli_kebab_case=True,
    )

    directories: list[Path] = Field(
        min_length=1,
        description='Asset directories to scan (repeat this option).',
    )
    apply: bool = Field(
        default=False,
        description='Move files. Stop writers first; default is dry-run.',
    )
    limit: int | None = Field(
        default=None, gt=0,
        description='Maximum directory entries inspected per directory.',
    )


def main(argv: list[str] | None = None) -> int:
    settings: MigrationSettings = MigrationSettings(_cli_parse_args=argv)
    conflicts: int = 0
    directory: Path
    for directory in settings.directories:
        result: FailedMarkerMigration = (
            AssetFileManagement.migrate_failed_markers(
                directory, apply=settings.apply, limit=settings.limit,
            )
        )
        conflicts += result.conflicts
        mode: str = 'apply' if settings.apply else 'dry-run'
        print(
            f'{directory}: mode={mode} scanned={result.scanned} '
            f'candidates={result.candidates} moved={result.moved} '
            f'conflicts={result.conflicts}'
        )
    return 1 if conflicts else 0


if __name__ == '__main__':
    raise SystemExit(main())
