'''Split a legacy single ``.env`` file into the layered env files.

The split is what a host needs before it can follow the layering in
``scrape_exchange/env_files.py``:

    uv run python tools/split_env.py --source .env

That writes ``.env.base``, ``.env.secrets`` and ``.env.host`` next to
the source. It refuses to replace existing layers without ``--force``,
writes all three mode 0600, and verifies that together they reproduce
every setting of the source before touching the filesystem.

``--check`` prints the classification of every setting and writes
nothing, which is the safe first step on a production host.
'''

import sys
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from scrape_exchange.env_split import (
    classify_env_key,
    collapse_duplicates,
    parse_env,
    write_layers,
)


class SplitEnvSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix='SPLIT_ENV_', extra='ignore', cli_parse_args=True,
        cli_kebab_case=True, cli_implicit_flags=True,
    )

    source: Path = Field(
        default=Path('.env'),
        description='Single .env file to split.',
    )
    out_dir: Path = Field(
        default=Path('.'),
        description='Directory that receives the three layer files.',
    )
    force: bool = Field(
        default=False,
        description='Replace existing layer files.',
    )
    check: bool = Field(
        default=False,
        description='Print the classification and write nothing.',
    )
    dedupe: bool = Field(
        default=False,
        description=(
            'Keep the last definition of a key that repeats; the '
            'earlier ones are dropped and reported.'
        ),
    )


def run(settings: SplitEnvSettings) -> int:
    lines: list[str] = settings.source.read_text(
        encoding='utf-8',
    ).splitlines(keepends=True)
    collapsed: tuple[str, ...] = ()
    if settings.check:
        try:
            values: dict[str, str] = parse_env(lines)
        except ValueError as error:
            lines, collapsed = collapse_duplicates(lines)
            values = parse_env(lines)
            sys.stderr.write(f'{error}; --dedupe keeps the last one\n')
        for key in sorted(values):
            sys.stdout.write(f'{classify_env_key(key):<8} {key}\n')
        sys.stdout.write(
            f'{len(values)} settings in {settings.source}\n',
        )
        if collapsed:
            sys.stdout.write(f'duplicates: {", ".join(collapsed)}\n')
        return 0
    try:
        paths, collapsed = write_layers(
            settings.source, settings.out_dir, settings.force,
            settings.dedupe,
        )
    except (FileExistsError, ValueError) as error:
        sys.stderr.write(f'{error}\n')
        return 1
    for name in ('base', 'secrets', 'host'):
        sys.stdout.write(f'wrote {paths[name]}\n')
    if collapsed:
        sys.stdout.write(
            f'kept the last definition of: {", ".join(collapsed)}\n',
        )
    return 0


if __name__ == '__main__':
    sys.exit(run(SplitEnvSettings()))
