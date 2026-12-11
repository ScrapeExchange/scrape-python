'''
The dotenv files every settings class reads.

Configuration is split over several files so the shared part, the
secrets and the per-host overrides can be managed separately:

* ``.env``          legacy single file, for hosts not yet migrated
* ``.env.base``     settings shared by every host
* ``.env.secrets``  passwords, API keys and DSNs with credentials
* ``.env.host``     overrides for this host

Each file is looked for in the repository root and in the current
working directory. All files are optional. pydantic-settings gives
later files priority over earlier ones, so the order of precedence
is, lowest first::

    .env < .env.base < .env.secrets < .env.host
         < environment variables < command line flags

For each name the repository root comes before the current
directory, so a file in the current directory overrides the file
with the same name in the repository root. docker-compose.yml lists
the same files in the same order under ``env_file``.
'''

from pathlib import Path


#: Dotenv file names, lowest priority first.
ENV_FILE_NAMES: tuple[str, ...] = (
    '.env',
    '.env.base',
    '.env.secrets',
    '.env.host',
)

_REPO_ROOT: Path = Path(__file__).resolve().parent.parent


def _env_files() -> tuple[str, ...]:
    files: list[str] = []
    name: str
    for name in ENV_FILE_NAMES:
        files.append(str(_REPO_ROOT / name))
        files.append(name)
    return tuple(files)


#: Value for ``SettingsConfigDict(env_file=...)``.
ENV_FILES: tuple[str, ...] = _env_files()
