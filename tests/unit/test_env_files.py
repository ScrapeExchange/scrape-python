'''Tests for scrape_exchange.env_files.'''

import os
import tempfile
import unittest

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

from scrape_exchange.env_files import (
    ENV_FILE_NAMES,
    ENV_FILES,
    _REPO_ROOT,
)


class _ProbeSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=ENV_FILES, extra='ignore',
    )

    env_files_probe: str = 'default'


def _probe() -> str:
    # tests/unit redirects every settings class to a test .env, and
    # unit tests must never read the repository's own files: read
    # only the files in the (temporary) current directory.
    return _ProbeSettings(_env_file=ENV_FILE_NAMES).env_files_probe


class TestEnvFilesOrder(unittest.TestCase):

    def test_names_lowest_priority_first(self) -> None:
        self.assertEqual(
            ENV_FILE_NAMES,
            ('.env', '.env.base', '.env.secrets', '.env.host'),
        )

    def test_repo_root_before_cwd_for_each_name(self) -> None:
        expected: list[str] = []
        name: str
        for name in ENV_FILE_NAMES:
            expected.append(str(_REPO_ROOT / name))
            expected.append(name)
        self.assertEqual(ENV_FILES, tuple(expected))

    def test_settings_classes_use_env_files(self) -> None:
        from scrape_exchange.settings import ScraperSettings
        from scrape_exchange.channel_scrape_queue import (
            ChannelScrapeQueueSettings,
        )
        self.assertEqual(
            ScraperSettings.model_config['env_file'], ENV_FILES,
        )
        self.assertEqual(
            ChannelScrapeQueueSettings.model_config['env_file'],
            ENV_FILES,
        )


class TestEnvFilesPrecedence(unittest.TestCase):

    def setUp(self) -> None:
        self._old_cwd: str = os.getcwd()
        self._tmp: tempfile.TemporaryDirectory = (
            tempfile.TemporaryDirectory()
        )
        os.chdir(self._tmp.name)
        self._old_env: str | None = os.environ.pop(
            'ENV_FILES_PROBE', None,
        )

    def tearDown(self) -> None:
        os.chdir(self._old_cwd)
        self._tmp.cleanup()
        if self._old_env is not None:
            os.environ['ENV_FILES_PROBE'] = self._old_env
        else:
            os.environ.pop('ENV_FILES_PROBE', None)

    def _write(self, name: str, value: str) -> None:
        Path(self._tmp.name, name).write_text(
            f'ENV_FILES_PROBE={value}\n', encoding='utf-8',
        )

    def test_no_files_gives_default(self) -> None:
        self.assertEqual(_probe(), 'default')

    def test_each_later_file_overrides_earlier(self) -> None:
        name: str
        for name in ENV_FILE_NAMES:
            self._write(name, name)
            self.assertEqual(
                _probe(), name,
            )

    def test_legacy_env_alone_still_read(self) -> None:
        self._write('.env', 'legacy')
        self.assertEqual(_probe(), 'legacy')

    def test_host_overrides_secrets_and_base(self) -> None:
        self._write('.env.base', 'base')
        self._write('.env.host', 'host')
        self._write('.env.secrets', 'secrets')
        self.assertEqual(_probe(), 'host')

    def test_environment_overrides_files(self) -> None:
        self._write('.env.host', 'host')
        os.environ['ENV_FILES_PROBE'] = 'environ'
        self.assertEqual(_probe(), 'environ')


if __name__ == '__main__':
    unittest.main()
