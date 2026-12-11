'''Tests for the layered env files and their splitter.'''

import re
import stat
import tempfile
import unittest
from pathlib import Path

from scrape_exchange.env_files import ENV_FILES, ENV_LAYERS
from scrape_exchange.env_split import (
    classify_env_key,
    collapse_duplicates,
    parse_env,
    split_env_lines,
    write_layers,
)

REPO_ROOT: Path = Path(__file__).resolve().parent.parent.parent

SAMPLE: str = (
    '###\n'
    '### Video scraper\n'
    '###\n'
    '\n'
    '# Fleet-wide tuning.\n'
    'PROXY_FILES=/data/proxies/a.lst,/data/proxies/b.lst\n'
    'VIDEO_QUEUE_HIGH_WATERMARK=2000000\n'
    'VIDEO_METRICS_PORT=9904\n'
    '\n'
    '# Credentials.\n'
    'REDIS_DSN=redis://user:secret@cache:6379/1\n'
    'API_KEY_ID=abc\n'
    'USERNAME=someone\n'
    'API_KEY_SECRET=def\n'
    '\n'
    '# Capacity, sized per host.\n'
    'VIDEO_NUM_PROCESSES=4\n'
    'VIDEO_CONCURRENCY=48\n'
    'MALLOC_ARENA_MAX=2\n'
    'DENO_PATH=../../.deno/bin/deno\n'
)

HOST_KEYS: tuple[str, ...] = (
    'VIDEO_NUM_PROCESSES',
    'VIDEO_CONCURRENCY',
    'MALLOC_ARENA_MAX',
    'DENO_PATH',
)

SECRET_KEYS: tuple[str, ...] = (
    'REDIS_DSN',
    'API_KEY_ID',
    'API_KEY_SECRET',
    'USERNAME',
)

BASE_KEYS: tuple[str, ...] = (
    'PROXY_FILES',
    'VIDEO_QUEUE_HIGH_WATERMARK',
    'VIDEO_METRICS_PORT',
)


class TestEnvFilesOrder(unittest.TestCase):

    def test_layers_load_env_then_base_then_secrets_then_host(
        self,
    ) -> None:
        self.assertEqual(
            ENV_LAYERS,
            ('.env', '.env.base', '.env.secrets', '.env.host'),
        )

    def test_layers_are_absolute_then_relative(self) -> None:
        self.assertEqual(len(ENV_FILES), 2 * len(ENV_LAYERS))
        self.assertTrue(ENV_FILES[0].startswith('/'))
        self.assertEqual(ENV_FILES[0].split('/')[-1], '.env')
        self.assertEqual(ENV_FILES[-1], '.env.host')

    def test_scraper_settings_use_the_layers(self) -> None:
        from scrape_exchange.settings import ScraperSettings

        self.assertEqual(
            ScraperSettings.model_config['env_file'], ENV_FILES,
        )


class TestNoLiteralEnvFile(unittest.TestCase):
    '''A settings class pointed at a literal '.env' silently skips the
    other layers, so no module may do it.'''

    LITERAL = re.compile(
        r"""env_file=['"]\.env['"]|env_file=str\(\s*Path""",
    )

    def test_no_module_hardcodes_the_single_file(self) -> None:
        offenders: list[str] = []
        for directory in ('scrape_exchange', 'tools'):
            for path in (REPO_ROOT / directory).rglob('*.py'):
                text: str = path.read_text(encoding='utf-8')
                if self.LITERAL.search(text):
                    offenders.append(str(path.relative_to(REPO_ROOT)))
        self.assertEqual(offenders, [])


class TestClassify(unittest.TestCase):

    def test_host_keys(self) -> None:
        for key in HOST_KEYS:
            with self.subTest(key=key):
                self.assertEqual(classify_env_key(key), 'host')

    def test_secret_keys(self) -> None:
        for key in SECRET_KEYS:
            with self.subTest(key=key):
                self.assertEqual(classify_env_key(key), 'secrets')

    def test_base_keys(self) -> None:
        for key in BASE_KEYS:
            with self.subTest(key=key):
                self.assertEqual(classify_env_key(key), 'base')

    def test_server_password_is_a_secret_not_a_host_key(self) -> None:
        self.assertEqual(
            classify_env_key('CHANNEL_SERVER_PASSWORD'), 'secrets',
        )
        self.assertEqual(
            classify_env_key('CHANNEL_SERVER_LISTEN'), 'host',
        )

    def test_metrics_ports_are_fleet_wide(self) -> None:
        for key in (
            'VIDEO_METRICS_PORT', 'ONLYFANS_METRICS_PORT',
            'TWITCH_CREATOR_METRICS_PORT', 'METRICS_PORT',
        ):
            with self.subTest(key=key):
                self.assertEqual(classify_env_key(key), 'base')

    def test_username_is_a_secret_but_schema_owner_is_not(self) -> None:
        self.assertEqual(classify_env_key('USERNAME'), 'secrets')
        self.assertEqual(classify_env_key('SCHEMA_USERNAME'), 'base')

    def test_every_scraper_family_is_sized_per_host(self) -> None:
        for family in (
            'VIDEO', 'CHANNEL', 'RSS', 'TIKTOK_CREATOR', 'TIKTOK_VIDEO',
            'IG_CREATOR', 'TWITCH_CREATOR', 'ONLYFANS',
        ):
            with self.subTest(family=family):
                self.assertEqual(
                    classify_env_key(f'{family}_CONCURRENCY'), 'host',
                )


class TestSplit(unittest.TestCase):

    def test_split_keeps_every_setting_disjointly(self) -> None:
        base, secrets, host = split_env_lines(
            SAMPLE.splitlines(keepends=True),
        )
        self.assertEqual(sorted(parse_env(base)), sorted(BASE_KEYS))
        self.assertEqual(sorted(parse_env(secrets)), sorted(SECRET_KEYS))
        self.assertEqual(sorted(parse_env(host)), sorted(HOST_KEYS))

    def test_comment_lines_stay_in_base(self) -> None:
        base, _secrets, _host = split_env_lines(
            SAMPLE.splitlines(keepends=True),
        )
        comments: list[str] = [
            line for line in base if line.startswith('#')
        ]
        self.assertEqual(len(comments), 6)

    def test_duplicate_keys_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            parse_env(['A=1\n', 'A=2\n'])

    def test_write_layers_writes_mode_600_and_round_trips(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root: Path = Path(directory)
            source: Path = root / '.env'
            source.write_text(SAMPLE, encoding='utf-8')
            original: dict[str, str] = parse_env(
                SAMPLE.splitlines(keepends=True),
            )
            paths: dict[str, Path]
            paths, _collapsed = write_layers(source, root)
            rebuilt: dict[str, str] = {}
            for path in paths.values():
                self.assertTrue(path.is_file())
                mode: int = stat.S_IMODE(path.stat().st_mode)
                self.assertEqual(mode, 0o600)
                rebuilt.update(
                    parse_env(path.read_text(encoding='utf-8').splitlines(
                        keepends=True,
                    )),
                )
            self.assertEqual(rebuilt, original)

    def test_existing_layers_need_force(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root: Path = Path(directory)
            source: Path = root / '.env'
            source.write_text(SAMPLE, encoding='utf-8')
            write_layers(source, root)
            with self.assertRaises(FileExistsError):
                write_layers(source, root)
            write_layers(source, root, force=True)
            self.assertEqual(
                list(root.glob('*.tmp')), [],
            )

    def test_duplicates_need_dedupe_which_keeps_the_last_value(self) -> None:
        lines: list[str] = [
            'VIDEO_CONCURRENCY=0\n',
            '# comment\n',
            'VIDEO_CONCURRENCY=64\n',
            'VIDEO_NUM_PROCESSES=1\n',
        ]
        with self.assertRaises(ValueError):
            parse_env(lines)
        kept, collapsed = collapse_duplicates(lines)
        self.assertEqual(collapsed, ('VIDEO_CONCURRENCY',))
        self.assertEqual(parse_env(kept)['VIDEO_CONCURRENCY'], '64')
        self.assertEqual(len(kept), 3)

    def test_write_layers_dedupe_reports_the_collapsed_keys(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root: Path = Path(directory)
            source: Path = root / '.env'
            source.write_text(
                'VIDEO_CONCURRENCY=0\nVIDEO_CONCURRENCY=64\n',
                encoding='utf-8',
            )
            with self.assertRaises(ValueError):
                write_layers(source, root)
            paths, collapsed = write_layers(source, root, dedupe=True)
            self.assertEqual(collapsed, ('VIDEO_CONCURRENCY',))
            host: str = paths['host'].read_text(encoding='utf-8')
            self.assertIn('VIDEO_CONCURRENCY=64', host)
            self.assertNotIn('VIDEO_CONCURRENCY=0', host)


if __name__ == '__main__':
    unittest.main()
