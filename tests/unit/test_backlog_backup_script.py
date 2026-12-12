'''Tests for files/backlog-backup.sh, run against a fake ``docker``.

The fake ``docker`` on ``PATH`` records every call and emulates the
two the script makes through ``docker exec``: ``redis-cli ...
BACKLOG.SNAPSHOT`` (it creates a snapshot directory under the host
data dir and prints its container path) and ``rm -rf -- <path>``
(it removes the matching host path, as the container user would).
'''

import datetime
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO: Path = Path(__file__).resolve().parents[2]
SCRIPT: Path = REPO / 'files' / 'backlog-backup.sh'

FAKE_DOCKER: str = '''#!/usr/bin/env bash
# Fake docker: log the call, then emulate the two exec commands.
printf '%s\\n' "$*" >> "$FAKE_LOG"
if [[ " $* " == *" -e REDISCLI_AUTH "* ]]; then
    printf 'auth=%s\\n' "${REDISCLI_AUTH:-unset}" >> "$FAKE_LOG"
fi
if [[ "$*" == *"BACKLOG.SNAPSHOT"* ]]; then
    mkdir -p "$FAKE_HOST_DATA/snapshots/youtube_video-1/gen"
    echo data > "$FAKE_HOST_DATA/snapshots/youtube_video-1/gen/base"
    echo '"/data/snapshots/youtube_video-1"'
    exit 0
fi
if [[ "$*" == *"CHANNEL.SNAPSHOT"* ]]; then
    mkdir -p "$FAKE_HOST_DATA/snapshots/channel-1/gen"
    echo channel > "$FAKE_HOST_DATA/snapshots/channel-1/gen/base"
    echo '"/data/snapshots/channel-1"'
    exit 0
fi
if [[ "$*" == *" rm -rf -- /data/"* ]]; then
    path="${@: -1}"
    rm -rf -- "$FAKE_HOST_DATA/${path#/data/}"
    exit 0
fi
exit 1
'''


class TestBacklogBackupScript(unittest.TestCase):

    def setUp(self) -> None:
        self.tmp: Path = Path(tempfile.mkdtemp())
        self.host_data: Path = self.tmp / 'data'
        self.target: Path = self.tmp / 'backups'
        self.bin: Path = self.tmp / 'bin'
        self.log: Path = self.tmp / 'docker.log'
        self.host_data.mkdir()
        self.bin.mkdir()
        docker: Path = self.bin / 'docker'
        docker.write_text(FAKE_DOCKER)
        docker.chmod(docker.stat().st_mode | stat.S_IXUSR)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp)

    def _run(self, **extra: str) -> subprocess.CompletedProcess[str]:
        env: dict[str, str] = {
            'PATH': f'{self.bin}:{os.environ["PATH"]}',
            'HOME': str(self.tmp),
            'ENV_FILE': str(self.tmp / 'no-such.env'),
            'BACKLOG_PASSWORD': 'secret-for-test',
            'BACKLOG_DATA_DIR_HOST': str(self.host_data),
            'BACKLOG_BACKUP_TARGET': str(self.target),
            'FAKE_LOG': str(self.log),
            'FAKE_HOST_DATA': str(self.host_data),
        }
        env.update(extra)
        return subprocess.run(
            ['bash', str(SCRIPT)], env=env, capture_output=True,
            text=True, timeout=60,
        )

    def test_redis_cli_gets_the_password(self) -> None:
        '''``docker exec`` passes REDISCLI_AUTH into the container.'''
        result: subprocess.CompletedProcess[str] = self._run()
        self.assertEqual(result.returncode, 0, result.stderr)
        log: str = self.log.read_text()
        self.assertIn('exec -e REDISCLI_AUTH backlog-server redis-cli', log)
        self.assertIn('auth=secret-for-test', log)

    def test_snapshot_removed_inside_the_container(self) -> None:
        '''The snapshot is deleted through ``docker exec``, as the
        server's user, and none is left on the host.'''
        result: subprocess.CompletedProcess[str] = self._run()
        self.assertEqual(result.returncode, 0, result.stderr)
        log: str = self.log.read_text()
        self.assertIn(
            'exec backlog-server rm -rf -- '
            '/data/snapshots/youtube_video-1',
            log,
        )
        self.assertFalse(
            (self.host_data / 'snapshots' / 'youtube_video-1').exists(),
        )

    def test_backup_copied_to_dated_directory(self) -> None:
        result: subprocess.CompletedProcess[str] = self._run()
        self.assertEqual(result.returncode, 0, result.stderr)
        dated: list[Path] = list(self.target.iterdir())
        self.assertEqual(len(dated), 1)
        self.assertEqual(
            (dated[0] / 'gen' / 'base').read_text(), 'data\n',
        )


    def test_channel_snapshot_passes_the_password(self) -> None:
        '''The channel block auths the snapshot like the video block.

        Before this test the channel exec had no ``-e REDISCLI_AUTH``,
        so the password prefix stayed on the host side and the server
        answered NOAUTH on every nightly run.
        '''
        target: Path = self.tmp / 'channel-backups'
        result: subprocess.CompletedProcess[str] = self._run(
            CHANNEL_BACKUP_TARGET=str(target),
            CHANNEL_DATA_DIR_HOST=str(self.host_data),
            CHANNEL_SERVER_PASSWORD='secret-for-test',
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        log: str = self.log.read_text()
        self.assertIn(
            'exec -e REDISCLI_AUTH channel-server redis-cli', log,
        )
        self.assertIn('auth=secret-for-test', log)
        today: str = datetime.datetime.now(
            datetime.UTC).strftime('%Y-%m-%d')
        self.assertEqual(
            (target / today / 'gen' / 'base').read_text(), 'channel\n',
        )


if __name__ == '__main__':
    unittest.main()
