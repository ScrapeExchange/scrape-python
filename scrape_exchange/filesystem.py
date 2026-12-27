'''
Filesystem type detection, for code that depends on file locks.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import os

# Filesystems for which fcntl.flock() does not reliably serialise
# processes, let alone hosts.
UNRELIABLE_LOCK_FS_TYPES: frozenset[str] = frozenset({
    'nfs', 'nfs4', 'cifs', 'smbfs', 'smb2', 'smb3',
    'fuse.sshfs', 'fuse.rclone', 'fuse.s3fs', 'fuse.gcsfuse',
})


def detect_fs_type(path: str) -> str | None:
    '''
    Return the mount filesystem type for the mount point that
    *path* lives on, or ``None`` when it can't be determined.
    Resolves symlinks and walks up to the deepest existing
    ancestor so that the path does not need to already exist.
    '''

    target: str = os.path.realpath(path)
    while target and not os.path.exists(target):
        parent: str = os.path.dirname(target)
        if parent == target:
            break
        target = parent
    if not target:
        return None

    try:
        with open('/proc/mounts', 'r') as mounts:
            candidates: list[tuple[int, str]] = []
            for line in mounts:
                parts: list[str] = line.split()
                if len(parts) < 3:
                    continue
                mount_point: str = parts[1]
                fs_type: str = parts[2]
                if target == mount_point or target.startswith(
                    mount_point.rstrip('/') + '/'
                ):
                    candidates.append((len(mount_point), fs_type))
    except OSError:
        return None

    if not candidates:
        return None
    candidates.sort(reverse=True)
    return candidates[0][1]
