'''
Manages files produced by scraping tools in a base directory and its
'uploaded' subdirectory.

Responsibilities:
- Ensure the 'uploaded' subdirectory exists.
- Detect when a file in the base directory has already been superseded by a
  newer copy in 'uploaded'.
- Delete older, lower-ranked variants of a file (e.g. video-min-*) when a
  higher-ranked variant (e.g. video-dlp-*) for the same content identifier
  is written.
- Move, mark or delete a file only while it is still the file that the
  caller read, see :class:`~scrape_exchange.asset_files.FileIdentity`.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import os
import logging
import re
import secrets
import time

import orjson

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .asset_files import (  # noqa: F401 - some names are re-exported
    FAILED_SUFFIX,
    LOW_SUBS_SUFFIX,
    MARKED_DIRECTORY,
    MARKER_SUFFIXES,
    UNKNOWN_CHANNEL_SUFFIX,
    AssetSnapshot,
    FileIdentity,
    FileReplacedError,
    asset_lock,
    check_identity,
    install_asset,
    install_scrape,
    read_snapshot,
    update_asset,
)
from .brotli import (
    WORLD_READABLE_FILE_MODE,
    TMP_SUBDIR_NAME,
    brotli_read_async,
)

VIDEO_FILE_PREFIX: str = 'video-'
VIDEO_MIN_FILE_PREFIX: str = 'video-min-'
VIDEO_YTDLP_FILE_PREFIX: str = 'video-dlp-'
CHANNEL_FILE_PREFIX: str = 'channel-'
# Partial channel records the RSS scraper writes: only the stats it
# reads, uploaded as-is so they do not overwrite the other fields.
CHANNEL_RSS_FILE_PREFIX: str = 'channel-rss-'
# Partial channel records the channel scraper writes when some of its
# requests failed: they hold only the fields it fetched.
CHANNEL_PARTIAL_FILE_PREFIX: str = 'channel-partial-'
VIDEO_ID_FILE_PREFIX: str = '<video-id>'
VIDEO_ID_RE: re.Pattern[str] = re.compile(r'^[A-Za-z0-9_-]{11}$')


def _atomic_write_bytes_sync(
    path: Path | str, data: bytes,
) -> None:
    '''
    Write *data* to *path* atomically: write to a temp file in a
    hidden ``.tmp/`` sub-directory of the target's parent, then
    ``os.rename`` onto *path*. The rename is atomic on POSIX
    same-filesystem operations, so a crash mid-write leaves
    either the previous version of the file or no file at all —
    never a half-written file that fails to decompress.

    The temp file lives in ``<target.parent>/.tmp/`` rather than
    next to *target* so that callers iterating the parent
    directory (e.g. ``AssetFileManagement.list_base``) never see
    temp files alongside finished assets. ``.tmp/`` is a
    sub-directory of the target's parent, so the rename is still
    on the same filesystem and remains atomic.

    Used by every scraper write path that produces brotli-
    compressed JSON so that an interrupted process does not
    leave behind ``.json.br`` files that
    :func:`brotli.decompress` cannot read.

    On any regular exception during the write, the temp file is
    removed best-effort before the exception is re-raised. A
    :class:`asyncio.CancelledError` skips cleanup so the cancel
    is not delayed; orphan ``<name>.tmp.<hex>`` files in the
    ``.tmp/`` sub-directory can be removed by an operator or a
    future periodic sweep.

    :param path: Final destination path. The temp file is created
        in ``<path>.parent / '.tmp'``, kept on the same filesystem
        so the rename remains atomic.
    :param data: Raw bytes to write.
    :raises OSError: If the temp-file write or the rename fails.
    :raises FileNotFoundError: If the target's parent directory
        does not exist (we do not silently create it; that would
        mask configuration mistakes).
    '''
    target: Path = Path(path)
    tmp_dir: Path = target.parent / TMP_SUBDIR_NAME
    tmp_dir.mkdir(exist_ok=True)
    tmp: Path = tmp_dir / f'{target.name}.tmp.{secrets.token_hex(8)}'
    try:
        with open(tmp, 'wb') as f:
            f.write(data)
        os.rename(tmp, target)
        os.chmod(target, WORLD_READABLE_FILE_MODE)
    except Exception:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


async def atomic_write_bytes(
    path: Path | str, data: bytes,
) -> None:
    '''
    Async wrapper for :func:`_atomic_write_bytes_sync`.
    '''
    _atomic_write_bytes_sync(path, data)

logger = logging.getLogger(__name__)

# Default prefix rankings per content-type group.
# Within each group the list is ordered from *least* preferred (index 0) to
# *most* preferred (last index).  Scrapers may supply their own rankings when
# constructing AssetFileManagement.
DEFAULT_PREFIX_RANKINGS: dict[str, list[str]] = {
    'video': [
        VIDEO_ID_FILE_PREFIX,
        VIDEO_MIN_FILE_PREFIX,
        VIDEO_YTDLP_FILE_PREFIX,
    ],
    # A complete record replaces an older partial one, not the reverse.
    'channel': [CHANNEL_PARTIAL_FILE_PREFIX, CHANNEL_FILE_PREFIX],
}

COMPRESSED_JSON_SUFFIX: str = '.json.br'

# Why a rejected asset was rejected, written beside it in rejected/.
_REASON_SUFFIX: str = '.reason.json'


@dataclass
class FailedMarkerMigration:
    '''Counts from a streaming marker migration (dry-run by default).'''

    scanned: int = 0
    candidates: int = 0
    moved: int = 0
    conflicts: int = 0


class AssetFileManagement:
    '''
    Manages scraped-asset files stored under a base directory.

    :param base_dir: Root directory where scraping tools write their output.
        The uploaded/, rejected/ and marked/ subdirectories are created
        automatically. All recognized marker files go in marked/.
    :param prefix_rankings: Optional mapping of content-type group names to
        an ordered list of filename prefixes, from least preferred to most
        preferred.  When omitted the module-level DEFAULT_PREFIX_RANKINGS are
        used.
    '''

    def __init__(
        self,
        base_dir: str,
        prefix_rankings: dict[str, list[str]] | None = None,
        delete_after_upload: bool = False,
        username_prefixes: tuple[str, ...] = (),
    ) -> None:
        '''
        :param base_dir: Directory holding the scraped asset files.
        :param prefix_rankings: Filename-prefix groups; see
            ``DEFAULT_PREFIX_RANKINGS``.
        :param delete_after_upload: When ``True``,
            :meth:`mark_uploaded` deletes the file instead of moving it
            to ``uploaded/``. Only the uploader sets this. Tools that
            read ``uploaded/`` (the derived-metadata enrichment, the
            channel queue tool and the backfill tools) then find
            nothing there.
        :param username_prefixes: Prefixes of files that are named
            after a username. Accounts can swap usernames, so two such
            files with the same name can belong to different accounts:
            they are never superseded or cleaned up by name.
        '''
        self.base_dir: Path = Path(base_dir)
        self.delete_after_upload: bool = delete_after_upload
        self.username_prefixes: tuple[str, ...] = username_prefixes
        self.uploaded_dir: Path = self.base_dir / 'uploaded'
        self.uploaded_dir.mkdir(parents=True, exist_ok=True)
        # Files the server will never accept. Kept apart from base_dir so
        # the retention purge scans a small directory, not the millions
        # of files the base directory holds.
        self.rejected_dir: Path = self.base_dir / 'rejected'
        self.rejected_dir.mkdir(parents=True, exist_ok=True)
        self.marked_dir: Path = self.base_dir / MARKED_DIRECTORY
        self.marked_dir.mkdir(parents=True, exist_ok=True)

        self.prefix_rankings: dict[str, list[str]] = (
            prefix_rankings
            if prefix_rankings is not None
            else DEFAULT_PREFIX_RANKINGS
        )

        # Flat mapping: prefix -> (group_name, rank_index)
        self._prefix_info: dict[str, tuple[str, int]] = {}
        for group, prefixes in self.prefix_rankings.items():
            for rank, prefix in enumerate(prefixes):
                self._prefix_info[prefix] = (group, rank)

        # Sort prefixes longest-first so that the most specific match wins
        # when prefixes share a common leading substring.
        self._sorted_prefixes: list[str] = sorted(
            (
                prefix for prefix in self._prefix_info
                if prefix != VIDEO_ID_FILE_PREFIX
            ),
            key=len, reverse=True,
        )

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _parse_filename(
        self, filename: str
    ) -> tuple[str | None, str | None, str | None]:
        '''
        Decompose *filename* into (group, prefix, identifier).

        The identifier is the portion of the filename that follows the prefix
        and is shared across all ranked variants of the same content item
        (e.g. the video ID plus extension).

        Returns ``(None, None, None)`` when no known prefix matches.
        '''
        bare_video_id: str | None = self._bare_video_id(filename)
        if (
            bare_video_id is not None
            and VIDEO_ID_FILE_PREFIX in self._prefix_info
        ):
            group, _ = self._prefix_info[VIDEO_ID_FILE_PREFIX]
            return (
                group,
                VIDEO_ID_FILE_PREFIX,
                f'{bare_video_id}.json.br',
            )

        for prefix in self._sorted_prefixes:
            if filename.startswith(prefix):
                group, _ = self._prefix_info[prefix]
                identifier: str = filename[len(prefix):]
                return group, prefix, identifier
        return None, None, None

    @staticmethod
    def _bare_video_id(filename: str) -> str | None:
        '''
        Return the 11-character YouTube video id represented by *filename*.

        Bare video-id files have no extension. Marker files are accepted by
        stripping one known marker suffix first, so
        ``dQw4w9WgXcQ.failed`` is still recognized as the marker for
        ``dQw4w9WgXcQ``.
        '''
        candidate: str = filename
        for suffix in MARKER_SUFFIXES:
            if filename.endswith(suffix):
                candidate = filename[: -len(suffix)]
                break
        if VIDEO_ID_RE.fullmatch(candidate):
            return candidate
        return None

    @staticmethod
    def _filename_for_variant(prefix: str, identifier: str) -> str:
        if prefix != VIDEO_ID_FILE_PREFIX:
            return f'{prefix}{identifier}'
        if identifier.endswith(COMPRESSED_JSON_SUFFIX):
            candidate = identifier[: -len(COMPRESSED_JSON_SUFFIX)]
        else:
            candidate = identifier
        if VIDEO_ID_RE.fullmatch(candidate):
            return candidate
        return f'{VIDEO_ID_FILE_PREFIX}{identifier}'

    @staticmethod
    def is_marker(filename: str) -> bool:
        '''
        Return ``True`` if *filename* ends with one of the recognized
        :data:`MARKER_SUFFIXES`.

        Marker files (``.failed``, ``.not_found``, ``.unresolved``) always
        have the lowest priority: they are never auto-deleted by the cleanup
        logic, and writing one never causes another file to be deleted.
        '''
        return any(filename.endswith(suffix) for suffix in MARKER_SUFFIXES)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @staticmethod
    def storage_path(base_dir: str | Path, filename: str) -> Path:
        '''Destination for a new asset or retained marker payload.'''
        directory: Path = Path(base_dir)
        if filename.endswith(MARKER_SUFFIXES):
            directory /= MARKED_DIRECTORY
        return directory / filename

    @classmethod
    def resolve_path(cls, base_dir: str | Path, filename: str) -> Path:
        '''Find an asset, also accepting legacy base-directory markers.'''
        path: Path = cls.storage_path(base_dir, filename)
        legacy: Path = Path(base_dir) / filename
        if path != legacy and not path.exists() and legacy.exists():
            return legacy
        return path

    @staticmethod
    def iter_marker_paths(
        base_dir: str | Path, suffixes: tuple[str, ...] = MARKER_SUFFIXES,
    ) -> Iterator[Path]:
        '''Stream marked/ and legacy markers without scanning recursively.'''
        base: Path = Path(base_dir)
        directory: Path
        for directory in (base / MARKED_DIRECTORY, base):
            try:
                scan = os.scandir(directory)
            except FileNotFoundError:
                if directory == base:
                    raise
                continue
            with scan as entries:
                entry: os.DirEntry[str]
                for entry in entries:
                    if (
                        entry.name.endswith(suffixes)
                        and entry.is_file(follow_symlinks=False)
                    ):
                        yield Path(entry.path)

    @classmethod
    def migrate_failed_markers(
        cls, base_dir: str | Path, *, apply: bool = False,
        limit: int | None = None,
    ) -> FailedMarkerMigration:
        '''Move legacy retained payloads without overwriting destinations.

        Dry-run creates no directories. Limit counts directory entries,
        so a sample is bounded even when few files are markers. Run with
        writers stopped: linking then unlinking preserves bytes/mtime and
        refuses destination collisions, but is not a writer transaction.
        '''
        if limit is not None and limit < 1:
            raise ValueError('limit must be positive')
        result: FailedMarkerMigration = FailedMarkerMigration()
        entry: os.DirEntry[str]
        with os.scandir(base_dir) as entries:
            for entry in entries:
                if limit is not None and result.scanned >= limit:
                    break
                result.scanned += 1
                if (
                    not entry.name.endswith(MARKER_SUFFIXES)
                    or not entry.is_file(follow_symlinks=False)
                ):
                    continue
                result.candidates += 1
                destination: Path = cls.storage_path(base_dir, entry.name)
                if not apply:
                    if os.path.lexists(destination):
                        result.conflicts += 1
                    continue
                destination.parent.mkdir(exist_ok=True)
                try:
                    os.link(entry.path, destination, follow_symlinks=False)
                except FileExistsError:
                    # Resume a run interrupted between link and unlink.
                    if (
                        destination.is_symlink()
                        or not os.path.samefile(entry.path, destination)
                    ):
                        result.conflicts += 1
                        continue
                except FileNotFoundError:
                    # Another process already moved/removed the source.
                    continue
                os.unlink(entry.path)
                result.moved += 1
        return result

    def was_uploaded(self, filename: str) -> bool:
        '''
        Return True if *filename* exists in the uploaded directory,
        regardless of whether a copy still lives in the base directory or
        what their relative mtimes are.

        This is the simplest "did we already ship this asset?" predicate.
        Use :meth:`is_superseded` when you also want to know whether the
        uploaded copy renders the base copy obsolete (mtime comparison).

        :param filename: Bare filename to test.
        :returns: ``True`` if ``uploaded_dir / filename`` exists.
        '''
        return (self.uploaded_dir / filename).exists()

    def is_superseded(self, filename: str) -> bool:
        '''
        Return True if *filename* in the base directory has been superseded
        by a same-or-higher-ranked variant in the uploaded directory.

        A file is considered superseded when **either** condition holds:

        1. The same filename exists in :attr:`uploaded_dir` with a
           modification time greater than or equal to the base copy's mtime.
        2. A higher-ranked prefix variant of the same content identifier
           exists in :attr:`uploaded_dir` with a modification time greater
           than or equal to the base copy's mtime.

        Equal mtimes are treated as superseded — i.e. ties go to the
        higher-ranked / uploaded variant.  Higher-ranked variants that live
        in :attr:`base_dir` (rather than ``uploaded/``) are *not* considered
        here. Files with one of the ``username_prefixes`` are never
        superseded.

        :param filename: Bare filename to test.  If it does not exist in
            :attr:`base_dir`, returns ``False``.
        :returns: ``True`` if a superseding variant was found, ``False``
            otherwise.
        '''
        try:
            info: os.stat_result = os.stat(self.base_dir / filename)
        except OSError:
            return False
        return self._superseded_since(filename, info.st_mtime_ns)

    def _superseded_since(self, filename: str, mtime_ns: int) -> bool:
        ''':meth:`is_superseded` for a base file with this mtime.'''
        if filename.startswith(self.username_prefixes):
            return False

        # Check the same-name uploaded copy first.
        try:
            if os.stat(
                self.uploaded_dir / filename,
            ).st_mtime_ns >= mtime_ns:
                return True
        except OSError:
            pass

        group, prefix, identifier = self._parse_filename(filename)
        if group is None or prefix is None or identifier is None:
            return False

        current_rank: int = self._prefix_info[prefix][1]
        for p in self.prefix_rankings[group]:
            rank: int = self._prefix_info[p][1]
            if rank <= current_rank:
                continue
            candidate: Path = (
                self.uploaded_dir
                / self._filename_for_variant(p, identifier)
            )
            try:
                if os.stat(candidate).st_mtime_ns >= mtime_ns:
                    return True
            except OSError:
                continue

        return False

    def list_base(self, prefix: str | None = None,
                  suffix: str | None = None) -> list[str]:
        '''
        Return the bare filenames of regular files inside the base directory,
        optionally filtered by *prefix* and/or *suffix*.

        :param prefix: If given, only filenames starting with this string are
            returned.
        :param suffix: If given, only filenames ending with this string are
            returned.
        :returns: List of bare filenames (no directory component).  Order is
            unspecified.
        '''
        return self._list_dir(self.base_dir, prefix, suffix)

    def list_uploaded(self, prefix: str | None = None,
                      suffix: str | None = None) -> list[str]:
        '''
        Return the bare filenames of regular files inside the uploaded
        directory, optionally filtered by *prefix* and/or *suffix*.

        :param prefix: If given, only filenames starting with this string are
            returned.
        :param suffix: If given, only filenames ending with this string are
            returned.
        :returns: List of bare filenames (no directory component).  Order is
            unspecified.
        '''
        return self._list_dir(self.uploaded_dir, prefix, suffix)

    def iter_assets(
        self, group: str, suffix: str = COMPRESSED_JSON_SUFFIX,
    ) -> Iterator[tuple[str, bool, float]]:
        '''
        Yield every asset file belonging to *group* under the base and
        uploaded directories.

        Each yielded tuple is ``(identifier, is_uploaded, mtime)``:

        * ``identifier`` — the bare content identifier with the matched
          group prefix and *suffix* stripped (e.g. for
          ``video-min-ABC.json.br`` the identifier is ``ABC``).
        * ``is_uploaded`` — ``True`` if the file lives in
          :attr:`uploaded_dir`, ``False`` if it lives in :attr:`base_dir`.
        * ``mtime`` — modification time as epoch seconds.

        Files whose name does not end with *suffix*, files belonging to a
        different group, and marker files are skipped.

        :param group: Prefix-group name (key of :attr:`prefix_rankings`).
        :param suffix: File suffix to require; defaults to ``'.json.br'``.
        :raises ValueError: If *group* is not a known prefix group.
        '''
        if group not in self.prefix_rankings:
            raise ValueError(f'Unknown asset group: {group}')

        for is_uploaded, directory in (
            (False, self.base_dir),
            (True, self.uploaded_dir),
        ):
            for entry in directory.iterdir():
                parsed = self._parse_asset_entry(entry, group, suffix)
                if parsed is None:
                    continue
                identifier, mtime = parsed
                yield identifier, is_uploaded, mtime

    def _parse_asset_entry(
        self, entry: Path, group: str, suffix: str,
    ) -> tuple[str, float] | None:
        '''
        Validate *entry* as a member of *group* with the given *suffix* and
        return ``(bare_identifier, mtime)`` if so, otherwise ``None``.
        '''
        if not entry.is_file():
            return None

        bare_video_id: str | None = self._bare_video_id(entry.name)
        if (
            group == 'video'
            and suffix == COMPRESSED_JSON_SUFFIX
            and bare_video_id is not None
            and not self.is_marker(entry.name)
            and VIDEO_ID_FILE_PREFIX in self.prefix_rankings.get(
                group, (),
            )
        ):
            try:
                mtime: float = entry.stat().st_mtime
            except OSError as exc:
                logger.warning(
                    'Could not stat entry',
                    exc=exc,
                    extra={'entry': entry},
                )
                return None
            return bare_video_id, mtime

        if not entry.name.endswith(suffix):
            return None
        parsed_group, _, identifier = self._parse_filename(entry.name)
        if parsed_group != group or identifier is None:
            return None
        try:
            mtime: float = entry.stat().st_mtime
        except OSError as exc:
            logger.warning(
                'Could not stat entry',
                exc=exc,
                extra={'entry': entry},
            )
            return None
        return identifier[: -len(suffix)], mtime

    @staticmethod
    def _list_dir(directory: Path, prefix: str | None,
                  suffix: str | None) -> list[str]:
        # os.scandir avoids per-entry Path object allocation and
        # uses the readdir d_type to answer is_file() without a
        # separate stat() call on filesystems that report it
        # (ext4, xfs). On directories with millions of files this
        # is materially cheaper in both syscalls and memory than
        # Path.iterdir() + Path.is_file().
        result: list[str] = []
        with os.scandir(directory) as it:
            for entry in it:
                name: str = entry.name
                if prefix is not None and not name.startswith(prefix):
                    continue
                if suffix is not None and not name.endswith(suffix):
                    continue
                if not entry.is_file():
                    continue
                result.append(name)
        return result

    async def read_file(self, filename: str) -> dict:
        '''
        Read an asset or retained marker, accepting legacy marker paths.

        :param filename: Bare filename to read.
        :returns: Deserialised content as a dict.
        :raises FileNotFoundError: If the file does not exist in base_dir.
        :raises brotli.error: If decompression fails.
        :raises orjson.JSONDecodeError: If the decompressed content is not
            valid JSON.
        '''
        return await self._read_path(
            self.resolve_path(self.base_dir, filename),
        )

    async def read_uploaded(self, filename: str) -> dict:
        '''
        Read a brotli-compressed JSON file from the uploaded directory.

        Symmetric with :meth:`read_file` for files that have already been
        moved into ``uploaded/`` (e.g. via :meth:`mark_uploaded`).

        :param filename: Bare filename to read (must exist in uploaded_dir).
        :returns: Deserialised content as a dict.
        :raises FileNotFoundError: If the file does not exist in
            uploaded_dir.
        :raises brotli.error: If decompression fails.
        :raises orjson.JSONDecodeError: If the decompressed content is not
            valid JSON.
        '''
        return await self._read_path(self.uploaded_dir / filename)

    @staticmethod
    async def _read_path(path: Path) -> dict:
        return await brotli_read_async(path)

    async def snapshot(
        self, filename: str, *, uploaded: bool = False,
    ) -> AssetSnapshot:
        '''
        Read a file together with its identity. Pass that identity as
        ``expected`` to the methods that move or delete the file, so
        that they leave a file alone that was written in the meantime.

        :param filename: Bare filename to read.
        :param uploaded: Read from ``uploaded/`` instead.
        :raises FileNotFoundError: If the file does not exist.
        '''
        if uploaded:
            return await asyncio.to_thread(
                read_snapshot, self.uploaded_dir / filename,
            )
        return await asyncio.to_thread(
            lambda: read_snapshot(
                self.resolve_path(self.base_dir, filename),
            ),
        )

    async def probe(self, filename: str) -> tuple[FileIdentity, bool]:
        '''
        Return the identity of *filename* in the base directory, and
        whether :meth:`is_superseded` holds for that same file.

        :raises FileNotFoundError: If the file does not exist.
        '''
        return await asyncio.to_thread(self._probe, filename)

    def _probe(self, filename: str) -> tuple[FileIdentity, bool]:
        identity: FileIdentity = FileIdentity.from_stat(
            os.stat(self.base_dir / filename),
        )
        return identity, self._superseded_since(
            filename, identity.mtime_ns,
        )

    async def write_file(
        self, filename: str, data: dict, *, create_only: bool = False,
    ) -> FileIdentity:
        '''
        Serialise *data* to JSON, compress with brotli, and write the result
        to *filename*. All recognized marker files go in marked/;
        other files go in the base directory. After writing, any file in
        the base or uploaded directory that has the same content identifier but
        a lower-ranked prefix, or the same prefix in the uploaded directory,
        is deleted if its modification time is older than the file just
        written.

        :param filename: Bare filename to write (will be created or
            overwritten).
        :param data: Dict to serialise and store.
        :param create_only: Never replace an existing file.
        :returns: The identity of the written file.
        :raises FileExistsError: If *create_only* is set and the file
            exists.
        :raises OSError: If the file cannot be written.
        '''
        return await asyncio.to_thread(
            self._write_file, filename, data, create_only,
        )

    def _write_file(
        self, filename: str, data: dict, create_only: bool,
    ) -> FileIdentity:
        identity: FileIdentity = install_asset(
            self.storage_path(self.base_dir, filename), data,
            create_only=create_only,
        )
        self._cleanup_stale_files(filename, identity.mtime_ns)
        return identity

    async def write_scrape(self, filename: str, data: dict) -> bool:
        '''
        Write a new scrape like :meth:`write_file`, unless the pending
        or uploaded file of that name is a newer scrape.

        :param data: The record, with a valid ``scraped_timestamp``.
        :returns: ``False`` if a newer scrape was kept.
        :raises OSError: If the file cannot be written.
        '''
        return await asyncio.to_thread(self._write_scrape, filename, data)

    def _write_scrape(self, filename: str, data: dict) -> bool:
        identity: FileIdentity | None = install_scrape(
            self.storage_path(self.base_dir, filename), data,
        )
        if identity is None:
            logger.debug(
                'Kept a newer scrape',
                extra={'asset_filename': filename},
            )
            return False
        self._cleanup_stale_files(filename, identity.mtime_ns)
        return True

    async def update_file(
        self, filename: str,
        merge: Callable[[dict | None, dict | None], dict],
    ) -> FileIdentity:
        '''
        Replace *filename* with ``merge(pending, uploaded)``, without
        losing a concurrent update, and clean up like
        :meth:`write_file`.

        :param merge: Gets the content of the file in the base directory
            and in ``uploaded/``, each ``None`` if it is missing,
            unreadable or not a JSON object. Runs in a worker thread
            while the file is locked, so it must not touch other files.
        :returns: The identity of the written file.
        '''
        return await asyncio.to_thread(self._update_file, filename, merge)

    def _update_file(
        self, filename: str,
        merge: Callable[[dict | None, dict | None], dict],
    ) -> FileIdentity:
        def merge_objects(pending: Any, uploaded: Any) -> dict:
            return merge(
                pending if isinstance(pending, dict) else None,
                uploaded if isinstance(uploaded, dict) else None,
            )

        identity: FileIdentity = update_asset(
            self.storage_path(self.base_dir, filename), merge_objects,
        )
        self._cleanup_stale_files(filename, identity.mtime_ns)
        return identity

    def _cleanup_stale_files(self, filename: str, mtime_ns: int) -> None:
        '''
        After writing *filename* to the base directory, remove any file in
        either the base or uploaded directory whose modification time is older
        than the file just written and whose priority is lower than or equal to
        that of *filename*.

        Equal-priority means the same prefix (same filename) in the uploaded
        directory.  Lower-priority means a lower-ranked prefix within the same
        content-type group for the same identifier.

        :param mtime_ns: The mtime of the file just written. The caller
            no longer holds its lock.
        '''
        if (
            # Marker files have the lowest priority and must never
            # trigger deletion of other files.
            self.is_marker(filename)
            or filename.startswith(self.username_prefixes)
        ):
            return
        written_path: Path = self.base_dir / filename
        group, prefix, identifier = self._parse_filename(filename)

        if group is None or identifier is None:
            # No known prefix group — only handle the equal-priority copy in
            # the uploaded directory (same filename, different location).
            self._delete_if_older(self.uploaded_dir / filename, mtime_ns)
            return

        current_rank: int = self._prefix_info[prefix][1]

        for p in self.prefix_rankings[group]:
            rank: int = self._prefix_info[p][1]
            candidate_name: str = self._filename_for_variant(
                p, identifier,
            )
            for directory in (self.base_dir, self.uploaded_dir):
                candidate: Path = directory / candidate_name
                if candidate == written_path:
                    continue
                if rank < current_rank or (
                    rank == current_rank and directory == self.uploaded_dir
                ):
                    self._delete_if_older(candidate, mtime_ns)

    @staticmethod
    def _delete_if_older(path: Path, reference_ns: int) -> None:
        '''Delete *path* if it exists and its mtime is older than
        *reference_ns*.'''
        try:
            # Most candidates do not exist: look before locking.
            if os.stat(path).st_mtime_ns >= reference_ns:
                return
            with asset_lock(path):
                if os.stat(path).st_mtime_ns >= reference_ns:
                    return
                os.remove(path)
        except FileNotFoundError:
            return
        except OSError as exc:
            logger.warning(
                'Failed to delete stale file',
                exc=exc,
                extra={'path': path},
            )
            return
        logger.debug('Deleted stale file', extra={'path': path})

    # ------------------------------------------------------------------
    # Status / lifecycle helpers
    # ------------------------------------------------------------------

    async def delete(
        self, filename: str, fail_ok: bool = True, *,
        expected: FileIdentity | None = None,
    ) -> None:
        '''
        Delete an asset or retained marker, accepting legacy marker paths.

        :param filename: Bare filename (no directory component) inside
            ``base_dir`` to remove.
        :param fail_ok: When ``True`` (the default), any ``OSError`` raised
            by the underlying ``unlink`` is propagated to the caller.  When
            ``False``, any ``OSError`` (including the file not existing,
            permission errors, etc.) is caught and logged at warning level
            and the call returns normally.
        :param expected: Only delete this file.
        :raises FileReplacedError: If another file is there, whatever
            *fail_ok* is.
        :raises OSError: If the underlying ``unlink`` fails and *fail_ok* is
            ``True``.
        '''
        await asyncio.to_thread(
            lambda: self._delete_path(
                self.resolve_path(self.base_dir, filename), fail_ok,
                expected,
            ),
        )

    async def delete_uploaded(self, filename: str,
                              fail_ok: bool = True) -> None:
        '''
        Delete *filename* from the uploaded directory.

        Symmetric with :meth:`delete` for files that live in ``uploaded/``.

        :param filename: Bare filename (no directory component) inside
            ``uploaded_dir`` to remove.
        :param fail_ok: When ``True`` (the default), any ``OSError`` raised
            by the underlying ``unlink`` is propagated to the caller.  When
            ``False``, any ``OSError`` is caught, logged at warning level,
            and the call returns normally.
        :raises OSError: If the underlying ``unlink`` fails and *fail_ok* is
            ``True``.
        '''
        await asyncio.to_thread(
            self._delete_path, self.uploaded_dir / filename, fail_ok,
        )

    @staticmethod
    def _delete_path(
        path: Path, fail_ok: bool, expected: FileIdentity | None = None,
    ) -> None:
        try:
            with asset_lock(path):
                check_identity(path, expected)
                os.remove(path)
            logger.debug('Deleted path', extra={'path': path})
        except FileReplacedError:
            raise
        except OSError as exc:
            if fail_ok:
                raise
            logger.warning(
                'Failed to delete path; ignoring',
                exc=exc,
                extra={
                    'path': path,
                    'exc_type': type(exc).__name__,
                },
            )

    def _discard_uploaded(self, src: Path) -> None:
        '''
        Delete the uploaded file *src* (``delete_after_upload`` mode).
        A file that is already gone is success: the upload succeeded
        and another process, or an earlier attempt, removed it.
        '''
        try:
            os.remove(src)
        except FileNotFoundError:
            logger.debug(
                'Uploaded file already deleted; treating as success',
                extra={'src': str(src)},
            )
            return
        logger.debug(
            'Deleted uploaded file', extra={'src': str(src)},
        )

    async def mark_uploaded(
        self, filename: str, *, expected: FileIdentity | None = None,
    ) -> Path | None:
        '''
        Move *filename* from the base directory into the uploaded
        directory, or delete it when the manager was created with
        ``delete_after_upload=True``. Idempotent: if the source is
        already absent and the destination exists (e.g. a concurrent
        uploader already marked it), the call returns the destination
        silently instead of raising. With *expected*, that destination
        must be the expected file. This benign-race case happens in
        production where two YouTube scrapers share one data
        directory — the live-scrape process and the upload-only
        process — and one of them wins the race to mark a file
        uploaded.

        :param filename: Bare filename (no directory component) inside
            ``base_dir`` to move.
        :param expected: Only move or delete this file.
        :returns: The new path inside the uploaded directory, or
            ``None`` when the file was deleted instead of moved.
        :raises FileReplacedError: If another file is there; it is left
            alone.
        :raises OSError: For any rename failure other than the
            already-marked race described above, or a failure to
            delete the file.
        '''
        return await asyncio.to_thread(
            self._mark_uploaded, filename, expected,
        )

    def _mark_uploaded(
        self, filename: str, expected: FileIdentity | None,
    ) -> Path | None:
        src: Path = self.base_dir / filename
        dst: Path = self.uploaded_dir / filename
        with asset_lock(src):
            try:
                check_identity(src, expected)
                if self.delete_after_upload:
                    os.remove(src)
                else:
                    os.rename(src, dst)
            except FileNotFoundError:
                if (
                    not self.delete_after_upload
                    and not self._is_file(dst, expected)
                ):
                    raise
                logger.debug(
                    'Source already moved or deleted by another '
                    'process; treating as success',
                    extra={'src': str(src), 'dst': str(dst)},
                )
            if self.delete_after_upload:
                return None
            os.chmod(dst, WORLD_READABLE_FILE_MODE)
        logger.debug(
            'Marked src as uploaded',
            extra={'src': src, 'dst': dst},
        )
        return dst

    @staticmethod
    def _is_file(path: Path, expected: FileIdentity | None) -> bool:
        '''Whether *path* exists and, if given, is *expected*.'''
        try:
            identity: FileIdentity = FileIdentity.from_stat(os.stat(path))
        except FileNotFoundError:
            return False
        return expected is None or identity == expected

    async def mark_rejected(
        self, filename: str, reason: str, error_class: str,
        job_id: str, *, expected: FileIdentity | None = None,
    ) -> Path | None:
        '''
        Write ``<filename>.reason.json`` in ``rejected/`` and move
        *filename* from the base directory to beside it.

        A rejected record was never accepted by the server, so the file
        is always moved, also when the manager deletes uploaded files.
        Its mtime is reset to the rejection time, which is what
        :meth:`purge_rejected` counts from: the source file may have
        been scraped days before it was rejected.

        Idempotent against the other uploader process on the same
        directory: when the source is already gone and the destination
        exists, that destination is returned instead of raising. With
        *expected*, a missing source changes nothing.

        :param filename: Bare filename inside ``base_dir``.
        :param reason: The server's failure detail, for the operator.
        :param error_class: The server's bounded failure class.
        :param job_id: The bulk job the rejection came from.
        :param expected: Only reject this file.
        :returns: The path inside ``rejected/``, or None if neither the
            source nor a destination file exists, or if the source is
            missing and *expected* is given.
        :raises FileReplacedError: If another file is there; it is left
            alone.
        :raises OSError: For any rename failure other than the race
            described above.
        '''
        return await asyncio.to_thread(
            self._mark_rejected, filename, reason, error_class, job_id,
            expected,
        )

    def _mark_rejected(
        self, filename: str, reason: str, error_class: str,
        job_id: str, expected: FileIdentity | None,
    ) -> Path | None:
        src: Path = self.base_dir / filename
        dst: Path = self.rejected_dir / filename
        now: float = time.time()
        with asset_lock(src):
            if not src.exists():
                if expected is not None or not dst.exists():
                    return None
                logger.debug(
                    'Source already rejected by another process; '
                    'treating as success',
                    extra={'src': str(src), 'dst': str(dst)},
                )
                os.utime(dst, (now, now))
                return dst
            check_identity(src, expected)
            # Reason first: after a crash in between, the asset is still
            # pending and the next rejection overwrites the reason.
            self._write_rejection_reason(
                dst, reason, error_class, job_id, now,
            )
            os.rename(src, dst)
            os.chmod(dst, WORLD_READABLE_FILE_MODE)
            os.utime(dst, (now, now))
        logger.warning(
            'Rejected asset file',
            extra={
                'src': str(src), 'dst': str(dst),
                'reason': reason, 'error_class': error_class,
                'job_id': job_id,
            },
        )
        return dst

    @staticmethod
    def _write_rejection_reason(
        dst: Path, reason: str, error_class: str,
        job_id: str, now: float,
    ) -> None:
        '''Write the audit trail next to a rejected file.'''
        reason_path: Path = dst.with_name(f'{dst.name}{_REASON_SUFFIX}')
        payload: dict[str, str] = {
            'reason': reason,
            'error_class': error_class,
            'job_id': job_id,
            'rejected_at': datetime.fromtimestamp(now, UTC).isoformat(),
        }
        reason_path.write_bytes(orjson.dumps(payload))
        os.chmod(reason_path, WORLD_READABLE_FILE_MODE)

    def purge_rejected(self, max_age_seconds: float, now: float) -> int:
        '''
        Delete rejected files, and their reason files, once they are
        older than *max_age_seconds*. Streamed with ``os.scandir`` so a
        backlog after a failure storm does not build a list in memory.
        Blocks; call it from a worker thread.

        :param max_age_seconds: Retention, counted from the rejection.
        :param now: Current epoch seconds; injected for tests.
        :returns: The number of asset files removed.
        '''
        removed: int = 0
        try:
            scan = os.scandir(self.rejected_dir)
        except FileNotFoundError:
            return 0
        with scan as entries:
            for entry in entries:
                if not entry.is_file():
                    continue
                if entry.name.endswith(_REASON_SUFFIX):
                    continue
                try:
                    if now - entry.stat().st_mtime < max_age_seconds:
                        continue
                    if self._purge_one(
                        Path(entry.path), max_age_seconds, now,
                    ):
                        removed += 1
                except FileNotFoundError:
                    continue
                except OSError as exc:
                    logger.warning(
                        'Failed to purge rejected file',
                        exc=exc, extra={'path': entry.path},
                    )
        return removed

    @staticmethod
    def _purge_one(
        path: Path, max_age_seconds: float, now: float,
    ) -> bool:
        '''Delete one rejected file, unless it was rejected anew.'''
        with asset_lock(path):
            if now - os.stat(path).st_mtime < max_age_seconds:
                return False
            os.remove(path)
            path.with_name(f'{path.name}{_REASON_SUFFIX}').unlink(
                missing_ok=True,
            )
        return True

    async def mark_unavailable(
        self, filename: str, *, expected: FileIdentity | None = None,
    ) -> str:
        '''
        Move *filename* into marked/ with ``.unavailable`` appended
        so future runs can recognize it as a permanently unavailable item
        (e.g. a YouTube video that has been removed, made private, or is
        otherwise no longer accessible upstream).

        :param filename: Bare filename inside ``base_dir`` to mark.
        :param expected: Only mark this file.
        :returns: The new filename (``{filename}.unavailable``).
        :raises FileReplacedError: If another file is there; it is left
            alone.
        :raises OSError: If the rename fails.
        '''
        return await asyncio.to_thread(
            self._rename_with_suffix, filename, '.unavailable', expected,
        )

    async def mark_invalid(
        self, filename: str, *, expected: FileIdentity | None = None,
    ) -> str:
        '''
        Move *filename* into marked/ with ``.invalid`` appended, so
        future runs recognise it as a previously
        scraped record that failed client-side schema validation.

        Used by the YouTube scrapers when a record fails
        :meth:`scrape_exchange.schema_validator\
.SchemaValidator.validate`.
        The on-disk bytes are preserved so an operator can inspect
        the offending payload before deleting the marker.

        :param filename: Bare filename inside ``base_dir`` to mark.
        :param expected: Only mark this file.
        :returns: The new filename (``{filename}.invalid``).
        :raises FileReplacedError: If another file is there; it is left
            alone.
        :raises OSError: If the rename fails.
        '''
        return await asyncio.to_thread(
            self._rename_with_suffix, filename, '.invalid', expected,
        )

    def _rename_with_suffix(
        self, filename: str, suffix: str,
        expected: FileIdentity | None,
    ) -> str:
        new_name: str = f'{filename}{suffix}'
        src: Path = self.base_dir / filename
        dst: Path = self.storage_path(self.base_dir, new_name)
        with asset_lock(src):
            check_identity(src, expected)
            os.rename(src, dst)
            os.chmod(dst, WORLD_READABLE_FILE_MODE)
        logger.debug(
            'Renamed file',
            extra={'src': src, 'dst': dst},
        )
        return new_name

    async def mark_not_found(self, name: str,
                             content: str | None = None) -> Path:
        '''
        Create a ``{name}.not_found`` marker file in marked/.

        Used by scrapers to record that a content item could not be located
        upstream so future runs can skip it without re-attempting.

        :param name: Bare prefix+identifier (e.g. ``channel-FOO``).  The
            ``.not_found`` suffix is appended automatically.
        :param content: Optional text content to write into the marker file;
            when omitted, an empty file is created.
        :returns: The path of the marker file.
        '''
        return await self._touch_marker(f'{name}.not_found', content)

    async def mark_unresolved(self, name: str,
                              content: str | None = None) -> Path:
        '''
        Create a ``{name}.unresolved`` marker file in marked/.

        Used by scrapers to record that an identifier (e.g. a YouTube channel
        ID) could not be resolved to a usable handle so future runs can skip
        it without re-attempting.

        :param name: Bare prefix+identifier (e.g. ``channel-UCxyz``).  The
            ``.unresolved`` suffix is appended automatically.
        :param content: Optional text content to write into the marker file;
            when omitted, an empty file is created.
        :returns: The path of the marker file.
        '''
        return await self._touch_marker(f'{name}.unresolved', content)

    def marker_path(self, name: str, suffix: str) -> Path:
        '''
        Return the path where a marker file for *name* with *suffix*
        lives, including legacy markers. Does **not** create the file;
        callers who want to touch it should use :meth:`mark_not_found` or
        :meth:`mark_unresolved`.

        :param name: Bare prefix+identifier (e.g. ``channel-UCxyz``).
        :param suffix: Marker suffix including the leading dot (e.g.
            ``.unresolved``).
        :raises ValueError: If *suffix* is not a recognized marker suffix.
        :returns: The path the marker file would have on disk.
        '''
        filename: str = f'{name}{suffix}'
        if not self.is_marker(filename):
            raise ValueError(
                f'{suffix!r} is not a recognized marker suffix '
                f'(must be one of {MARKER_SUFFIXES})'
            )
        return self.resolve_path(self.base_dir, filename)

    async def _touch_marker(self, marker_filename: str,
                            content: str | None) -> Path:
        '''
        Create a marker file in marked/. Marker files are subject
        to the rules described in :data:`MARKER_SUFFIXES`: writing them never
        triggers cleanup of other files.

        :raises ValueError: If *marker_filename* does not end with a
            recognized marker suffix.
        '''
        if not self.is_marker(marker_filename):
            raise ValueError(
                f'{marker_filename!r} is not a marker filename '
                f'(must end with one of {MARKER_SUFFIXES})'
            )
        path: Path = self.storage_path(self.base_dir, marker_filename)
        with open(path, 'w') as f:
            if content is not None:
                f.write(content)
        os.chmod(path, WORLD_READABLE_FILE_MODE)
        logger.debug('Touched marker file', extra={'path': path})
        return path
