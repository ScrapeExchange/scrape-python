# Retained upload markers

New `.low_subs` and `.invalid` files live in `marked/` under each asset
directory. Their filenames, contents and retention are unchanged.
Other marker suffixes keep their existing locations. Upload scans remain
nonrecursive, so they skip `marked/`.

File-manager reads and marker lookups accept both the new location and
legacy base-directory files. Low-subscriber video rechecks scan both
locations and retain the existing SQLite index keys across migration.
The invalid-video cleanup tool also accepts both locations.

The uploader retains partial-batch candidates and only restarts an ended
candidate scan when directory entries change or in-flight files become
available again. Full batches still bypass the partial-batch interval.

## Moving existing markers

Run the command with the permissions used by the scraper writers. It
streams directory entries without building a list of millions of paths.
Start with a bounded dry-run:

```sh
uv run python -m tools.migrate_failed_markers \
  --directories /path/to/channels --directories /path/to/videos \
  --limit 100000
```

Omit `--limit` for a complete dry-run. No files or directories are created
without `--apply`. Review the candidate and conflict counts.

Deploy the updated writers, then stop the writers and any recheck or
cleanup jobs using these directories before applying the migration:

```sh
uv run python -m tools.migrate_failed_markers \
  --directories /path/to/channels --directories /path/to/videos --apply
```

The migration preserves bytes, permissions and modification timestamps.
It uses hard links followed by source removal within the same filesystem.
An existing destination is never overwritten; conflicts retain both files
and produce a nonzero exit status. An interrupted link/removal can be
resumed by rerunning the command. Do not remove and rebuild an entire
asset directory while other processes use it.

Restart the writers and uploader after migration. Production writes and
service interruptions require explicit approval under this repo's rules.
Check uploader CPU, successful uploads and pending file counts afterwards;
the CPU improvement has not yet been measured in production.
