# Local marker files

All recognized local marker suffixes use `marked/`: `.low_subs`,
`.invalid`, `.unknown_channel`, `.failed`, `.not_found`, `.unresolved`
and `.unavailable`. Filenames, payloads and retention are preserved.

File-manager reads and marker lookups accept legacy files in the base
directory too. Creator-queue snapshots and sentinel ingestion stream both
locations. Priority inputs that fail also move into their own `marked/`
subdirectory, so normal directory scans do not revisit them.

`AssetFileManagement.migrate_failed_markers` migrates every recognized
marker suffix. It defaults to dry-run, supports a bounded entry sample,
preserves timestamps and refuses destination collisions. Stop writers
before applying a migration; production file moves require approval.

## Lock files

Scrapers, uploaders and maintenance tools lock an asset while they check
and then replace, move or delete it. The lock files are in `.locks/` in
each data directory. They are empty and are reused, so their number is
bounded and they need no cleanup. Their access rights follow those of the
data directory. Do not delete `.locks/` while scrapers or uploaders run:
a process that holds a lock in a deleted file no longer keeps the others
out. The locks need a filesystem that supports `flock` between all
processes that use the directory. The tools log a warning when the
filesystem may not.

`tools/remove_remote_scraped_asset_dupes.py` does not take these locks.
Do not run it while scrapers or uploaders use the same directories.
