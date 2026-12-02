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
