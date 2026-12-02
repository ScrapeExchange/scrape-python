# YouTube video publication cutoff

The Pydantic setting `video_publish_cutoff` defaults to 1970-01-01. Set
`YOUTUBE_VIDEO_PUBLISH_CUTOFF=YYYY-MM-DD` in the environment. The RSS and
video scraper CLIs also accept `--video-publish-cutoff YYYY-MM-DD`.
Configure the same value on the RSS scraper, video scraper and uploader.

Videos with a known YouTube publish time before that date at 00:00 UTC
are excluded from scraping, local asset storage and API uploads. Videos
published at the boundary remain eligible. The policy compares publish
time, not upload time; unknown publication dates remain eligible until a
date can be determined.

Changing the setting does not automatically requeue existing `too_old`
records. To reconsider them after moving the cutoff earlier, explicitly
unmark or force-enqueue the affected IDs.

Known old RSS publish dates are rejected before video existence checks or
enqueueing. Otherwise PLAYER is checked before NEXT, transcript and yt-dlp.
The scraper also checks the completed model before enrichment or writing.
An old video is recorded as terminal `too_old`, without a local marker
file or success/failure retry. Ordinary enqueue cannot revive the record.
An operator-forced scrape still obeys the publication cutoff.

Redis queues retain `youtube:video:too_old` tombstones. Backlog-server
queues retain `too_old` in their own durable state and also write a
compact record to the same hash in scraper Redis/Dragonfly. Both writes
must succeed before the worker considers the exclusion recorded.

The uploader checks old files already in its local backlog before handle
resolution or POST. Already-uploaded files keep their uploaded status.
For other old files it records `too_old`, then deletes the source file.
A queue outage or delete failure leaves that file unsent for retry; it
is not renamed `.invalid`. A non-default cutoff requires `REDIS_DSN` for
YouTube video uploads and fails at setup if it is missing. If an old file
is encountered without a queue even under the default cutoff, the uploader
stops with a configuration error rather than repeatedly deferring it.
Existing remote API assets are not deleted by this change.

RSS continues processing other videos when one old-video tombstone cannot
be recorded, then reports that the channel needs retrying. It never queues
the old video as a fallback.

Both queue backends write new age-policy tombstones as `{'ts': ...}`.
Legacy diagnostic records may carry extra fields until retention compacts
them. Publication dates are policy inputs, not permanent audit fields.
Redis and backlog-server writes are not atomic: a Redis tombstone can
survive a failed backlog write. Callers retry both idempotent writes and
never delete the source file until both succeeded. They do not roll back
a Redis row that another producer may have successfully recorded.

When PLAYER lacks a publish date, an explicit yt-dlp release date can fill
it. Upload time is not substituted: an unknown publication timestamp may
be uploaded as null, even when the upload date is known.

## Deploy order

Upgrade backlog-server before the video scraper and uploader. Its new
`too_old` state uses the existing spare state value 6. Snapshot format 3
adds a seventh counter while preserving the 128-byte header. The reader
accepts existing version-1 and version-2 files. Old binaries cannot read
new version-3 snapshots; rollback needs the previous snapshot and binary.
All production writes and service interruptions need approval.

Watch queue counts for `too_old`, `video_queue_outcomes_total` with
`outcome="too_old"`, upload throughput and local pending-file counts.
The uploader also exposes `youtube_upload_age_outcomes_total` labelled
`outcome="discarded"`, `"deferred"` or `"configuration_error"`.
