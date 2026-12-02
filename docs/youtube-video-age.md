# YouTube video publication cutoff

The Pydantic setting `video_publish_cutoff` defaults to 2022-01-01. Set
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
resolution or POST. It records `too_old`, then deletes the source file.
A queue outage leaves that file unsent for retry; it is not renamed
`.invalid`. Existing remote API assets are not deleted by this change.

## Deploy order

Upgrade backlog-server before the video scraper and uploader. Its new
`too_old` state uses the existing spare state value 6. Snapshot format 3
adds a seventh counter while preserving the 128-byte header. The reader
accepts existing version-1 and version-2 files. Old binaries cannot read
new version-3 snapshots; rollback needs the previous snapshot and binary.
All production writes and service interruptions need approval.

Watch queue counts for `too_old`, `video_queue_outcomes_total` with
`outcome="too_old"`, upload throughput and local pending-file counts.
