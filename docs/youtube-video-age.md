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
records. After lowering the cutoff on the RSS scraper, video scraper
and uploader, run

```
yt_video_queue requeue-too-old --dry-run --from-year YYYY
```

first to see the per-year counts, then the same command without
`--dry-run` to return the affected videos to the main scrape queue.
Add `--include-unknown` for records without a stored publication year.
Run it with the same cutoff in its environment (or pass
`--video-publish-cutoff`): it prints the cutoff it used and, without
`--dry-run`, refuses a `--from-year` before that cutoff's year and
`--include-unknown` with the default 1970-01-01 cutoff. Ctrl-C stops
after the page in flight and prints the `--cursor` value to resume
from; the command waits while backlog-server's compaction delta is
above `--max-delta`.

Known old RSS publish dates are rejected before video existence checks or
enqueueing. Otherwise PLAYER is checked before NEXT, transcript and yt-dlp.
The scraper also checks the completed model before enrichment or writing.
An old video is recorded as terminal `too_old`, without a local marker
file or success/failure retry. Ordinary enqueue cannot revive the record.
An operator-forced scrape still obeys the publication cutoff.

Redis queues retain `youtube:video:too_old` hash tombstones.
Backlog-server queues keep `too_old` and its publication year in their
own durable state and write no Dragonfly record. `VideoQueueRetention`
covers the hash for the Redis backend only.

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

Backlog-server is the authority for backlog queues. For a `too_old`
record it stores the UTC publication year in the meta byte's spare
bits: five bits, `code = (byte >> 3) ^ 22`, code 0 means unknown, and
code 1..31 is year 2004 + code (2005..2035). A year before 2005 is
stored as 2005 and a year after 2035 as unknown. Scrapers send the
year with `BACKLOG.MARK`; the Redis backend keeps its `{'ts': ...}`
tombstone. Legacy records need no migration: `0xB6` (every backlog
`too_old` issued so far) decodes as unknown, an old manual `0x06`
record decodes as 2026, and an imported `too_old` row with another
reason decodes as a reason-derived year such as 2012 for `0xF6`. The
pre-deploy histogram shows these buckets, so they are known before any
scraper sends years.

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

For the too-old publication year:

1. Before any scraper sends years, run the histogram on the new
   server: `yt_video_queue requeue-too-old --dry-run
   --include-unknown --from-year 0`. Record the per-year counts.
   `unknown` is the `0xB6` population; the other buckets are legacy
   `0x06` and imported records.
2. Deploy backlog-server. After the first compaction, check that the
   terminal sidecar shrank (base disk bytes and resident memory).
3. Deploy the RSS scraper, video scraper and uploader. Verify that the
   per-year counts grow and `unknown` does not.
4. After approval, `UNLINK youtube:video:too_old` in Dragonfly
   (~6.2 GB).

Rollback in the opposite order: old scrapers first (they send no
`YEAR`), then the old backlog-server. Rolling back only the server
makes every `MARK` with `YEAR` fail, so `too_old` decisions are never
stored and videos are retried. An old server stores `too_old`
timestamps again until the next deploy.

Moving the cutoff: lower `YOUTUBE_VIDEO_PUBLISH_CUTOFF` on all three
tools and restart them, then run `requeue-too-old` with the same
cutoff in its environment (`--dry-run` first, then the real run). A
large run (~76M requeues, e.g. with `--include-unknown`) writes ~76M
WAL records (~1.5 GB) and ~0.6 GB of main lane. With `--max-delta
8000000` the delta stays near the compaction threshold; each
compaction rewrites the 3.27B-entry base (~15 min at the default
pacing), so roughly eight compactions make the run take hours. Raising
`BACKLOG_COMPACTION_DELTA_ENTRIES` for the run is the alternative,
accepting a larger delta (~17 B/entry in memory). Each requeued video
costs at least one PLAYER call; eligible ones become full scrapes and
uploads and drain behind the existing main lane, while RSS work keeps
the priority lane.

Watch queue counts for `too_old`, `video_queue_outcomes_total` with
`outcome="too_old"`, upload throughput and local pending-file counts.
The uploader also exposes `youtube_upload_age_outcomes_total` labelled
`outcome="discarded"`, `"deferred"` or `"configuration_error"`.
