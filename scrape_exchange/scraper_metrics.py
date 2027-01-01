'''
Shared Prometheus metric declarations for the YouTube scraping tools.

All three tools (video, channel, RSS) register counters and gauges
with the same metric names. Declaring them here — once — avoids
``ValueError: Duplicated timeseries in CollectorRegistry`` when more
than one tool module is imported in the same Python process (e.g.
during test runs).

Tools import the metric objects from here rather than constructing
their own. The underlying :class:`~prometheus_client.Counter` /
:class:`~prometheus_client.Gauge` /
:class:`~prometheus_client.Histogram` instances are the same for all
importers within a process.

Label superset rules
--------------------
Each metric's label list must cover the union of every label any tool
will pass at call time. Labels unused by a particular tool should be
passed as ``'none'``.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

from prometheus_client import Counter, Gauge, Histogram

from scrape_exchange.wait_tracking import ScrapeTimer
from scrape_exchange.worker_id import get_worker_id

METRIC_CHANNEL_ABOUT_FAILURES: Counter = Counter(
    'youtube_channel_about_failures_total',
    'Channel about-page failure events: missing_renderer when parsing '
    'finds no renderer, scrape_failed when the about-page attempt fails. '
    'A missing renderer can produce both events during one scrape.',
    ['reason'],
)

METRIC_CHANNEL_COUNTRY_FAILURES: Counter = Counter(
    'youtube_channel_country_failures_total',
    'Failed API channel country lookups after client retries. '
    'Metadata 404 responses and channels without country are not failures.',
    ['stage', 'reason'],
)

# ---------------------------------------------------------------------------
# scrapes_completed_total
#   Incremented once per successfully scraped entity (video, channel,
#   rss_feed). Label superset covers all three tools.
#   Labels not applicable to a particular tool should be passed as 'none'.
#   channel_status is new/existing/unknown for channel scrapes and none
#   for every other entity type.
# ---------------------------------------------------------------------------
METRIC_SCRAPES_COMPLETED: Counter = Counter(
    'scrapes_completed_total',
    'Number of entities successfully scraped, labelled by scraper, '
    'entity type, api (ytdlp/html/rss/innertube), proxy IP, '
    'proxy file, and channel status. The proxy_network label was '
    'dropped to reduce series cardinality; recover the per-network '
    'view by joining proxy_file (which is 1:1 with network in '
    'production).',
    [
        'platform', 'scraper', 'entity', 'api',
        'worker_id', 'proxy_ip', 'proxy_port', 'proxy_file',
        'channel_status',
    ],
)

# ---------------------------------------------------------------------------
# scrape_failures_total
#   Incremented on each failed scrape attempt. Label superset covers all
#   three tools.
# ---------------------------------------------------------------------------
METRIC_SCRAPE_FAILURES: Counter = Counter(
    'scrape_failures_total',
    'Number of failed scrape attempts, labelled by scraper, entity '
    'type, api, proxy, failure reason, and proxy file. The '
    'proxy_network label was dropped to reduce series cardinality.',
    [
        'platform', 'scraper', 'entity', 'api',
        'reason', 'worker_id', 'proxy_ip', 'proxy_port',
        'proxy_file',
    ],
)

# ---------------------------------------------------------------------------
# uploads_enqueued_total
#   Incremented each time an entity is successfully enqueued for
#   background upload.
# ---------------------------------------------------------------------------
METRIC_UPLOADS_ENQUEUED: Counter = Counter(
    'uploads_enqueued_total',
    'Number of entities successfully enqueued for background upload. '
    'Actual delivery is tracked by uploads_completed_total.',
    ['platform', 'scraper', 'entity', 'mode', 'worker_id'],
)

# ---------------------------------------------------------------------------
# uploads_skipped_total
#   Incremented when an upload step is skipped (entity already uploaded,
#   file superseded, has sufficient formats, etc.).
# ---------------------------------------------------------------------------
METRIC_UPLOADS_SKIPPED: Counter = Counter(
    'uploads_skipped_total',
    'Number of upload attempts skipped, labelled by the skip reason '
    '(already_uploaded, has_formats, superseded, …).',
    ['platform', 'scraper', 'entity', 'reason', 'worker_id'],
)

# ---------------------------------------------------------------------------
# uploaded_video_ids_lookups_total / uploaded_video_ids_adds_total
#   Redis-backed uploaded-video-ID SET activity.
# ---------------------------------------------------------------------------
METRIC_UPLOADED_LOOKUPS: Counter = Counter(
    'uploaded_video_ids_lookups_total',
    'Lookups against the Redis uploaded-video-ids set.',
    ['outcome'],
)

METRIC_UPLOADED_ADDS: Counter = Counter(
    'uploaded_video_ids_adds_total',
    'Adds to the Redis uploaded-video-ids set.',
    ['outcome'],
)

# ---------------------------------------------------------------------------
# backlog_uploaded_api_fallback_total
#   Upload-state answers the backlog server could not give and the
#   migration fallback asked scrape.exchange for: uploaded (on the
#   exchange), not_uploaded (404) or error (the lookup failed; the
#   caller treats the ID as not uploaded, which costs a duplicate
#   upload at worst).
# ---------------------------------------------------------------------------
METRIC_BACKLOG_UPLOADED_API_FALLBACK: Counter = Counter(
    'backlog_uploaded_api_fallback_total',
    'Upload-state lookups answered by the scrape.exchange API.',
    ['outcome'],
)

# ---------------------------------------------------------------------------
# backlog_priority_unsupported_total
#   Priority operations an old backlog server answered by treating the
#   PRIORITY keyword as an unparseable ID. The client strips the leading
#   -1 and still applies the real IDs' results, so the work is not lost;
#   the counter measures how long the upgrade takes.
# ---------------------------------------------------------------------------
METRIC_BACKLOG_PRIORITY_UNSUPPORTED: Counter = Counter(
    'backlog_priority_unsupported_total',
    'Priority commands answered by a backlog server without PRIORITY.',
)

# ---------------------------------------------------------------------------
# video_upcoming_deferred / video_upcoming_released_total /
# video_upcoming_claim_lag_seconds
#   The delayed set of upcoming premieres and live streams in Dragonfly:
#   how many wait, what each release pass did with the due ones, and how
#   far past its due time the oldest one is. They live here, not in the
#   video scraper tool, because the release loop in
#   scrape_exchange/youtube/upcoming.py updates them.
# ---------------------------------------------------------------------------
METRIC_VIDEO_UPCOMING_DEFERRED: Gauge = Gauge(
    'video_upcoming_deferred',
    'Upcoming videos waiting in the delayed set.',
)
METRIC_VIDEO_UPCOMING_RELEASED: Counter = Counter(
    'video_upcoming_released_total',
    'Outcomes of the upcoming release loop, by result.',
    ['result'],
)
METRIC_VIDEO_UPCOMING_CLAIM_LAG: Gauge = Gauge(
    'video_upcoming_claim_lag_seconds',
    'Seconds the oldest due upcoming video is past its due time.',
)

# ---------------------------------------------------------------------------
# bulk_upload_duplicates_total
#   Records the bulk API reported as duplicates: scrape.exchange already
#   had them. It is the signal that the uploader sent a video the
#   exchange already stored, and the guard on the migration.
# ---------------------------------------------------------------------------
METRIC_BULK_UPLOAD_DUPLICATES: Counter = Counter(
    'bulk_upload_duplicates_total',
    'Bulk upload records scrape.exchange already had.',
    ['platform', 'entity'],
)

# ---------------------------------------------------------------------------
# backlog_upload_state_errors_total
#   Upload-state calls that failed: 'lookup' on a check that failed open
#   (the file is uploaded anyway), 'mark' on a failed record of an
#   accepted upload (the file is moved anyway). See design 5.5.
# ---------------------------------------------------------------------------
METRIC_BACKLOG_UPLOAD_STATE_ERRORS: Counter = Counter(
    'backlog_upload_state_errors_total',
    'Failed upload-state lookups and marks in the uploader.',
    ['op'],
)

# ---------------------------------------------------------------------------
# scrape_queue_size
#   Current number of items pending in the scrape queue. Use state='none'
#   for scrapers that do not partition their queue by tier/state.
#
#   ``worker_id`` is present so per-process and shared-state callers can
#   coexist without double-counting:
#
#   - Per-process callers (e.g. yt_video_scrape: asyncio.Queue per worker)
#     pass ``worker_id=get_worker_id()``. Each worker writes its own series;
#     ``sum by (entity, state)`` gives the correct fleet total.
#
#   - Shared-state callers (e.g. scrape_upload: directory listing,
#     yt_rss_scrape: Redis-backed tier sizes) pass ``worker_id=''``. All
#     workers collapse to one series and ``livemostrecent`` returns the
#     correct shared value without N× inflation.
# ---------------------------------------------------------------------------
METRIC_SCRAPE_QUEUE_SIZE: Gauge = Gauge(
    'scrape_queue_size',
    'Number of items pending processing in the scrape queue.',
    ['platform', 'scraper', 'entity', 'state', 'worker_id'],
    multiprocess_mode='livemostrecent',
)

# ---------------------------------------------------------------------------
# creator_scrape_state_size
#   Current count of creators by their most recent scrape-result status.
#   This is intentionally separate from scrape_queue_size because a creator
#   may be both queued and last_failed_unknown_followers.
# ---------------------------------------------------------------------------
METRIC_CREATOR_SCRAPE_STATE_SIZE: Gauge = Gauge(
    'creator_scrape_state_size',
    'Number of creators by last scrape-result status.',
    ['platform', 'scraper', 'status', 'worker_id'],
    multiprocess_mode='livemostrecent',
)

# ---------------------------------------------------------------------------
# scrape_queue_enqueue_total
#   Incremented when a producer successfully adds an item to a scrape queue.
#   ``source`` is intentionally low-cardinality: examples include rss,
#   tiktok_creator, import, cli.
# ---------------------------------------------------------------------------
METRIC_SCRAPE_QUEUE_ENQUEUES: Counter = Counter(
    'scrape_queue_enqueue_total',
    'Number of scrape queue items enqueued.',
    ['platform', 'scraper', 'entity', 'source'],
)

# ---------------------------------------------------------------------------
# scrape_retry_total
#   Incremented when a scrape schedules or consumes a retry after a
#   transient/rate-limit/auth-class failure.
# ---------------------------------------------------------------------------
METRIC_SCRAPE_RETRIES: Counter = Counter(
    'scrape_retry_total',
    'Number of scrape retries by platform, entity, scraper, api, and reason.',
    ['platform', 'scraper', 'entity', 'api', 'reason'],
)

# ---------------------------------------------------------------------------
# tiktok_video_rate_limit_deferrals_total
#   Rate-limited TikTok videos handed back to the queue instead of being
#   retried on the same proxy. backend is 'backlog' or 'redis'.
# ---------------------------------------------------------------------------
METRIC_VIDEO_RATE_LIMIT_DEFERRALS: Counter = Counter(
    'tiktok_video_rate_limit_deferrals_total',
    'Rate-limited TikTok videos deferred to any worker, by queue backend.',
    ['backend'],
)

# ---------------------------------------------------------------------------
# tiktok_short_url_resolutions_total
#   Outcomes of resolving a vm/vt.tiktok.com short link to a creator handle.
# ---------------------------------------------------------------------------
METRIC_TIKTOK_SHORT_URL_RESOLUTIONS: Counter = Counter(
    'tiktok_short_url_resolutions_total',
    'TikTok creator short-URL resolution outcomes.',
    ['platform', 'scraper', 'entity', 'outcome'],
)

# ---------------------------------------------------------------------------
# scrape_records_written_total
#   Incremented after a scraped record is successfully persisted to disk.
# ---------------------------------------------------------------------------
METRIC_SCRAPE_RECORDS_WRITTEN: Counter = Counter(
    'scrape_records_written_total',
    'Number of scraped records successfully written to disk.',
    ['platform', 'scraper', 'entity'],
)

# ---------------------------------------------------------------------------
# scrape_low_subs_total
#   Incremented when a scraped creator is parked in the terminal
#   ``low_subs`` state because its follower count is below MIN_SUBS.
# ---------------------------------------------------------------------------
METRIC_SCRAPE_LOW_SUBS: Counter = Counter(
    'scrape_low_subs_total',
    'Scraped creators parked below the MIN_SUBS follower threshold.',
    ['platform', 'scraper', 'entity'],
)

# ---------------------------------------------------------------------------
# instagram_profile_json_timeouts_total
#   Evidence summary for Instagram creator pages that reached DOMContentLoaded
#   but never exposed hydrated profile JSON before the scraper timeout.
# ---------------------------------------------------------------------------
METRIC_INSTAGRAM_PROFILE_JSON_TIMEOUTS: Counter = Counter(
    'instagram_profile_json_timeouts_total',
    'Number of Instagram profile JSON hydration timeouts, labelled by '
    'low-cardinality page evidence.',
    [
        'platform', 'scraper', 'entity',
        'http_status', 'title_kind', 'marker_summary',
    ],
)

METRIC_INSTAGRAM_PROFILE_TIMEOUT_HTML_BYTES: Gauge = Gauge(
    'instagram_profile_timeout_html_bytes',
    'Latest HTML byte size observed for Instagram profile JSON hydration '
    'timeouts, labelled by low-cardinality page evidence.',
    [
        'platform', 'scraper', 'entity',
        'http_status', 'title_kind', 'marker_summary',
    ],
    multiprocess_mode='livemostrecent',
)

# ---------------------------------------------------------------------------
# files_pending_upload
#   Files found on disk that may still need to be uploaded.
#   Shared by channel and video upload tools; entity label distinguishes
#   them. livemostrecent ensures only the latest value per process is
#   used across a multi-process fleet.
# ---------------------------------------------------------------------------
METRIC_FILES_PENDING_UPLOAD: Gauge = Gauge(
    'files_pending_upload',
    'Number of files found that may need to be uploaded',
    ['platform', 'scraper', 'entity', 'worker_id'],
    multiprocess_mode='livemostrecent',
)

# ---------------------------------------------------------------------------
# oldest_pending_file_age_seconds
#   How long the oldest of these files has been waiting; 0 without files.
#   A value of more than a few hours means that uploads fall behind.
# ---------------------------------------------------------------------------
METRIC_OLDEST_PENDING_FILE_AGE: Gauge = Gauge(
    'oldest_pending_file_age_seconds',
    'Age of the oldest file waiting to upload; from a random sample of '
    '10,000 files if there are more, so a few old files can be missed',
    ['platform', 'scraper', 'entity', 'worker_id'],
    multiprocess_mode='livemostrecent',
)

# ---------------------------------------------------------------------------
# worker_sleep_seconds
#   Seconds the worker is sleeping before its next processing round.
#   Set to 0 when active.
# ---------------------------------------------------------------------------
METRIC_WORKER_SLEEP_SECONDS: Gauge = Gauge(
    'worker_sleep_seconds',
    'Seconds the worker will sleep before processing the next batch.',
    ['platform', 'scraper', 'worker_id'],
    multiprocess_mode='livemostrecent',
)

# ---------------------------------------------------------------------------
# scrape_duration_seconds
#   Per-scrape latency histogram. The 'api' label distinguishes yt-dlp,
#   HTML, InnerTube, and RSS fetches. 'innertube_calls' lists the
#   YouTube calls a video scrape attempt sent (e.g.
#   player_next_transcript); 'none' for every other scraper. Waits for
#   rate-limiter tokens and backoff sleeps are left out (see
#   scrape_wait_seconds and scrape_exchange.wait_tracking). The 15s
#   and 20s buckets resolve video scrape attempts, which take 10-30s.
# ---------------------------------------------------------------------------
METRIC_SCRAPE_DURATION: Histogram = Histogram(
    'scrape_duration_seconds',
    'Duration of a single scrape call, labelled by api type and '
    'outcome (success/failure), not counting time spent waiting for '
    'rate-limiter tokens or in backoff sleeps (see '
    'scrape_wait_seconds). innertube_calls lists the YouTube '
    'calls made by a video scrape attempt, none for other scrapers.',
    [
        'platform', 'scraper', 'entity', 'api',
        'outcome', 'worker_id', 'innertube_calls',
    ],
    buckets=(
        0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
        10.0, 15.0, 20.0, 30.0, 60.0, 120.0, 300.0,
        900.0, 3600.0
    ),
)

# ---------------------------------------------------------------------------
# scrape_wait_seconds
#   Time a scrape spent waiting for rate-limiter tokens or in retry /
#   penalty backoff sleeps. scrape_duration_seconds leaves this out;
#   the two add up to the wall-clock time of the scrape.
# ---------------------------------------------------------------------------
METRIC_SCRAPE_WAIT: Histogram = Histogram(
    'scrape_wait_seconds',
    'Seconds a single scrape call waited for rate-limiter tokens or '
    'slept in retry/penalty backoff. Not included in '
    'scrape_duration_seconds.',
    ['platform', 'scraper', 'entity', 'outcome', 'worker_id'],
    buckets=(
        0.0, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
        300.0, 900.0, 3600.0,
    ),
)


def observe_scrape(
    timer: ScrapeTimer,
    *,
    platform: str,
    scraper: str,
    entity: str,
    api: str,
    outcome: str,
    innertube_calls: str = 'none',
    worker_id: str | None = None,
) -> float:
    '''Record one scrape in ``scrape_duration_seconds`` (active time,
    without waits) and ``scrape_wait_seconds`` (the waits).

    :param worker_id: label value; defaults to :func:`get_worker_id`.
    :returns: the active seconds that were observed.
    '''
    if worker_id is None:
        worker_id = get_worker_id()
    active: float = timer.active()
    METRIC_SCRAPE_DURATION.labels(
        platform=platform, scraper=scraper, entity=entity, api=api,
        outcome=outcome, worker_id=worker_id,
        innertube_calls=innertube_calls,
    ).observe(active)
    METRIC_SCRAPE_WAIT.labels(
        platform=platform, scraper=scraper, entity=entity,
        outcome=outcome, worker_id=worker_id,
    ).observe(timer.waited())
    return active


# ---------------------------------------------------------------------------
# uploads_failed_total
#   Bulk-upload records reported as permanently failed by the API. The
#   source files are left in base_dir for a later retry.
# ---------------------------------------------------------------------------
METRIC_UPLOADS_FAILED: Counter = Counter(
    'uploads_failed_total',
    'Bulk-upload records reported as failed. Source files are left '
    'in base_dir for the next iteration.',
    ['platform', 'scraper', 'entity', 'mode', 'worker_id'],
)

METRIC_VIDEO_UPLOAD_AGE: Counter = Counter(
    'youtube_upload_age_outcomes_total',
    'YouTube upload age-policy outcomes: discarded, deferred or '
    'configuration_error.',
    ['outcome'],
)

# ---------------------------------------------------------------------------
# uploads_rejected_total
#   Bulk-upload records the server rejected permanently. The source file
#   is moved into rejected/ and deleted after the retention period; it is
#   never retried. Labelled with the server's bounded error_class, never
#   its free-form reason text.
# ---------------------------------------------------------------------------
METRIC_UPLOADS_REJECTED: Counter = Counter(
    'uploads_rejected_total',
    'Bulk-upload records the server will never accept.',
    ['platform', 'entity', 'error_class'],
)

# ---------------------------------------------------------------------------
# channel_priority_writes_total
#   Incremented each time the RSS scraper writes a channel-stat record
#   to YOUTUBE_CHANNEL_PRIORITY_DIRECTORY instead of POSTing it via
#   enqueue_upload.
# ---------------------------------------------------------------------------
METRIC_CHANNEL_PRIORITY_WRITES: Counter = Counter(
    'channel_priority_writes_total',
    'Channel-stat records written to '
    'YOUTUBE_CHANNEL_PRIORITY_DIRECTORY by the RSS '
    'scraper. Replaces the in-process enqueue_upload path '
    'that previously POSTed channel updates directly.',
    ['platform', 'scraper', 'worker_id'],
)

# ---------------------------------------------------------------------------
# channel_priority_uploads_total
#   Incremented each time the channel-upload service POSTs a
#   channel-priority record to scrape.exchange.
# ---------------------------------------------------------------------------
METRIC_CHANNEL_PRIORITY_UPLOADS: Counter = Counter(
    'channel_priority_uploads_total',
    'Channel-priority records POSTed to scrape.exchange '
    'by the channel-upload service, broken down by '
    'outcome.',
    ['platform', 'scraper', 'result', 'worker_id'],
    # result is one of: success, retried, failed_permanently
)

# ---------------------------------------------------------------------------
# channel_priority_queue_age_seconds
#   Age of the oldest file in YOUTUBE_CHANNEL_PRIORITY_DIRECTORY.
#   A monotonically growing value indicates the consumer is falling
#   behind the producer.
# ---------------------------------------------------------------------------
METRIC_CHANNEL_PRIORITY_QUEUE_AGE: Gauge = Gauge(
    'channel_priority_queue_age_seconds',
    'Age of the oldest file currently in '
    'YOUTUBE_CHANNEL_PRIORITY_DIRECTORY. Sampled per '
    'channel-upload sweep. A monotonically growing '
    'value indicates the consumer is falling behind the '
    'producer.',
    ['platform', 'scraper', 'worker_id'],
    multiprocess_mode='max',
)

# ---------------------------------------------------------------------------
# uploads_missing_result_total
#   Records submitted in a bulk batch that did not appear in the job
#   results (possible API timeout or partial response).
# ---------------------------------------------------------------------------
METRIC_UPLOADS_MISSING_RESULT: Counter = Counter(
    'uploads_missing_result_total',
    'Bulk-upload records submitted but absent from the job results.',
    ['platform', 'scraper', 'entity', 'mode', 'worker_id'],
)

# ---------------------------------------------------------------------------
# upload_batches_total
#   Bulk-upload batches dispatched, labelled by outcome.
# ---------------------------------------------------------------------------
METRIC_UPLOAD_BATCHES: Counter = Counter(
    'upload_batches_total',
    'Bulk-upload batches dispatched by the scheduled upload sweep.',
    ['platform', 'scraper', 'entity', 'mode', 'worker_id', 'outcome'],
)

# ---------------------------------------------------------------------------
# bulk_jobs_in_flight
#   Bulk jobs POSTed by the uploader but not yet reconciled, per target.
# ---------------------------------------------------------------------------
METRIC_BULK_JOBS_IN_FLIGHT: Gauge = Gauge(
    'bulk_jobs_in_flight',
    'Bulk-upload jobs POSTed and not yet reconciled.',
    ['platform', 'scraper', 'entity', 'worker_id'],
    multiprocess_mode='livemostrecent',
)

# ---------------------------------------------------------------------------
# watcher_files_detected_total / watcher_files_skipped_total /
# watcher_batches_total
#   File-system watcher events for the upload-only watcher path.
# ---------------------------------------------------------------------------
METRIC_WATCHER_FILES_DETECTED: Counter = Counter(
    'watcher_files_detected_total',
    'Files detected by the upload-only file watcher.',
    ['platform', 'scraper', 'entity', 'worker_id'],
)

METRIC_WATCHER_FILES_SKIPPED: Counter = Counter(
    'watcher_files_skipped_total',
    'Files skipped by the watcher (already uploaded or superseded).',
    ['platform', 'scraper', 'entity', 'worker_id'],
)

METRIC_WATCHER_BATCHES: Counter = Counter(
    'watcher_batches_total',
    'Number of change batches yielded by the file watcher.',
    ['platform', 'scraper', 'entity', 'worker_id'],
)

# ---------------------------------------------------------------------------
# supervisor_respawns_total
#   Incremented once per respawn scheduled by the scraper supervisor
#   when a child process exits with a non-zero return code. The
#   ``instance`` label is the worker_instance (1..N) so dashboards
#   can flag a single slot that's flapping versus a fleet-wide event.
# ---------------------------------------------------------------------------
METRIC_SUPERVISOR_RESPAWNS: Counter = Counter(
    'supervisor_respawns_total',
    'Number of times the supervisor has respawned a crashed child.',
    ['scraper', 'instance'],
)

# ---------------------------------------------------------------------------
# watchdog_terminations_total
#   Incremented by the liveness watchdog immediately before it calls
#   os._exit(1) on a wedged worker. The ``signal`` label is ``loop`` (the
#   async heartbeat went stale -> frozen event loop) or ``work`` (no
#   forward worker progress -> all tasks wedged). Under multiprocess mode
#   the increment survives the process exit and is summed across dead
#   PIDs, so it is a durable "why did the slot restart" breakdown
#   alongside the supervisor's respawn counter.
# ---------------------------------------------------------------------------
METRIC_WATCHDOG_TERMINATIONS: Counter = Counter(
    'watchdog_terminations_total',
    'Number of times the liveness watchdog has terminated a worker.',
    ['signal'],
)

# ---------------------------------------------------------------------------
# asset_file_conflicts_total
#   Incremented when the uploader leaves a file alone because a scraper
#   replaced it after the uploader read it. The new file is uploaded by a
#   later pass. ``stage`` is ``prepare`` (while building the record),
#   ``result`` (when applying an upload result) or ``resume`` (when
#   applying the result of a job from before a restart).
# ---------------------------------------------------------------------------
METRIC_ASSET_FILE_CONFLICTS: Counter = Counter(
    'asset_file_conflicts_total',
    'Files left alone because they were replaced after they were read',
    ['platform', 'entity', 'stage'],
)

# ---------------------------------------------------------------------------
# files_without_stable_id_total
#   Incremented when a scraper names a file by username because the scrape
#   returned no usable account ID.
# ---------------------------------------------------------------------------
METRIC_FILES_WITHOUT_STABLE_ID: Counter = Counter(
    'files_without_stable_id_total',
    'Files named by username because the scrape had no account ID',
    ['platform', 'scraper', 'entity'],
)

# ---------------------------------------------------------------------------
# freshness_publications_total
#   Incremented when a scraper records the time of a saved scrape for the
#   other hosts. ``outcome`` is ``published``, ``not_newer`` (a newer scrape
#   was already recorded), ``future`` (the scrape time is ahead of the
#   server's clock), ``clock`` (this host's clock is wrong), ``error`` or
#   ``skipped`` (shortly after the server did not answer).
# freshness_checks_total
#   Incremented for each channel or creator file that is prepared for
#   upload. ``outcome`` is ``recent`` (scraped within the hour, so not
#   looked up), ``current``, ``unknown`` (no usable answer), ``no_id``,
#   ``no_timestamp``, ``superseded`` (log mode, still uploaded),
#   ``deleted`` or ``delete_failed``.
# freshness_lookup_failures_total
#   Incremented when the uploader cannot use the recorded time. ``reason``
#   is ``timeout``, ``error``, ``malformed``, ``clock`` or ``skipped``.
# ---------------------------------------------------------------------------
METRIC_FRESHNESS_CHECKS: Counter = Counter(
    'freshness_checks_total',
    'Files checked for a newer scrape on another host before upload',
    ['platform', 'entity', 'variant', 'outcome'],
)
METRIC_FRESHNESS_PUBLICATIONS: Counter = Counter(
    'freshness_publications_total',
    'Attempts to record the time of a saved scrape for other hosts',
    ['platform', 'entity', 'variant', 'outcome'],
)
METRIC_FRESHNESS_LOOKUP_FAILURES: Counter = Counter(
    'freshness_lookup_failures_total',
    'Lookups of the newest scrape time that gave no usable answer',
    ['platform', 'entity', 'reason'],
)

# ---------------------------------------------------------------------------
# rss_circuit_transitions_total
#   Incremented on every RSS circuit-breaker state transition. Labels
#   capture the from/to state pair so dashboards can distinguish
#   closed->open (trip), open->closed (recovery), and
#   closed-regular->closed-impaired (degradation) events.
# ---------------------------------------------------------------------------
METRIC_RSS_CIRCUIT_TRANSITIONS: Counter = Counter(
    'rss_circuit_transitions',
    'RSS circuit-breaker state transitions, labelled by from/to '
    'state names: closed-regular, open-regular, '
    'closed-impaired, open-impaired.',
    ['platform', 'from_state', 'to_state'],
)

# ---------------------------------------------------------------------------
# rss_circuit_state
#   Current RSS circuit-breaker state encoded as a one-hot gauge.
#   One label combination is set to 1 at a time; the others are 0.
#   Use sum() to detect multi-host disagreement.
# ---------------------------------------------------------------------------
METRIC_RSS_CIRCUIT_STATE: Gauge = Gauge(
    'rss_circuit_state',
    'Current RSS circuit-breaker state. One label combination '
    'is set to 1 at a time; the others are 0. Use sum() to '
    'detect multi-host disagreement.',
    ['platform', 'state'],
    multiprocess_mode='livemostrecent',
)

# ---------------------------------------------------------------------------
# rss_circuit_current_open_seconds
#   Current cooldown duration S for the RSS circuit breaker.
#   Reflects doubling in impaired mode and reset to the initial
#   value on recovery to regular mode.
# ---------------------------------------------------------------------------
METRIC_RSS_CIRCUIT_OPEN_SECONDS: Gauge = Gauge(
    'rss_circuit_current_open_seconds',
    'Current S (cooldown duration in seconds) for the RSS '
    'circuit breaker. Reflects doubling in impaired mode '
    'and reset to the initial value on recovery to regular '
    'mode.',
    ['platform'],
    multiprocess_mode='livemostrecent',
)

# ---------------------------------------------------------------------------
# rss_circuit_wait_seconds
#   Seconds an RSS worker call to breaker.acquire() blocked
#   because the circuit was open.
# ---------------------------------------------------------------------------
METRIC_RSS_CIRCUIT_WAIT_SECONDS: Histogram = Histogram(
    'rss_circuit_wait_seconds',
    'Seconds an RSS worker call to breaker.acquire() blocked '
    'because the circuit was open.',
    ['platform'],
    buckets=(0, 1, 5, 15, 60, 300, 900, 3600, 7200),
)

# ---------------------------------------------------------------------------
# queue_connection_errors_total
#   Incremented each time a worker's interaction with its queue backend
#   (backlog-server for the YouTube video queue, Redis for the others)
#   failed with a connection error after the client's own retries were
#   exhausted. ``operation="pop"``: the producer parked and retried.
#   ``operation="update"``: a consumer's complete/mark/touch failed and
#   the video was left to its lease, to be scraped again when it
#   expires. A sustained rate here means the queue host or the network
#   to it is unhappy, not that a scrape failed.
# ---------------------------------------------------------------------------
METRIC_QUEUE_CONNECTION_ERRORS: Counter = Counter(
    'queue_connection_errors_total',
    'Queue interactions that failed with a connection error after '
    'the client exhausted its own retries, by operation.',
    ['platform', 'scraper', 'operation'],
)

METRIC_CREATOR_UNAVAILABLE_BREAKER_OPEN: Gauge = Gauge(
    'creator_unavailable_breaker_open',
    '1 while a creator scraper holds back removals of missing '
    'profiles because misses look systemic, else 0.',
    ['platform', 'worker_id'],
    multiprocess_mode='livemostrecent',
)

# ``state``: ``soft_unavailable`` (will be retried), ``held_back``
# (also retried: due to become hard while the breaker was open) or
# ``hard_unavailable`` (left the queue until an operator requeues it).
METRIC_CREATOR_UNAVAILABLE: Counter = Counter(
    'creator_unavailable_total',
    'Missing creator profiles, by the state the miss led to.',
    ['platform', 'state'],
)
