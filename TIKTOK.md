# TikTok scraping strategy

This document describes how the TikTok tools cooperate to collect
creator and video metadata while staying inside TikTok's per-IP soft
limits. It covers the strategy choices that shape runtime behaviour:
what runs in parallel, what runs sequentially, when each tool backs
off, and which state lives where.

Operational tuning knobs (env vars, defaults) are in `.env-example`;
this document is the "why".

## 1. The pipeline

```
tt_discover_search.py ──► discovered usernames JSONL
                                  │
                                  ▼
                         Redis creator queue
                                  │
                                  ▼
                       tt_creator_scrape.py ──► TIKTOK_CREATOR_DATA_DIR
                                  │                       │
                                  ▼                       ▼
                         Redis identity maps      scrape_upload.py
                                  │
                                  ▼
             video queue (backlog-server or Redis)
                                  │
                                  ▼
                       tt_video_scrape.py ──► TIKTOK_VIDEO_DATA_DIR
                                                          │
                                                          ▼
                                                 scrape_upload.py
```

The creator and video scrapers are decoupled by the video queue. The
creator scraper reads due creators, writes creator records to disk,
refreshes TikTok identity maps, and enqueues discovered video ids. The
video scraper reads those ids at its own pace and writes one record
per item. Backpressure surfaces as queue growth rather than as a
synchronous stall. The video queue lives in backlog-server (queue
`tiktok:video`) when `BACKLOG_SERVER_DSN` is set, and in Redis
otherwise; see [TikTok video queue on
backlog-server](#tiktok-video-queue-on-backlog-server).

There is no production file-based fallback for the main TikTok
creator or video loops. `tt_creator_scrape.py` and
`tt_video_scrape.py` require `REDIS_DSN` plus their respective data
directories before they start.

## 2. Session pool and rate limiter

TikTok scraping uses `TikTokSessionPool`, backed by Camoufox and
TikTokApi. Each ready proxy gets one browser/session, its own
persisted Chromium profile, and an `ms_token` stored under
`TIKTOK_SESSION_STATE_DIR`. Scrapers run API calls through the page's
main world so requests carry the current session state.

Each browser runs with `FIREFOX_MEMORY_PREFS` from
`scrape_exchange/tiktok/tiktok_session_pool.py` (no autoplay), and
with Camoufox's WebGL prefs only when `TIKTOK_BROWSER_WEBGL=true`:
WebGL is otherwise unavailable, but enabling it costs roughly
75-140 MiB per browser. All sessions of a worker share one Playwright
driver.

A browser uses about 700 MiB after bootstrap and grows to about
1.5 GiB within an hour of scraping. Each `ms_token` refresh pass
replaces the browser furthest past `TIKTOK_BROWSER_MAX_AGE` (default
2700 s, +/-10% jitter, one per pass) and any browser that has
disconnected. The replacement launches with the same `ms_token`
before the old browser closes, so the proxy's worker only waits for
the swap. Replacements are counted in
`tiktok_browser_recycle_total{reason="age"|"disconnected"}`.
Session pages skip
the resource types in `TIKTOK_SUPPRESS_RESOURCE_TYPES` (default
`media`). The pool publishes each worker's browser memory (PSS) as
`tiktok_browser_memory_bytes{kind="browser"|"driver"}` and the
process counts as `tiktok_browser_processes`, after bootstrap and on
every `ms_token` refresh pass (Linux only).

A browser that launched is not proof that TikTok will serve it: a
soft-blocked session would join the pool and fail quietly. With
`TIKTOK_SESSION_PROBE_ENABLED=true` (default off) the pool makes one
real request with each new session before it serves work, at startup,
on a rebuild and on a recycle. The creator scraper loads the profile
page of the first username in `TIKTOK_CREATOR_SESSION_PROBE_USERNAMES`,
the video scraper fetches the first id in
`TIKTOK_VIDEO_SESSION_PROBE_IDS`, each with its normal fetch path.
List two or three public creators or videos expected to stay online:
a target that is gone is skipped for the next, and when every target
is gone the session is admitted and an error asks for the list to be
updated. A probe that has not answered within
`TIKTOK_SESSION_PROBE_TIMEOUT_SECONDS` (default 60) fails.

At startup a session that fails its probe stays open until every
proxy has been tried. If any session passed, the failed ones are
closed and their proxies excluded; if none passed, all are admitted
and `tiktok_session_probe_all_failed` is set to 1, since the probe
itself is then the likelier fault. While that gauge is 1, a failed
probe on a rebuild or a recycle admits the new session too, so a
broken probe cannot drain the pool; the first probe that passes
clears it. Otherwise a failed probe on a rebuild excludes that proxy;
on a recycle the old browser and its `ms_token` stay in service. The
token of a session that failed its probe is stored only when that
session is admitted anyway, as above while the gauge is 1. Probes are
counted in
`tiktok_session_probe_total{phase="bootstrap"|"recycle",
outcome="ok"|"failed"|"target_gone"}`. Probe requests use rate-limit
tokens but are not counted as scrapes, and their
`tiktok_api_call_total` series carry the scraper label with a
`_probe` suffix (for example `tiktok_creator_probe`).

Session startup and token refresh are rate-limited separately from
creator and video API calls. `TikTokRateLimiter` has per-proxy
buckets for:

- `CREATOR_API` for `User.info`, `User.videos`, reposts, liked
  videos, and playlist reads in the creator scraper.
- `VIDEO_API` for `Video.info` in the video scraper.
- `BOOTSTRAP` for session creation and `ms_token` refresh.
- `API` as a legacy shared TikTokApi bucket for callers that have
  not selected a scraper-specific type.

With Redis configured, bucket state is shared across every process
and host that uses the same Redis. The Redis key prefix is `tiktok`,
so TikTok buckets are disjoint from YouTube buckets even when both
stacks share the same rate-limiter backend. If Redis is not set, the
base limiter can use a shared-file backend or an in-process backend,
but multi-host coordination requires Redis.

The session pool also runs a refresh loop. A token is refreshed once
its age exceeds `TIKTOK_MS_TOKEN_REFRESH_FRACTION` of
`TIKTOK_MS_TOKEN_TTL`, checked every
`TIKTOK_MS_TOKEN_REFRESH_INTERVAL` seconds. Proxies that fail
bootstrap are excluded from the ready set; a worker only starts if at
least one proxy bootstraps.

## 3. Creator scraper (`tt_creator_scrape.py`)

### What it does

Consumes a Redis-backed tiered creator queue. For each due creator,
it calls `User.info`, records the public profile fields, collects
compact references for visible videos, reposts, liked videos, and
playlists, writes `tiktok-creatorid-<sec_uid>.json.br`, and releases
the creator back into the right follower-count tier.

The creator scraper also maintains TikTok identity maps:

- `tiktok:creator_map` stores `user_id -> username`.
- `tiktok:handle_map` stores `username -> user_id`.

These maps mirror the YouTube identity-map pattern, but TikTok
identity is handle-centric. A username can rename over time, while
`user_id` and `sec_uid` are the stronger API identities learned from
successful profile scrapes.

### Tiered polling cadence

Creators are bucketed by follower count via
`TIKTOK_CREATOR_PRIORITY_QUEUES`, a comma-separated
`interval_hours:min_followers` list. Higher-follower creators are
checked more often; the final tier must end in `:0` so every creator
has a home. After each successful scrape, the creator is re-tiered
using the freshly observed follower count.

One maintenance loop recovers stale claims and publishes queue-size
metrics. A worker crash therefore leaves a temporary claim, not a
permanently lost creator.

### Fetch mode: http or browser

`TIKTOK_CREATOR_FETCH_MODE` selects how profiles are fetched:

- `http` (default): the profile page is fetched with `httpx` over
  `httpx_curl_cffi` (`impersonate='chrome'`), one client per proxy so
  TikTok's cookies persist. The server-rendered
  `__UNIVERSAL_DATA_FOR_REHYDRATION__` → `webapp.user-detail` scope
  carries the full user object (followers, video count, ids, private
  flag, account status codes) but no videos, so records are written
  with empty `videos`, `reposts`, `liked` and `playlists` lists and no
  videos are queued for `tt_video_scrape.py`. No browsers are
  started, `TIKTOK_CREATOR_MAX_BROWSERS` is ignored and `local://`
  proxy entries are skipped. A 403/429 response or a bot-check page
  counts as `rate_limit`; transport errors and other HTTP errors are
  `transient`. When the bot-detection circuit opens, the proxy's
  client is closed (dropping its cookies) and a fresh one is created
  after the cooldown.
- `browser`: the profile is loaded in a Camoufox session and the
  page's own signed `/api/post/item_list`, `/api/repost/item_list`
  and `/api/user/playlist` responses supply video, repost and
  playlist refs, which are queued for the video scraper. TikTok does
  not serve those endpoints without its browser-side signatures, so
  this is the only mode that collects lists.

Both modes use the `CREATOR_API` rate-limit bucket and the same
`TIKTOK_CREATOR_RPM`.

### Restricted creators: API lookup

TikTok hides some existing accounts from the anonymous profile page
(user-detail status 209002), but its `/api/user/detail/` endpoint still
returns their profile to a signed-out browser. Set
`TIKTOK_CREATOR_API_FALLBACK=true` to look those creators up there. The
records have no videos, like all records from `http` mode.

- It works in `http` mode with one process and at least two proxies.
  Otherwise it stays off and the scraper prints why.
- It runs one Camoufox browser (about 1.2 GB) on a proxy set aside for
  it. The browser starts on the first restricted creator and is replaced
  after `TIKTOK_BROWSER_MAX_AGE`.
- Requests follow `TIKTOK_CREATOR_RPM` for that proxy. At 1 per minute
  it handles up to 1,440 requests a day.
- At most 3 lookups wait or run at once, each for at most 5 minutes with
  two tries. A creator without an answer is tried again after a day.
- After 5 failed lookups in a row the browser closes and lookups pause
  for 5 minutes, doubling up to an hour.
- If the API says the account is banned or missing, that counts as a
  miss.

`tiktok_creator_api_fallback_total{outcome}` counts lookups: `success`,
`missing`, `blocked`, `busy`, `timeout`, `browser_down` and `unusable`.

Before turning it on, check that your proxies get answers. Put a few
restricted usernames from the scraper's log in a file, one per line:

```bash
PROXY_FILES=proxies.txt uv run python tools/tt_api_lookup_check.py \
    --usernames-file names.txt
```

### One async worker per active proxy

Each worker process starts one fetcher session per selected proxy
(a curl-cffi client in `http` mode, a Camoufox browser in `browser`
mode). The
creator scraper then starts one asyncio worker per active ready proxy.
Each async worker claims one creator at a time, scrapes it through
that proxy's session, and sleeps until the next due creator when the
queue is empty.

`TIKTOK_CREATOR_CONCURRENCY=0` means "use the proxy count." When
`TIKTOK_CREATOR_NUM_PROCESSES > 1`, the first invocation becomes a
supervisor. It chooses the effective fleet-wide concurrency, splits
that budget across child processes, and gives each child a disjoint
proxy slice with its own sessions and metrics port.

### Creator-to-video handoff

Only in `browser` fetch mode. The creator scraper enqueues the bare
numeric ids of every unique video discovered from the creator's
public videos, reposts, and liked posts, in one batch per creator.
This is the TikTok video queue contract: entries are bare ids such as
`7691750271394827541`, never URLs. An id takes a few bytes where a URL
took about 60, and backlog-server stores each id as a 64-bit integer.

The author handle is not needed to scrape a video: TikTok serves the
video page at `https://www.tiktok.com/@_/video/<id>` for any handle.

### Short URLs in the creator queue

The creator queue may contain `vm.tiktok.com` or `vt.tiktok.com`
short URLs. A creator worker resolves those through the same proxy
gate before scraping. Resolved short URLs graduate into the creator
queue as handles, transient resolver failures are rescheduled, and
unusable destinations are discarded.

Graduated handles start near the next-to-lowest priority tier and are
re-tiered after their first successful profile scrape.

### Failure handling

Creator failures are classified by `classify_tiktok_error()`:

- `unavailable` means TikTok reports the account as banned or missing
  (user-detail status 10221 or 10202). The creator is retried after 1
  day and then 7 days (`soft_unavailable`). The third miss in a row
  takes it out of the queue (`hard_unavailable`) until you requeue it.
  See [OBSERVABILITY.md](OBSERVABILITY.md#missing-creators) for the
  settings and the circuit breaker.
- `restricted` accounts (status 209002) exist, but the anonymous
  profile page does not show them. They are released at the normal tier
  interval and never leave the queue. To store them, turn on the
  [API lookup](#restricted-creators-api-lookup).
- `transient`, `auth`, and `rate_limit` failures are released with a
  retry floor and jitter.
- `local` failures (our own disk, storage or queue failed, not
  TikTok) are released at the normal tier interval and do not feed
  the bot-detection circuit.
- Other failures are released at the normal tier interval.

HTTP 403 and 429 are `rate_limit` in both fetch modes. A user-detail
`statusCode` that is not 0 and not one of the final codes above (for
example 10201) used to be counted as `rate_limit`; it is now a
malformed response and classified `transient`. It no longer opens the
bot-detection circuit and gets the shorter transient retry floor.
After deploying, check the logs for how often each `statusCode`
appears, in case one of them turns out to be a block signal.

Rate-limit and bot-detection failures also feed a per-proxy circuit.
After `TIKTOK_CREATOR_BOT_FAILURE_THRESHOLD` consecutive
bot-detection outcomes on one proxy, the session is quarantined, the
worker sleeps with exponential cooldown, and the session is rebuilt.
If rebuild fails, that proxy worker retires.

## 4. Video scraper (`tt_video_scrape.py`)

### What it does

Consumes video ids from the TikTok video queue, loads
`https://www.tiktok.com/@_/video/<id>` through `Video.info`, maps the
item payload to `TikTokVideo`, and writes
`tiktok-video-<video_id>.json.br` to `TIKTOK_VIDEO_DATA_DIR`.

The video model keeps public web payload data that can be collected
without login or the official TikTok API: author fields, stats,
formats, thumbnails, captions, sounds, hashtags, mentions, photo-post
images, availability, and the raw item payload.

### Queue-driven loop

One producer pops `TIKTOK_VIDEO_QUEUE_BATCH` entries from the queue
and feeds an in-process asyncio queue. Consumer tasks read from that
queue and scrape through their assigned proxy session. When the queue
is empty, the producer sleeps for
`TIKTOK_VIDEO_QUEUE_IDLE_POLL_SECONDS` before polling again. On
backlog-server a popped id is leased; a scraper that dies leaves it to
come back when the lease expires.

The scraper rejects malformed queue entries. A queue entry must be a
bare video id; a full `www.tiktok.com/@.../video/<id>` URL left from
before the queue held ids is still accepted.

### Transient retries

Transient video failures (`transient`, `rate_limit`, `auth`, `local`)
are retried up to `TIKTOK_VIDEO_TRANSIENT_MAX_ATTEMPTS`, with
`TIKTOK_VIDEO_TRANSIENT_BACKOFF_SECONDS` between attempts. Exhausted
transients are marked `FAILED`, except when the last attempt failed
with `local` (our own disk or queue failed, not the video): that video
is handed back to the queue instead.

`Video.info` raises TikTokApi's `InvalidResponseException` on a
non-200 response and on a page state with a bad structure or a
non-zero `statusCode`. HTTP 403 and 429 are classified `rate_limit`,
other HTTP errors and bad page states `transient`. The page is fetched
through the session's proxy (TikTokApi before 7.6.0 ignored the proxy
and used the host's own address); proxy and connection errors are
`transient` too.

With `TIKTOK_VIDEO_RATE_LIMIT_DEFER_ENABLED=true` (default false) a
`rate_limit` video is not retried on the same proxy. It is never marked
`FAILED` for rate limiting; the deferrals are counted in
`tiktok_video_rate_limit_deferrals_total{backend}`. On backlog-server
the claim is left alone and the video comes back, possibly on another
worker, when its lease expires. On a Redis queue each worker holds the
id and returns it to the queue after
`TIKTOK_VIDEO_RATE_LIMIT_DEFER_SECONDS` (default 1800, randomised by up
to 20 percent); ids still held at shutdown are returned immediately.
Each deferral costs one extra claim of the video, and on
backlog-server a wait of up to the lease timeout (1800 s).

Every video page fetch takes a `VIDEO_API` token
(`TIKTOK_VIDEO_RPM`, default 6 per minute per proxy), which also limits
how fast videos are deferred during a TikTok-wide block. On Redis the
deferred ids are held in memory, and a crash loses them: up to
`TIKTOK_VIDEO_RPM` x proxies x the deferral time in minutes, so about
180 per proxy with the defaults.

`unavailable` videos are marked `UNAVAILABLE` and are not retried.
Other non-transient failures are marked `FAILED` immediately.

### Parallelism model

`TIKTOK_VIDEO_CONCURRENCY=0` means "use the proxy count." The worker
caps active sessions at the number of ready proxies, so raising
concurrency above the ready proxy count does not create extra
throughput. When `TIKTOK_VIDEO_NUM_PROCESSES > 1`, the supervisor
splits the effective concurrency and proxy pool across child
processes, just like the creator scraper.

Unlike the YouTube yt-dlp path, TikTok video scraping is async I/O
through TikTokApi and Camoufox. The main ceilings are ready proxy
count, TikTok API latency, session health, and the Redis-backed
per-proxy rate-limiter buckets. TikTokApi fetches the video page with a
blocking call, so the scraper runs each fetch in a thread of its own,
with a limit of 100 seconds; a slow proxy only delays its own task.

### TikTok video queue on backlog-server

With `BACKLOG_SERVER_DSN` set, every TikTok tool uses the
backlog-server queue `tiktok:video` (codec `tiktok_video`: a canonical
decimal id stored as a 64-bit integer) instead of the Redis keys
`tiktok:video:*`. The server must declare the queue:

```
BACKLOG_QUEUES=youtube:video=youtube_video,tiktok:video=tiktok_video
```

backlog-server keeps no per-video context (source, last error text,
attempt counters), so `scrape-queue tiktok video search` only finds an
exact id or video URL there, and `export` is not available.

#### One-shot migration from Redis

`tools/tt_video_queue_migrate.py` moves an existing Redis queue,
including entries that are still video URLs, into backlog-server.
Start every export with `--dry-run`.

1. Build and deploy a backlog-server image that has the
   `tiktok_video` codec. Do not add the queue to `BACKLOG_QUEUES` yet.
2. Export the TikTok video ids already on scrape.exchange. Check the
   dry run first: its plan must be an `IXSCAN` of
   `_data_platform_entity_id_idx` (a `FETCH` above it is expected),
   and the sample must hold numeric ids.

   ```
   uv run --extra migration python tools/tt_video_queue_migrate.py \
       export-scraped --dry-run
   uv run --extra migration python tools/tt_video_queue_migrate.py \
       export-scraped --output-dir /var/tmp/tt-backlog
   ```
3. Stop every TikTok video producer and consumer:
   `tt_video_scrape.py`, `tt_creator_scrape.py` in browser mode and
   the TikTok `scrape_upload.py`.
4. Export the Redis queue: waiting ids keep their enqueue time, ids
   popped but never completed go to the front, and terminal ids keep
   their state and reason.

   ```
   uv run python tools/tt_video_queue_migrate.py export-queue --dry-run
   uv run python tools/tt_video_queue_migrate.py export-queue \
       --output-dir /var/tmp/tt-backlog
   ```
5. Stop backlog-server, build the queue directory and declare it:

   ```
   backlog-server import --data-dir <BACKLOG_DATA_DIR> \
       --queue tiktok:video --codec tiktok_video \
       --scraped scraped.txt --queued queued.tsv \
       --terminal terminal.tsv
   ```

   Add `tiktok:video=tiktok_video` to `BACKLOG_QUEUES`, start the
   server and check that `BACKLOG.INFO tiktok:video` matches the
   import report.
6. Deploy the Python changes and start the TikTok tools with
   `BACKLOG_SERVER_DSN` set.
7. Free the Redis memory. Without `--apply` it only counts the keys;
   with it, it checks that backlog-server serves `tiktok:video`
   first, then deletes `tiktok:video:queue`, the terminal hashes and
   every `tiktok:video:qmeta:*` and `tiktok:video:meta:*` key.

   ```
   uv run python tools/tt_video_queue_migrate.py delete-redis
   uv run python tools/tt_video_queue_migrate.py delete-redis --apply
   ```

## 5. Discovery (`tt_discover_search.py`)

`tt_discover_search.py` is a browser-based discovery helper. It opens
TikTok explore/category pages and optional random TikTok search result
pages, scrolls them, extracts usernames from profile links, visible
text, and page data, and appends JSONL rows to
`TIKTOK_DISCOVER_OUTPUT_FILE`.

Discovery is intentionally separate from the scraper queue contract.
Its output is an audit-friendly list of discovered usernames; an
operator or import step can decide which handles to enqueue. It uses
a browser-navigation rate limiter with its own conservative browse
bucket, because discovery traffic has a different shape from
TikTokApi profile and video calls.

### Command path

Browser discovery uses Camoufox, not Playwright's browser installer.
Fetch the Camoufox browser assets before running the tool:

```bash
uv sync --frozen
uv run camoufox fetch
uv run tools/tt_discover_search.py \
  --proxy-files ~/proxies/proxy-seller.proxies.lst,~/proxies/vpn.proxies.lst \
  --search-term-count 10
```

Use `--max-categories`, `--search-term-count`, `--max-scrolls`, and
`--output-file` for bounded smoke tests before a full discovery run.

## 6. Uploaders

`scrape_upload.py` drains the creator and video data directories,
validates each Brotli JSON record against the TikTok schema, bulk
uploads to scrape.exchange, and moves successful files to `uploaded/`.
It uploads the files of every platform, not only TikTok.

Creator uploads strip the embedded `videos` list before upload. The
creator record still captures public profile metadata, while videos
are uploaded as first-class `video` records by the video uploader.

Corrupt creator files can be rescheduled into the creator queue when
Redis is configured. Corrupt video files are queued again by the id in
their filename.

## 7. Output files and schemas

All TikTok scrapers write through `AssetFileManagement`, which owns
the on-disk file lifecycle for scraping tools. Current file prefixes
are:

- `tiktok-creatorid-<sec_uid>.json.br` for creator records.
- `tiktok-video-<video_id>.json.br` for video records.

Schemas live under `tests/collateral/`:

- `drand-tiktok-creator-schema.json`
- `drand-tiktok-video-schema.json`
- `drand-tiktok-hashtag-schema.json`

The upload tools use schema owner `drand`, version `0.0.1` for
creators, videos and hashtags, overridable with `TIKTOK_SCHEMA_OWNER`
and `TIKTOK_SCHEMA_VERSION`.

Creator schema 0.0.1 was extended in place with three optional fields:
`bio_link` (the link in the creator's bio), `commerce_user` and
`tt_seller` (TikTok's commerce and TikTok Shop seller flags). Records
written before the change still validate against it.

### Rollout of the extended creator schema

Roll out in this order:

1. Update creator schema 0.0.1 on scrape.exchange, and check that the
   API returns the three new fields for it.
2. Deploy the new scrape-upload on every scraper host.
3. Only then deploy the new tt-creator.

Why: `commerce_user` and `tt_seller` are `false` rather than absent
for most creators, so nearly every new record carries the new fields.
An older scrape-upload validates creators with a model that rejects
unknown fields, marks those files invalid and never uploads them. The
schema does not allow unknown fields either, so records with the new
fields also fail validation until the published schema includes them.
scrape-upload fetches its schemas once at startup, so restart it if
the schema changes while it is running.

## 8. Cross-cutting observability

TikTok scrapers and uploaders use the shared platform/entity metrics
labels:

- `platform="tiktok"`
- `scraper="tiktok_creator"` or `scraper="tiktok_video"`
- `entity="creator"` or `entity="video"`

Important signals include:

- `scrapes_completed_total` and `scrape_failures_total`
- `scrape_duration_seconds`
- `scrape_queue_size`
- `scrape_queue_enqueue_total`
- `scrape_retry_total`
- `tiktok_api_call_total` and `tiktok_api_call_duration_seconds`
- `tiktok_session_pool_size`
- `tiktok_session_acquire_wait_seconds`
- `tiktok_ms_token_refresh_total`
- `rate_limit_*` metrics with `platform="tiktok"`
- `tiktok_attempts_per_item{outcome}`: a histogram of the attempts
  spent on each claimed creator or video, observed once per item.
  `outcome` is `success`, `unavailable`, `failed`, `deferred`
  (rate-limited video given back for later), `returned` (handed back
  after a `local` failure) or `error` (the queue call itself raised).
- `tiktok_video_rate_limit_deferrals_total{backend}`
- `tiktok_session_probe_total{phase,outcome}` and
  `tiktok_session_probe_all_failed`

`scrape_failures_total` reasons are `rate_limit`, `unavailable`,
`restricted`, `auth`, `signing`, `transient`, `local` (our own disk, storage or
queue failed) and `other`.

For the creator scraper, queue growth with rising `rate_limit` or
bot-detection failures points at TikTok pressure or unhealthy
sessions. Queue growth with low API calls usually means workers are
not reaching the session pool or no proxies bootstrapped.

For the video scraper, queue growth with normal API latency usually
means more ready proxy sessions or child processes can help. Queue
growth with high API latency or rising transient failures means
scaling up may only increase pressure.

The Grafana dashboard JSON for the TikTok stack is in
`files/grafana-scraper.json`.

## 9. Operational cautions

Do not collapse TikTok creator and video queue parsing into generic
queue CLI logic. Entity-specific normalization belongs in the TikTok
creator or video queue adapter, because creator handles and video ids
have different contracts. The video adapter turns a pasted video URL
into its id.

Keep scraper and uploader mounts aligned. Uploaders only see files in
their configured data directories, so a scraper writing to one path
and an uploader watching another will look like an empty pipeline.

Use explicit `LOG_FILE` or scraper-specific log-file variables for
host-visible logs. Container stdout is useful during development, but
production log collection expects stable files.

When repairing `.invalid` TikTok video files, stop the video scraper
and video uploader first so concurrent writers do not recreate
invalid files while the repair is running. Validate the whole target
directory after the repair completes.
