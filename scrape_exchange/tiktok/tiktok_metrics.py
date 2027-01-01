'''
Foundation-specific Prometheus metrics for the TikTok scraper
package. The platform-agnostic counters in
``scrape_exchange.scraper_metrics`` cover throughput, failures,
and queues; this module owns the metrics that only make sense for
the TikTok stack (Playwright session pool + ms_token churn +
per-endpoint TikTokApi calls).

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

from prometheus_client import Counter, Gauge, Histogram


SESSION_POOL_SIZE: Gauge = Gauge(
    'tiktok_session_pool_size',
    'Number of TikTok sessions in each state',
    # state: ready|bootstrapping|failed
    labelnames=('platform', 'scraper', 'state', 'worker_id'),
)

SESSION_ACQUIRE_ACTIVE: Gauge = Gauge(
    'tiktok_session_acquire_active',
    'Sessions currently held by a worker (mirror of '
    'extract_info_active for YouTube)',
    labelnames=(
        'platform', 'scraper', 'proxy_ip', 'proxy_port', 'worker_id',
    ),
)

SESSION_ACQUIRE_WAIT_SECONDS: Histogram = Histogram(
    'tiktok_session_acquire_wait_seconds',
    'Time a worker queued before getting a session',
    labelnames=('platform', 'scraper', 'worker_id'),
    buckets=(
        0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 120, 300, 600,
    ),
)

# Incremented by the pool's periodic ms_token refresh pass
# (TikTokSessionPool.refresh_tokens / run_refresh_loop).
# outcome: success|failure
MS_TOKEN_REFRESH_TOTAL: Counter = Counter(
    'tiktok_ms_token_refresh_total',
    'Total ms_token refresh attempts',
    # outcome: success|failure
    labelnames=('platform', 'scraper', 'outcome', 'worker_id'),
)

MS_TOKEN_AGE_SECONDS: Gauge = Gauge(
    'tiktok_ms_token_age_seconds',
    'Age of the ms_token currently bound to each session',
    labelnames=(
        'platform', 'scraper', 'proxy_ip', 'proxy_port', 'worker_id',
    ),
)

# Creators the profile page hides (status 209002), looked up through
# TikTok's API. outcome: success|missing|blocked|busy|timeout|
# browser_down|unusable
API_FALLBACK_TOTAL: Counter = Counter(
    'tiktok_creator_api_fallback_total',
    'Lookups of restricted creators through the TikTok API',
    labelnames=('platform', 'scraper', 'outcome', 'worker_id'),
)

API_CALL_TOTAL: Counter = Counter(
    'tiktok_api_call_total',
    'TikTokApi calls by endpoint and outcome',
    # endpoint: user_info|user_videos|video_info|hashtag_info|hashtag_videos
    # outcome: success|rate_limit|unavailable|transient|auth|signing|other
    labelnames=('platform', 'scraper', 'endpoint', 'outcome', 'worker_id'),
)

API_CALL_DURATION_SECONDS: Histogram = Histogram(
    'tiktok_api_call_duration_seconds',
    'TikTokApi call latency',
    labelnames=('platform', 'scraper', 'endpoint', 'worker_id'),
    buckets=(
        0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120,
    ),
)

ATTEMPTS_PER_ITEM: Histogram = Histogram(
    'tiktok_attempts_per_item',
    'In-process scrape attempts for one claimed TikTok item',
    # platform: tiktok
    # scraper: tiktok_video|tiktok_creator
    # entity: video|creator
    # outcome: success|unavailable|failed|deferred|returned|error
    labelnames=('platform', 'scraper', 'entity', 'outcome'),
    buckets=(1, 2, 3, 4, 6, 8),
)

# Set by the session pool after bootstrap, rebuilds and each ms_token
# refresh pass, from scrape_exchange.browser_memory (Linux only).
# kind: browser (Camoufox processes) | driver (Playwright's Node.js)
BROWSER_MEMORY_BYTES: Gauge = Gauge(
    'tiktok_browser_memory_bytes',
    'PSS of the Camoufox browsers and Playwright drivers of a worker',
    labelnames=('platform', 'scraper', 'kind', 'worker_id'),
)

BROWSER_PROCESSES: Gauge = Gauge(
    'tiktok_browser_processes',
    'Camoufox browser and Playwright driver processes of a worker',
    labelnames=('platform', 'scraper', 'kind', 'worker_id'),
)

# reason: age (past TIKTOK_BROWSER_MAX_AGE) | disconnected (browser died)
# outcome: success|failure (a failed recycle keeps the old browser)
BROWSER_RECYCLE_TOTAL: Counter = Counter(
    'tiktok_browser_recycle_total',
    'TikTok session browsers replaced by the session pool',
    labelnames=('platform', 'scraper', 'reason', 'outcome', 'worker_id'),
)

# Set by the session pool's probe of each new session before it serves
# work (TIKTOK_SESSION_PROBE_ENABLED). Probe requests are not counted
# as scrapes; their tiktok_api_call_total series carry the scraper
# label suffixed with "_probe".
# phase: bootstrap (incl. rebuild) | recycle
# outcome: ok | failed | target_gone (every probe target is gone)
SESSION_PROBE_TOTAL: Counter = Counter(
    'tiktok_session_probe_total',
    'TikTok session probes by phase and outcome',
    labelnames=('scraper', 'phase', 'outcome'),
)

# 1 when every session failed its probe at bootstrap and all were
# admitted anyway (the probe, not the sessions, is suspect); else 0.
SESSION_PROBE_ALL_FAILED: Gauge = Gauge(
    'tiktok_session_probe_all_failed',
    'Every TikTok session failed its bootstrap probe and was admitted; '
    'while 1, failed probes on rebuild and recycle admit too',
    labelnames=('scraper', 'worker_id'),
)
