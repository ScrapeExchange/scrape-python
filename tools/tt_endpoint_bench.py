'''
Baseline benchmark of the TikTok endpoints the scrapers use.

Runs independent seed cohorts through the creator profile page (http
and browser fetch modes) and the video detail call, then reports per
endpoint, mode and proxy country: calls, usable results, valid-empty
pages, unavailable seeds, duplicates, mean and p95 attempts, p95
latency, mean bytes, requests per usable item and ``reasons``: the
failed seeds counted by the classified reason of their last attempt.

Endpoints: ``user_detail`` (a parsed creator profile, any video
count), ``user_videos`` (video refs from the profile; browser mode
only) and ``video`` (video detail). Bytes are reported separately as
``mean_body_bytes`` (raw HTTP body) and ``mean_parsed_bytes`` (size of
the serialized parsed record, where the body size is not exposed). Later scraper
changes are judged against these numbers.

Configuration comes from environment variables, a .env file or the
command line (pydantic-settings), for example::

    BENCH_CREATOR_SEEDS=user1,user2,... \\
    BENCH_VIDEO_SEEDS=7300000000000000001,... \\
    BENCH_PROXY_COUNTRIES='proxyhost1=NL' \\
    PROXY_FILES=proxies.txt uv run python tools/tt_endpoint_bench.py

Each cohort needs at least BENCH_MIN_SEEDS (default 20) distinct
seeds. Proxies are printed by host label only, never as full URLs.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import json
import math
import sys
import tempfile
import time
from collections import Counter
from dataclasses import asdict, dataclass, field
from typing import Any, Awaitable, Callable

from pydantic import AliasChoices, Field

from scrape_exchange.tiktok.tiktok_error_classification import (
    classify_tiktok_error,
)
from scrape_exchange.util import extract_proxy_ip
from tools.tt_creator_scrape import CreatorSettings

ALL_MODES: tuple[str, ...] = ('http', 'browser', 'video')
UNKNOWN_COUNTRY: str = 'unknown'
RETRY_OUTCOMES: frozenset[str] = frozenset(
    {'rate_limit', 'transient', 'soft_block'},
)


class BenchSettings(CreatorSettings):
    '''
    Configuration for ``tt_endpoint_bench.py``. Derives from the
    creator scraper's settings because browser mode passes these to
    its ``_scrape_one``, which reads creator-only fields.
    '''

    bench_creator_seeds: str = Field(
        default='',
        validation_alias=AliasChoices(
            'BENCH_CREATOR_SEEDS', 'bench_creator_seeds',
        ),
        description=(
            'Comma-separated TikTok usernames forming the creator '
            'seed cohort. Used by the http and browser runs.'
        ),
    )
    bench_video_seeds: str = Field(
        default='',
        validation_alias=AliasChoices(
            'BENCH_VIDEO_SEEDS', 'bench_video_seeds',
        ),
        description=(
            'Comma-separated numeric TikTok video ids forming the '
            'video seed cohort.'
        ),
    )
    bench_min_seeds: int = Field(
        default=20,
        ge=1,
        validation_alias=AliasChoices(
            'BENCH_MIN_SEEDS', 'bench_min_seeds',
        ),
        description=(
            'Minimum number of distinct seeds per cohort. The tool '
            'refuses to run a cohort with fewer.'
        ),
    )
    bench_max_attempts: int = Field(
        default=4,
        ge=1,
        validation_alias=AliasChoices(
            'BENCH_MAX_ATTEMPTS', 'bench_max_attempts',
        ),
        description=(
            'Maximum attempts per seed. Rate-limited, transient and '
            'soft-blocked attempts are retried on the next proxy; '
            'unavailable seeds are not retried.'
        ),
    )
    bench_modes: str = Field(
        default=','.join(ALL_MODES),
        validation_alias=AliasChoices(
            'BENCH_MODES', 'bench_modes',
        ),
        description=(
            'Comma-separated runs to perform: http (creator profile '
            'over curl-cffi), browser (creator profile in Camoufox) '
            'and video (video detail). Default: all three.'
        ),
    )
    bench_proxy_countries: str = Field(
        default='',
        validation_alias=AliasChoices(
            'BENCH_PROXY_COUNTRIES', 'bench_proxy_countries',
        ),
        description=(
            'Comma-separated <proxy host>=<ISO country code> pairs, '
            'for example proxyhost1=NL,proxyhost2=DE. Proxies not '
            "listed are reported as 'unknown'."
        ),
    )
    bench_output_json: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'BENCH_OUTPUT_JSON', 'bench_output_json',
        ),
        description=(
            'Optional path of a JSON file to write the statistics '
            'to, in addition to the table on stdout.'
        ),
    )

    @staticmethod
    def _split(value: str) -> list[str]:
        return [p.strip() for p in value.split(',') if p.strip()]

    @property
    def creator_seed_list(self) -> list[str]:
        return self._split(self.bench_creator_seeds)

    @property
    def video_seed_list(self) -> list[str]:
        return self._split(self.bench_video_seeds)

    @property
    def bench_mode_list(self) -> list[str]:
        return self._split(self.bench_modes)

    @property
    def proxy_country_map(self) -> dict[str, str]:
        result: dict[str, str] = {}
        for pair in self._split(self.bench_proxy_countries):
            host, _, country = pair.partition('=')
            if host.strip() and country.strip():
                result[host.strip()] = country.strip().upper()
        return result


class EmptyBodyError(RuntimeError):
    '''TikTok answered with an empty body (a soft block).'''

    #: True when the profile itself was fetched and parsed.
    profile_ok: bool = False


class MissingVideoListError(EmptyBodyError):
    '''Profile parsed, but TikTok withheld a non-empty video list.'''

    profile_ok: bool = True


@dataclass
class FetchResult:
    '''What one successful fetch returned.'''
    n_bytes: int
    items: int
    bytes_kind: str = 'body'
    reported_videos: int | None = None
    private: bool = False


@dataclass
class SeedRecord:
    '''Final outcome of one seed after all attempts.'''
    seed: str
    outcome: str
    attempts: int
    latencies: list[float] = field(default_factory=list)
    bytes_list: list[int] = field(default_factory=list)
    bytes_kind: str = 'body'
    profile_ok: bool = False
    proxy_country: str = UNKNOWN_COUNTRY
    # Classified reason of the seed's last failed attempt (soft_block
    # or a classify_tiktok_error reason); None when none failed.
    last_reason: str | None = None


@dataclass
class Stats:
    '''Aggregated numbers for one (endpoint, mode, country).'''
    endpoint: str
    mode: str
    proxy_country: str
    calls: int = 0
    seeds: int = 0
    usable: int = 0
    valid_empty: int = 0
    unavailable: int = 0
    failed: int = 0
    duplicates: int = 0
    mean_attempts: float = 0.0
    p95_attempts: float = 0.0
    p95_latency: float = 0.0
    mean_body_bytes: float | None = None
    mean_parsed_bytes: float | None = None
    requests_per_usable: float | None = None
    # Failed seeds counted by the reason of their last attempt.
    reasons: dict[str, int] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


FetchFn = Callable[[str, str], Awaitable[FetchResult]]
CloseFn = Callable[[], Awaitable[None]]


def classify_attempt(
    result: FetchResult | None,
    exc: BaseException | None,
    endpoint: str = 'video',
) -> str:
    '''
    Classify one attempt. The single replaceable hook: a later task
    can swap in per-endpoint validators. Returns usable, valid_empty,
    soft_block, or a ``classify_tiktok_error`` reason
    (unavailable, rate_limit, auth, signing, transient, other).

    For ``user_detail`` any parsed profile is usable. For
    ``user_videos`` a profile with refs is usable, one reporting no
    videos (or private) is valid_empty, and one that reports videos
    but yields no refs is a soft block.
    '''
    if exc is not None:
        if isinstance(exc, EmptyBodyError):
            return 'soft_block'
        return classify_tiktok_error(exc)
    if result is None or result.n_bytes <= 0:
        return 'soft_block'
    if endpoint == 'user_detail':
        return 'usable'
    if result.items > 0:
        return 'usable'
    if endpoint == 'user_videos' and not (
        result.private or result.reported_videos == 0
    ):
        return 'soft_block'
    return 'valid_empty'


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered: list[float] = sorted(values)
    rank: int = max(1, math.ceil(0.95 * len(ordered)))
    return float(ordered[rank - 1])


def _label(proxy: str) -> str:
    try:
        return extract_proxy_ip(proxy)
    except ValueError:
        return UNKNOWN_COUNTRY


async def run_cohort(
    *,
    endpoint: str,
    mode: str,
    seeds: list[str],
    fetch: FetchFn,
    proxies: list[str],
    countries: dict[str, str],
    max_attempts: int,
    min_seeds: int,
) -> list[SeedRecord]:
    '''
    Fetch every distinct seed, retrying soft failures on the next
    proxy. A repeated seed is recorded once as ``duplicate`` and
    not fetched again. Raises ValueError when the cohort has fewer
    than *min_seeds* distinct seeds.
    '''
    distinct: int = len(set(seeds))
    if distinct < min_seeds:
        raise ValueError(
            f'{endpoint}/{mode} cohort has {distinct} distinct '
            f'seeds; at least {min_seeds} are required',
        )
    if not proxies:
        raise ValueError('no proxies configured')
    records: list[SeedRecord] = []
    first: dict[str, SeedRecord] = {}
    for index, seed in enumerate(seeds):
        if seed in first:
            records.append(SeedRecord(
                seed, 'duplicate', 0,
                proxy_country=first[seed].proxy_country,
            ))
            continue
        record: SeedRecord = SeedRecord(seed, 'failed', 0)
        for attempt in range(max_attempts):
            proxy: str = proxies[(index + attempt) % len(proxies)]
            record.proxy_country = countries.get(
                _label(proxy), UNKNOWN_COUNTRY,
            )
            record.attempts += 1
            record.profile_ok = False
            started: float = time.monotonic()
            result: FetchResult | None = None
            error: BaseException | None = None
            try:
                result = await fetch(proxy, seed)
            except Exception as exc:
                error = exc
            record.latencies.append(time.monotonic() - started)
            if result is not None:
                record.bytes_list.append(result.n_bytes)
                record.bytes_kind = result.bytes_kind
                record.profile_ok = result.n_bytes > 0
            elif error is not None:
                record.profile_ok = bool(
                    getattr(error, 'profile_ok', False),
                )
            verdict: str = classify_attempt(result, error, endpoint)
            if verdict in ('usable', 'valid_empty', 'unavailable'):
                record.outcome = verdict
                break
            record.last_reason = verdict
            if verdict not in RETRY_OUTCOMES:
                break
        first[seed] = record
        records.append(record)
    return records


def derive_user_detail(records: list[SeedRecord]) -> list[SeedRecord]:
    '''
    Re-read the records of a ``user_videos`` run as ``user_detail``:
    a seed whose profile was fetched and parsed is usable whatever
    its video list did; unavailable seeds stay unavailable.
    '''
    out: list[SeedRecord] = []
    for rec in records:
        copy: SeedRecord = SeedRecord(**asdict(rec))
        if rec.outcome in ('usable', 'valid_empty') or (
            rec.outcome == 'failed' and rec.profile_ok
        ):
            copy.outcome = 'usable'
        out.append(copy)
    return out


def summarize(
    endpoint: str, mode: str, records: list[SeedRecord],
) -> list[Stats]:
    '''Group *records* by proxy country and compute the statistics.'''
    groups: dict[str, list[SeedRecord]] = {}
    for rec in records:
        groups.setdefault(rec.proxy_country, []).append(rec)
    out: list[Stats] = []
    for country in sorted(groups):
        recs: list[SeedRecord] = groups[country]
        fetched: list[SeedRecord] = [
            r for r in recs if r.outcome != 'duplicate'
        ]
        stats: Stats = Stats(endpoint, mode, country)
        stats.duplicates = len(recs) - len(fetched)
        stats.seeds = len(fetched)
        stats.usable = sum(r.outcome == 'usable' for r in fetched)
        stats.valid_empty = sum(
            r.outcome == 'valid_empty' for r in fetched
        )
        stats.unavailable = sum(
            r.outcome == 'unavailable' for r in fetched
        )
        stats.failed = sum(r.outcome == 'failed' for r in fetched)
        reasons: Counter[str] = Counter(
            r.last_reason or 'unknown'
            for r in fetched if r.outcome == 'failed'
        )
        stats.reasons = dict(sorted(reasons.items()))
        attempts: list[float] = [float(r.attempts) for r in fetched]
        stats.calls = int(sum(attempts))
        if attempts:
            stats.mean_attempts = sum(attempts) / len(attempts)
            stats.p95_attempts = _p95(attempts)
        stats.p95_latency = _p95(
            [x for r in fetched for x in r.latencies],
        )
        for kind in ('body', 'parsed'):
            sizes: list[int] = [
                x for r in fetched if r.bytes_kind == kind
                for x in r.bytes_list
            ]
            if sizes:
                setattr(
                    stats, f'mean_{kind}_bytes',
                    sum(sizes) / len(sizes),
                )
        if stats.usable:
            stats.requests_per_usable = stats.calls / stats.usable
        out.append(stats)
    return out


_COLUMNS: list[tuple[str, str]] = [
    ('endpoint', 'endpoint'), ('mode', 'mode'),
    ('proxy_country', 'country'), ('calls', 'calls'),
    ('usable', 'usable'), ('valid_empty', 'empty'),
    ('unavailable', 'unavail'), ('failed', 'failed'),
    ('duplicates', 'dups'), ('mean_attempts', 'att_mean'),
    ('p95_attempts', 'att_p95'), ('p95_latency', 'lat_p95_s'),
    ('mean_body_bytes', 'body_bytes'),
    ('mean_parsed_bytes', 'parsed_bytes'),
    ('requests_per_usable', 'req/usable'),
    ('reasons', 'reasons'),
]


def _cell(value: Any) -> str:
    if value is None:
        return '-'
    if isinstance(value, dict):
        if not value:
            return '-'
        return ','.join(f'{k}:{n}' for k, n in sorted(value.items()))
    if isinstance(value, float):
        return f'{value:.2f}'
    return str(value)


def format_table(stats: list[Stats]) -> str:
    '''Render *stats* as a fixed-width text table.'''
    rows: list[list[str]] = [[h for _, h in _COLUMNS]]
    for s in stats:
        d: dict[str, Any] = s.as_dict()
        rows.append([_cell(d[k]) for k, _ in _COLUMNS])
    widths: list[int] = [
        max(len(r[i]) for r in rows) for i in range(len(_COLUMNS))
    ]
    return '\n'.join(
        '  '.join(c.ljust(w) for c, w in zip(r, widths)).rstrip()
        for r in rows
    )


def _limiter(settings: BenchSettings) -> Any:
    from scrape_exchange.tiktok.tiktok_rate_limiter import (
        TikTokRateLimiter,
    )
    return TikTokRateLimiter(
        state_dir=settings.rate_limiter_state_dir,
        redis_dsn=settings.redis_dsn,
    )


async def _http_fetch_factory(
    settings: BenchSettings,
) -> tuple[FetchFn, CloseFn]:
    from scrape_exchange.tiktok.tiktok_types import TikTokCallType
    from tools import tt_creator_scrape as cs

    limiter: Any = _limiter(settings)
    fetcher: cs.HttpCreatorFetcher = cs.HttpCreatorFetcher(
        limiter, 'bench',
    )

    async def fetch(proxy: str, seed: str) -> FetchResult:
        await limiter.acquire(TikTokCallType.CREATOR_API, proxy=proxy)
        html: str = await fetcher._profile_html(proxy, seed)
        if not html:
            raise EmptyBodyError('empty response body')
        creator: Any = cs._creator_from_detail(
            cs._rehydration_user_detail(html), seed,
        )
        return FetchResult(
            len(html.encode()), 1,
            reported_videos=creator.video_count,
        )

    return fetch, fetcher.close


async def _pool(
    settings: BenchSettings, call_type: Any,
) -> tuple[Any, tempfile.TemporaryDirectory]:
    from scrape_exchange.tiktok.tiktok_session_pool import (
        TikTokSessionPool,
    )
    state_dir: tempfile.TemporaryDirectory = (
        tempfile.TemporaryDirectory()
    )
    pool: TikTokSessionPool = TikTokSessionPool(
        proxies=list(settings.proxies),
        state_dir=state_dir.name,
        ms_token_ttl_seconds=settings.ms_token_ttl_seconds,
        rate_limiter=_limiter(settings),
        scraper_label='endpoint_bench',
        api_call_type=call_type,
        bootstrap_timeout_ms=settings.session_bootstrap_timeout_ms,
    )
    await pool.bootstrap()
    return pool, state_dir


async def _browser_fetch_factory(
    settings: BenchSettings,
) -> tuple[FetchFn, CloseFn]:
    from scrape_exchange.tiktok.tiktok_types import TikTokCallType
    from tools import tt_creator_scrape as cs

    pool, state_dir = await _pool(
        settings, TikTokCallType.CREATOR_API,
    )
    fetcher: cs.BrowserCreatorFetcher = cs.BrowserCreatorFetcher(pool)

    async def fetch(proxy: str, seed: str) -> FetchResult:
        try:
            creator: Any = await fetcher.scrape(
                proxy, seed, settings,  # type: ignore[arg-type]
            )
        except cs.TikTokVideoListResponseError as exc:
            raise MissingVideoListError(str(exc)) from exc
        # Bytes are the size of the parsed record, not of the
        # network transfer; the browser does not expose that.
        size: int = len(json.dumps(creator.to_dict()).encode())
        return FetchResult(
            size, len(creator.videos or []), bytes_kind='parsed',
            reported_videos=creator.video_count,
            private=bool(creator.private_account),
        )

    async def close() -> None:
        await fetcher.close()
        state_dir.cleanup()

    return fetch, close


async def _video_fetch_factory(
    settings: BenchSettings,
) -> tuple[FetchFn, CloseFn]:
    from scrape_exchange.tiktok.tiktok_types import TikTokCallType
    from tools import tt_video_scrape as vs

    pool, state_dir = await _pool(settings, TikTokCallType.VIDEO_API)

    async def fetch(proxy: str, seed: str) -> FetchResult:
        async with pool.session_for(proxy) as api:
            payload: dict = await vs._fetch_video_payload(api, seed)
        if not payload:
            raise EmptyBodyError('empty response body')
        return FetchResult(
            len(json.dumps(payload).encode()), 1,
            bytes_kind='parsed',
        )

    async def close() -> None:
        await pool.shutdown()
        state_dir.cleanup()

    return fetch, close


async def run_bench(settings: BenchSettings) -> list[Stats]:
    '''Run every configured mode and return the combined stats.'''
    modes: list[str] = settings.bench_mode_list
    unknown: list[str] = [m for m in modes if m not in ALL_MODES]
    if unknown:
        raise ValueError(f'unknown bench mode(s): {unknown}')
    plan: dict[str, tuple[str, str, Callable[..., Any], list[str]]] = {
        'http': ('user_detail', 'http', _http_fetch_factory,
                 settings.creator_seed_list),
        'browser': ('user_videos', 'browser', _browser_fetch_factory,
                    settings.creator_seed_list),
        'video': ('video', 'detail', _video_fetch_factory,
                  settings.video_seed_list),
    }
    proxies: list[str] = [
        p for p in settings.proxies if not p.startswith('local://')
    ]
    # Fail on a short cohort before launching any browser.
    for name in modes:
        endpoint, mode, _, seeds = plan[name]
        if len(set(seeds)) < settings.bench_min_seeds:
            raise ValueError(
                f'{endpoint}/{mode} cohort has {len(set(seeds))} '
                f'distinct seeds; at least '
                f'{settings.bench_min_seeds} are required',
            )
    all_stats: list[Stats] = []
    for name in modes:
        endpoint, mode, factory, seeds = plan[name]
        fetch, close = await factory(settings)
        try:
            records: list[SeedRecord] = await run_cohort(
                endpoint=endpoint, mode=mode, seeds=seeds,
                fetch=fetch, proxies=proxies,
                countries=settings.proxy_country_map,
                max_attempts=settings.bench_max_attempts,
                min_seeds=settings.bench_min_seeds,
            )
        finally:
            await close()
        all_stats.extend(summarize(endpoint, mode, records))
        if endpoint == 'user_videos':
            all_stats.extend(summarize(
                'user_detail', mode, derive_user_detail(records),
            ))
    return all_stats


def load_settings() -> BenchSettings:
    '''Load settings; exit 2 with a one-line error on bad proxies.'''
    try:
        return BenchSettings()
    except (FileNotFoundError, OSError) as exc:
        print(
            f'error: cannot load proxies from PROXY_FILES: {exc}',
            file=sys.stderr,
        )
        sys.exit(2)


def main() -> None:
    '''Entry point: run the benchmark, print the table, write JSON.'''
    settings: BenchSettings = load_settings()
    try:
        stats: list[Stats] = asyncio.run(run_bench(settings))
    except ValueError as exc:
        print(f'error: {exc}', file=sys.stderr)
        sys.exit(2)
    print(format_table(stats))
    if settings.bench_output_json:
        with open(settings.bench_output_json, 'w') as out:
            json.dump([s.as_dict() for s in stats], out, indent=2)


if __name__ == '__main__':
    main()
