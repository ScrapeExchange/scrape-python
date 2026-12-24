'''
Class to parse the data returned by the Innertube API for the channel tabs
(Videos, Shorts, Live, Courses, Podcasts, Playlists, Posts, Store) and extract
the video IDs, playlist data, course data, post data, and product data.

:maintainer: Boinko <boinko@scrape.exchange>
:copyright: Copyright 2026
:license: GPLv3
'''

import asyncio
import functools
import logging
import random
import ssl
import threading
from concurrent.futures import ThreadPoolExecutor
from logging import Logger
from logging import getLogger
import time
from typing import Any, Awaitable, Callable, Final

import httpx2
from prometheus_client import Counter, Histogram

from innertube import InnerTube
from innertube.errors import RequestError as InnerTubeRequestError
from innertube.locale import Locale

from scrape_exchange._lazy_async_pool import _LazyAsyncPool
from scrape_exchange.connectivity import log_failure
from scrape_exchange.proxy_loader import _POOLED_HTTPX_LIMITS
from scrape_exchange.youtube.youtube_types import YouTubeChannelPageType
from scrape_exchange.youtube.channel_errors import (
    ChannelNotFoundError,
    ChannelRedirectedError,
    ChannelTerminatedError,
    raise_for_channel_alert,
    raise_for_channel_redirect,
)

from .youtube_client import (
    ANDROID_CLIENT_VERSION,
    ANDROID_USER_AGENT,
    AsyncYouTubeClient,
    INNERTUBE_CLIENT_NAME,
    INNERTUBE_CLIENT_VERSION,
    METRIC_YT_REQUEST_DURATION,
    _get_scraper,
    generate_visitor_info,
)
from scrape_exchange.wait_tracking import ScrapeTimer
from scrape_exchange.worker_id import get_worker_id
from scrape_exchange.proxy_loader import proxy_file_label
from scrape_exchange.proxy_phase_metrics import (
    install_innertube_phase_tracing,
)
from scrape_exchange.util import (
    extract_proxy_ip,
    extract_proxy_port,
    proxy_network_for,
)
from scrape_exchange.watchdog import Watchdog
from .youtube_cookiejar import YouTubeCookieJar
from .youtube_rate_limiter import YouTubeRateLimiter, YouTubeCallType
from .privacy import is_topic_channel_title
from .youtube_playlist import YouTubePlaylist
from .youtube_course import YouTubeCourse
from .youtube_post import YouTubePost
from .youtube_product import YouTubeProduct

_LOGGER: Logger = getLogger(__name__)

CHANNEL_TAB_DURATION: Histogram = Histogram(
    'channel_tab_scrape_duration_seconds',
    'Duration of one YouTube channel tab scrape, not counting time '
    'spent waiting for rate-limiter tokens or in backoff sleeps.',
    [
        'platform', 'scraper', 'entity', 'tab',
        'outcome', 'worker_id',
    ],
    buckets=(
        0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
        10.0, 30.0, 60.0, 120.0, 300.0,
    ),
)
CHANNEL_TAB_PAGES: Counter = Counter(
    'channel_tab_pages_total',
    'YouTube channel tab pages fetched by page type.',
    [
        'platform', 'scraper', 'entity', 'tab',
        'page_type', 'outcome', 'worker_id',
    ],
)
CHANNEL_TAB_ITEMS: Counter = Counter(
    'channel_tab_items_total',
    'Items parsed from YouTube channel tabs.',
    [
        'platform', 'scraper', 'entity', 'tab',
        'item_type', 'worker_id',
    ],
)

CHANNEL_TAB_EARLY_STOPS: Counter = Counter(
    'channel_tab_early_stops_total',
    'Channel tabs whose paging stopped before the last page: '
    'reason=known (Latest order, a page held only known IDs), '
    'reason=limit (Oldest order, first-scrape ID cap reached) or '
    'reason=error (a full listing page failed; the listing resumes '
    'from that page on the next scrape).',
    ['platform', 'scraper', 'entity', 'tab', 'reason', 'worker_id'],
)
CHANNEL_LISTING_RESUMES: Counter = Counter(
    'channel_listing_resumes_total',
    'Full channel listing tabs started from a saved resume point: '
    'outcome=resumed (the saved continuation token worked), '
    'expired (YouTube rejected it; the tab restarted from its first '
    'page) or skipped (the tab was listed by an earlier scrape).',
    ['platform', 'scraper', 'entity', 'tab', 'outcome', 'worker_id'],
)

# Returns the subset of the given video IDs that are already known
# (on the exchange, uploaded, queued or scraped locally).
KnownVideoIdsFn = Callable[[list[str]], Awaitable[set[str]]]

# Called every LISTING_CHECKPOINT_PAGES continuation pages of a
# resumable full listing with the tab, the continuation token of its
# next page and the video IDs found since the previous checkpoint.
ListingCheckpointFn = Callable[[str, str, set[str]], Awaitable[None]]

LISTING_CHECKPOINT_PAGES: Final[int] = 100
# Listing state of a tab whose full listing reached its last page.
LISTING_TAB_DONE: Final[str] = ''

# Tabs whose items are paginated as a video listing: they are paged to
# the end, their continuation token is resumable and they carry the
# channel's video IDs. 'uploads' is the synthetic tab of a topic
# channel, built from its uploads playlist instead of a channel tab.
LISTING_TABS: Final[frozenset[str]] = frozenset(
    {'videos', 'shorts', 'live', 'uploads'},
)

# Listing tabs whose items can be ordered via the 'Latest' / 'Oldest'
# sort chips, which the uploads playlist does not have.
SORTABLE_TABS: Final[frozenset[str]] = frozenset(
    {'videos', 'shorts', 'live'},
)

# The synthetic tab holding a topic channel's tracks: it has no Videos
# tab, so its uploads playlist is listed in its place.
UPLOADS_TAB: Final[str] = 'uploads'
# The Home tab, which is the only one a topic channel has. It is not
# paged as a listing; its 'Albums & Singles' shelf holds the playlists.
HOME_TAB: Final[str] = 'home'
# An uploads playlist is browsed as 'VL' + 'UU' + the channel ID
# without its 'UC' prefix.
UPLOADS_BROWSE_PREFIX: Final[str] = 'VLUU'
LATEST_CHIP_TEXT: Final[str] = 'latest'
OLDEST_CHIP_TEXT: Final[str] = 'oldest'

_KNOWN_TAB_LABELS: Final[set[str]] = {
    'courses',
    'home',
    'live',
    'playlists',
    'podcasts',
    'posts',
    'shorts',
    'store',
    'uploads',
    'videos',
}


def _is_trailing_continuation(item: dict[str, any]) -> bool:
    '''True when *item* is a page's trailing 'load more' item, in
    either of the two renderers YouTube uses for it.'''

    return (
        'continuationItemRenderer' in item
        or 'continuationItemViewModel' in item
    )


def _keep_richest(
    found: dict[str, YouTubePlaylist], playlist: YouTubePlaylist,
) -> None:
    '''Record *playlist* under its ID, keeping the entry that knows the
    most about it (the shelf lockup carries the song count, the album
    panel's grid item often does not).'''

    playlist_id: str | None = playlist.playlist_id
    if playlist_id is None:
        return
    existing: YouTubePlaylist | None = found.get(playlist_id)
    if existing is None or (
        existing.video_count or 0
    ) < (playlist.video_count or 0):
        found[playlist_id] = playlist


def _token_rejected(exc: BaseException) -> bool:
    '''True when a browse failed because InnerTube rejected the
    request (HTTP 400), as it does for an expired continuation
    token, rather than for a transient reason.'''

    error: BaseException | None = exc
    while error is not None:
        if isinstance(error, InnerTubeRequestError):
            return error.error.code == 400
        error = error.__cause__
    return False


def _tab_metric_label(title: str) -> str:
    '''Return a low-cardinality Prometheus label for a tab title.'''

    normalised: str = title.strip().lower().replace(' ', '_')
    if normalised in _KNOWN_TAB_LABELS:
        return normalised
    return 'other'


def _tab_metric_base(tab: str) -> dict[str, str]:
    return {
        'platform': 'youtube',
        'scraper': _get_scraper(),
        'entity': 'channel',
        'tab': tab,
        'worker_id': get_worker_id(),
    }


class YouTubeChannelTabs:
    def __init__(
        self, channel_id: str, proxy: str | None = None,
        known_video_ids: KnownVideoIdsFn | None = None,
        oldest_first_limit: int = 0,
        listing_resume: dict[str, str] | None = None,
        on_listing_checkpoint: ListingCheckpointFn | None = None,
    ) -> None:
        '''
        :param known_video_ids: when set, the videos, shorts and live
            tabs are paged in 'Latest' order and paging stops after
            the first page whose video IDs are all known.
        :param oldest_first_limit: when > 0, the videos, shorts and
            live tabs are paged in 'Oldest' order and each yields at
            most this many video IDs. Takes precedence over
            ``known_video_ids``.
        :param listing_resume: when not None, a full listing (neither
            ``known_video_ids`` nor ``oldest_first_limit``) of the
            videos, shorts and live tabs is resumable: a tab with a
            saved continuation token continues from it, a tab saved as
            :data:`LISTING_TAB_DONE` is skipped, and a page that fails
            after its retries stops the tab instead of raising. See
            :attr:`listing_state`.
        :param on_listing_checkpoint: called during a resumable full
            listing every :data:`LISTING_CHECKPOINT_PAGES` pages.
        '''
        self.channel_id: str = channel_id
        self.proxy: str | None = (
            proxy
            or YouTubeRateLimiter.get().select_proxy(YouTubeCallType.BROWSE)
        )
        # None: every request borrows the proxy's current pooled
        # client (see :attr:`client`). Assigning ``client`` pins one.
        self._client: InnerTube | None = None
        # Warm up the pooled client (cookie jar, visitor id).
        self.get_innertube_client()
        self.client_request_count: int = 0
        self.tabs: list[dict[str, any]] = []
        self.known_video_ids: KnownVideoIdsFn | None = known_video_ids
        self.oldest_first_limit: int = max(0, oldest_first_limit)
        # False when at least one tab stopped paging early, so the
        # scraped video IDs are not the channel's full inventory.
        self.enumeration_complete: bool = True
        self.resumable_listing: bool = (
            listing_resume is not None
            and known_video_ids is None
            and self.oldest_first_limit == 0
        )
        self.listing_resume: dict[str, str] = dict(listing_resume or {})
        self.on_listing_checkpoint: ListingCheckpointFn | None = (
            on_listing_checkpoint
        )
        # Per listed tab after a resumable full listing:
        # LISTING_TAB_DONE when the tab reached its last page (in this
        # or an earlier scrape), else the continuation token to resume
        # from.
        self.listing_state: dict[str, str] = {}
        # Lowercase titles of the tabs whose scrape failed in this
        # scrape; their content is missing from the result.
        self.failed_tabs: set[str] = set()
        # True when the channel is a YouTube topic channel, set from
        # the browse response's title. Its tracks are listed from the
        # uploads playlist instead of a Videos tab.
        self.is_topic: bool = False

    @property
    def listing_complete(self) -> bool:
        '''True when a resumable full listing has reached the last page
        of every listed tab, possibly over several scrapes.'''

        return self.resumable_listing and not (
            self.failed_tabs & LISTING_TABS
        ) and all(
            state == LISTING_TAB_DONE
            for state in self.listing_state.values()
        )

    @property
    def client(self) -> InnerTube:
        '''The pinned client, else the proxy's current pooled client.'''

        if self._client is not None:
            return self._client
        return pooled_innertube_for_entry(self.proxy)

    @client.setter
    def client(self, value: InnerTube) -> None:
        self._client = value

    def get_innertube_client(self) -> InnerTube:
        '''
        Return the pooled Innertube client for ``self.proxy``.

        The pool factory in this module handles cookie-jar load and
        a single VISITOR_INFO1_LIVE per proxy at first creation, so
        repeated calls reuse the warmed-up TCP/TLS session — the
        keep-alive ``MAX_KEEPALIVE_REQUESTS`` rotation that this
        method previously performed is intentionally collapsed
        (see the design spec for the trade-off discussion).

        :returns: An instance of the Innertube client.
        '''

        self.client_request_count = 0
        if not self.proxy:
            _LOGGER.warning(
                'No proxies configured, proceeding without proxies'
            )
        return pooled_innertube_for_entry(self.proxy)

    async def browse_channel(self) -> dict[str, any]:
        '''
        Browse the channel via InnerTube and return the full page data
        (header, metadata, tabs).  Also stores the tabs list on the instance
        for later use by ``scrape_loaded_tabs()``.

        :returns: the full InnerTube browse response for the channel
        :raises: RuntimeError if the tabs cannot be extracted
        '''

        channel_data: dict = await self._browse()

        metadata: dict = channel_data.get(
            'metadata', {},
        ).get('channelMetadataRenderer', {})
        self.is_topic = is_topic_channel_title(metadata.get('title'))

        self.tabs = channel_data.get(
            'contents', {}
        ).get(
            'twoColumnBrowseResultsRenderer', {}
        ).get(
            'tabs', []
        )

        if not self.tabs:
            # A removed or unknown channel comes back as an ERROR alert
            # without tabs; report it as such, not as a parse failure.
            raise_for_channel_alert(channel_data, self.channel_id)
            raise_for_channel_redirect(channel_data, self.channel_id)
            raise RuntimeError(
                f'Failed to extract tabs for channel: {self.channel_id}'
            )

        return channel_data

    async def scrape_loaded_tabs(self) -> tuple[
        set[str], set[str], set[YouTubePlaylist], set[YouTubeCourse],
        set[YouTubePost], set[YouTubeProduct]
    ]:
        '''
        Iterate over previously loaded tabs and scrape their content.
        ``browse_channel()`` or ``get_page_tabs()`` must have been called
        first.

        :returns: (video_ids, podcast_ids, playlists, courses, posts, products)
        :raises: RuntimeError if tabs have not been loaded
        '''

        if not self.tabs:
            raise RuntimeError(
                'Tabs not loaded — call browse_channel() first'
            )

        return await self._scrape_tabs(self.tabs)

    @staticmethod
    async def scrape_content(
        channel_id: str, proxies: list[str] | None = None
    ) -> tuple[
        set[str], set[str], set[YouTubePlaylist], set[YouTubeCourse],
        set[YouTubePost], set[YouTubeProduct]
    ]:
        proxy: str | None = (
            YouTubeRateLimiter.get().select_proxy(YouTubeCallType.BROWSE)
            or (random.choice(proxies) if proxies else None)
        )
        instance = YouTubeChannelTabs(channel_id, proxy)
        await instance.browse_channel()
        return await instance.scrape_loaded_tabs()

    async def _scrape_tabs(self, tabs: list[dict[str, any]]) -> tuple[
        set[str], set[str], set[YouTubePlaylist], set[YouTubeCourse],
        set[YouTubePost], set[YouTubeProduct]
    ]:
        extra: dict[str, str] = {'channel_id': self.channel_id}
        tab_tasks: list[tuple[str, asyncio.Task[
            tuple[
                set[str], set[str], set[YouTubePlaylist],
                set[YouTubeCourse], set[YouTubePost],
                set[YouTubeProduct],
            ]
        ]]] = []
        for tab in tabs:
            tab_renderer: dict[str, any] = tab.get('tabRenderer')

            if not tab_renderer:
                _LOGGER.debug(
                    'Channel has a tab without a tabRenderer, '
                    'skipping tab',
                    extra=extra | {
                        'title': tab.get('title', ''),
                    }
                )
                continue

            title: str = tab_renderer.get('title', '').lower()
            if title == 'home':
                continue
            if self._listed_before(title):
                continue

            tab_tasks.append((title, asyncio.create_task(
                self._scrape_tab(tab_renderer, title),
            )))

        # A topic channel has no Videos/Shorts/Live tabs: its tracks are
        # listed from the uploads playlist instead.
        uploads_task: asyncio.Task[set[str]] | None = None
        if self.is_topic and not self._listed_before(UPLOADS_TAB):
            uploads_task = asyncio.create_task(self._scrape_uploads())

        # A topic channel's albums live on the Home tab's 'Albums &
        # Singles' shelf, which the tab loop skips.
        home_task: asyncio.Task[set[YouTubePlaylist]] | None = None
        home_tab: dict[str, any] | None = (
            self._home_tab_renderer() if self.is_topic else None
        )
        if home_tab is not None:
            home_task = asyncio.create_task(
                self._scrape_home_playlists(home_tab),
            )

        video_ids: set[str] = set()
        podcast_ids: set[str] = set()
        playlists: set[YouTubePlaylist] = set()
        courses: set[YouTubeCourse] = set()
        posts: set[YouTubePost] = set()
        products: set[YouTubeProduct] = set()
        side_tasks: list[asyncio.Task] = [
            task for task in (uploads_task, home_task) if task is not None
        ]
        try:
            await self._collect_tab_results(
                tab_tasks, video_ids, podcast_ids, playlists, courses,
                posts, products,
            )
            if uploads_task is not None:
                video_ids.update(await uploads_task)
            if home_task is not None:
                playlists.update(await home_task)
        finally:
            # A tab that ended the scrape (channel gone, cancelled)
            # must not leave the uploads and Home tasks browsing.
            for task in side_tasks:
                task.cancel()
            await asyncio.gather(*side_tasks, return_exceptions=True)

        return video_ids, podcast_ids, playlists, courses, posts, products

    async def _collect_tab_results(
        self,
        tab_tasks: list[tuple[str, asyncio.Task]],
        video_ids: set[str],
        podcast_ids: set[str],
        playlists: set[YouTubePlaylist],
        courses: set[YouTubeCourse],
        posts: set[YouTubePost],
        products: set[YouTubeProduct],
    ) -> None:
        '''Await the tab tasks and add their content to the sets. A
        tab reporting the channel gone (or a cancellation) is raised.'''

        extra: dict[str, str] = {'channel_id': self.channel_id}
        results: list = await asyncio.gather(
            *(task for _title, task in tab_tasks),
            return_exceptions=True,
        )
        title: str
        result: Any
        for (title, _task), result in zip(tab_tasks, results):
            if isinstance(result, (
                asyncio.CancelledError, ChannelNotFoundError,
                ChannelTerminatedError, ChannelRedirectedError,
            )):
                raise result
            if isinstance(result, BaseException):
                # The tab reported rather than returned a result: keep
                # the other tabs' content and record the failure.
                self.failed_tabs.add(title)
                self.enumeration_complete = False
                log_failure(
                    _LOGGER, result,
                    'Channel tab raised; the other tabs keep their '
                    'content',
                    exc=result,
                    extra=extra | {'tab': title},
                )
                continue
            (
                tab_video_ids, tab_podcast_ids,
                tab_playlists, tab_courses, tab_posts,
                tab_products,
            ) = result
            video_ids.update(tab_video_ids)
            podcast_ids.update(tab_podcast_ids)
            playlists.update(tab_playlists)
            courses.update(tab_courses)
            posts.update(tab_posts)
            products.update(tab_products)

    def _listed_before(self, title: str) -> bool:
        '''True when an earlier scrape of this resumable full listing
        reached the last page of tab *title*, so it is not paged again;
        its video IDs come from the channel's previous record.'''

        if not (
            self.resumable_listing
            and title in LISTING_TABS
            and self.listing_resume.get(title) == LISTING_TAB_DONE
        ):
            return False
        self.listing_state[title] = LISTING_TAB_DONE
        self.enumeration_complete = False
        CHANNEL_LISTING_RESUMES.labels(
            **_tab_metric_base(title), outcome='skipped',
        ).inc()
        return True

    async def _scrape_tab(
        self, tab_renderer: dict[str, any], title: str,
    ) -> tuple[
        set[str], set[str], set[YouTubePlaylist],
        set[YouTubeCourse], set[YouTubePost],
        set[YouTubeProduct],
    ]:
        tab_timer: ScrapeTimer = ScrapeTimer.start()
        tab_label: str = _tab_metric_label(title)
        metric_base: dict[str, str] = _tab_metric_base(tab_label)
        outcome: str = 'success'
        active_page_type: str | None = None
        video_ids: set[str] = set()
        extra: dict[str, str] = {'channel_id': self.channel_id}

        try:
            params: str = tab_renderer[
                'endpoint'
            ]['browseEndpoint']['params']
            active_page_type = 'initial'
            page_data: dict = await self._browse(params=params)
            active_page_type = None
            CHANNEL_TAB_PAGES.labels(
                **metric_base,
                page_type='initial',
                outcome='success',
            ).inc()
            page_tab: dict[str, any] = self.get_tab(page_data, title)

            if title == 'playlists':
                playlists: set[YouTubePlaylist] = await self._page_playlists(
                    self._get_playlist_items(page_tab),
                    metric_base, title,
                )
                CHANNEL_TAB_ITEMS.labels(
                    **metric_base,
                    item_type='playlist',
                ).inc(len(playlists))
                _LOGGER.debug(
                    'Parsed playlists',
                    extra=extra | {'playlists_length': len(playlists)}
                )
                return video_ids, set(), playlists, set(), set(), set()
            if title == 'courses':
                courses: set[YouTubeCourse] = (
                    self._get_course_items(page_tab)
                )
                CHANNEL_TAB_ITEMS.labels(
                    **metric_base,
                    item_type='course',
                ).inc(len(courses))
                _LOGGER.debug(
                    'Parsed courses',
                    extra=extra | {'courses_length': len(courses)}
                )
                return video_ids, set(), set(), courses, set(), set()
            if title == 'posts':
                posts: set[YouTubePost] = self._get_post_items(
                    page_tab,
                )
                CHANNEL_TAB_ITEMS.labels(
                    **metric_base,
                    item_type='post',
                ).inc(len(posts))
                _LOGGER.debug(
                    'Parsed posts',
                    extra=extra | {'posts_length': len(posts)}
                )
                return video_ids, set(), set(), set(), posts, set()
            if title == 'store':
                products: set[YouTubeProduct] = (
                    self._get_product_items(page_tab)
                )
                CHANNEL_TAB_ITEMS.labels(
                    **metric_base,
                    item_type='product',
                ).inc(len(products))
                _LOGGER.debug(
                    'Parsed merch products',
                    extra=extra | {'products_length': len(products)}
                )
                return video_ids, set(), set(), set(), set(), products

            contents: list = page_tab.get(
                'content', {}
            ).get(
                'richGridRenderer', {}
            ).get('contents', [])

            if not contents:
                _LOGGER.debug(
                    'No contents found for channel tab',
                    extra=extra | {'title': title}
                )
                return video_ids, set(), set(), set(), set(), set()

            if title == 'podcasts':
                podcast_ids: set[str] = self._get_podcast_ids(
                    contents,
                )
                CHANNEL_TAB_ITEMS.labels(
                    **metric_base,
                    item_type='podcast_id',
                ).inc(len(podcast_ids))
                _LOGGER.debug(
                    'Parsed podcasts',
                    extra=extra | {
                        'podcast_ids_length': len(podcast_ids)
                    }
                )
                return video_ids, podcast_ids, set(), set(), set(), set()

            latest_order: bool = False
            id_limit: int = 0
            if title in SORTABLE_TABS and self.oldest_first_limit:
                id_limit = self.oldest_first_limit
                active_page_type = 'sort'
                contents, _ = await self._sorted_contents(
                    page_tab, contents, metric_base, OLDEST_CHIP_TEXT,
                )
                active_page_type = None
            elif self.known_video_ids and title in SORTABLE_TABS:
                active_page_type = 'sort'
                contents, latest_order = await self._sorted_contents(
                    page_tab, contents, metric_base, LATEST_CHIP_TEXT,
                )
                active_page_type = None
            if not contents:
                return video_ids, set(), set(), set(), set(), set()

            continuation_token: str = self.get_continuation_token(
                contents[-1],
            )
            if _is_trailing_continuation(contents[-1]):
                contents = contents[:-1]

            _LOGGER.debug(
                'Parsed videos or shorts',
                extra=extra | {'contents_length': len(contents)}
            )
            page_ids: list[str] = []
            for content in contents:
                video_id = self._extract_video_id(content, title)
                if video_id:
                    page_ids.append(video_id)
            if await self._stop_after_page(
                page_ids, video_ids, continuation_token,
                latest_order, id_limit, metric_base, title,
            ):
                continuation_token = ''

            listing: bool = (
                self.resumable_listing and title in LISTING_TABS
            )
            # Subsequent pages for one tab keep their tab-local order.
            await self._page_continuations(
                title, continuation_token, video_ids, latest_order,
                id_limit, metric_base, listing,
            )
            if listing and title not in self.listing_state:
                self.listing_state[title] = LISTING_TAB_DONE

            CHANNEL_TAB_ITEMS.labels(
                **metric_base,
                item_type='video_id',
            ).inc(len(video_ids))
            if title in self.failed_tabs:
                # Paging stopped at a failed page: the tab did not
                # finish, whatever IDs it collected.
                outcome = 'failure'
            return video_ids, set(), set(), set(), set(), set()
        except (
            asyncio.CancelledError, ChannelNotFoundError,
            ChannelTerminatedError, ChannelRedirectedError,
        ):
            outcome = 'failure'
            if active_page_type is not None:
                CHANNEL_TAB_PAGES.labels(
                    **metric_base,
                    page_type=active_page_type,
                    outcome='failure',
                ).inc()
            raise
        except Exception as exc:
            # This tab failed; the content the other tabs collected is
            # still worth keeping, so the scrape carries on without it.
            outcome = 'failure'
            if active_page_type is not None:
                CHANNEL_TAB_PAGES.labels(
                    **metric_base,
                    page_type=active_page_type,
                    outcome='failure',
                ).inc()
            self._mark_tab_failed(metric_base, title)
            log_failure(
                _LOGGER, exc,
                'Channel tab failed; the other tabs keep their content',
                exc=exc,
                extra=extra | {'tab': title},
            )
            return video_ids, set(), set(), set(), set(), set()
        finally:
            CHANNEL_TAB_DURATION.labels(
                **metric_base,
                outcome=outcome,
            ).observe(tab_timer.active())

    def _home_tab_renderer(self) -> dict[str, any] | None:
        '''The Home tab's tabRenderer, already loaded by
        :meth:`browse_channel`; None when the channel has none.'''

        for tab in self.tabs:
            tab_renderer: dict[str, any] = tab.get('tabRenderer', {})
            if tab_renderer.get('title', '').lower() == HOME_TAB:
                return tab_renderer
        return None

    async def _scrape_home_playlists(
        self, home_tab: dict,
    ) -> set[YouTubePlaylist]:
        '''Collect the playlists of a topic channel's Home tab.

        Every lockup :meth:`YouTubePlaylist.from_innertube` accepts (an
        album is a playlist) is collected from the shelves already
        loaded, so no browse is needed for the first page. A shelf whose
        engagement panel holds a continuation token is then paged to the
        end: those pages list ``gridPlaylistRenderer`` items, parsed by
        :meth:`YouTubePlaylist.from_grid_playlist`.

        A page that fails keeps the playlists collected before it and
        marks the Home tab failed; a token that repeats the last one
        stops paging.

        :param home_tab: the Home tab's tabRenderer dict
        :returns: the playlists found, shelf and panel pages combined
        '''

        metric_base: dict[str, str] = _tab_metric_base(HOME_TAB)
        extra: dict[str, str] = {
            'channel_id': self.channel_id, 'tab': HOME_TAB,
        }
        tab_timer: ScrapeTimer = ScrapeTimer.start()
        outcome: str = 'success'
        # Keyed by playlist ID: the shelf lockup and the panel's grid
        # item describe the same album with different detail, and the
        # lockup carries the song count.
        found: dict[str, YouTubePlaylist] = {}
        try:
            for shelf in self._home_shelves(home_tab):
                for item in shelf.get(
                    'content', {},
                ).get(
                    'horizontalListRenderer', {},
                ).get('items', []):
                    playlist: YouTubePlaylist | None = (
                        YouTubePlaylist.from_innertube(
                            item, self.channel_id,
                        )
                    )
                    if playlist:
                        _keep_richest(found, playlist)
                panel_token: str = self._panel_token(shelf)
                if panel_token:
                    for playlist in await self._page_album_panel(
                        panel_token, metric_base,
                    ):
                        _keep_richest(found, playlist)
        except Exception as exc:
            outcome = 'failure'
            self._mark_tab_failed(metric_base, HOME_TAB)
            log_failure(
                _LOGGER, exc,
                'Home tab playlists failed; keeping what was collected',
                exc=exc,
                extra=extra,
            )
        finally:
            CHANNEL_TAB_DURATION.labels(
                **metric_base, outcome=outcome,
            ).observe(tab_timer.active())

        CHANNEL_TAB_ITEMS.labels(
            **metric_base, item_type='playlist',
        ).inc(len(found))
        return set(found.values())

    async def _page_album_panel(
        self, panel_token: str, metric_base: dict[str, str],
    ) -> set[YouTubePlaylist]:
        '''Page one shelf's album panel from *panel_token* to the
        end, returning the albums it lists.'''

        found: set[YouTubePlaylist] = set()
        seen_tokens: set[str] = set()
        token: str = panel_token
        while token and token not in seen_tokens:
            seen_tokens.add(token)
            try:
                panel_data: dict = await self._browse(
                    continuation_token=token,
                )
            except Exception as exc:
                CHANNEL_TAB_PAGES.labels(
                    **metric_base,
                    page_type='continuation',
                    outcome='failure',
                ).inc()
                self._mark_tab_failed(metric_base, HOME_TAB)
                log_failure(
                    _LOGGER, exc,
                    'Album panel page failed; keeping the albums '
                    'collected before it',
                    exc=exc,
                    extra={
                        'channel_id': self.channel_id,
                        'albums_found': len(found),
                    },
                )
                return found
            CHANNEL_TAB_PAGES.labels(
                **metric_base,
                page_type='continuation',
                outcome='success',
            ).inc()
            items: list = self._panel_items(panel_data)
            if not items:
                return found
            token = (
                self.get_continuation_token(items[-1])
                if _is_trailing_continuation(items[-1]) else ''
            )
            if _is_trailing_continuation(items[-1]):
                items = items[:-1]
            for item in items:
                playlist: YouTubePlaylist | None = (
                    YouTubePlaylist.from_grid_playlist(
                        item, self.channel_id,
                    )
                )
                if playlist:
                    found.add(playlist)
        return found

    @staticmethod
    def _home_shelves(home_tab: dict) -> list:
        '''The shelfRenderer dicts of a Home tab.'''

        shelves: list = []
        for section in home_tab.get(
            'content', {},
        ).get(
            'sectionListRenderer', {},
        ).get('contents', []):
            for content in section.get(
                'itemSectionRenderer', {},
            ).get('contents', []):
                shelf: dict | None = content.get('shelfRenderer')
                if shelf:
                    shelves.append(shelf)
        return shelves

    @staticmethod
    def _panel_items(panel_data: dict) -> list:
        '''The items of an album-panel page, unwrapping the grid the
        first page is wrapped in.'''

        endpoints: list = (
            panel_data.get('onResponseReceivedEndpoints') or []
        )
        if not endpoints:
            return []
        items: list = endpoints[0].get(
            'appendContinuationItemsAction', {}
        ).get('continuationItems') or []
        if items and 'gridRenderer' in items[0]:
            return items[0]['gridRenderer'].get('items', []) or []
        return items

    @staticmethod
    def _panel_token(shelf: dict) -> str:
        '''The continuation token of a shelf's engagement panel.'''

        return shelf.get(
            'endpoint', {},
        ).get(
            'showEngagementPanelEndpoint', {},
        ).get(
            'engagementPanel', {},
        ).get(
            'engagementPanelSectionListRenderer', {},
        ).get(
            'content', {},
        ).get(
            'sectionListRenderer', {},
        ).get(
            'contents', [{}],
        )[0].get(
            'itemSectionRenderer', {},
        ).get(
            'contents', [{}],
        )[0].get(
            'continuationItemRenderer', {},
        ).get(
            'continuationEndpoint', {},
        ).get(
            'continuationCommand', {},
        ).get('token', '')

    async def _scrape_uploads(self) -> set[str]:
        '''List a topic channel's tracks from its uploads playlist.

        A topic channel has no Videos/Shorts/Live tabs; YouTube publishes
        its tracks in the playlist ``UU`` + the channel ID without its
        ``UC`` prefix, browsed here as ``VLUU...``. The first page is
        read here, the rest by :meth:`_page_continuations`, so a full
        listing is resumable and checkpoints exactly like a video tab.

        Failure is not raised: the tab joins :attr:`failed_tabs` and the
        IDs collected before it are kept, as for any other tab.

        :returns: the video IDs listed, empty when the browse failed
        '''

        metric_base: dict[str, str] = _tab_metric_base(UPLOADS_TAB)
        extra: dict[str, str] = {
            'channel_id': self.channel_id, 'tab': UPLOADS_TAB,
        }
        tab_timer: ScrapeTimer = ScrapeTimer.start()
        outcome: str = 'success'
        listing: bool = self.resumable_listing
        video_ids: set[str] = set()
        try:
            page_data: dict = await self._browse(
                browse_id=UPLOADS_BROWSE_PREFIX + self.channel_id[2:],
            )
            CHANNEL_TAB_PAGES.labels(
                **metric_base, page_type='initial', outcome='success',
            ).inc()
            contents: list = self._uploads_items(page_data)
            continuation_token: str = (
                self.get_continuation_token(contents[-1])
                if contents and _is_trailing_continuation(contents[-1])
                else ''
            )
            if continuation_token:
                contents = contents[:-1]

            page_ids: list[str] = []
            for content in contents:
                video_id: str | None = self._extract_video_id(
                    content, UPLOADS_TAB,
                )
                if video_id:
                    page_ids.append(video_id)

            # The uploads playlist is newest first, so a known-ID page
            # ends an incremental listing. It has no sort chips, so no
            # 'Latest' browse is needed to get that order.
            latest_order: bool = bool(self.known_video_ids)
            if await self._stop_after_page(
                page_ids, video_ids, continuation_token, latest_order,
                0, metric_base, UPLOADS_TAB,
            ):
                continuation_token = ''
            await self._page_continuations(
                UPLOADS_TAB, continuation_token, video_ids,
                latest_order, 0, metric_base, listing,
            )
            if listing and UPLOADS_TAB not in self.listing_state:
                # Reached the last page, in this or an earlier scrape.
                self.listing_state[UPLOADS_TAB] = LISTING_TAB_DONE
        except (
            asyncio.CancelledError, ChannelNotFoundError,
            ChannelTerminatedError, ChannelRedirectedError,
        ):
            outcome = 'failure'
            CHANNEL_TAB_PAGES.labels(
                **metric_base, page_type='initial', outcome='failure',
            ).inc()
            raise
        except Exception as exc:
            outcome = 'failure'
            CHANNEL_TAB_PAGES.labels(
                **metric_base, page_type='initial', outcome='failure',
            ).inc()
            self._mark_tab_failed(metric_base, UPLOADS_TAB)
            log_failure(
                _LOGGER, exc,
                'Uploads playlist listing failed; the other tabs keep '
                'their content',
                exc=exc,
                extra=extra,
            )
            return video_ids
        finally:
            CHANNEL_TAB_DURATION.labels(
                **metric_base, outcome=outcome,
            ).observe(tab_timer.active())

        CHANNEL_TAB_ITEMS.labels(
            **metric_base, item_type='video_id',
        ).inc(len(video_ids))
        return video_ids

    @staticmethod
    def _uploads_items(page_data: dict[str, any]) -> list:
        '''The items of an uploads-playlist browse page.'''

        return page_data.get(
            'contents', {}
        ).get(
            'twoColumnBrowseResultsRenderer', {}
        ).get(
            'tabs', [{}]
        )[0].get(
            'tabRenderer', {}
        ).get(
            'content', {}
        ).get(
            'sectionListRenderer', {}
        ).get(
            'contents', [{}]
        )[0].get(
            'itemSectionRenderer', {}
        ).get('contents', []) or []

    async def _page_continuations(
        self, title: str, continuation_token: str, video_ids: set[str],
        latest_order: bool, id_limit: int, metric_base: dict[str, str],
        listing: bool,
    ) -> None:
        '''Page tab *title* from *continuation_token* to its end,
        adding the video IDs to *video_ids*.

        In a resumable full listing (*listing*) the tab continues from
        its saved token when it has one and checkpoints every
        :data:`LISTING_CHECKPOINT_PAGES` pages. In every mode a page
        that fails after its retries stops the tab instead of raising:
        the IDs collected before it are kept, the tab joins
        :attr:`failed_tabs`, and only a resumable listing saves that
        page's token in :attr:`listing_state`.
        '''

        extra: dict[str, str] = {'channel_id': self.channel_id, 'tab': title}
        first_token: str = continuation_token
        resume_token: str = (
            self.listing_resume.get(title) or '' if listing else ''
        )
        resuming: bool = bool(continuation_token and resume_token)
        if resuming:
            continuation_token = resume_token
        pending: set[str] = set(video_ids)
        pages: int = 0
        seen_tokens: set[str] = set()
        while continuation_token:
            if continuation_token in seen_tokens:
                # The same page again would page forever: stop the tab
                # like a failed page, so it is not recorded complete.
                if listing:
                    self.listing_state[title] = continuation_token
                self._mark_tab_failed(metric_base, title)
                _LOGGER.warning(
                    'Channel tab repeated a continuation token; '
                    'keeping the IDs collected before it',
                    extra=extra | {'video_ids_found': len(video_ids)},
                )
                return
            seen_tokens.add(continuation_token)
            try:
                continued_data: dict = await self._browse(
                    continuation_token=continuation_token
                )
            except Exception as exc:
                CHANNEL_TAB_PAGES.labels(
                    **metric_base,
                    page_type='continuation',
                    outcome='failure',
                ).inc()
                if resuming and _token_rejected(exc):
                    resuming = False
                    continuation_token = self._restart_listing(
                        title, first_token, metric_base,
                    )
                    continue
                # Every mode stops the tab here: the IDs collected
                # before the failed page are kept, and the scrape
                # continues with the other tabs.
                if listing:
                    self.listing_state[title] = continuation_token
                self._mark_tab_failed(metric_base, title)
                log_failure(
                    _LOGGER, exc,
                    'Channel tab page failed; keeping the IDs collected '
                    'before it',
                    exc=exc,
                    extra=extra | {'video_ids_found': len(video_ids)},
                )
                return

            CHANNEL_TAB_PAGES.labels(
                **metric_base,
                page_type='continuation',
                outcome='success',
            ).inc()
            continuation_items: list = self._continuation_items(
                continued_data,
            )
            if not continuation_items:
                if resuming:
                    resuming = False
                    continuation_token = self._restart_listing(
                        title, first_token, metric_base,
                    )
                    continue
                break
            if resuming:
                # The IDs before the resume point are not paged again.
                resuming = False
                self.enumeration_complete = False
                CHANNEL_LISTING_RESUMES.labels(
                    **metric_base, outcome='resumed',
                ).inc()

            continuation_token = self.get_continuation_token(
                continuation_items[-1]
            )
            if _is_trailing_continuation(continuation_items[-1]):
                continuation_items = continuation_items[:-1]

            _LOGGER.debug(
                'Parsed videos or shorts',
                extra=extra | {
                    'continuation_items_length': len(continuation_items)
                }
            )
            page_ids: list[str] = []
            for item in continuation_items:
                video_id: str | None = self._extract_video_id(item, title)
                if video_id:
                    page_ids.append(video_id)
            pending.update(page_ids)
            if await self._stop_after_page(
                page_ids, video_ids, continuation_token,
                latest_order, id_limit, metric_base, title,
            ):
                break
            pages += 1
            if (
                listing and continuation_token
                and pages % LISTING_CHECKPOINT_PAGES == 0
            ):
                await self._listing_checkpoint(
                    title, continuation_token, pending,
                )
                pending = set()

    @staticmethod
    def _continuation_items(data: dict[str, any]) -> list:
        '''The items of a continuation response; empty at the end.'''

        actions: list = data.get('onResponseReceivedActions')
        if not actions:
            return []
        return actions[0].get(
            'appendContinuationItemsAction', {}
        ).get('continuationItems') or []

    def _restart_listing(
        self, title: str, first_token: str, metric_base: dict[str, str],
    ) -> str:
        '''Drop the saved resume point of tab *title* that YouTube no
        longer accepts; returns the token to restart paging from.'''

        CHANNEL_LISTING_RESUMES.labels(
            **metric_base, outcome='expired',
        ).inc()
        _LOGGER.info(
            'Saved channel listing resume point expired; restarting '
            'the tab from its first page',
            extra={'channel_id': self.channel_id, 'tab': title},
        )
        return first_token

    async def _listing_checkpoint(
        self, title: str, continuation_token: str, video_ids: set[str],
    ) -> None:
        '''Hand a listing checkpoint to the caller. A failing callback
        is logged and the listing carries on.'''

        if self.on_listing_checkpoint is None:
            return
        try:
            await self.on_listing_checkpoint(
                title, continuation_token, video_ids,
            )
        except Exception as exc:
            _LOGGER.warning(
                'Channel listing checkpoint failed',
                exc=exc,
                extra={'channel_id': self.channel_id, 'tab': title},
            )

    async def _sorted_contents(
        self, page_tab: dict[str, any], contents: list,
        metric_base: dict[str, str], chip_text: str,
    ) -> tuple[list, bool]:
        '''Return the tab's first page sorted by the *chip_text* chip
        ('latest' or 'oldest').

        Returns ``(contents, True)`` when that chip is already
        selected or could be selected, and the original
        ``(contents, False)`` when the tab has no such chip or
        selecting it returned nothing usable.
        '''

        chips: list = page_tab.get(
            'content', {},
        ).get(
            'richGridRenderer', {},
        ).get(
            'header', {},
        ).get(
            'chipBarViewModel', {},
        ).get('chips', []) or []
        chip_entry: dict[str, any]
        for chip_entry in chips:
            chip: dict[str, any] = chip_entry.get('chipViewModel') or {}
            text: str = str(chip.get('text') or '').strip().casefold()
            if text != chip_text:
                continue
            if chip.get('selected'):
                return contents, True
            token: str = chip.get(
                'tapCommand', {},
            ).get(
                'innertubeCommand', {},
            ).get(
                'continuationCommand', {},
            ).get('token', '')
            if not token:
                return contents, False
            data: dict = await self._browse(continuation_token=token)
            CHANNEL_TAB_PAGES.labels(
                **metric_base,
                page_type='sort',
                outcome='success',
            ).inc()
            action: dict[str, any]
            for action in data.get('onResponseReceivedActions') or []:
                items: list = action.get(
                    'reloadContinuationItemsCommand', {},
                ).get('continuationItems') or []
                if any(
                    'richItemRenderer' in item
                    or 'continuationItemRenderer' in item
                    for item in items
                ):
                    return items, True
            return contents, False
        return contents, False

    async def _stop_after_page(
        self, page_ids: list[str], video_ids: set[str],
        continuation_token: str, latest_order: bool, id_limit: int,
        metric_base: dict[str, str], title: str,
    ) -> bool:
        '''Add one page's IDs to *video_ids*; True when paging stops.

        With *id_limit* the page is truncated so the tab yields at
        most that many IDs. Otherwise a 'Latest'-ordered tab stops
        after a page whose IDs are all known.
        '''

        if id_limit:
            new_ids: list[str] = [
                video_id for video_id in dict.fromkeys(page_ids)
                if video_id not in video_ids
            ]
            room: int = id_limit - len(video_ids)
            video_ids.update(new_ids[:room])
            if len(video_ids) >= id_limit and (
                continuation_token or len(new_ids) > room
            ):
                self._record_early_stop(metric_base, title, 'limit')
                return True
            return False
        video_ids.update(page_ids)
        if continuation_token and latest_order and (
            await self._page_all_known(page_ids)
        ):
            self._record_early_stop(metric_base, title, 'known')
            return True
        return False

    async def _page_all_known(self, page_ids: list[str]) -> bool:
        '''True when every video ID on a page is already known.'''

        if not page_ids or self.known_video_ids is None:
            return False
        known: set[str] = await self.known_video_ids(page_ids)
        return set(page_ids) <= known

    def _mark_tab_failed(
        self, metric_base: dict[str, str], title: str,
    ) -> None:
        '''Record that the scrape of tab *title* failed: its content is
        missing from the result and the scrape is therefore partial.'''

        self.failed_tabs.add(title)
        saved_token: str | None = self.listing_resume.get(title)
        if (
            self.resumable_listing and title in LISTING_TABS
            and title not in self.listing_state and saved_token
        ):
            # The tab failed before paging: keep the resume point an
            # earlier scrape saved instead of restarting the tab.
            self.listing_state[title] = saved_token
        self._record_early_stop(metric_base, title, 'error')

    def _record_early_stop(
        self, metric_base: dict[str, str], title: str, reason: str,
    ) -> None:
        self.enumeration_complete = False
        CHANNEL_TAB_EARLY_STOPS.labels(**metric_base, reason=reason).inc()
        _LOGGER.debug(
            'Stopped paging channel tab early',
            extra={
                'channel_id': self.channel_id, 'title': title,
                'reason': reason,
            },
        )

    def _extract_video_id(self, item: dict[str, any], tab_title: str
                          ) -> str | None:
        '''
        Extract a video ID from a rich item renderer, handling both
        regular videos/live and shorts layouts.

        :param item: a single item from the contents list
        :param tab_title: the lowercase tab title (videos, shorts, live, etc.)
        :returns: the video ID or None
        '''

        if tab_title != 'shorts':
            video_id: str | None = item.get(
                'richItemRenderer', {}
            ).get(
                'content', {}
            ).get(
                'videoRenderer', {}
            ).get('videoId')

            if video_id is not None:
                return video_id

            lockup_video_id: str | None = item.get(
                'richItemRenderer', {}
            ).get(
                'content', {}
            ).get(
                'lockupViewModel', {}
            ).get('contentId')

            if lockup_video_id is not None:
                return lockup_video_id

            # The uploads playlist of a topic channel returns its video
            # lockups unwrapped, with no richItemRenderer around them.
            unwrapped: dict = item.get('lockupViewModel', {})
            if unwrapped.get('contentType') == 'LOCKUP_CONTENT_TYPE_VIDEO':
                return unwrapped.get('contentId')
            return None

        # Special handling for shorts
        video_url: str | None = item.get(
            'richItemRenderer', {}
        ).get(
            'content', {}
        ).get(
            'shortsLockupViewModel', {}
        ).get(
            'onTap', {}
        ).get(
            'innertubeCommand', {}
        ).get(
            'commandMetadata', {}
        ).get(
            'webCommandMetadata', {}
        ).get('url')

        if video_url and video_url.startswith('/shorts/'):
            return video_url.split('/')[-1] or None

        return None

    def _get_podcast_ids(self, contents: list) -> set[str]:
        '''
        Gets the podcast IDs from the podcasts tab content
        '''
        podcast_ids: set[str] = set()
        for content in contents:
            podcast_id: str | None = content.get(
                'richItemRenderer', {}
            ).get(
                'content', {}
            ).get(
                'lockupViewModel', {}
            ).get(
                'contentId'
            )

            podcast_ids.add(podcast_id) if podcast_id else None

        return podcast_ids

    def _get_playlist_items(self, tab_renderer: dict[str, any]
                            ) -> list[dict[str, any]]:
        '''
        Gets the first page's items from the playlists tab.  The
        playlists tab uses a ``sectionListRenderer`` →
        ``gridRenderer`` layout instead of the ``richGridRenderer``
        used by the videos / shorts / live tabs.  The raw items are
        returned so :meth:`_page_playlists` can parse them along with
        the pages that follow.

        :param tab_renderer: the tabRenderer dict for the playlists tab
        :returns: the items of the first page, the trailing
            ``continuationItemRenderer`` included when there is more
        '''

        items: list[dict[str, any]] = []

        sections: list = tab_renderer.get(
            'content', {}
        ).get(
            'sectionListRenderer', {}
        ).get('contents', [])

        for section in sections:
            items.extend(
                section.get(
                    'itemSectionRenderer', {}
                ).get('contents', [{}])[0].get(
                    'gridRenderer', {}
                ).get('items', [])
            )

        return items

    async def _page_playlists(
        self, first_items: list, metric_base: dict[str, str], title: str,
    ) -> set[YouTubePlaylist]:
        '''Parse *first_items*, the playlists tab's first page, and page
        its continuation to the end.

        A page that fails after its retries keeps the playlists
        collected before it, marks the tab failed and stops paging. A
        continuation token that repeats the one just used stops paging
        too, so a misbehaving endpoint cannot loop forever.

        :param first_items: the items of the playlists tab's first page
        :param metric_base: the tab's Prometheus label set
        :param title: the tab title, for the failure record
        :returns: the playlists found on every page
        '''

        playlists: set[YouTubePlaylist] = set()
        items: list = list(first_items)
        token: str = (
            self.get_continuation_token(items[-1])
            if items and _is_trailing_continuation(items[-1])
            else ''
        )
        if token:
            items = items[:-1]
        seen_tokens: set[str] = set()
        while True:
            for item in items:
                playlist: YouTubePlaylist | None = (
                    YouTubePlaylist.from_innertube(item, self.channel_id)
                )
                if playlist:
                    playlists.add(playlist)
            if not token or token in seen_tokens:
                return playlists
            seen_tokens.add(token)
            try:
                continued_data: dict = await self._browse(
                    continuation_token=token,
                )
            except Exception as exc:
                CHANNEL_TAB_PAGES.labels(
                    **metric_base,
                    page_type='continuation',
                    outcome='failure',
                ).inc()
                self._mark_tab_failed(metric_base, title)
                log_failure(
                    _LOGGER, exc,
                    'Channel playlists page failed; keeping the '
                    'playlists collected before it',
                    exc=exc,
                    extra={
                        'channel_id': self.channel_id,
                        'tab': title,
                        'playlists_found': len(playlists),
                    },
                )
                return playlists
            CHANNEL_TAB_PAGES.labels(
                **metric_base,
                page_type='continuation',
                outcome='success',
            ).inc()
            continuation_items: list = self._continuation_items(
                continued_data,
            )
            if not continuation_items:
                return playlists
            token: str = self.get_continuation_token(
                continuation_items[-1],
            )
            items = (
                continuation_items[:-1]
                if _is_trailing_continuation(continuation_items[-1])
                else continuation_items
            )

    def _get_course_items(self, tab_renderer: dict[str, any]
                          ) -> set[YouTubeCourse]:
        '''
        Parses courses from the courses tab.  The courses tab uses
        ``richGridRenderer`` → ``richItemRenderer`` → ``playlistRenderer``.

        :param tab_renderer: the tabRenderer dict for the courses tab
        :returns: a set of YouTubeCourse instances
        '''

        courses: set[YouTubeCourse] = set()

        contents: list = tab_renderer.get(
            'content', {}
        ).get(
            'richGridRenderer', {}
        ).get('contents', [])

        for item in contents:
            course: YouTubeCourse | None = \
                YouTubeCourse.from_innertube(item, self.channel_id)
            if course:
                courses.add(course)

        return courses

    def _get_post_items(self, tab_renderer: dict[str, any]
                        ) -> set[YouTubePost]:
        '''
        Parses posts from the posts/community tab.  The posts tab uses
        ``sectionListRenderer`` → ``itemSectionRenderer`` with
        ``backstagePostThreadRenderer`` items.

        :param tab_renderer: the tabRenderer dict for the posts tab
        :returns: a set of YouTubePost instances
        '''

        posts: set[YouTubePost] = set()

        sections: list = tab_renderer.get(
            'content', {}
        ).get(
            'sectionListRenderer', {}
        ).get('contents', [])

        for section in sections:
            items: list = section.get(
                'itemSectionRenderer', {}
            ).get('contents', [])

            for item in items:
                post: YouTubePost | None = YouTubePost.from_innertube(
                    item, self.channel_id
                )
                if post:
                    posts.add(post)

        return posts

    def _get_product_items(self, tab_renderer: dict[str, any]
                           ) -> set[YouTubeProduct]:
        '''
        Parses products from the store tab.  The store tab uses
        ``sectionListRenderer`` → ``itemSectionRenderer`` →
        ``shelfRenderer`` → ``gridRenderer`` with
        ``verticalProductCardRenderer`` items.

        :param tab_renderer: the tabRenderer dict for the store tab
        :returns: a set of YouTubeProduct instances
        '''

        products: set[YouTubeProduct] = set()

        sections: list = tab_renderer.get(
            'content', {}
        ).get(
            'sectionListRenderer', {}
        ).get('contents', [])

        for section in sections:
            isr_contents: list = section.get(
                'itemSectionRenderer', {}
            ).get('contents', [])

            for shelf_item in isr_contents:
                grid_items: list = shelf_item.get(
                    'shelfRenderer', {}
                ).get(
                    'content', {}
                ).get(
                    'gridRenderer', {}
                ).get('items', [])

                for item in grid_items:
                    product: YouTubeProduct | None = \
                        YouTubeProduct.from_innertube(item, self.channel_id)
                    if product:
                        products.add(product)

        return products

    async def _browse(self, params: str = '', continuation_token: str = '',
                      max_retries: int = 4,
                      browse_id: str | None = None) -> dict:
        '''Browse InnerTube for this channel, or for *browse_id* when
        given (the uploads playlist of a topic channel).'''
        limiter: YouTubeRateLimiter = YouTubeRateLimiter.get()
        penalty: float = 4.0
        _PENALTY_MAX: float = 300.0

        proxy_ip: str = (
            extract_proxy_ip(self.proxy) if self.proxy else 'none'
        )
        proxy_network: str = proxy_network_for(proxy_ip)
        proxy_port: str = (
            extract_proxy_port(self.proxy) if self.proxy else 'none'
        )
        proxy_file: str = proxy_file_label(self.proxy or '')
        extra: dict[str, str] = {
            'channel_id': self.channel_id,
            'proxy_ip': proxy_ip,
            'proxy_port': proxy_port,
            'proxy_network': proxy_network,
            'proxy_file': proxy_file,
        }
        last_exc: Exception | None = None
        for attempt in range(1, max_retries + 1):
            self.client_request_count += 1

            await limiter.acquire(YouTubeCallType.BROWSE, proxy=self.proxy)

            # Borrow the current pooled generation per request so a
            # transport error can retire it (see below) without
            # closing it under concurrent borrowers.
            pinned: InnerTube | None = self._client
            client: InnerTube = (
                pinned if pinned is not None
                else borrow_pooled_innertube_for_entry(self.proxy)
            )
            start: float = time.monotonic()
            try:
                result: dict
                try:
                    result = await self._browse_once(
                        client, params, continuation_token, browse_id,
                    )
                finally:
                    if pinned is None:
                        await release_pooled_innertube(client)
                await limiter.report_proxy_result(self.proxy, True)
                duration: float = time.monotonic() - start
                METRIC_YT_REQUEST_DURATION.labels(
                    platform='youtube',
                    scraper=_get_scraper(),
                    api='innertube',
                    call='browse',
                    status_class='2xx',
                    worker_id=get_worker_id(),
                    proxy_file=proxy_file,
                ).observe(duration)
                _LOGGER.debug(
                    'InnerTube request completed',
                    extra=extra | {
                        'api': 'browse',
                        'duration': duration,
                        'status_class': '2xx',
                    },
                )
                return result
            except InnerTubeRequestError as exc:
                Watchdog.get().touch_work()
                last_exc = exc
                duration = time.monotonic() - start
                status_class: str = (
                    '4xx' if exc.error.code == 429 else 'error'
                )
                METRIC_YT_REQUEST_DURATION.labels(
                    platform='youtube',
                    scraper=_get_scraper(),
                    api='innertube',
                    call='browse',
                    status_class=status_class,
                    worker_id=get_worker_id(),
                    proxy_file=proxy_file,
                ).observe(duration)
                _LOGGER.debug(
                    'InnerTube request failed',
                    exc=exc,
                    extra=extra | {
                        'api': 'browse',
                        'duration': duration,
                        'status_class': status_class,
                    },
                )
                if exc.error.code == 429:
                    await limiter.penalise(
                        YouTubeCallType.BROWSE, self.proxy, penalty
                    )
                    _LOGGER.warning(
                        'InnerTube BROWSE rate-limited',
                        extra=extra | {
                            'attempt': attempt,
                            'max_retries': max_retries,
                            'penalty_seconds': penalty,
                        },
                    )
                    penalty = min(penalty * 2, _PENALTY_MAX)
                    if attempt < max_retries:
                        await AsyncYouTubeClient._delay(penalty, penalty)
                else:
                    log_failure(
                        _LOGGER, exc,
                        'InnerTube BROWSE error',
                        exc=exc,
                        extra=extra | {
                            'attempt': attempt, 'max_retries': max_retries,
                            'penalty_seconds': penalty,
                        },
                        level=logging.ERROR,
                    )
                    if attempt < max_retries:
                        await AsyncYouTubeClient._delay(
                            penalty - 1, penalty
                        )
                    penalty = min(penalty * 2, _PENALTY_MAX)
            except Exception as exc:
                Watchdog.get().touch_work()
                last_exc = exc
                if isinstance(
                    exc, (httpx2.TransportError, asyncio.TimeoutError),
                ) and not isinstance(exc, httpx2.ReadTimeout):
                    await limiter.report_proxy_result(
                        self.proxy, False, exc,
                    )
                if pinned is None and isinstance(
                    exc, (httpx2.TransportError, asyncio.TimeoutError),
                ):
                    # httpcore 0.16 leaves failed proxy tunnels in the
                    # pool until it is exhausted (PoolTimeout on every
                    # request); a fresh client drops them.
                    await refresh_pooled_web_innertube_for_entry(
                        self.proxy, challenged=client,
                    )
                duration = time.monotonic() - start
                METRIC_YT_REQUEST_DURATION.labels(
                    platform='youtube',
                    scraper=_get_scraper(),
                    api='innertube',
                    call='browse',
                    status_class='error',
                    worker_id=get_worker_id(),
                    proxy_file=proxy_file,
                ).observe(duration)
                _LOGGER.debug(
                    'InnerTube request failed',
                    exc=exc,
                    extra=extra | {
                        'api': 'browse',
                        'duration': duration,
                        'status_class': 'error',
                    },
                )
                log_failure(
                    _LOGGER, exc,
                    'InnerTube BROWSE error',
                    exc=exc,
                    extra=extra | {
                        'attempt': attempt,
                        'max_retries': max_retries,
                    },
                    level=logging.ERROR,
                )
                if attempt < max_retries:
                    await AsyncYouTubeClient._delay(penalty - 1, penalty)
                penalty = min(penalty * 2, _PENALTY_MAX)

        raise RuntimeError(
            f'Failed to fetch tabbed data after {max_retries} attempts'
        ) from last_exc

    async def _browse_once(
        self, client: InnerTube, params: str, continuation_token: str,
        browse_id: str | None = None,
    ) -> dict:
        '''Run one InnerTube browse call for this channel, or for
        *browse_id* when given.'''

        target: str = browse_id or self.channel_id
        if params:
            return await _call_innertube_browse(
                functools.partial(
                    client.browse, target, params=params,
                ),
            )
        if continuation_token:
            return await _call_innertube_browse(
                functools.partial(
                    client.browse,
                    target,
                    continuation=continuation_token,
                ),
            )
        return await _call_innertube_browse(
            client.browse, target,
        )

    async def get_page_tabs(self) -> list[dict[str, any]]:
        '''
        Gets the first page of videos data for the channel

        :returns: a list containing the data of the tabs.
        :raises: RuntimeError if the tabs cannot be extracted from the page
        '''

        # Fetch the browse data for the channel
        channel_data: dict = await self._browse()

        # Extract the tabs of the channel
        self.tabs = channel_data.get(
            'contents', {}
        ).get(
            'twoColumnBrowseResultsRenderer', {}
        ).get(
            'tabs', []
        )

        if not self.tabs:
            # A removed or unknown channel comes back as an ERROR alert
            # without tabs; report it as such, not as a parse failure.
            raise_for_channel_alert(channel_data, self.channel_id)
            raise_for_channel_redirect(channel_data, self.channel_id)
            raise RuntimeError(
                f'Failed to extract tabs for channel: {self.channel_id}'
            )

        return self.tabs

    async def get_tab_by_type(self, page_type: YouTubeChannelPageType
                              ) -> dict[str, any] | None:
        '''
        Gets the tab renderer for the given page type (Videos, Shorts,
        Live, Podcasts). The page tabs will be scraped if they haven't been
        already.

        :param page_tabs: the list of tabs to search through
        :param page_type: the type of the tab to find
        :returns: the tab renderer for the given page type or None if the
        channel doesn't have that tab
        :raises: (none)
        '''

        title: str = page_type.value.lower()

        # Get the list of channel tabs and find the requested one
        if not self.tabs:
            await self.get_page_tabs()

        for tab in self.tabs or []:
            tab_renderer: dict[str, any] = tab.get('tabRenderer', {})
            if tab_renderer.get('title', '').lower() == title:
                return tab_renderer

        return None

    def get_continuation_token(self, last_item: dict) -> str:
        '''
        Gets the continuation token from the last_item of the data collected
        by the Innertube client

        :param last_item: the last item of the data collected by the Innertube
        client
        :returns: the continuation token or an empty string if there are no
        more pages
        '''

        token: str = last_item.get(
            'continuationItemRenderer', {}
        ).get(
            'continuationEndpoint', {}
        ).get(
            'continuationCommand', {}
        ).get(
            'token', ''
        )
        if token:
            return token
        # The uploads playlist and the album panels of a topic channel
        # carry the token in a continuationItemViewModel instead.
        return last_item.get(
            'continuationItemViewModel', {}
        ).get(
            'continuationCommand', {}
        ).get(
            'innertubeCommand', {}
        ).get(
            'continuationCommand', {}
        ).get(
            'token', ''
        )

    def get_tab(self, page_data: dict[str, any], title: str
                ) -> dict[str, any]:
        '''
        Gets the tab renderer for the given page type (Videos, Shorts,
        Live, Podcasts)

        :param page_tabs: the list of tabs to search through
        :param title: the title of the tab to find (case-insensitive)
        :returns: the tab renderer for the given page type
        :raises: RuntimeError if the tab with the given title cannot be found
        '''

        page_tabs: list[dict[str, any]] = page_data.get(
            'contents', {}
        ).get('twoColumnBrowseResultsRenderer', {}).get('tabs')

        if not page_tabs:
            raise_for_channel_alert(page_data, self.channel_id)
            raise_for_channel_redirect(page_data, self.channel_id)
            raise RuntimeError(
                f'Failed to extract tabs for channel: {self.channel_id}'
            )

        for tab in page_tabs or []:
            tab_renderer: dict[str, any] = tab.get('tabRenderer', {})
            if tab_renderer.get('title', '').lower() == title:
                return tab_renderer

        raise RuntimeError(
            f'Channel {self.channel_id} does not have a {title} tab'
        )


# InnerTube player/next POSTs return small JSON bodies (~1–50 KB);
# the healthy p99 sits well under 3 s. We therefore use a tighter,
# explicit-per-class timeout for the sync InnerTube session than the
# shared :data:`_POOLED_HTTPX_DEFAULT_TIMEOUT` (which keeps a 10 s
# read default for paths with larger, slower bodies like the channel
# /about HTML). On 2026-05-17 09:17 UTC a YouTube WAF event caused
# slow-stall responses through commercial proxy networks (Hype, Bart,
# ProxySeller); the previous implicit 10 s read default did not fail
# fast enough and workers were only unwedged by the 60 s outer
# wait_for in :func:`_call_innertube`. Failing the inner call inside
# 8 s lets the retry/penalty loop in
# :func:`InnerTubeVideoParser.scrape` rotate to a different proxy
# while the outer cap stays a safety net.
_INNERTUBE_SYNC_HTTPX_TIMEOUT: Final[httpx2.Timeout] = httpx2.Timeout(
    connect=5.0, read=8.0, write=5.0, pool=5.0,
)

# Wall-clock safety net for a single channel-tab InnerTube BROWSE call.
# The sync HTTP stack should time out first, but live proxy stalls can still
# wedge executor futures long enough for the scraper watchdog to kill the
# worker. Keep this below WATCHDOG_WORK_TIMEOUT_SECONDS.
_INNERTUBE_BROWSE_HARD_TIMEOUT_SECONDS: float = 60.0


# Dedicated thread pool for the *synchronous* InnerTube calls
# (player/next/browse run via run_in_executor). Kept separate from the
# default ThreadPoolExecutor so a wedged InnerTube HTTP thread cannot
# starve the cookie-file / brotli ``to_thread`` work that keeps a worker
# alive — the silent-hang failure mode from 2026-05-30. Size is set from
# settings at startup via :func:`configure_innertube_executor`.
_INNERTUBE_EXECUTOR_THREADS: int = 16
_INNERTUBE_EXECUTOR: ThreadPoolExecutor | None = None
_INNERTUBE_EXECUTOR_LOCK: threading.Lock = threading.Lock()


def configure_innertube_executor(threads: int) -> None:
    '''Set the dedicated InnerTube executor size. Must be called before
    the first :func:`innertube_executor` use (i.e. at scraper startup);
    it does not resize an already-created pool.'''
    global _INNERTUBE_EXECUTOR_THREADS
    _INNERTUBE_EXECUTOR_THREADS = max(1, threads)


def innertube_executor() -> ThreadPoolExecutor:
    '''Return the process-wide dedicated InnerTube executor, creating it
    lazily on first use.'''
    global _INNERTUBE_EXECUTOR
    if _INNERTUBE_EXECUTOR is None:
        with _INNERTUBE_EXECUTOR_LOCK:
            if _INNERTUBE_EXECUTOR is None:
                _INNERTUBE_EXECUTOR = ThreadPoolExecutor(
                    max_workers=_INNERTUBE_EXECUTOR_THREADS,
                    thread_name_prefix='innertube',
                )
    return _INNERTUBE_EXECUTOR


def run_on_innertube_executor(
    fn: Callable[..., Any], *args: object,
) -> asyncio.Future:
    '''Schedule the synchronous *fn* on the dedicated InnerTube executor
    and return the awaitable. Keyword-bearing calls pass a
    ``functools.partial``.'''
    loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
    return loop.run_in_executor(innertube_executor(), fn, *args)


async def _call_innertube_browse(
    fn: Callable[..., dict[str, Any]], *args: object,
) -> dict[str, Any]:
    '''
    Run one synchronous InnerTube BROWSE call with a wall-clock cap.
    '''

    return await asyncio.wait_for(
        run_on_innertube_executor(fn, *args),
        timeout=_INNERTUBE_BROWSE_HARD_TIMEOUT_SECONDS,
    )


def shutdown_innertube_executor() -> None:
    '''Drop and shut down the dedicated InnerTube executor without
    waiting for running threads (a wedged InnerTube call would hang a
    join; the process exits via os._exit regardless).'''
    global _INNERTUBE_EXECUTOR
    executor: ThreadPoolExecutor | None = _INNERTUBE_EXECUTOR
    _INNERTUBE_EXECUTOR = None
    if executor is not None:
        executor.shutdown(wait=False, cancel_futures=True)


# One TLS context shared by the InnerTube sessions built below. Each
# ssl.SSLContext loads the whole CA bundle (~1.4 MiB); pooled clients
# per proxy, each with its own context, cost hundreds of MB per worker.
# These sessions are HTTP/1.1 only, so the ALPN list httpcore2 writes
# on the context at each connect is always the same value.
_INNERTUBE_SSL_CONTEXT: ssl.SSLContext | None = None
_INNERTUBE_SSL_CONTEXT_LOCK: threading.Lock = threading.Lock()


def _innertube_ssl_context() -> ssl.SSLContext:
    '''Return the process-wide TLS context for InnerTube sessions,
    creating it on first use. Same verification settings as httpx2's
    default (``verify=True``).'''

    global _INNERTUBE_SSL_CONTEXT
    if _INNERTUBE_SSL_CONTEXT is None:
        with _INNERTUBE_SSL_CONTEXT_LOCK:
            if _INNERTUBE_SSL_CONTEXT is None:
                _INNERTUBE_SSL_CONTEXT = httpx2.create_ssl_context()
    return _INNERTUBE_SSL_CONTEXT


def build_innertube_with_pool_limits(
    entry: str | None,
    client_name: str = 'WEB',
    client_version: str = INNERTUBE_CLIENT_VERSION,
    user_agent: str | None = None,
    locale: Locale | None = None,
) -> InnerTube:
    '''Construct an :class:`InnerTube` whose underlying
    ``httpx2.Client`` session carries our shared pool limits
    (:data:`_POOLED_HTTPX_LIMITS` — max_keepalive 100,
    keepalive_expiry 120s) rather than the third-party
    library's defaults (5s keepalive_expiry, which evicts
    connections between consecutive calls under our
    cadence). The session timeout is taken from
    :data:`_INNERTUBE_SYNC_HTTPX_TIMEOUT` — see that
    constant's docstring for why it is tighter than the
    shared default.

    The innertube library builds an httpx (0.23) session itself; it is
    replaced with an httpx2 one. The library only calls the session's
    ``build_request``/``send``, so it works with either, and network
    errors from InnerTube calls are ``httpx2`` exceptions.

    Cookie loading, visitor_id, header setup, and phase-
    tracing are NOT applied here; callers do that
    themselves because the pooled and one-off lifecycles
    diverge after construction (pooled lives forever
    across requests; one-off lives one enrichment cycle
    then closes).
    '''

    kwargs: dict[str, Any] = {}
    if user_agent is not None:
        kwargs['user_agent'] = user_agent
    if locale is not None:
        kwargs['locale'] = locale
    kwargs['proxies'] = entry
    client: InnerTube = InnerTube(
        client_name, client_version, **kwargs,
    )
    # The library's own httpx (0.23) session; only its base URL and
    # headers are kept.
    old_session: Any = client.adaptor.session
    client.adaptor.session = httpx2.Client(
        base_url=str(old_session.base_url),
        headers=dict(old_session.headers),
        limits=_POOLED_HTTPX_LIMITS,
        timeout=_INNERTUBE_SYNC_HTTPX_TIMEOUT,
        proxy=entry,
        verify=_innertube_ssl_context(),
    )
    setattr(client, 'close', client.adaptor.session.close)
    old_session.close()
    return client


def _make_pooled_player_innertube_for_entry(
    entry: str | None,
) -> InnerTube:
    '''Build a cookie-free Android client for player requests.'''

    client: InnerTube = build_innertube_with_pool_limits(
        entry,
        client_name='ANDROID',
        client_version=ANDROID_CLIENT_VERSION,
        user_agent=ANDROID_USER_AGENT,
    )
    install_innertube_phase_tracing(
        client.adaptor.session,
        proxy_file=proxy_file_label(entry or ''),
    )
    return client


def _make_pooled_innertube_for_entry(
    entry: str | None,
) -> InnerTube:
    '''Pool factory for the third-party InnerTube library. Cookie-
    jar warm-up and a single (stable) VISITOR_INFO1_LIVE happen
    once per entry. Subsequent calls reuse the cached session.

    Uses :func:`build_innertube_with_pool_limits` so the underlying
    session carries our keep-alive settings instead of the library
    defaults (5s expiry).
    '''

    client: InnerTube = build_innertube_with_pool_limits(entry)
    YouTubeCookieJar.get().load_into_session(
        client.adaptor.session, entry,
    )
    visitor_id: str = generate_visitor_info()
    client.adaptor.session.cookies.set(
        'VISITOR_INFO1_LIVE', visitor_id,
        domain='.youtube.com', path='/',
    )
    client.adaptor.session.headers[
        'X-YouTube-Client-Name'
    ] = INNERTUBE_CLIENT_NAME
    client.adaptor.session.headers[
        'X-YouTube-Client-Version'
    ] = INNERTUBE_CLIENT_VERSION
    install_innertube_phase_tracing(
        client.adaptor.session,
        proxy_file=proxy_file_label(entry or ''),
    )
    return client


_INNERTUBE_POOL: _LazyAsyncPool[
    str | None, InnerTube,
] = _LazyAsyncPool(
    factory=_make_pooled_innertube_for_entry,
    aclose_attr='close',
)

_PLAYER_INNERTUBE_POOL: _LazyAsyncPool[
    str | None, InnerTube,
] = _LazyAsyncPool(
    factory=_make_pooled_player_innertube_for_entry,
    aclose_attr='close',
)

# Web clients for transcript (get_panel) requests. Separate from
# _INNERTUBE_POOL because calls on one client are serialised: sharing
# the NEXT client would make a transcript fetch wait for NEXT instead
# of running alongside it.
_TRANSCRIPT_INNERTUBE_POOL: _LazyAsyncPool[
    str | None, InnerTube,
] = _LazyAsyncPool(
    factory=_make_pooled_innertube_for_entry,
    aclose_attr='close',
)


def configure_innertube_clients_per_proxy(clients: int) -> None:
    '''Set how many pooled clients the player, next and transcript
    pools may hold per proxy. Call at scraper startup.'''
    slots: int = max(1, clients)
    _INNERTUBE_POOL.slots = slots
    _PLAYER_INNERTUBE_POOL.slots = slots
    _TRANSCRIPT_INNERTUBE_POOL.slots = slots


def _make_pooled_localized_innertube_for_key(
    key: tuple[str | None, str, str],
) -> InnerTube:
    '''Pool factory for country/language-scoped Web clients.

    Same setup as :func:`_make_pooled_innertube_for_entry` except
    the InnerTube context carries the requested ``gl``/``hl``
    (:class:`Locale`) so the BROWSE/SEARCH responses are scoped to
    that market. The locale is fixed at construction — InnerTube has
    no per-request context override — which is why this pool is keyed
    by ``(entry, gl, hl)`` rather than by proxy entry alone.
    '''

    entry, gl, hl = key
    client: InnerTube = build_innertube_with_pool_limits(
        entry, locale=Locale(hl, gl),
    )
    YouTubeCookieJar.get().load_into_session(
        client.adaptor.session, entry,
    )
    visitor_id: str = generate_visitor_info()
    client.adaptor.session.cookies.set(
        'VISITOR_INFO1_LIVE', visitor_id,
        domain='.youtube.com', path='/',
    )
    client.adaptor.session.headers[
        'X-YouTube-Client-Name'
    ] = INNERTUBE_CLIENT_NAME
    client.adaptor.session.headers[
        'X-YouTube-Client-Version'
    ] = INNERTUBE_CLIENT_VERSION
    install_innertube_phase_tracing(
        client.adaptor.session,
        proxy_file=proxy_file_label(entry or ''),
    )
    return client


_LOCALIZED_INNERTUBE_POOL: _LazyAsyncPool[
    tuple[str | None, str, str], InnerTube,
] = _LazyAsyncPool(
    factory=_make_pooled_localized_innertube_for_key,
    aclose_attr='close',
)


def pooled_innertube_localized_for_entry(
    entry: str | None, gl: str, hl: str,
) -> InnerTube:
    '''Return the long-lived pooled Web client scoped to the
    ``(gl, hl)`` market. Same instance across calls for the same
    ``(entry, gl, hl)`` key.'''

    return _LOCALIZED_INNERTUBE_POOL.get((entry, gl, hl))


def pooled_innertube_for_entry(entry: str | None) -> InnerTube:
    '''Return the long-lived, keep-alive-pooled
    :class:`innertube.InnerTube` for ``entry``. Same instance
    across calls for the same key. Cookie-jar and visitor_id
    setup happen once at first creation.'''

    return _INNERTUBE_POOL.get(entry)


def pooled_player_innertube_for_entry(
    entry: str | None,
) -> InnerTube:
    '''Return the pooled Android VR client for player requests.'''

    return _PLAYER_INNERTUBE_POOL.get(entry)


def borrow_pooled_innertube_for_entry(
    entry: str | None,
) -> InnerTube:
    '''Borrow the Web client used for one ``next`` request.'''

    return _INNERTUBE_POOL.borrow(entry)


async def release_pooled_innertube(client: InnerTube) -> None:
    '''Release a Web client borrowed for one request.'''

    await _INNERTUBE_POOL.release(client)


def borrow_pooled_transcript_innertube_for_entry(
    entry: str | None,
) -> InnerTube:
    '''Borrow the Web client used for one transcript request.'''

    return _TRANSCRIPT_INNERTUBE_POOL.borrow(entry)


async def release_pooled_transcript_innertube(client: InnerTube) -> None:
    '''Release a Web client borrowed for one transcript request.'''

    await _TRANSCRIPT_INNERTUBE_POOL.release(client)


async def refresh_pooled_transcript_innertube_for_entry(
    entry: str | None,
    *,
    challenged: InnerTube,
) -> bool:
    '''Retire the transcript-client generation that failed transport.'''

    return await _TRANSCRIPT_INNERTUBE_POOL.retire_key(
        entry,
        expected=challenged,
    )


def borrow_pooled_player_innertube_for_entry(
    entry: str | None,
) -> InnerTube:
    '''Borrow the Android VR client used for one player request.'''

    return _PLAYER_INNERTUBE_POOL.borrow(entry)


async def release_pooled_player_innertube(
    client: InnerTube,
) -> None:
    '''Release an Android VR client borrowed for one request.'''

    await _PLAYER_INNERTUBE_POOL.release(client)


async def refresh_pooled_innertube_for_entry(
    entry: str | None,
    *,
    challenged: InnerTube,
) -> bool:
    '''Retire the exact player-client generation YouTube challenged.

    New calls immediately receive a replacement. Existing borrowers keep
    the challenged generation alive until their requests finish. A stale
    response cannot retire a replacement created by an earlier response.
    '''

    return await _PLAYER_INNERTUBE_POOL.retire_key(
        entry,
        expected=challenged,
    )


async def refresh_pooled_web_innertube_for_entry(
    entry: str | None,
    *,
    challenged: InnerTube,
) -> bool:
    '''Retire the exact Web-client generation that failed transport.'''

    return await _INNERTUBE_POOL.retire_key(
        entry,
        expected=challenged,
    )


async def aclose_pooled_innertube() -> None:
    '''Close every pooled InnerTube session and empty the pool.
    Called from the scraper shutdown drain.'''

    await _INNERTUBE_POOL.aclose_all()
    await _PLAYER_INNERTUBE_POOL.aclose_all()
    await _TRANSCRIPT_INNERTUBE_POOL.aclose_all()
    await _LOCALIZED_INNERTUBE_POOL.aclose_all()


def _reset_pool_for_tests() -> None:
    '''Drop cached pooled InnerTube sessions without calling
    aclose. Tests only.'''

    _INNERTUBE_POOL.reset_for_tests()
    _PLAYER_INNERTUBE_POOL.reset_for_tests()
    _TRANSCRIPT_INNERTUBE_POOL.reset_for_tests()
    _LOCALIZED_INNERTUBE_POOL.reset_for_tests()
