'''
Session probes: prove a freshly launched TikTok session can do the
scraper's real work before the session pool lets it serve.

A browser that launched is not necessarily a session TikTok will
serve; a soft-blocked session otherwise joins the pool and fails
quietly. Each scraper supplies a probe that runs its own fetch path
against a short list of known targets:

* creators: profile-page navigation (``_load_profile_page`` in
  ``tools/tt_creator_scrape.py``), because a direct
  ``/api/user/detail`` call can come back empty while navigation
  works;
* videos: the video page fetch (``_fetch_video_payload`` in
  ``tools/tt_video_scrape.py``).

The fetch functions are passed in, so there is one fetch path per
scraper. A target whose account or video is gone is skipped for the
next one; when every target is gone the probe answers
``target_gone`` and the pool admits the session (the target list
needs updating, the session is not at fault).

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import logging
from enum import StrEnum
from typing import Any, Awaitable, Callable

from scrape_exchange.tiktok.tiktok_error_classification import (
    classify_tiktok_error,
)
from scrape_exchange.tiktok.tiktok_response_validation import (
    ResponseOutcome,
    TikTokResponseValidationError,
    validate_user_detail,
)


_LOGGER: logging.Logger = logging.getLogger(__name__)

PHASE_BOOTSTRAP: str = 'bootstrap'
PHASE_RECYCLE: str = 'recycle'


class ProbeOutcome(StrEnum):
    '''Result of probing one session.'''

    OK = 'ok'
    FAILED = 'failed'
    TARGET_GONE = 'target_gone'


# What the pool calls with the new session's CamoufoxTikTokApi.
SessionProbe = Callable[[Any], Awaitable[ProbeOutcome]]
# Probes one target (username or video id) through one api.
TargetProbe = Callable[[Any, str], Awaitable[ProbeOutcome]]
ProfileLoader = Callable[
    [Any, str], Awaitable[tuple[dict, dict[str, list[dict]]]],
]
VideoFetcher = Callable[[Any, str], Awaitable[dict]]


def probe_outcome_from_response(outcome: ResponseOutcome) -> ProbeOutcome:
    '''Map a validated response to a probe outcome.'''
    if outcome in (ResponseOutcome.OK, ResponseOutcome.VALID_EMPTY):
        return ProbeOutcome.OK
    if outcome in (ResponseOutcome.FINAL, ResponseOutcome.RESTRICTED):
        return ProbeOutcome.TARGET_GONE
    return ProbeOutcome.FAILED


def probe_outcome_from_exception(exc: Exception) -> ProbeOutcome:
    '''Map an exception raised by a probe fetch to a probe outcome.'''
    if isinstance(exc, TikTokResponseValidationError):
        return probe_outcome_from_response(exc.outcome)
    if classify_tiktok_error(exc) == 'unavailable':
        return ProbeOutcome.TARGET_GONE
    return ProbeOutcome.FAILED


def _http_status(api: Any) -> int | None:
    value: Any = getattr(api, 'last_http_status', None)
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def creator_profile_probe(load_profile_page: ProfileLoader) -> TargetProbe:
    '''Probe one username through the creator scraper's profile-page
    navigation.'''

    async def probe_one(api: Any, username: str) -> ProbeOutcome:
        try:
            detail: dict
            detail, _ = await load_profile_page(api, username)
        except Exception as exc:
            return probe_outcome_from_exception(exc)
        return probe_outcome_from_response(
            validate_user_detail(_http_status(api), detail),
        )

    return probe_one


def video_page_probe(fetch_video_payload: VideoFetcher) -> TargetProbe:
    '''Probe one video id through the video scraper's page fetch.'''

    async def probe_one(api: Any, video_id: str) -> ProbeOutcome:
        try:
            await fetch_video_payload(api, video_id)
        except Exception as exc:
            return probe_outcome_from_exception(exc)
        return ProbeOutcome.OK

    return probe_one


def probe_targets(
    targets: list[str], probe_one: TargetProbe,
) -> SessionProbe:
    '''Walk *targets* in order: the first ``ok`` or ``failed``
    answer decides; ``target_gone`` moves on to the next target.'''
    snapshot: list[str] = list(targets)

    async def probe(api: Any) -> ProbeOutcome:
        target: str
        for target in snapshot:
            outcome: ProbeOutcome = await probe_one(api, target)
            if outcome != ProbeOutcome.TARGET_GONE:
                return outcome
        return ProbeOutcome.TARGET_GONE

    return probe


def _build(
    enabled: bool,
    targets: list[str],
    probe_one: TargetProbe,
    targets_env: str,
) -> SessionProbe | None:
    if not enabled:
        return None
    if not targets:
        _LOGGER.warning(
            'TikTok session probe enabled but no probe targets are '
            'configured; sessions are not probed',
            extra={'targets_setting': targets_env},
        )
        return None
    return probe_targets(targets, probe_one)


def make_creator_session_probe(
    enabled: bool,
    usernames: list[str],
    load_profile_page: ProfileLoader,
) -> SessionProbe | None:
    '''The creator scraper's session probe, or None when probing is
    off or no usernames are configured (the latter logs a warning).'''
    return _build(
        enabled,
        usernames,
        creator_profile_probe(load_profile_page),
        'TIKTOK_CREATOR_SESSION_PROBE_USERNAMES',
    )


def make_video_session_probe(
    enabled: bool,
    video_ids: list[str],
    fetch_video_payload: VideoFetcher,
) -> SessionProbe | None:
    '''The video scraper's session probe, or None when probing is off
    or no video ids are configured (the latter logs a warning).'''
    return _build(
        enabled,
        video_ids,
        video_page_probe(fetch_video_payload),
        'TIKTOK_VIDEO_SESSION_PROBE_IDS',
    )
