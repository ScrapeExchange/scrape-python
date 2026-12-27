'''
Shared client-side bulk-upload helpers.

The Scrape Exchange ``POST /api/v1/bulk`` endpoint accepts a single
multipart file containing many records and returns a ``job_id`` for
async processing. Per-record outcomes are exposed at ``GET
/api/v1/bulk/{job_id}/results``; terminal-status notification is
streamed over the ``WS /api/v1/bulk/progress/{job_id}`` WebSocket.

This module factors out the entity-agnostic plumbing — POST, WS
streaming, results fetch, file reconciliation — so that the YouTube
channel and video scrapers (and any future bulk-upload caller) can
share the same code path. Per-tool concerns kept on the caller
side: settings storage, Prometheus metrics, and the entity-specific
record builder that turns a source file into ``(content_id, line)``.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, UTC
from pathlib import Path
from typing import TYPE_CHECKING, Awaitable, TypeVar
from uuid import uuid4

import aiofiles.os
import orjson
import websockets
from httpx2 import Response, Timeout

from .asset_files import FileIdentity, FileReplacedError
from .exchange_client import ExchangeClient
from .file_management import AssetFileManagement, atomic_write_bytes
from .scraper_metrics import (
    METRIC_ASSET_FILE_CONFLICTS,
    METRIC_UPLOADS_REJECTED,
)

if TYPE_CHECKING:
    from .youtube.exchange_channels_set import (
        RedisExchangeChannelsSet,
    )


_LOGGER: logging.Logger = logging.getLogger(__name__)


BULK_API_PATH: str = '/api/v1/bulk'
TERMINAL_BULK_STATUSES: frozenset[str] = frozenset({
    'completed', 'failed',
})
# Subdirectory of ``base_dir`` where in-flight bulk uploads
# persist their state. Each accepted ``POST /api/v1/bulk``
# writes ``<base_dir>/.bulk/<job_id>.json`` so that a crashed
# scraper can ask the API on next startup whether each job
# eventually finished, fetch the results, and reconcile the
# source files instead of re-uploading the whole batch.
BULK_STATE_DIR_NAME: str = '.bulk'
# Wall-clock budget for the resume helper to wait for one
# pending job to reach terminal status before giving up and
# leaving the state file for the next startup attempt.
_RESUME_POLL_TIMEOUT_SECONDS: float = 300.0
# Cap on a single bulk-progress WebSocket ``recv`` wait. The server may
# send no progress frame for a long stretch on a big job; without a cap
# the recv would block past the liveness watchdog's work timeout and the
# upload tool would be killed mid-job. Loop back every interval to touch
# the watchdog; the overall job deadline still bounds the total wait.
# Must be < WATCHDOG_WORK_TIMEOUT_SECONDS.
_WS_RECV_TOUCH_INTERVAL: float = 30.0
# Poll interval while the job is running, and the cap on the backoff
# after a transient status-poll failure (transport error, 5xx, 429).
_POLL_INTERVAL_SECONDS: float = 2.0
_POLL_MAX_BACKOFF_SECONDS: float = 30.0
_T = TypeVar('_T')


@dataclass
class BulkUploadState:
    '''
    Persistent record of an accepted ``POST /api/v1/bulk`` that
    has not yet been reconciled. Written to
    ``<base_dir>/.bulk/<job_id>.json`` immediately after the
    server returns ``job_id`` and removed once
    :func:`apply_bulk_results` has run, so a crashed scraper can
    resume mid-flight bulk jobs without re-uploading.
    '''
    job_id: str
    batch_id: str
    schema_owner: str
    schema_version: str
    platform: str
    entity: str
    upload_filename: str
    batch_records: list[tuple[str, str]] = field(
        default_factory=list,
    )
    created_at: str = ''
    # Files merged into a submitted record, keyed by the filename in
    # batch_records they were merged into; they share its fate.
    companions: dict[str, list[str]] = field(default_factory=dict)
    # What each submitted file, companions included, looked like when it
    # was read. A file that was replaced since is not part of this job.
    # Empty in the state files of older uploaders.
    identities: dict[str, FileIdentity] = field(default_factory=dict)

    def to_dict(self) -> dict:
        '''Serialise to a JSON-friendly dict.'''
        return {
            'job_id': self.job_id,
            'batch_id': self.batch_id,
            'schema_owner': self.schema_owner,
            'schema_version': self.schema_version,
            'platform': self.platform,
            'entity': self.entity,
            'upload_filename': self.upload_filename,
            'batch_records': [
                list(r) for r in self.batch_records
            ],
            'created_at': self.created_at,
            'companions': {
                k: list(v) for k, v in self.companions.items()
            },
            'identities': {
                k: v.to_list() for k, v in self.identities.items()
            },
        }

    @classmethod
    def from_dict(cls, data: dict) -> 'BulkUploadState':
        '''Inverse of :meth:`to_dict`.'''
        return cls(
            job_id=data['job_id'],
            batch_id=data['batch_id'],
            schema_owner=data['schema_owner'],
            schema_version=data['schema_version'],
            platform=data['platform'],
            entity=data['entity'],
            upload_filename=data['upload_filename'],
            batch_records=[
                (r[0], r[1]) for r in data.get('batch_records', [])
            ],
            created_at=data.get('created_at', ''),
            companions={
                k: list(v)
                for k, v in (data.get('companions') or {}).items()
            },
            identities={
                k: FileIdentity.from_list(v)
                for k, v in (data.get('identities') or {}).items()
            },
        )


def _bulk_state_dir(fm: AssetFileManagement) -> Path:
    return fm.base_dir / BULK_STATE_DIR_NAME


def _bulk_state_path(
    fm: AssetFileManagement, job_id: str,
) -> Path:
    return _bulk_state_dir(fm) / f'{job_id}.json'


def _touch_watchdog_work() -> None:
    '''Keep the liveness watchdog fresh during intentional waits.'''
    try:
        from scrape_exchange.watchdog import Watchdog
        Watchdog.get().touch_work()
    except Exception:
        pass


async def _await_with_watchdog(awaitable: Awaitable[_T]) -> _T:
    '''Await a long operation while keeping the work watchdog fresh.'''
    task: asyncio.Task[_T] = asyncio.create_task(awaitable)
    try:
        while True:
            _touch_watchdog_work()
            done, _ = await asyncio.wait(
                {task},
                timeout=_WS_RECV_TOUCH_INTERVAL,
            )
            if done:
                return await task
    except BaseException:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        raise


def _bulk_state_created_at(state: BulkUploadState) -> datetime | None:
    if not state.created_at:
        return None
    try:
        created_at: datetime = datetime.fromisoformat(
            state.created_at,
        )
    except ValueError:
        return None
    if created_at.tzinfo is None:
        return created_at.replace(tzinfo=UTC)
    return created_at.astimezone(UTC)


def bulk_state_is_stale(
    state: BulkUploadState,
    *,
    max_age: timedelta,
    now: datetime | None = None,
) -> bool:
    '''True when *state*'s job was submitted more than *max_age*
    ago. A state without a parseable ``created_at`` is never stale.'''
    created_at: datetime | None = _bulk_state_created_at(state)
    if created_at is None:
        return False
    if now is None:
        now = datetime.now(UTC)
    return now - created_at > max_age


async def write_bulk_state(
    fm: AssetFileManagement, state: BulkUploadState,
) -> None:
    '''
    Atomically persist *state* to ``<base_dir>/.bulk/<job_id>.json``.
    Best-effort: any OSError is logged at warning and swallowed —
    a missing state file just means the resume path won't be able
    to recover this particular job, which is the same outcome as
    today's "no persistence at all".
    '''
    try:
        state_dir: Path = _bulk_state_dir(fm)
        state_dir.mkdir(parents=True, exist_ok=True)
        path: Path = state_dir / f'{state.job_id}.json'
        payload: bytes = orjson.dumps(
            state.to_dict(), option=orjson.OPT_INDENT_2,
        )
        await atomic_write_bytes(path, payload)
    except OSError as exc:
        _LOGGER.warning(
            'Failed to write bulk-upload state file',
            exc=exc,
            extra={'job_id': state.job_id},
        )


async def delete_bulk_state(
    fm: AssetFileManagement, job_id: str,
) -> None:
    '''
    Best-effort delete of a bulk-upload state file. ``FileNotFoundError``
    is treated as a success (the file may have been cleaned up by
    a parallel worker that handled the same job).
    '''
    path: Path = _bulk_state_path(fm, job_id)
    try:
        await aiofiles.os.remove(path)
    except FileNotFoundError:
        return
    except OSError as exc:
        _LOGGER.warning(
            'Failed to delete bulk-upload state file',
            exc=exc,
            extra={'job_id': job_id, 'path': str(path)},
        )


def list_bulk_states(
    fm: AssetFileManagement,
) -> list[BulkUploadState]:
    '''
    Load every persisted bulk-upload state from
    ``<base_dir>/.bulk``. Corrupt or unreadable files are
    deleted (so a malformed entry can't wedge resume on every
    startup) and skipped. Returns an empty list when the
    directory does not exist.
    '''
    state_dir: Path = _bulk_state_dir(fm)
    if not state_dir.is_dir():
        return []
    states: list[BulkUploadState] = []
    for entry in state_dir.iterdir():
        if not entry.is_file() or entry.suffix != '.json':
            continue
        try:
            data: dict = orjson.loads(entry.read_bytes())
            states.append(BulkUploadState.from_dict(data))
        except FileNotFoundError:
            # Its job was finished while the directory was being read.
            continue
        except (
            OSError,
            orjson.JSONDecodeError,
            KeyError,
            TypeError,
            ValueError,
        ) as exc:
            _LOGGER.warning(
                'Discarding unreadable bulk state file',
                exc=exc,
                extra={'path': str(entry)},
            )
            try:
                entry.unlink()
            except OSError:
                pass
    return states


async def resume_pending_bulk_uploads(
    fm: AssetFileManagement,
    client: ExchangeClient,
    exchange_url: str,
    *,
    max_age: timedelta,
    poll_timeout_seconds: float = _RESUME_POLL_TIMEOUT_SECONDS,
    exchange_set: 'RedisExchangeChannelsSet | None' = None,
) -> None:
    '''
    Read ``<base_dir>/.bulk/`` on startup and reconcile every
    persisted bulk job against the API. State files of jobs
    submitted more than *max_age* ago are discarded without
    asking the API; their source files stay in ``base_dir``. So are
    state files of an older uploader, which did not record what the
    submitted files looked like: without that, a result cannot be
    applied without risking a file that was replaced since.

    * The API returns 404 → the job was never queued (or has
      been cleaned up by retention). Delete the state file; the
      source files stay in ``base_dir`` to be re-uploaded by
      the next sweep.
    * The API returns a non-terminal status → poll until the
      job hits ``completed``/``failed`` (bounded by
      *poll_timeout_seconds*). On terminal: fetch results,
      apply them via :func:`apply_bulk_results`, delete the
      state file. On timeout: leave the state file for the next
      startup attempt.
    * The API returns a terminal status → fetch + apply +
      delete immediately.
    * Any transport / non-200 / non-404 response → log and
      leave the state file alone for retry next startup.

    Call this from each scraper's startup *after* the
    ``ExchangeClient`` is connected and *before* the live
    scrape / upload loop begins.
    '''
    states: list[BulkUploadState] = await asyncio.to_thread(
        list_bulk_states, fm,
    )
    if not states:
        return
    _LOGGER.info(
        'Resuming pending bulk uploads from state files',
        extra={'count': len(states)},
    )
    for state in states:
        _touch_watchdog_work()
        if bulk_state_is_stale(state, max_age=max_age):
            _LOGGER.info(
                'Discarding stale bulk-upload state file',
                extra={
                    'job_id': state.job_id,
                    'created_at': state.created_at,
                    'stale_after_hours': max_age.total_seconds() / 3600,
                },
            )
            await delete_bulk_state(fm, state.job_id)
            continue
        if state.batch_records and not state.identities:
            _LOGGER.info(
                'Discarding bulk-upload state file of an older version; '
                'its files are uploaded again',
                extra={
                    'job_id': state.job_id,
                    'released_files': len(state.batch_records) + sum(
                        len(merged) for merged in state.companions.values()
                    ),
                },
            )
            await delete_bulk_state(fm, state.job_id)
            continue
        try:
            await _resume_one_bulk_state(
                fm, client, exchange_url, state,
                poll_timeout_seconds,
                exchange_set=exchange_set,
            )
        except Exception as exc:
            _LOGGER.warning(
                'Bulk-upload resume failed for job, '
                'leaving state for retry',
                exc=exc,
                extra={'job_id': state.job_id},
            )


async def _resume_one_bulk_state(
    fm: AssetFileManagement,
    client: ExchangeClient,
    exchange_url: str,
    state: BulkUploadState,
    poll_timeout_seconds: float,
    exchange_set: 'RedisExchangeChannelsSet | None' = None,
) -> None:
    '''
    Drive one persisted ``BulkUploadState`` through to a
    terminal verdict. See :func:`resume_pending_bulk_uploads`
    for the matrix of API responses and outcomes.
    '''
    status_url: str = f'{exchange_url}{BULK_API_PATH}'
    try:
        resp: Response = await client.get(
            status_url, params={'job_id': state.job_id},
        )
    except Exception as exc:
        _LOGGER.warning(
            'Bulk-upload status fetch failed during resume',
            exc=exc,
            extra={'job_id': state.job_id},
        )
        return
    if resp.status_code == 404:
        _LOGGER.info(
            'Bulk job not found on API, removing stale state',
            extra={'job_id': state.job_id},
        )
        await delete_bulk_state(fm, state.job_id)
        return
    if resp.status_code != 200:
        _LOGGER.warning(
            'Unexpected status from bulk-status endpoint',
            extra={
                'job_id': state.job_id,
                'status_code': resp.status_code,
            },
        )
        return
    body: dict = resp.json()
    job_status: str = body.get('status', '')
    if job_status not in TERMINAL_BULK_STATUSES:
        deadline: float = (
            asyncio.get_running_loop().time() + poll_timeout_seconds
        )
        if not await _poll_status_until_terminal(
            state.job_id, exchange_url, client, deadline,
        ):
            _LOGGER.info(
                'Bulk job still pending after resume poll, '
                'leaving state for next startup',
                extra={
                    'job_id': state.job_id,
                    'status': job_status,
                },
            )
            return
    results: 'BulkResults | None' = await fetch_settled_bulk_results(
        state.job_id, exchange_url, client,
        expected_total=len(state.batch_records),
    )
    await apply_bulk_results(
        state.batch_records, results, fm,
        state.batch_id, state.job_id,
        exchange_set=exchange_set,
        platform=state.platform,
        entity=state.entity,
        companions=state.companions,
        identities=state.identities,
        stage='resume',
    )
    await delete_bulk_state(fm, state.job_id)
    _LOGGER.info(
        'Resumed bulk job reconciled',
        extra={
            'job_id': state.job_id,
            'batch_id': state.batch_id,
            'records': len(state.batch_records),
        },
    )


@dataclass
class BulkBatchOutcome:
    '''
    Result summary for a dispatched bulk batch. ``status`` describes
    the lifecycle outcome; ``success``/``failed``/``missing`` are
    per-record counts after reconciliation. Callers turn these into
    Prometheus metrics with their own label scheme.

    ``status`` values:

    * ``'completed'`` — POST 201, terminal status reached, results
      fetched and applied. The counts reflect the actual outcome.
    * ``'post_error'`` — the POST itself raised. No job exists
      server-side from this attempt; counts are zero.
    * ``'post_rejected'`` — POST returned non-201 (validation,
      schema, disk, etc.). Counts zero.
    * ``'no_job_id'`` — POST 201 but the response did not contain
      ``job_id``. Counts zero.
    * ``'progress_failed'`` — terminal status was not observed
      (timeout, error close, etc.). Counts zero.

    On any non-``completed`` status, source files are left in
    ``base_dir`` for the next iteration to retry.
    '''
    status: str
    job_id: str | None
    success: int
    failed: int
    missing: int
    success_ids: set[str] = field(default_factory=set)
    duplicate: int = 0


@dataclass
class BulkResults:
    '''Parsed ``GET /api/v1/bulk/{job_id}/results`` payload.

    ``failures`` holds only the failed record outcomes (ADR-0008);
    successes and duplicates are implied by ``total - failed`` and
    are not listed.
    '''
    total: int
    succeeded: int
    failed: int
    duplicate: int
    failures: list[dict]


def bulk_progress_ws_url(exchange_url: str, job_id: str) -> str:
    '''
    Translate the HTTP exchange URL into the WebSocket URL for the
    bulk progress endpoint. ``http://`` becomes ``ws://`` and
    ``https://`` becomes ``wss://``; anything else is left
    unchanged so test fixtures with custom schemes still work.
    '''
    if exchange_url.startswith('https://'):
        ws_base: str = 'wss://' + exchange_url[len('https://'):]
    elif exchange_url.startswith('http://'):
        ws_base = 'ws://' + exchange_url[len('http://'):]
    else:
        ws_base = exchange_url
    return f'{ws_base}{BULK_API_PATH}/progress/{job_id}'


async def _handle_ws_close_error(
    job_id: str,
    exc: 'websockets.exceptions.ConnectionClosedError',
    exchange_url: str,
    client: ExchangeClient,
    deadline: float,
) -> bool:
    '''
    Decide what to do when the bulk-progress WebSocket closed
    with an error. Application close codes (4xxx: auth, ownership,
    job not found) are final. Every other close — the service-
    restart codes 1001/1012, server errors, or a connection that
    dropped without a close frame (e.g. the API or its proxy
    restarted) — leaves the server-side job running, so fall back
    to polling the status endpoint. The caller can then apply
    per-record results instead of orphaning the batch. Returns
    ``True`` if a terminal status was eventually observed,
    ``False`` otherwise.
    '''
    _log_ws_closed_with_error(job_id, exc)
    rcvd = exc.rcvd
    code: int | None = rcvd.code if rcvd else None
    if code is not None and code >= 4000:
        return False
    return await _poll_status_until_terminal(
        job_id, exchange_url, client, deadline,
    )


async def _poll_status_until_terminal(
    job_id: str,
    exchange_url: str,
    client: ExchangeClient,
    deadline: float,
) -> bool:
    '''
    Poll ``GET /api/v1/bulk?job_id=...`` until the job reaches a
    terminal status (``completed``/``failed``) or *deadline* — a
    monotonic wall clock from
    ``asyncio.get_running_loop().time()`` — is reached.

    Used as a fallback after the progress WebSocket closed or
    failed, so the uploader still observes the bulk job's outcome
    instead of orphaning the interrupted batch. Transport errors
    and 5xx/429 responses — expected while the API restarts — are
    retried with backoff until *deadline*. Returns ``True`` if a
    terminal status was seen, ``False`` on timeout or on any other
    non-200 response (e.g. 404: the job is unknown).
    '''
    status_url: str = f'{exchange_url}{BULK_API_PATH}'
    failures: int = 0
    while True:
        _touch_watchdog_work()
        remaining: float = (
            deadline - asyncio.get_running_loop().time()
        )
        if remaining <= 0:
            logging.warning(
                'Bulk progress poll timed out',
                extra={'job_id': job_id},
            )
            return False
        poll_interval: float = _POLL_INTERVAL_SECONDS
        resp: Response | None
        try:
            resp = await client.get(
                status_url, params={'job_id': job_id},
            )
        except Exception as exc:
            failures += 1
            logging.warning(
                'Bulk progress status fetch failed, retrying',
                exc=exc,
                extra={'job_id': job_id, 'failures': failures},
            )
            resp = None
        if resp is not None and resp.status_code != 200:
            retryable: bool = (
                resp.status_code >= 500 or resp.status_code == 429
            )
            logging.warning(
                'Bulk progress status non-200',
                extra={
                    'job_id': job_id,
                    'status_code': resp.status_code,
                    'response_text': resp.text,
                    'retrying': retryable,
                },
            )
            if not retryable:
                return False
            failures += 1
            resp = None
        if resp is None:
            poll_interval = min(
                _POLL_INTERVAL_SECONDS * 2 ** failures,
                _POLL_MAX_BACKOFF_SECONDS,
            )
        else:
            failures = 0
            status: str = resp.json().get('status', '')
            if status in TERMINAL_BULK_STATUSES:
                logging.info(
                    'Bulk job reached terminal status (poll fallback)',
                    extra={'job_id': job_id, 'status': status},
                )
                return True
        sleep_for: float = min(poll_interval, remaining)
        _touch_watchdog_work()
        await asyncio.sleep(sleep_for)


def _log_ws_closed_with_error(
    job_id: str,
    exc: 'websockets.exceptions.ConnectionClosedError',
) -> None:
    '''
    Log a WebSocket close at the right level for its close code.

    1012 (service_restart) and 1001 (going_away) are expected
    during gunicorn worker rotation / API redeploys and get INFO.
    Anything else is an anomaly (network failure, server bug,
    rejected subscription) and stays at WARNING; the caller still
    falls back to status polling unless the code is 4xxx.
    '''
    rcvd = exc.rcvd
    code: int | None = rcvd.code if rcvd else None
    reason: str | None = rcvd.reason if rcvd else None
    extra: dict[str, object] = {
        'job_id': job_id,
        'close_code': code,
        'close_reason': reason,
    }
    if code in (1001, 1012):
        logging.info(
            'Bulk progress WebSocket closed for server restart',
            extra=extra,
        )
    else:
        logging.warning(
            'Bulk progress WebSocket closed with error',
            exc=exc,
            extra=extra,
        )


async def stream_bulk_job_progress(
    job_id: str,
    exchange_url: str,
    client: ExchangeClient,
    timeout_seconds: float,
) -> bool:
    '''
    Subscribe to the bulk-upload progress WebSocket for *job_id*
    and wait for a terminal status (``completed`` or ``failed``)
    or until *timeout_seconds* elapses.

    Returns ``True`` on terminal status (including a clean
    server-initiated close, which the server uses to signal "job
    already complete"), and ``False`` on missing auth, an
    application close code (4401/4403/4404) or timeout. Any other
    close or connection failure falls back to polling the status
    endpoint until the deadline.

    Auth is forwarded via the ``Authorization`` header copied off
    *client*.
    '''
    auth_header: str | None = client.headers.get('Authorization')
    if not auth_header:
        logging.warning(
            'No Authorization header on ExchangeClient; cannot '
            'open bulk-progress WebSocket',
            extra={'job_id': job_id},
        )
        return False

    ws_url: str = bulk_progress_ws_url(exchange_url, job_id)
    deadline: float = (
        asyncio.get_running_loop().time() + timeout_seconds
    )

    logging.debug(
        'Connecting to bulk progress WebSocket',
        extra={
            'job_id': job_id,
            'ws_url': ws_url,
            'timeout_seconds': timeout_seconds,
        },
    )
    try:
        async with websockets.connect(
            ws_url,
            additional_headers=[('Authorization', auth_header)],
        ) as ws:
            logging.debug(
                'Bulk progress WebSocket connected',
                extra={'job_id': job_id},
            )
            while True:
                _touch_watchdog_work()
                remaining: float = (
                    deadline - asyncio.get_running_loop().time()
                )
                if remaining <= 0:
                    logging.warning(
                        'Bulk progress WebSocket timed out',
                        extra={
                            'job_id': job_id,
                            'timeout_seconds': timeout_seconds,
                        },
                    )
                    return False
                try:
                    raw: str = await asyncio.wait_for(
                        ws.recv(),
                        timeout=min(
                            remaining, _WS_RECV_TOUCH_INTERVAL,
                        ),
                    )
                except asyncio.TimeoutError:
                    # No frame within this interval. The overall job
                    # deadline is enforced at the top of the loop; loop
                    # back to re-touch the watchdog and keep waiting so a
                    # quiet-but-healthy job is not mistaken for a hang.
                    continue

                try:
                    message: dict = orjson.loads(raw)
                except Exception as exc:
                    logging.warning(
                        'Bulk progress WebSocket sent non-JSON '
                        'message, ignoring',
                        exc=exc,
                        extra={'job_id': job_id},
                    )
                    continue

                status: str = message.get('status', '')
                logging.debug(
                    'Bulk progress WebSocket message',
                    extra={
                        'job_id': job_id,
                        'status': status,
                        'worker': message.get('worker'),
                        'message': message.get('message'),
                        'timestamp': message.get('timestamp'),
                    },
                )
                if status in TERMINAL_BULK_STATUSES:
                    logging.info(
                        'Bulk job reached terminal status',
                        extra={
                            'job_id': job_id, 'status': status,
                        },
                    )
                    return True
    except websockets.exceptions.ConnectionClosedOK:
        # Server closed cleanly (code 1000): "job already complete"
        # after replaying history. Treat as terminal so the caller
        # fetches results.
        logging.info(
            'Bulk progress WebSocket closed cleanly',
            extra={'job_id': job_id},
        )
        return True
    except websockets.exceptions.ConnectionClosedError as exc:
        return await _handle_ws_close_error(
            job_id, exc, exchange_url, client, deadline,
        )
    except Exception as exc:
        # Connect or handshake failure (e.g. the API is restarting).
        # The job keeps running server side, so poll its status.
        logging.warning(
            'Bulk progress WebSocket failed, polling status',
            exc=exc,
            extra={'job_id': job_id},
        )
        return await _poll_status_until_terminal(
            job_id, exchange_url, client, deadline,
        )


async def fetch_bulk_results(
    job_id: str,
    exchange_url: str,
    client: ExchangeClient,
) -> 'BulkResults | None':
    '''
    Fetch aggregate counts + per-record failures for *job_id*.

    Returns ``None`` on any fetch error, a non-200 response, or when
    any of the four count fields (``total/succeeded/failed/
    duplicate``) is absent — an un-upgraded server that does not yet
    publish counts (ADR-0008 follow-up). ``None`` signals the caller
    to leave source files in ``base_dir`` for the next iteration.
    '''
    results_url: str = (
        f'{exchange_url}{BULK_API_PATH}/{job_id}/results'
    )
    logging.debug(
        'Fetching bulk job results',
        extra={'job_id': job_id, 'results_url': results_url},
    )
    try:
        resp: Response = await client.get(results_url)
    except Exception as exc:
        logging.warning(
            'Bulk job results fetch failed',
            exc=exc,
            extra={'job_id': job_id},
        )
        return None
    if resp.status_code != 200:
        logging.warning(
            'Bulk job results response non-200',
            extra={
                'job_id': job_id,
                'status_code': resp.status_code,
                'response_text': resp.text,
            },
        )
        return None
    body: dict = resp.json()
    required: tuple[str, ...] = (
        'total', 'succeeded', 'failed', 'duplicate',
    )
    if any(name not in body for name in required):
        logging.warning(
            'Bulk results missing one or more count fields; '
            'server not upgraded, leaving batch for retry',
            extra={'job_id': job_id, 'present_keys': sorted(body)},
        )
        return None
    results: BulkResults = BulkResults(
        total=int(body['total']),
        succeeded=int(body['succeeded']),
        failed=int(body['failed']),
        duplicate=int(body['duplicate']),
        failures=body.get('results', []),
    )
    logging.debug(
        'Fetched bulk job results',
        extra={
            'job_id': job_id,
            'total': results.total,
            'failed': results.failed,
            'failures_count': len(results.failures),
        },
    )
    return results


# Back-off between re-fetches of /results while the server's counts
# catch up with its terminal status. scrape-api workers that predate
# the counts-before-status ordering publish ``completed`` before
# writing the counts, so the first fetch can report total=0 for a job
# that fully succeeded. Total worst-case wait: 7.5s per batch.
_RESULTS_SETTLE_DELAYS: tuple[float, ...] = (0.5, 1.0, 2.0, 4.0)


def _results_settled(
    results: 'BulkResults | None', expected_total: int,
) -> bool:
    '''True when *results* can no longer improve by waiting: the
    server has counted every submitted record and mirrored every
    failure. A ``total`` above *expected_total* is also final (the
    reconcile step rejects it).'''
    if results is None:
        return False
    return (
        results.total >= expected_total
        and len(results.failures) >= results.failed
    )


async def fetch_settled_bulk_results(
    job_id: str,
    exchange_url: str,
    client: ExchangeClient,
    expected_total: int,
    delays: tuple[float, ...] = _RESULTS_SETTLE_DELAYS,
) -> 'BulkResults | None':
    '''
    :func:`fetch_bulk_results`, re-fetched with back-off until the
    counts cover *expected_total* records and the failures list is
    complete, or *delays* is exhausted. Returns the last fetch, which
    :func:`apply_bulk_results` still validates; an unsettled result
    leaves the batch for retry exactly as before.
    '''
    results: 'BulkResults | None' = await fetch_bulk_results(
        job_id, exchange_url, client,
    )
    for attempt, delay in enumerate(delays, start=1):
        if _results_settled(results, expected_total):
            if attempt > 1:
                logging.info(
                    'Bulk results settled after re-fetch',
                    extra={'job_id': job_id, 'attempts': attempt},
                )
            return results
        logging.info(
            'Bulk results not settled yet; re-fetching',
            extra={
                'job_id': job_id,
                'attempt': attempt,
                'delay_seconds': delay,
                'expected_total': expected_total,
                'total': results.total if results else None,
                'failed': results.failed if results else None,
                'failure_entries': (
                    len(results.failures) if results else None
                ),
            },
        )
        _touch_watchdog_work()
        await asyncio.sleep(delay)
        results = await fetch_bulk_results(job_id, exchange_url, client)
    return results


def _match_failures(
    failures: list[dict],
    by_id: dict[str, str],
    by_index: dict[int, str],
    job_id: str,
    ambiguous_ids: frozenset[str] = frozenset(),
) -> tuple[dict[str, dict | None], bool]:
    '''Map each failure entry to a submitted filename by
    ``platform_content_id`` then ``record_index``.

    Returns a mapping from each failed filename to the entry to reject
    it with, or ``None`` when it must be retried: a file is rejected
    only when EVERY entry for it says ``retryable: false``. A missing
    value (an older server) or ``true`` keeps it for retry. The second
    element says whether any entry was unmatchable, which blocks
    salvage, since an unidentifiable failure cannot be left for retry.
    A failure whose ``platform_content_id`` is in *ambiguous_ids* (two
    submitted files share it) counts as unmatchable too.
    '''
    failed_files: dict[str, dict | None] = {}
    unmatched: bool = False
    for entry in failures:
        cid: str | None = entry.get('platform_content_id')
        record_index: int | None = entry.get('record_index')
        filename: str | None = None
        if cid and cid in ambiguous_ids:
            logging.warning(
                'Bulk failure id matches more than one submitted file',
                extra={'job_id': job_id, 'entry': entry},
            )
            unmatched = True
            continue
        if cid:
            filename = by_id.get(cid)
        if filename is None and record_index is not None:
            filename = by_index.get(record_index)
        if filename is None:
            logging.warning(
                'Bulk failure has no matchable identifier',
                extra={'job_id': job_id, 'entry': entry},
            )
            unmatched = True
            continue
        permanent: bool = entry.get('retryable') is False
        if not permanent:
            failed_files[filename] = None
        elif filename not in failed_files:
            failed_files[filename] = entry
    return failed_files, unmatched


async def apply_bulk_results(
    batch_records: list[tuple[str, str]],
    results: 'BulkResults | None',
    fm: AssetFileManagement,
    batch_id: str,
    job_id: str,
    exchange_set: 'RedisExchangeChannelsSet | None' = None,
    platform: str = 'unknown',
    entity: str = 'unknown',
    companions: dict[str, list[str]] | None = None,
    identities: dict[str, FileIdentity] | None = None,
    stage: str = 'result',
) -> tuple[int, int, int, set[str]]:
    '''
    Reconcile a failures-only results payload against the files we
    sent (ADR-0008).

    *results.failures* lists only failed records; successes and
    duplicates are implied. Each failure is matched to a source file
    by ``platform_content_id`` then ``record_index`` (the latter
    relies on *batch_records* being in the order they were appended
    to the submitted ``.jsonl``) and left in ``base_dir`` for retry.
    Every other submitted record is marked uploaded via
    :meth:`AssetFileManagement.mark_uploaded` — but only when the
    server's counts fully reconcile with what we sent:

    * ``results.total == len(batch_records)``;
    * ``succeeded + failed + duplicate == total`` (internal
      consistency);
    * ``len(results.failures) == results.failed`` and every failure
      matched a distinct submitted file.

    The completeness checks are the data-loss guard: a server that
    reports ``failed > 0`` with an empty/short failures list
    (mirroring lag/drop) or a sub-total ``total`` (job-level failure
    before all records were processed) would otherwise let an
    unprocessed or failed file be marked uploaded and deleted. When
    any check fails — or *results* is ``None`` (fetch error /
    un-upgraded server) — the whole batch is left for retry.

    When *exchange_set* is supplied, the content ids of the successful
    records are SADDed into the set in a single trailing batch.

    *companions* maps a submitted filename to the other files whose
    data was merged into its record; they are marked uploaded with
    it, and otherwise left in place.

    *identities* maps every submitted file, companions included, to what
    it looked like when it was read. A file that was replaced since, or
    that has no entry, is left in place; ``None`` moves whatever file is
    there. *stage* is the label for counting replaced files.

    Returns ``(success, failed, missing, success_ids)`` where
    ``missing`` is the count of records left unreconciled (0 on the
    salvage path, ``len(batch_records)`` when the batch could not be
    reconciled).
    '''
    submitted: int = len(batch_records)
    by_id: dict[str, str] = dict(batch_records)
    seen_ids: set[str] = set()
    ambiguous_ids: set[str] = set()
    for cid, _fname in batch_records:
        if cid in seen_ids:
            ambiguous_ids.add(cid)
        seen_ids.add(cid)
    by_index: dict[int, str] = {
        idx: fname for idx, (_, fname) in enumerate(batch_records)
    }

    if results is None:
        logging.warning(
            'Bulk results unavailable; leaving batch for retry',
            extra={'batch_id': batch_id, 'job_id': job_id,
                   'submitted': submitted},
        )
        return 0, 0, submitted, set()

    failed_files: dict[str, dict | None]
    unmatched: bool
    failed_files, unmatched = _match_failures(
        results.failures, by_id, by_index, job_id,
        frozenset(ambiguous_ids),
    )

    # Salvage requires the failures list to be COMPLETE, not just the
    # total to match: the data-loss guard depends on every failed
    # record appearing in the failures list.
    counts_consistent: bool = (
        results.succeeded + results.failed + results.duplicate
        == results.total
    )
    failures_complete: bool = (
        not unmatched
        and len(results.failures) == results.failed
        and len(failed_files) == results.failed
    )
    if (
        results.total != submitted
        or not counts_consistent
        or not failures_complete
    ):
        logging.warning(
            'Bulk batch counts do not reconcile; leaving for retry',
            extra={
                'batch_id': batch_id, 'job_id': job_id,
                'submitted': submitted, 'total': results.total,
                'succeeded': results.succeeded,
                'failed': results.failed,
                'duplicate': results.duplicate,
                'failure_entries': len(results.failures),
                'matched_failures': len(failed_files),
                'unmatched': unmatched,
            },
        )
        return 0, 0, submitted, set()

    success_count: int
    success_ids: set[str]
    success_count, success_ids = await _mark_salvaged(
        batch_records, failed_files, fm, job_id,
        exchange_set,
        platform=platform, entity=entity,
        companions=companions,
        identities=identities,
        stage=stage,
    )
    failure_count: int = len(failed_files)

    logging.info(
        'Bulk batch reconciled',
        extra={
            'batch_id': batch_id,
            'job_id': job_id,
            'success': success_count,
            'failed': failure_count,
            'missing': 0,
            'total_sent': submitted,
        },
    )
    return success_count, failure_count, 0, success_ids


@dataclass(frozen=True)
class _SubmittedFiles:
    '''Applies the outcome of one job to its files, but only to files
    that are still what was submitted.'''

    fm: AssetFileManagement
    identities: dict[str, FileIdentity] | None
    job_id: str
    platform: str
    entity: str
    stage: str

    def _unknown(self, filename: str) -> bool:
        '''Whether nothing tells what *filename* looked like.'''
        if self.identities is None or filename in self.identities:
            return False
        logging.warning(
            'Submitted file has no recorded identity, leaving it in '
            'place',
            extra={'filename': filename, 'job_id': self.job_id},
        )
        return True

    def _expected(self, filename: str) -> FileIdentity | None:
        if self.identities is None:
            return None
        return self.identities[filename]

    def _count_conflict(self, filename: str) -> None:
        METRIC_ASSET_FILE_CONFLICTS.labels(
            platform=self.platform, entity=self.entity, stage=self.stage,
        ).inc()
        logging.info(
            'Submitted file was replaced, leaving the new one in place',
            extra={'filename': filename, 'job_id': self.job_id},
        )

    async def mark_uploaded(self, filename: str) -> bool:
        '''Mark a file uploaded that the API accepted. Returns False if
        the file could not be moved. A file that was replaced or is gone
        needs no move, so that is not a failure.'''
        if self._unknown(filename):
            return True
        try:
            await self.fm.mark_uploaded(
                filename, expected=self._expected(filename),
            )
        except FileReplacedError:
            self._count_conflict(filename)
        except FileNotFoundError:
            logging.info(
                'Submitted file is already gone',
                extra={'filename': filename, 'job_id': self.job_id},
            )
        except OSError as exc:
            logging.warning(
                'Bulk record succeeded but mark_uploaded failed',
                exc=exc,
                extra={'filename': filename, 'job_id': self.job_id},
            )
            return False
        return True

    async def reject(self, filename: str, entry: dict) -> None:
        '''Move one permanently rejected record into ``rejected/``.'''
        if self._unknown(filename):
            return
        reason: str = str(entry.get('reason') or '')
        error_class: str = str(entry.get('error_class') or 'unknown')
        try:
            moved: Path | None = await self.fm.mark_rejected(
                filename, reason, error_class, self.job_id,
                expected=self._expected(filename),
            )
        except FileReplacedError:
            self._count_conflict(filename)
            return
        except OSError as exc:
            logging.warning(
                'Could not move rejected file, leaving it for retry',
                exc=exc,
                extra={'filename': filename, 'job_id': self.job_id},
            )
            return
        if moved is None:
            logging.warning(
                'Rejected file is already gone',
                extra={'filename': filename, 'job_id': self.job_id},
            )
            return
        METRIC_UPLOADS_REJECTED.labels(
            platform=self.platform, entity=self.entity,
            error_class=error_class,
        ).inc()
        logging.warning(
            'Bulk record permanently rejected',
            extra={
                'filename': filename, 'job_id': self.job_id,
                'reason': reason, 'error_class': error_class,
                'rejected_path': str(moved),
            },
        )


async def _mark_salvaged(
    batch_records: list[tuple[str, str]],
    failed_files: dict[str, dict | None],
    fm: AssetFileManagement,
    job_id: str,
    exchange_set: 'RedisExchangeChannelsSet | None',
    platform: str = 'unknown',
    entity: str = 'unknown',
    companions: dict[str, list[str]] | None = None,
    identities: dict[str, FileIdentity] | None = None,
    stage: str = 'result',
) -> tuple[int, set[str]]:
    '''Mark every submitted record not in *failed_files* uploaded
    (success or duplicate), and move a permanently rejected record into
    ``rejected/``. Returns ``(success_count, success_ids)``. A
    ``mark_uploaded`` OSError leaves that one file for retry without
    aborting the batch. A file that was replaced after it was submitted
    stays pending, and its record still counts as a success.

    A rejected record is not an upload: it is not marked uploaded, its
    id is not added to *success_ids*, and its channel is not recorded
    in *exchange_set*, so the scraper revisits the channel instead of
    treating it as done.
    '''
    files: _SubmittedFiles = _SubmittedFiles(
        fm=fm, identities=identities, job_id=job_id,
        platform=platform, entity=entity, stage=stage,
    )
    success_count: int = 0
    success_ids: set[str] = set()
    content_id: str
    filename: str
    for content_id, filename in batch_records:
        if filename in failed_files:
            entry: dict | None = failed_files[filename]
            if entry is None:
                logging.info(
                    'Bulk record failed, leaving file for retry',
                    extra={'filename': filename, 'job_id': job_id},
                )
                continue
            await files.reject(filename, entry)
            continue
        if not await files.mark_uploaded(filename):
            continue
        companion: str
        for companion in (companions or {}).get(filename, []):
            await files.mark_uploaded(companion)
        success_count += 1
        if content_id:
            success_ids.add(content_id)

    if exchange_set is not None and success_ids:
        await exchange_set.add_many(set(success_ids))
    return success_count, success_ids


async def post_bulk_batch(
    batch_buf: bytes,
    batch_records: list[tuple[str, str]],
    *,
    schema_owner: str,
    schema_version: str,
    platform: str,
    entity: str,
    exchange_url: str,
    client: ExchangeClient,
    fm: AssetFileManagement,
    filename_prefix: str,
    companions: dict[str, list[str]] | None = None,
    identities: dict[str, FileIdentity] | None = None,
) -> tuple[str, str, BulkBatchOutcome | None]:
    '''
    POST one prepared batch to the bulk endpoint, persist the
    crash-recovery state file, and return the job and batch ids.

    Returns ``(job_id, batch_id, None)`` when the server accepted
    the batch and the caller should proceed to
    :func:`finalize_bulk_batch`. Returns
    ``("", "", outcome)`` (with a terminal ``BulkBatchOutcome``)
    when the POST itself failed, the response was rejected, or no
    job_id was returned — the caller short-circuits and reports
    that outcome.

    *batch_buf* is held only for the duration of this call. After
    it returns the caller MUST drop its own reference (rebind to
    ``b''`` or equivalent), otherwise the batch bytes will stay
    in memory through the entire progress wait inside
    :func:`finalize_bulk_batch`.
    '''
    if not batch_records:
        return '', '', BulkBatchOutcome(
            status='completed', job_id=None,
            success=0, failed=0, missing=0,
        )

    batch_id: str = uuid4().hex[:8]
    upload_filename: str = f'{filename_prefix}-{batch_id}.jsonl'

    logging.info(
        'Uploading bulk batch',
        extra={
            'batch_id': batch_id,
            'platform': platform,
            'entity': entity,
            'records': len(batch_records),
            'bytes': len(batch_buf),
        },
    )

    bulk_url: str = f'{exchange_url}{BULK_API_PATH}'
    logging.debug(
        'POSTing bulk batch',
        extra={
            'batch_id': batch_id,
            'bulk_url': bulk_url,
            'upload_filename': upload_filename,
            'schema_owner': schema_owner,
            'schema_version': schema_version,
            'platform': platform,
            'entity': entity,
        },
    )
    # Bulk batches can be hundreds of MB (BULK_MAX_BATCH_BYTES is
    # commonly 200 MB in production). httpx's default 5 s write
    # timeout fires long before that finishes uploading on a
    # non-LAN link. Match the server's client_body_timeout (3600s
    # in scrape-api.conf) so the client and the server agree on
    # how long an upload may take -- only real network failure
    # ends the request, not a timeout mismatch.
    try:
        post_resp: Response = await _await_with_watchdog(
            client.post(
                bulk_url,
                data={
                    'username': schema_owner,
                    'platform': platform,
                    'entity': entity,
                    'version': schema_version,
                },
                files={
                    'file': (
                        upload_filename, batch_buf,
                        'application/x-ndjson',
                    ),
                },
                timeout=Timeout(
                    connect=30.0, write=3600.0, read=3600.0,
                    pool=60.0,
                ),
            )
        )
    except Exception as exc:
        logging.warning(
            'Bulk batch POST failed',
            exc=exc,
            extra={
                'batch_id': batch_id,
                'records': len(batch_records),
            },
        )
        return '', '', BulkBatchOutcome(
            status='post_error', job_id=None,
            success=0, failed=0, missing=0,
        )

    if post_resp.status_code != 201:
        logging.warning(
            'Bulk batch upload rejected',
            extra={
                'batch_id': batch_id,
                'status_code': post_resp.status_code,
                'response_text': post_resp.text,
            },
        )
        return '', '', BulkBatchOutcome(
            status='post_rejected', job_id=None,
            success=0, failed=0, missing=0,
        )

    job_id: str = post_resp.json().get('job_id', '')
    logging.debug(
        'Bulk batch POST accepted',
        extra={
            'batch_id': batch_id,
            'status_code': post_resp.status_code,
            'job_id': job_id,
        },
    )
    if not job_id:
        logging.warning(
            'Bulk batch response missing job_id',
            extra={'batch_id': batch_id},
        )
        return '', '', BulkBatchOutcome(
            status='no_job_id', job_id=None,
            success=0, failed=0, missing=0,
        )

    # Persist state immediately after the API accepts the upload.
    # If the scraper crashes between here and ``apply_bulk_results``
    # below, the next startup's ``resume_pending_bulk_uploads``
    # picks up the state file and reconciles the job from the API's
    # results endpoint instead of re-uploading the whole batch.
    await write_bulk_state(
        fm,
        BulkUploadState(
            job_id=job_id,
            batch_id=batch_id,
            schema_owner=schema_owner,
            schema_version=schema_version,
            platform=platform,
            entity=entity,
            upload_filename=upload_filename,
            batch_records=list(batch_records),
            created_at=datetime.now(UTC).isoformat(),
            companions=dict(companions or {}),
            identities=dict(identities or {}),
        ),
    )
    return job_id, batch_id, None


async def finalize_bulk_batch(
    job_id: str,
    batch_id: str,
    batch_records: list[tuple[str, str]],
    *,
    exchange_url: str,
    client: ExchangeClient,
    fm: AssetFileManagement,
    progress_timeout_seconds: float,
    exchange_set: 'RedisExchangeChannelsSet | None' = None,
    platform: str = 'unknown',
    entity: str = 'unknown',
    companions: dict[str, list[str]] | None = None,
    identities: dict[str, FileIdentity] | None = None,
) -> BulkBatchOutcome:
    '''
    Wait for the job's terminal status, fetch its per-record
    results, apply them to the on-disk source files, then delete
    the crash-recovery state file.

    Holds only *batch_records* and the small JSON results blob in
    memory — never the original batch bytes — so it is safe to
    block here for the full ``progress_timeout_seconds`` window
    while the operator's bytes have already been released.
    '''
    if not await stream_bulk_job_progress(
        job_id, exchange_url, client, progress_timeout_seconds,
    ):
        logging.warning(
            'Bulk batch did not reach terminal status, leaving '
            'source files for retry',
            extra={'job_id': job_id},
        )
        # Keep the state file: a future startup will resume the
        # job via the status endpoint and reconcile its results
        # rather than re-uploading the whole batch.
        return BulkBatchOutcome(
            status='progress_failed', job_id=job_id,
            success=0, failed=0, missing=0,
        )

    results: 'BulkResults | None' = await fetch_settled_bulk_results(
        job_id, exchange_url, client,
        expected_total=len(batch_records),
    )
    success: int
    failed: int
    missing: int
    success_ids: set[str]
    success, failed, missing, success_ids = await apply_bulk_results(
        batch_records, results, fm, batch_id, job_id,
        exchange_set=exchange_set,
        platform=platform,
        entity=entity,
        companions=companions,
        identities=identities,
    )
    # Reconciliation done — drop the state file so resume on the
    # next startup doesn't re-process a job we've already handled.
    await delete_bulk_state(fm, job_id)
    return BulkBatchOutcome(
        status='completed', job_id=job_id,
        success=success, failed=failed, missing=missing,
        success_ids=success_ids,
        duplicate=0 if results is None else results.duplicate,
    )


