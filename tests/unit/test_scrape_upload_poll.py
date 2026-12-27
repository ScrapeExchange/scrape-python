'''Unit tests for the scrape-upload polling state hooks.'''

from __future__ import annotations

import asyncio
import contextlib
import os
import tempfile
import unittest
from collections import deque
from collections.abc import Callable, Iterator
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.asset_files import FileIdentity
from scrape_exchange.bulk_upload import (
    BulkUploadState,
    delete_bulk_state,
    list_bulk_states,
    write_bulk_state,
)
from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.schema_validator import SchemaValidator
from tests.unit._bulk_upload_fakes import FakeBulkExchange
from tools import scrape_upload


def _descriptor() -> scrape_upload.AssetDescriptor:
    return scrape_upload.AssetDescriptor(
        platform='example',
        entity='thing',
        prefixes=('asset-',),
        schema_owner='owner',
        schema_version='1.0.0',
        filename_prefix='assets',
        load_record=lambda data: dict(data),
    )


def _validator() -> SchemaValidator:
    return SchemaValidator({
        'type': 'object',
        'required': ['id', 'url'],
        'properties': {
            'id': {'type': 'string'},
            'url': {'type': 'string'},
        },
        'additionalProperties': True,
    })


def _settings(**overrides: object) -> SimpleNamespace:
    data: dict[str, object] = {
        'video_publish_cutoff': date(2022, 1, 1),
        'schema_owner': None,
        'schema_version': None,
        'exchange_url': 'https://scrape.exchange',
        'bulk_progress_timeout_seconds': 1.0,
        'bulk_batch_size': 1000,
        'bulk_max_batch_bytes': 1024 * 1024,
        'max_active_bulk_jobs': 2,
        'partial_batch_interval_seconds': 0.0,
        'bulk_orphan_max_age_hours': 3.0,
        'scrape_upload_concurrency': 2,
        'memory_profile_interval_seconds': 0,
        'upload_mode': 'bulk',
        'rejected_retention_days': 3,
        'freshness_mode': 'off',
        'delete_after_upload': False,
        'background_drain_timeout_seconds': 1.0,
        'twitch_creator_data_directory': None,
        'onlyfans_creator_data_directory': None,
        'instagram_creator_priority_queues': (
            '72:10000000,168:1000000,336:100000,720:10000,4320:0'
        ),
    }
    data.update(overrides)
    return SimpleNamespace(**data)


class TestReleaseAndForcePass(unittest.IsolatedAsyncioTestCase):

    async def _write(
        self, fm: AssetFileManagement, *ids: str,
    ) -> None:
        for asset_id in ids:
            await fm.write_file(
                f'asset-{asset_id}.json.br',
                {'id': asset_id, 'url': f'https://scrape.exchange/{asset_id}'},
            )

    def _fm(self, directory: str) -> AssetFileManagement:
        return AssetFileManagement(
            directory, prefix_rankings=_descriptor().prefix_rankings,
        )

    def _target(
        self, fm: AssetFileManagement,
    ) -> scrape_upload.AssetUploadTarget:
        return scrape_upload.AssetUploadTarget(
            descriptor=_descriptor(), fm=fm, validator=_validator(),
        )

    def test_consume_force_pass_resets_listing(self) -> None:
        upload: scrape_upload.TargetUploadState = (
            scrape_upload.TargetUploadState()
        )
        listing: MagicMock = MagicMock()
        upload.listing = listing
        upload.pending = deque(['a'])
        upload.pass_ended = True
        upload.candidate_mtime_ns = 1
        upload.force_pass = True
        upload.in_flight_files = {'b'}
        upload.files_released = True
        upload.last_post_at = 12.5
        upload.partial_deferred = True

        self.assertTrue(scrape_upload.consume_force_pass(upload))

        listing.close.assert_called_once_with()
        self.assertIsNone(upload.listing)
        self.assertEqual(list(upload.pending), [])
        self.assertFalse(upload.pass_ended)
        self.assertIsNone(upload.candidate_mtime_ns)
        self.assertFalse(upload.force_pass)
        self.assertEqual(upload.in_flight_files, {'b'})
        self.assertTrue(upload.files_released)
        self.assertEqual(upload.last_post_at, 12.5)
        self.assertTrue(upload.partial_deferred)
        self.assertFalse(scrape_upload.consume_force_pass(upload))

    async def test_finalize_increments_release_count(self) -> None:
        for raises in (False, True):
            with self.subTest(raises=raises):
                fake: FakeBulkExchange = FakeBulkExchange()
                if raises:
                    fake.finalize_error = RuntimeError('boom')
                logs: contextlib.AbstractContextManager = (
                    self.assertLogs(level='ERROR')
                    if raises else contextlib.nullcontext()
                )
                with (
                    tempfile.TemporaryDirectory() as tmp,
                    fake.patched(),
                    logs,
                ):
                    fm: AssetFileManagement = self._fm(tmp)
                    await self._write(fm, 'a')
                    target: scrape_upload.AssetUploadTarget = (
                        self._target(fm)
                    )
                    posted: int = await (
                        scrape_upload.drain_bulk_target_once(
                            settings=_settings(),
                            target=target,
                            client=object(),
                        )
                    )
                    await asyncio.gather(
                        *target.upload.in_flight_jobs,
                        return_exceptions=True,
                    )

                self.assertEqual(posted, 1)
                self.assertEqual(target.upload.release_count, 1)
                self.assertTrue(target.upload.files_released)

    async def test_force_pass_consumed_on_early_return(self) -> None:
        for case in ('cap', 'resume', 'partial'):
            with (
                self.subTest(case=case),
                tempfile.TemporaryDirectory() as tmp,
            ):
                fake: FakeBulkExchange = FakeBulkExchange()
                fm: AssetFileManagement = self._fm(tmp)
                target: scrape_upload.AssetUploadTarget = (
                    self._target(fm)
                )
                target.upload.force_pass = True
                task: asyncio.Task | None = None
                try:
                    if case == 'cap':
                        task = asyncio.create_task(asyncio.sleep(60))
                        target.upload.in_flight_jobs.add(task)
                        settings: SimpleNamespace = _settings(
                            max_active_bulk_jobs=1,
                        )
                    elif case == 'resume':
                        task = asyncio.create_task(asyncio.sleep(60))
                        target.upload.resume_task = task
                        settings = _settings()
                    else:
                        target.upload.last_post_at = (
                            scrape_upload.monotonic()
                        )
                        settings = _settings(
                            partial_batch_interval_seconds=300.0,
                        )
                    with fake.patched():
                        posted: int = await (
                            scrape_upload.drain_bulk_target_once(
                                settings=settings,
                                target=target,
                                client=object(),
                            )
                        )
                    self.assertEqual(posted, 0)
                    self.assertFalse(target.upload.force_pass)
                finally:
                    if task is not None:
                        task.cancel()
                        with contextlib.suppress(
                            asyncio.CancelledError,
                        ):
                            await task

    async def test_force_pass_finds_file_under_unchanged_mtime(
        self,
    ) -> None:
        for force in (False, True):
            with self.subTest(force=force):
                fake: FakeBulkExchange = FakeBulkExchange()
                with (
                    tempfile.TemporaryDirectory() as tmp,
                    fake.patched(),
                ):
                    directory: Path = Path(tmp)
                    before: int = directory.stat().st_mtime_ns
                    listing: scrape_upload.StreamingListing = (
                        scrape_upload.StreamingListing(directory)
                    )
                    names, ended = await listing.next_chunk()
                    self.assertEqual((names, ended), ([], True))
                    fm: AssetFileManagement = self._fm(tmp)
                    await self._write(fm, 'new')
                    os.utime(directory, ns=(before, before))
                    target: scrape_upload.AssetUploadTarget = (
                        self._target(fm)
                    )
                    target.upload.listing = listing
                    target.upload.pending = deque()
                    target.upload.pass_ended = True
                    target.upload.candidate_mtime_ns = before
                    target.upload.last_post_at = (
                        scrape_upload.monotonic()
                    )
                    target.upload.force_pass = force
                    settings: SimpleNamespace = _settings(
                        bulk_batch_size=1000,
                        partial_batch_interval_seconds=300.0,
                    )
                    posted: int = await (
                        scrape_upload.drain_bulk_target_once(
                            settings=settings,
                            target=target,
                            client=object(),
                        )
                    )
                    self.assertEqual(posted, 0)
                    self.assertEqual(fake.posts, [])
                    if force:
                        self.assertEqual(
                            list(target.upload.pending),
                            ['asset-new.json.br'],
                        )
                        self.assertTrue(target.upload.partial_deferred)
                        self.assertFalse(target.upload.force_pass)
                        # The fresh listing read the single-file
                        # directory to its end; the partial is held.
                        self.assertTrue(target.upload.pass_ended)
                    else:
                        self.assertEqual(list(target.upload.pending), [])
                        self.assertTrue(target.upload.pass_ended)

    async def test_cap_and_resume_clear_partial_deferred(self) -> None:
        for case in ('cap', 'resume'):
            with (
                self.subTest(case=case),
                tempfile.TemporaryDirectory() as tmp,
            ):
                fm: AssetFileManagement = self._fm(tmp)
                target: scrape_upload.AssetUploadTarget = (
                    self._target(fm)
                )
                target.upload.partial_deferred = True
                task: asyncio.Task = asyncio.create_task(
                    asyncio.sleep(60),
                )
                try:
                    if case == 'cap':
                        target.upload.in_flight_jobs.add(task)
                        settings: SimpleNamespace = _settings(
                            max_active_bulk_jobs=1,
                        )
                    else:
                        target.upload.resume_task = task
                        settings = _settings()
                    posted: int = await (
                        scrape_upload.drain_bulk_target_once(
                            settings=settings,
                            target=target,
                            client=object(),
                        )
                    )
                    self.assertEqual(posted, 0)
                    self.assertFalse(
                        target.upload.partial_deferred,
                    )
                finally:
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task

    async def test_force_pass_skips_in_flight_files(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm: AssetFileManagement = self._fm(tmp)
            await self._write(fm, 'a')
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            settings: SimpleNamespace = _settings(
                bulk_batch_size=1, max_active_bulk_jobs=2,
            )
            first: int = await scrape_upload.drain_bulk_target_once(
                settings=settings, target=target, client=object(),
            )
            self.assertEqual(first, 1)
            target.upload.force_pass = True
            second: int = await scrape_upload.drain_bulk_target_once(
                settings=settings, target=target, client=object(),
            )
            self.assertEqual(second, 0)
            pending: list[str] = list(target.upload.pending)
            self.assertEqual(len(pending), len(set(pending)))
            self.assertEqual(len(fake.posts), 1)
            fake.release.set()
            await asyncio.gather(*target.upload.in_flight_jobs)

    async def test_background_drain_consumes_force_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = self._fm(tmp)
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            target.upload.force_pass = True
            posted: int = await (
                scrape_upload.drain_background_target_once(
                    settings=_settings(upload_mode='background'),
                    target=target,
                    client=object(),
                )
            )
            self.assertEqual(posted, 0)
            self.assertFalse(target.upload.force_pass)


class _FakeClock:
    def __init__(self, now: float = 1000.0) -> None:
        self.now: float = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _FakeStat:
    def __init__(self, mtimes: dict[Path, int | OSError]) -> None:
        self.mtimes: dict[Path, int | OSError] = mtimes

    def __call__(self, path: Path) -> Any:
        value: int | OSError = self.mtimes[path]
        if isinstance(value, OSError):
            raise value
        return SimpleNamespace(st_mtime_ns=value)


def _poll_settings(**overrides: object) -> SimpleNamespace:
    data: dict[str, object] = {
        'scrape_upload_poll_seconds': 5.0,
        'scrape_upload_reconcile_seconds': 300.0,
    }
    data.update(overrides)
    return _settings(**data)


class TestPoller(unittest.IsolatedAsyncioTestCase):

    def _target(
        self,
        directory: Path,
        *,
        state: Any = None,
    ) -> scrape_upload.AssetUploadTarget:
        return scrape_upload.AssetUploadTarget(
            descriptor=_descriptor(),
            fm=SimpleNamespace(base_dir=directory),
            validator=_validator(),
            state=state,
        )

    def _fm(self, directory: str) -> AssetFileManagement:
        return AssetFileManagement(
            directory, prefix_rankings=_descriptor().prefix_rankings,
        )

    async def _write(
        self, fm: AssetFileManagement, *ids: str,
    ) -> None:
        for asset_id in ids:
            await fm.write_file(
                f'asset-{asset_id}.json.br',
                {'id': asset_id, 'url': f'https://scrape.exchange/{asset_id}'},
            )

    async def _run_polls(
        self,
        *,
        clock: _FakeClock,
        settings: SimpleNamespace,
        targets: list[scrape_upload.AssetUploadTarget],
        stat: Callable[[Path], Any],
        baseline: list[scrape_upload.TargetPollState],
        polls: int,
        drain: Any | None = None,
        partial_due: Any | None = None,
        on_sleep: Callable[[], None] | None = None,
    ) -> None:
        iteration: int = 0

        async def fake_sleep(seconds: float) -> None:
            nonlocal iteration
            self.assertEqual(
                seconds, settings.scrape_upload_poll_seconds,
            )
            iteration += 1
            if iteration > polls:
                raise asyncio.CancelledError()
            clock.advance(seconds)
            if on_sleep is not None:
                on_sleep()

        if drain is None:
            drain = AsyncMock()
        if partial_due is None:
            partial_due = MagicMock(return_value=False)
        with (
            patch('tools.scrape_upload.monotonic', new=clock),
            patch(
                'tools.scrape_upload.drain_targets_round_robin',
                new=drain,
            ),
            patch(
                'tools.scrape_upload.partial_batch_due',
                new=partial_due,
            ),
            self.assertRaises(asyncio.CancelledError),
        ):
            await scrape_upload.poll_targets(
                settings=settings,
                targets=targets,
                client=object(),
                baseline=baseline,
                sleep=fake_sleep,
                clock=clock,
                stat=stat,
            )

    async def test_no_drain_when_nothing_due(self) -> None:
        clock: _FakeClock = _FakeClock()
        d0: Path = Path('/tmp/poll-nothing-0')
        d1: Path = Path('/tmp/poll-nothing-1')
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(d0), self._target(d1),
        ]
        stat: _FakeStat = _FakeStat({d0: 11, d1: 22})
        settings: SimpleNamespace = _poll_settings()
        baseline: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, clock(), stat=stat,
            )
        )
        drain: AsyncMock = AsyncMock()
        await self._run_polls(
            clock=clock, settings=settings, targets=targets,
            stat=stat, baseline=baseline, polls=10, drain=drain,
        )
        self.assertEqual(drain.await_count, 0)

    async def test_mtime_change_drains_once(self) -> None:
        clock: _FakeClock = _FakeClock()
        d0: Path = Path('/tmp/poll-mtime-0')
        d1: Path = Path('/tmp/poll-mtime-1')
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(d0), self._target(d1),
        ]
        stat: _FakeStat = _FakeStat({d0: 11, d1: 22})
        settings: SimpleNamespace = _poll_settings()
        baseline: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, clock(), stat=stat,
            )
        )
        stat.mtimes[d1] = 23
        drain: AsyncMock = AsyncMock()
        await self._run_polls(
            clock=clock, settings=settings, targets=targets,
            stat=stat, baseline=baseline, polls=10, drain=drain,
        )
        self.assertEqual(drain.await_count, 1)
        self.assertFalse(drain.await_args.kwargs['resume_bulk'])

    async def test_productive_drain_then_quiet(self) -> None:
        clock: _FakeClock = _FakeClock()
        d0: Path = Path('/tmp/poll-productive')
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(d0),
        ]
        stat: _FakeStat = _FakeStat({d0: 11})
        settings: SimpleNamespace = _poll_settings()
        baseline: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, clock(), stat=stat,
            )
        )
        # The first poll sees 12 instead of 11. Its drain then changes
        # the directory again (13), causing one quiet follow-up drain.
        stat.mtimes[d0] = 12
        changed: bool = False

        async def drain_side_effect(*args: Any, **kwargs: Any) -> None:
            nonlocal changed
            del args, kwargs
            if not changed:
                changed = True
                stat.mtimes[d0] = 13

        drain: AsyncMock = AsyncMock(side_effect=drain_side_effect)
        await self._run_polls(
            clock=clock, settings=settings, targets=targets,
            stat=stat, baseline=baseline, polls=10, drain=drain,
        )
        self.assertEqual(drain.await_count, 2)

    async def test_release_count_wakes_once(self) -> None:
        clock: _FakeClock = _FakeClock()
        d0: Path = Path('/tmp/poll-release')
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(d0),
        ]
        stat: _FakeStat = _FakeStat({d0: 11})
        settings: SimpleNamespace = _poll_settings()
        baseline: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, clock(), stat=stat,
            )
        )
        targets[0].upload.files_released = True
        targets[0].upload.release_count = 1
        drain: AsyncMock = AsyncMock()
        await self._run_polls(
            clock=clock, settings=settings, targets=targets,
            stat=stat, baseline=baseline, polls=10, drain=drain,
        )
        self.assertEqual(drain.await_count, 1)

    async def test_partial_batch_due_drains(self) -> None:
        clock: _FakeClock = _FakeClock()
        d0: Path = Path('/tmp/poll-partial')
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(d0),
        ]
        stat: _FakeStat = _FakeStat({d0: 11})
        settings: SimpleNamespace = _poll_settings()
        baseline: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, clock(), stat=stat,
            )
        )
        calls: list[int] = []

        def partial(settings_value: Any, targets_value: Any) -> bool:
            del settings_value, targets_value
            calls.append(1)
            return len(calls) == 1

        partial_due: MagicMock = MagicMock(side_effect=partial)
        drain: AsyncMock = AsyncMock()
        await self._run_polls(
            clock=clock, settings=settings, targets=targets,
            stat=stat, baseline=baseline, polls=10, drain=drain,
            partial_due=partial_due,
        )
        self.assertEqual(drain.await_count, 1)

    async def test_reconcile_per_target(self) -> None:
        clock: _FakeClock = _FakeClock()
        d0: Path = Path('/tmp/poll-reconcile-busy')
        d1: Path = Path('/tmp/poll-reconcile-idle')
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(d0), self._target(d1),
        ]
        stat: _FakeStat = _FakeStat({d0: 11, d1: 22})
        settings: SimpleNamespace = _poll_settings(
            scrape_upload_poll_seconds=5.0,
            scrape_upload_reconcile_seconds=20.0,
        )
        baseline: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, clock(), stat=stat,
            )
        )

        def busy_mtime() -> None:
            stat.mtimes[d0] = int(stat.mtimes[d0]) + 1

        snapshots: list[tuple[float, bool, bool]] = []

        async def drain_side_effect(*args: Any, **kwargs: Any) -> None:
            del args, kwargs
            snapshots.append((
                clock(),
                targets[0].upload.force_pass,
                targets[1].upload.force_pass,
            ))
            targets[0].upload.force_pass = False
            targets[1].upload.force_pass = False

        drain: AsyncMock = AsyncMock(side_effect=drain_side_effect)
        await self._run_polls(
            clock=clock, settings=settings, targets=targets,
            stat=stat, baseline=baseline, polls=10, drain=drain,
            on_sleep=busy_mtime,
        )
        # The busy sibling drains every poll. The idle target's
        # reconcile still fires first at 1020 despite those drains and
        # is set only on that target.
        before: list[tuple[float, bool, bool]] = [
            item for item in snapshots if item[0] < 1020.0
        ]
        self.assertTrue(before)
        for _now, _flag0, flag1 in before:
            self.assertFalse(flag1)
        at_twenty: tuple[float, bool, bool] = next(
            item for item in snapshots if item[0] == 1020.0
        )
        self.assertTrue(at_twenty[2])
        # Each reconcile restarts the timer, so the idle target is
        # forced once per interval and not on every later poll.
        self.assertEqual(
            [now for now, _flag0, flag1 in snapshots if flag1],
            [1020.0, 1040.0],
        )
        # A changed mtime must not move the busy target's reconcile
        # timer: without its own 20 s elapsed, only the idle target
        # would be reconciled. A direct check pins last_forced_at.
        states: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, 1000.0, stat=stat,
            )
        )
        stat.mtimes[d0] = int(stat.mtimes[d0]) + 1
        scrape_upload.due_targets(
            settings, targets, states, 1010.0, stat=stat,
        )
        self.assertEqual(states[0].last_forced_at, 1000.0)
        self.assertEqual(states[1].last_forced_at, 1000.0)

    async def test_stat_error_not_due(self) -> None:
        clock: _FakeClock = _FakeClock()
        d0: Path = Path('/tmp/poll-stat-error')
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(d0),
        ]
        stat: _FakeStat = _FakeStat({d0: OSError('unreadable')})
        settings: SimpleNamespace = _poll_settings(
            scrape_upload_reconcile_seconds=20.0,
        )
        with self.assertLogs(level='WARNING') as logs:
            baseline: list[scrape_upload.TargetPollState] = (
                scrape_upload.take_poll_baseline(
                    targets, clock(), stat=stat,
                )
            )
            targets[0].upload.release_count = 1
            state: scrape_upload.TargetPollState = (
                scrape_upload.TargetPollState(
                    mtime_ns=11,
                    seen_release_count=0,
                    last_forced_at=1000.0,
                )
            )
            due, forced = scrape_upload.due_targets(
                settings, targets, [state], 2000.0, stat=stat,
            )
            self.assertFalse(due)
            self.assertEqual(forced, [])
            self.assertFalse(targets[0].upload.force_pass)
            self.assertEqual(state.last_forced_at, 1000.0)
            self.assertEqual(baseline[0].last_forced_at, 1000.0)
            drain: AsyncMock = AsyncMock()
            await self._run_polls(
                clock=clock, settings=settings, targets=targets,
                stat=stat, baseline=baseline, polls=10, drain=drain,
            )
        self.assertEqual(drain.await_count, 0)
        self.assertTrue(any(
            'Polling upload directory failed' in line
            for line in logs.output
        ))

    async def test_mtime_change_forces_pass(self) -> None:
        clock: _FakeClock = _FakeClock()
        d0: Path = Path('/tmp/poll-force-0')
        d1: Path = Path('/tmp/poll-force-1')
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(d0), self._target(d1),
        ]
        stat: _FakeStat = _FakeStat({d0: 11, d1: 22})
        settings: SimpleNamespace = _poll_settings()
        states: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, clock(), stat=stat,
            )
        )
        stat.mtimes[d1] = 33
        due, forced = scrape_upload.due_targets(
            settings, targets, states, 1050.0, stat=stat,
        )
        self.assertTrue(due)
        self.assertEqual(forced, [1])
        self.assertFalse(targets[0].upload.force_pass)
        self.assertTrue(targets[1].upload.force_pass)
        self.assertEqual(states[0].last_forced_at, 1000.0)
        self.assertEqual(states[1].last_forced_at, 1000.0)

    async def test_new_file_after_exhausted_pass_real_drain(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        clock: _FakeClock = _FakeClock(1000.0)
        with (
            tempfile.TemporaryDirectory() as tmp,
            fake.patched(),
        ):
            fm: AssetFileManagement = self._fm(tmp)
            await self._write(fm, 'a')
            target: scrape_upload.AssetUploadTarget = (
                scrape_upload.AssetUploadTarget(
                    descriptor=_descriptor(),
                    fm=fm,
                    validator=_validator(),
                )
            )
            settings: SimpleNamespace = _poll_settings(
                bulk_batch_size=1,
                partial_batch_interval_seconds=300.0,
                scrape_upload_poll_seconds=5.0,
                scrape_upload_reconcile_seconds=10000.0,
            )
            with patch('tools.scrape_upload.monotonic', new=clock):
                await scrape_upload.drain_targets_round_robin(
                    settings=settings,
                    targets=[target],
                    client=object(),
                    resume_bulk=False,
                )
                if target.upload.in_flight_jobs:
                    await asyncio.gather(
                        *target.upload.in_flight_jobs,
                        return_exceptions=True,
                    )
            self.assertEqual(len(fake.posts), 1)
            self.assertTrue(target.upload.pass_ended)
            self.assertEqual(list(target.upload.pending), [])
            baseline: list[scrape_upload.TargetPollState] = (
                scrape_upload.take_poll_baseline(
                    [target], clock(), stat=lambda path: path.stat(),
                )
            )
            clock.advance(301.0)
            await self._write(fm, 'b')
            iteration: int = 0

            async def fake_sleep(seconds: float) -> None:
                nonlocal iteration
                iteration += 1
                if iteration > 1:
                    raise asyncio.CancelledError()
                clock.advance(seconds)

            with patch('tools.scrape_upload.monotonic', new=clock):
                with self.assertRaises(asyncio.CancelledError):
                    await scrape_upload.poll_targets(
                        settings=settings,
                        targets=[target],
                        client=object(),
                        baseline=baseline,
                        sleep=fake_sleep,
                        clock=clock,
                        stat=lambda path: path.stat(),
                    )
                if target.upload.in_flight_jobs:
                    await asyncio.gather(
                        *target.upload.in_flight_jobs,
                        return_exceptions=True,
                    )
            self.assertEqual(len(fake.posts), 2)
            posted_names: list[str] = [
                name
                for _config, _buf, records in fake.posts
                for _cid, name in records
            ]
            self.assertIn('asset-b.json.br', posted_names)
            self.assertLess(
                clock(),
                baseline[0].last_forced_at + 10000.0,
            )

    async def test_shared_directory_targets(self) -> None:
        clock: _FakeClock = _FakeClock()
        shared: Path = Path('/tmp/poll-shared')
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(shared), self._target(shared),
        ]
        stat: _FakeStat = _FakeStat({shared: 11})
        settings: SimpleNamespace = _poll_settings()
        baseline: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, clock(), stat=stat,
            )
        )
        self.assertEqual(len(baseline), 2)
        self.assertIsNot(baseline[0], baseline[1])
        self.assertEqual(
            [state.mtime_ns for state in baseline], [11, 11],
        )
        self.assertEqual(
            [state.seen_release_count for state in baseline], [0, 0],
        )
        targets[1].upload.release_count = 1
        drain: AsyncMock = AsyncMock()
        await self._run_polls(
            clock=clock, settings=settings, targets=targets,
            stat=stat, baseline=baseline, polls=10, drain=drain,
        )
        self.assertEqual(drain.await_count, 1)

    async def test_index_keys_with_video_state(self) -> None:
        d0: Path = Path('/tmp/poll-video')
        state: scrape_upload.YouTubeVideoProcessorState = (
            scrape_upload.YouTubeVideoProcessorState(
                creator_map=MagicMock(),
                scrape_queue=None,
                uploaded_cache={'a': True},
            )
        )
        targets: list[scrape_upload.AssetUploadTarget] = [
            self._target(d0, state=state),
        ]
        stat: _FakeStat = _FakeStat({d0: 11})
        baseline: list[scrape_upload.TargetPollState] = (
            scrape_upload.take_poll_baseline(
                targets, 1000.0, stat=stat,
            )
        )
        self.assertEqual(len(baseline), 1)
        self.assertEqual(baseline[0].mtime_ns, 11)
        due, forced = scrape_upload.due_targets(
            _poll_settings(), targets, baseline, 1005.0, stat=stat,
        )
        self.assertFalse(due)
        self.assertEqual(forced, [])


class _StaleListing:
    '''A listing pass that only reports the names it was created with,
    so a file added after it passed its spot is missed.'''

    def __init__(self, names: list[str]) -> None:
        self._names: list[str] = list(names)

    async def next_chunk(self) -> tuple[list[str], bool]:
        return list(self._names), True

    def close(self) -> None:
        pass


class TestRunWithClient(unittest.IsolatedAsyncioTestCase):

    def _target(
        self, directory: str,
    ) -> scrape_upload.AssetUploadTarget:
        fm: AssetFileManagement = AssetFileManagement(
            directory, prefix_rankings=_descriptor().prefix_rankings,
        )
        return scrape_upload.AssetUploadTarget(
            descriptor=_descriptor(), fm=fm, validator=_validator(),
        )

    async def _write(
        self, fm: AssetFileManagement, *ids: str,
    ) -> None:
        for asset_id in ids:
            await fm.write_file(
                f'asset-{asset_id}.json.br',
                {'id': asset_id, 'url': f'https://scrape.exchange/{asset_id}'},
            )

    def _run_settings(self, **overrides: object) -> SimpleNamespace:
        data: dict[str, object] = {
            'api_key_id': 'id',
            'api_key_secret': 'secret',
            'metrics_port': 0,
            'pending_count_interval_seconds': 600.0,
            'background_drain_timeout_seconds': 300.0,
            'scrape_upload_watch': True,
            'scrape_upload_poll_seconds': 0.01,
            'scrape_upload_reconcile_seconds': 0.05,
        }
        data.update(overrides)
        return _settings(**data)

    def _patches(
        self,
        client: SimpleNamespace,
        targets: list[scrape_upload.AssetUploadTarget],
    ) -> tuple[Any, ...]:
        return (
            patch.object(
                scrape_upload.ExchangeClient, 'setup',
                AsyncMock(return_value=client),
            ),
            patch.object(
                scrape_upload, 'build_upload_targets',
                AsyncMock(return_value=targets),
            ),
            patch.object(scrape_upload, 'pending_count_loop', AsyncMock()),
            patch.object(
                scrape_upload, 'rejected_purge_loop', AsyncMock(),
            ),
        )

    async def test_run_watch_false_no_polling(self) -> None:
        client: SimpleNamespace = SimpleNamespace(aclose=AsyncMock())
        drain: AsyncMock = AsyncMock()
        poll: AsyncMock = AsyncMock()
        with tempfile.TemporaryDirectory() as tmp:
            target: scrape_upload.AssetUploadTarget = self._target(tmp)
            settings: SimpleNamespace = self._run_settings(
                scrape_upload_watch=False,
            )
            with contextlib.ExitStack() as stack:
                for patcher in self._patches(client, [target]):
                    stack.enter_context(patcher)
                stack.enter_context(patch.object(
                    scrape_upload, 'drain_targets_round_robin', drain,
                ))
                stack.enter_context(patch.object(
                    scrape_upload, 'poll_targets', poll,
                ))
                stack.enter_context(patch.object(
                    scrape_upload, 'drain_in_flight', AsyncMock(),
                ))
                await scrape_upload._run_with_client(settings)
        self.assertEqual(drain.await_count, 1)
        poll.assert_not_awaited()

    async def test_baseline_taken_before_initial_drain(self) -> None:
        client: SimpleNamespace = SimpleNamespace(aclose=AsyncMock())
        order: list[str] = []
        real_take = scrape_upload.take_poll_baseline
        taken: dict[str, Any] = {}
        received: dict[str, Any] = {}

        def take(
            targets: list[scrape_upload.AssetUploadTarget],
            now: float,
            *args: Any,
            **kwargs: Any,
        ) -> list[scrape_upload.TargetPollState]:
            order.append('baseline')
            result: list[scrape_upload.TargetPollState] = real_take(
                targets, now, *args, **kwargs,
            )
            taken['baseline'] = result
            return result

        async def drain(**kwargs: Any) -> None:
            del kwargs
            order.append('drain')

        async def poll(**kwargs: Any) -> None:
            order.append('poll')
            received['baseline'] = kwargs['baseline']

        drain_mock: AsyncMock = AsyncMock(side_effect=drain)
        poll_mock: AsyncMock = AsyncMock(side_effect=poll)
        with tempfile.TemporaryDirectory() as tmp:
            target: scrape_upload.AssetUploadTarget = self._target(tmp)
            settings: SimpleNamespace = self._run_settings()
            with contextlib.ExitStack() as stack:
                for patcher in self._patches(client, [target]):
                    stack.enter_context(patcher)
                stack.enter_context(patch.object(
                    scrape_upload, 'take_poll_baseline',
                    MagicMock(side_effect=take),
                ))
                stack.enter_context(patch.object(
                    scrape_upload, 'drain_targets_round_robin', drain_mock,
                ))
                stack.enter_context(patch.object(
                    scrape_upload, 'poll_targets', poll_mock,
                ))
                stack.enter_context(patch.object(
                    scrape_upload, 'drain_in_flight', AsyncMock(),
                ))
                await scrape_upload._run_with_client(settings)
        self.assertEqual(order[:2], ['baseline', 'drain'])
        self.assertEqual(drain_mock.await_count, 1)
        poll_mock.assert_awaited_once()
        self.assertIs(received['baseline'], taken['baseline'])

    async def test_missed_arrival_uploaded(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        clock: _FakeClock = _FakeClock(1000.0)
        real_sleep = asyncio.sleep
        b_posted: asyncio.Event = asyncio.Event()
        b_finalized: asyncio.Event = asyncio.Event()
        with tempfile.TemporaryDirectory() as tmp:
            target: scrape_upload.AssetUploadTarget = self._target(tmp)
            fm: AssetFileManagement = target.fm
            await self._write(fm, 'a')
            directory: Path = Path(tmp)
            base_mtime: int = directory.stat().st_mtime_ns
            real_listing = scrape_upload.StreamingListing
            listing_count: int = 0

            def make_listing(
                path: Path, *, chunk_size: int = 0,
            ) -> Any:
                nonlocal listing_count
                listing_count += 1
                if listing_count == 1:
                    return _StaleListing(['asset-a.json.br'])
                return real_listing(path, chunk_size=chunk_size)

            original_post = fake.post
            original_finalize = fake.finalize
            added: bool = False

            async def post(*args: Any, **kwargs: Any) -> Any:
                nonlocal added
                if not added:
                    added = True
                    await self._write(fm, 'b')
                    os.utime(directory, ns=(base_mtime, base_mtime))
                result: Any = await original_post(*args, **kwargs)
                names: list[str] = [
                    name for _cid, name in args[1]
                ]
                if 'asset-b.json.br' in names:
                    b_posted.set()
                return result

            async def finalize(*args: Any, **kwargs: Any) -> Any:
                result: Any = await original_finalize(*args, **kwargs)
                os.utime(directory, ns=(base_mtime, base_mtime))
                records: list[tuple[str, str]] = args[3]
                if any(name == 'asset-b.json.br' for _cid, name in records):
                    b_finalized.set()
                return result

            fake.post = post  # type: ignore[method-assign]
            fake.finalize = finalize  # type: ignore[method-assign]

            async def fake_sleep(seconds: float) -> None:
                clock.advance(seconds)
                await real_sleep(0)

            client: SimpleNamespace = SimpleNamespace(aclose=AsyncMock())
            settings: SimpleNamespace = self._run_settings(
                scrape_upload_poll_seconds=0.01,
                scrape_upload_reconcile_seconds=0.05,
            )
            with (
                fake.patched(),
                patch.object(
                    scrape_upload, 'StreamingListing', make_listing,
                ),
                patch.object(
                    scrape_upload.asyncio, 'sleep', fake_sleep,
                ),
                patch.object(scrape_upload, 'monotonic', clock),
                contextlib.ExitStack() as stack,
            ):
                for patcher in self._patches(client, [target]):
                    stack.enter_context(patcher)
                stack.enter_context(patch.object(
                    scrape_upload, 'drain_in_flight', AsyncMock(),
                ))
                run_task: asyncio.Task = asyncio.create_task(
                    scrape_upload._run_with_client(settings),
                )
                try:
                    await asyncio.wait_for(b_finalized.wait(), 2)
                finally:
                    run_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await run_task
            posted_names: list[str] = [
                name
                for _config, _buf, records in fake.posts
                for _cid, name in records
            ]
        self.assertTrue(b_posted.is_set())
        self.assertIn('asset-b.json.br', posted_names)
        self.assertLessEqual(clock() - 1000.0, 0.05 + 0.01)

    async def test_cancel_during_poll_sleep(self) -> None:
        calls: list[str] = []
        entered: asyncio.Event = asyncio.Event()
        real_sleep = asyncio.sleep
        never: asyncio.Event = asyncio.Event()

        async def fake_sleep(seconds: float) -> None:
            del seconds
            entered.set()
            await never.wait()

        async def drain_in_flight(
            targets: list[scrape_upload.AssetUploadTarget],
            timeout: float,
        ) -> None:
            del targets, timeout
            calls.append('drain_start')
            await real_sleep(0)
            calls.append('drain_end')

        async def aclose() -> None:
            calls.append('aclose')

        client: SimpleNamespace = SimpleNamespace(aclose=aclose)
        with tempfile.TemporaryDirectory() as tmp:
            target: scrape_upload.AssetUploadTarget = self._target(tmp)
            settings: SimpleNamespace = self._run_settings()
            with (
                patch.object(
                    scrape_upload.asyncio, 'sleep', fake_sleep,
                ),
                contextlib.ExitStack() as stack,
            ):
                for patcher in self._patches(client, [target]):
                    stack.enter_context(patcher)
                stack.enter_context(patch.object(
                    scrape_upload, 'drain_targets_round_robin',
                    AsyncMock(),
                ))
                stack.enter_context(patch.object(
                    scrape_upload, 'drain_in_flight', drain_in_flight,
                ))
                run_task: asyncio.Task = asyncio.create_task(
                    scrape_upload._run_with_client(settings),
                )
                await asyncio.wait_for(entered.wait(), 1)
                run_task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await run_task
        self.assertEqual(
            calls, ['drain_start', 'drain_end', 'aclose'],
        )

    async def test_cancel_during_poll_drain(self) -> None:
        calls: list[str] = []
        entered: asyncio.Event = asyncio.Event()
        never: asyncio.Event = asyncio.Event()

        async def drain_in_flight(
            targets: list[scrape_upload.AssetUploadTarget],
            timeout: float,
        ) -> None:
            del targets, timeout
            calls.append('drain_start')
            await asyncio.sleep(0)
            calls.append('drain_end')

        async def aclose() -> None:
            calls.append('aclose')

        client: SimpleNamespace = SimpleNamespace(aclose=aclose)
        drain_calls: int = 0
        with tempfile.TemporaryDirectory() as tmp:
            target: scrape_upload.AssetUploadTarget = self._target(tmp)
            settings: SimpleNamespace = self._run_settings(
                scrape_upload_poll_seconds=0.01,
                scrape_upload_reconcile_seconds=300.0,
            )

            async def drain(**kwargs: Any) -> None:
                nonlocal drain_calls
                del kwargs
                drain_calls += 1
                if drain_calls == 1:
                    target.upload.release_count = 1
                    return
                calls.append('poll_drain')
                entered.set()
                await never.wait()

            with contextlib.ExitStack() as stack:
                for patcher in self._patches(client, [target]):
                    stack.enter_context(patcher)
                stack.enter_context(patch.object(
                    scrape_upload, 'drain_targets_round_robin', drain,
                ))
                stack.enter_context(patch.object(
                    scrape_upload, 'drain_in_flight', drain_in_flight,
                ))
                run_task: asyncio.Task = asyncio.create_task(
                    scrape_upload._run_with_client(settings),
                )
                await asyncio.wait_for(entered.wait(), 1)
                run_task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await run_task
        self.assertEqual(
            calls,
            ['poll_drain', 'drain_start', 'drain_end', 'aclose'],
        )


class _PostRecording:
    '''Records every POST attempt of a FakeBulkExchange with clock time.'''

    def __init__(
        self, fake: FakeBulkExchange, clock: _FakeClock,
    ) -> None:
        self.attempts: list[tuple[float, list[str], bool]] = []
        self.successes: list[tuple[float, list[str]]] = []
        original = fake.post

        async def post(
            batch_buf: bytes,
            batch_records: list[tuple[str, str]],
            config: Any,
            client: Any,
            fm: AssetFileManagement,
            companions: dict[str, list[str]] | None = None,
            identities: dict[str, FileIdentity] | None = None,
        ) -> tuple[str, str, Any]:
            result: tuple[str, str, Any] = await original(
                batch_buf, batch_records, config, client, fm, companions,
                identities,
            )
            names: list[str] = [
                name for _cid, name in batch_records
            ]
            ok: bool = result[2] is None
            self.attempts.append((clock(), names, ok))
            if ok:
                self.successes.append((clock(), names))
            return result

        fake.post = post  # type: ignore[method-assign]

    def posted(self, name: str) -> bool:
        return any(name in names for _when, names in self.successes)

    def success_time(self, name: str) -> float:
        for when, names in self.successes:
            if name in names:
                return when
        raise AssertionError(f'{name} was not posted successfully')


class TestRecoveryBounds(unittest.IsolatedAsyncioTestCase):

    def _fm(self, directory: str) -> AssetFileManagement:
        return AssetFileManagement(
            directory, prefix_rankings=_descriptor().prefix_rankings,
        )

    def _target(
        self, fm: AssetFileManagement,
    ) -> scrape_upload.AssetUploadTarget:
        return scrape_upload.AssetUploadTarget(
            descriptor=_descriptor(), fm=fm, validator=_validator(),
        )

    async def _write(
        self, fm: AssetFileManagement, *ids: str,
    ) -> None:
        for asset_id in ids:
            await fm.write_file(
                f'asset-{asset_id}.json.br',
                {'id': asset_id, 'url': f'https://scrape.exchange/{asset_id}'},
            )

    async def _write_orphan(
        self, fm: AssetFileManagement, job_id: str = 'orphan1',
    ) -> None:
        await write_bulk_state(fm, BulkUploadState(
            job_id=job_id, batch_id=f'batch-{job_id}',
            schema_owner='owner', schema_version='1.0.0',
            platform='example', entity='thing',
            upload_filename=f'{job_id}.jsonl',
        ))

    async def _gather(
        self, target: scrape_upload.AssetUploadTarget,
    ) -> None:
        tasks: set[asyncio.Task] = set(target.upload.in_flight_jobs)
        if tasks:
            await asyncio.wait_for(
                asyncio.gather(*tasks, return_exceptions=True), 1.0,
            )

    def _bump_mtime(self, directory: Path) -> None:
        current: int = directory.stat().st_mtime_ns
        ns: int = current + 1_000_000
        os.utime(directory, ns=(ns, ns))

    @contextlib.contextmanager
    def _count_passes(self) -> Iterator[dict[Path, int]]:
        counts: dict[Path, int] = {}
        real_next = scrape_upload.StreamingListing.next_chunk

        async def counting(
            listing: scrape_upload.StreamingListing,
        ) -> tuple[list[str], bool]:
            chunk: list[str]
            ended: bool
            chunk, ended = await real_next(listing)
            if ended:
                path: Path = Path(listing._directory)
                counts[path] = counts.get(path, 0) + 1
            return chunk, ended

        with patch.object(
            scrape_upload.StreamingListing, 'next_chunk', counting,
        ):
            yield counts

    async def _poll(
        self,
        *,
        clock: _FakeClock,
        settings: SimpleNamespace,
        targets: list[scrape_upload.AssetUploadTarget],
        baseline: list[scrape_upload.TargetPollState],
        polls: int = 100,
        on_sleep: Callable[[], None] | None = None,
        stop: Callable[[], bool] | None = None,
        drain_times: list[float] | None = None,
    ) -> None:
        iteration: int = 0
        real_drain: Any = scrape_upload.drain_targets_round_robin

        async def counting_drain(**kwargs: Any) -> None:
            if drain_times is not None:
                drain_times.append(clock())
            await real_drain(**kwargs)

        async def fake_sleep(seconds: float) -> None:
            nonlocal iteration
            if stop is not None and stop():
                raise asyncio.CancelledError()
            iteration += 1
            if iteration > polls:
                raise asyncio.CancelledError()
            clock.advance(seconds)
            if on_sleep is not None:
                on_sleep()

        with (
            patch('tools.scrape_upload.monotonic', new=clock),
            patch(
                'tools.scrape_upload.drain_targets_round_robin',
                new=counting_drain,
            ),
            patch(
                'tools.scrape_upload.ROUND_ROBIN_POLL_SECONDS', 0.01,
                create=True,
            ),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await scrape_upload.poll_targets(
                    settings=settings,
                    targets=targets,
                    client=object(),
                    baseline=baseline,
                    sleep=fake_sleep,
                    clock=clock,
                    stat=lambda path: path.stat(),
                )
            tasks: set[asyncio.Task] = scrape_upload.in_flight_tasks(targets)
            if tasks:
                await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True), 1.0,
                )

    async def test_failed_full_batch_post_recovers_within_reconcile(
        self,
    ) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        clock: _FakeClock = _FakeClock(1000.0)
        poll: float = 5.0
        reconcile: float = 300.0
        settings: SimpleNamespace = _poll_settings(
            bulk_batch_size=2,
            partial_batch_interval_seconds=300.0,
            scrape_upload_poll_seconds=poll,
            scrape_upload_reconcile_seconds=reconcile,
        )
        recorder: _PostRecording = _PostRecording(fake, clock)
        with (
            tempfile.TemporaryDirectory() as tmp,
            fake.patched(),
            patch('tools.scrape_upload.monotonic', new=clock),
        ):
            fm: AssetFileManagement = self._fm(tmp)
            await self._write(fm, 'a', 'b')
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            fake.fail_posts = 1
            await scrape_upload.drain_bulk_target_once(
                settings=settings, target=target, client=object(),
            )
            await self._gather(target)
            self.assertEqual(len(recorder.attempts), 1)
            self.assertFalse(recorder.attempts[0][2])
            self.assertEqual(recorder.attempts[0][0], 1000.0)
            baseline: list[scrape_upload.TargetPollState] = (
                scrape_upload.take_poll_baseline(
                    [target], clock(), stat=lambda path: path.stat(),
                )
            )
            await self._poll(
                clock=clock,
                settings=settings,
                targets=[target],
                baseline=baseline,
                polls=100,
                stop=lambda: bool(recorder.successes),
            )
        self.assertTrue(recorder.successes)
        when: float = recorder.success_time('asset-a.json.br')
        self.assertGreaterEqual(when, 1000.0 + reconcile)
        self.assertLessEqual(when, 1000.0 + reconcile + poll)

    async def test_failed_partial_post_recovers_within_partial_interval(
        self,
    ) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        clock: _FakeClock = _FakeClock(1000.0)
        poll: float = 5.0
        interval: float = 300.0
        reconcile: float = 60.0
        round_robin: float = 0.01
        settings: SimpleNamespace = _poll_settings(
            bulk_batch_size=1000,
            partial_batch_interval_seconds=interval,
            scrape_upload_poll_seconds=poll,
            scrape_upload_reconcile_seconds=reconcile,
        )
        recorder: _PostRecording = _PostRecording(fake, clock)
        with (
            tempfile.TemporaryDirectory() as tmp,
            fake.patched(),
            patch('tools.scrape_upload.monotonic', new=clock),
        ):
            fm: AssetFileManagement = self._fm(tmp)
            await self._write(fm, 'a')
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            fake.fail_posts = 1
            await scrape_upload.drain_bulk_target_once(
                settings=settings, target=target, client=object(),
            )
            await self._gather(target)
            baseline: list[scrape_upload.TargetPollState] = (
                scrape_upload.take_poll_baseline(
                    [target], clock(), stat=lambda path: path.stat(),
                )
            )
            await self._poll(
                clock=clock,
                settings=settings,
                targets=[target],
                baseline=baseline,
                polls=100,
                stop=lambda: bool(recorder.successes),
            )
        self.assertGreaterEqual(len(recorder.attempts), 2)
        self.assertFalse(recorder.attempts[0][2])
        for when, _names, _ok in recorder.attempts[1:]:
            self.assertGreaterEqual(when, 1000.0 + interval)
        when = recorder.success_time('asset-a.json.br')
        self.assertLessEqual(
            when,
            1000.0 + interval + max(poll, round_robin),
        )

    async def test_release_at_cap_does_not_relist_every_poll(
        self,
    ) -> None:
        clock: _FakeClock = _FakeClock(1000.0)
        poll: float = 5.0
        reconcile: float = 300.0
        polls: int = 10
        settings: SimpleNamespace = _poll_settings(
            max_active_bulk_jobs=1,
            partial_batch_interval_seconds=300.0,
            scrape_upload_poll_seconds=poll,
            scrape_upload_reconcile_seconds=reconcile,
        )
        with (
            tempfile.TemporaryDirectory() as dir_a,
            tempfile.TemporaryDirectory() as dir_b,
            patch('tools.scrape_upload.monotonic', new=clock),
        ):
            fm_a: AssetFileManagement = self._fm(dir_a)
            fm_b: AssetFileManagement = self._fm(dir_b)
            target_a: scrape_upload.AssetUploadTarget = self._target(fm_a)
            target_b: scrape_upload.AssetUploadTarget = self._target(fm_b)
            await self._write_orphan(fm_a)
            target_a.upload.resume_retry_at = clock() + 10000.0
            target_a.upload.files_released = True
            baseline: list[scrape_upload.TargetPollState] = (
                scrape_upload.take_poll_baseline(
                    [target_a, target_b], clock(),
                    stat=lambda path: path.stat(),
                )
            )
            target_a.upload.release_count = 1
            drains: list[float] = []
            with self._count_passes() as passes:
                await self._poll(
                    clock=clock,
                    settings=settings,
                    targets=[target_a, target_b],
                    baseline=baseline,
                    polls=polls,
                    drain_times=drains,
                )
            b_passes: int = passes.get(Path(dir_b), 0)
        self.assertEqual(len(drains), 1)
        due_reconciles: int = int(
            polls * poll // reconcile,
        )
        self.assertLessEqual(b_passes, 1 + due_reconciles)
        self.assertEqual(b_passes, 1)

    async def test_partial_due_while_other_target_in_flight(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange()
        clock: _FakeClock = _FakeClock(1000.0)
        poll: float = 5.0
        interval: float = 300.0
        settings: SimpleNamespace = _poll_settings(
            bulk_batch_size=1000,
            partial_batch_interval_seconds=interval,
            max_active_bulk_jobs=2,
            scrape_upload_poll_seconds=poll,
            scrape_upload_reconcile_seconds=10000.0,
        )
        original_post = fake.post
        original_finalize = fake.finalize
        attempts: list[tuple[float, list[str], bool]] = []
        b_posts: list[float] = []
        in_finalize_at_b: list[int] = []
        advanced: list[bool] = [False]

        async def post(
            batch_buf: bytes,
            batch_records: list[tuple[str, str]],
            config: Any,
            client: Any,
            fm: AssetFileManagement,
            companions: dict[str, list[str]] | None = None,
            identities: dict[str, FileIdentity] | None = None,
        ) -> tuple[str, str, Any]:
            result: tuple[str, str, Any] = await original_post(
                batch_buf, batch_records, config, client, fm, companions,
                identities,
            )
            names: list[str] = [
                name for _cid, name in batch_records
            ]
            ok: bool = result[2] is None
            attempts.append((clock(), names, ok))
            if ok and 'asset-b.json.br' in names:
                b_posts.append(clock())
                in_finalize_at_b.append(fake.in_finalize)
                fake.release.set()
            return result

        async def finalize(
            job_id: str,
            batch_id: str,
            err: Any,
            batch_records: list[tuple[str, str]],
            config: Any,
            client: Any,
            fm: AssetFileManagement,
            companions: dict[str, list[str]] | None = None,
            **kwargs: Any,
        ) -> Any:
            names: list[str] = [
                name for _cid, name in batch_records
            ]
            if 'asset-c.json.br' in names and not advanced[0]:
                advanced[0] = True
                clock.advance(interval - poll)
            return await original_finalize(
                job_id, batch_id, err, batch_records, config, client, fm,
                companions, **kwargs,
            )

        fake.post = post  # type: ignore[method-assign]
        fake.finalize = finalize  # type: ignore[method-assign]
        with (
            tempfile.TemporaryDirectory() as dir_a,
            tempfile.TemporaryDirectory() as dir_b,
            fake.patched(),
            patch('tools.scrape_upload.monotonic', new=clock),
        ):
            fm_a: AssetFileManagement = self._fm(dir_a)
            fm_b: AssetFileManagement = self._fm(dir_b)
            target_a: scrape_upload.AssetUploadTarget = self._target(fm_a)
            target_b: scrape_upload.AssetUploadTarget = self._target(fm_b)
            await self._write(fm_b, 'a')
            await scrape_upload.drain_bulk_target_once(
                settings=settings, target=target_b, client=object(),
            )
            await self._gather(target_b)
            await self._write(fm_b, 'b')
            await scrape_upload.drain_bulk_target_once(
                settings=settings, target=target_b, client=object(),
            )
            self.assertTrue(target_b.upload.partial_deferred)
            self.assertEqual(target_b.upload.last_post_at, clock())
            baseline: list[scrape_upload.TargetPollState] = (
                scrape_upload.take_poll_baseline(
                    [target_a, target_b], clock(),
                    stat=lambda path: path.stat(),
                )
            )
            await self._write(fm_a, 'c')
            fake.hold_finalize = True
            await self._poll(
                clock=clock,
                settings=settings,
                targets=[target_a, target_b],
                baseline=baseline,
                polls=100,
                stop=lambda: bool(b_posts),
            )
        self.assertEqual(len(b_posts), 1)
        self.assertGreaterEqual(b_posts[0], 1000.0 + interval)
        self.assertLessEqual(
            b_posts[0],
            1000.0 + interval + max(poll, 0.01),
        )
        self.assertGreaterEqual(in_finalize_at_b[0], 1)

    async def test_partial_deferred_at_cap_not_busy(self) -> None:
        clock: _FakeClock = _FakeClock(1000.0)
        poll: float = 5.0
        reconcile: float = 300.0
        polls: int = 10
        settings: SimpleNamespace = _poll_settings(
            max_active_bulk_jobs=1,
            partial_batch_interval_seconds=300.0,
            scrape_upload_poll_seconds=poll,
            scrape_upload_reconcile_seconds=reconcile,
        )
        with (
            tempfile.TemporaryDirectory() as dir_a,
            tempfile.TemporaryDirectory() as dir_b,
            patch('tools.scrape_upload.monotonic', new=clock),
        ):
            fm_a: AssetFileManagement = self._fm(dir_a)
            fm_b: AssetFileManagement = self._fm(dir_b)
            target_a: scrape_upload.AssetUploadTarget = self._target(fm_a)
            target_b: scrape_upload.AssetUploadTarget = self._target(fm_b)
            await self._write_orphan(fm_a)
            target_a.upload.resume_retry_at = clock() + 10000.0
            target_a.upload.partial_deferred = True
            target_a.upload.last_post_at = clock() - 400.0
            baseline: list[scrape_upload.TargetPollState] = (
                scrape_upload.take_poll_baseline(
                    [target_a, target_b], clock(),
                    stat=lambda path: path.stat(),
                )
            )
            drains: list[float] = []
            with self._count_passes() as passes:
                await self._poll(
                    clock=clock,
                    settings=settings,
                    targets=[target_a, target_b],
                    baseline=baseline,
                    polls=polls,
                    drain_times=drains,
                )
            b_passes: int = passes.get(Path(dir_b), 0)
        self.assertEqual(len(drains), 1)
        self.assertFalse(target_a.upload.partial_deferred)
        due_reconciles: int = int(
            polls * poll // reconcile,
        )
        self.assertLessEqual(b_passes, 1 + due_reconciles)
        self.assertEqual(b_passes, 1)

    async def test_release_idle_with_resume_and_held_partial(
        self,
    ) -> None:
        for case in ('resume', 'held_partial'):
            with self.subTest(case=case):
                fake: FakeBulkExchange = FakeBulkExchange()
                clock: _FakeClock = _FakeClock(1000.0)
                poll: float = 5.0
                reconcile: float = 300.0
                settings: SimpleNamespace = _poll_settings(
                    bulk_batch_size=1000,
                    partial_batch_interval_seconds=300.0,
                    scrape_upload_poll_seconds=poll,
                    scrape_upload_reconcile_seconds=reconcile,
                )
                task: asyncio.Task | None = None
                try:
                    with (
                        tempfile.TemporaryDirectory() as tmp,
                        fake.patched(),
                        patch(
                            'tools.scrape_upload.monotonic', new=clock,
                        ),
                    ):
                        fm: AssetFileManagement = self._fm(tmp)
                        target: scrape_upload.AssetUploadTarget = (
                            self._target(fm)
                        )
                        if case == 'resume':
                            task = asyncio.create_task(asyncio.sleep(60))
                            target.upload.resume_task = task
                        else:
                            await self._write(fm, 'a')
                            target.upload.last_post_at = clock()
                        target.upload.files_released = True
                        baseline: list[scrape_upload.TargetPollState] = (
                            scrape_upload.take_poll_baseline(
                                [target], clock(),
                                stat=lambda path: path.stat(),
                            )
                        )
                        target.upload.release_count = 1
                        drains: list[float] = []
                        await self._poll(
                            clock=clock,
                            settings=settings,
                            targets=[target],
                            baseline=baseline,
                            polls=10,
                            drain_times=drains,
                        )
                        if case == 'held_partial':
                            self.assertTrue(
                                target.upload.partial_deferred,
                            )
                        self.assertTrue(target.upload.files_released)
                        self.assertEqual(target.upload.release_count, 1)
                    self.assertEqual(len(drains), 1)
                finally:
                    if task is not None:
                        task.cancel()
                        with contextlib.suppress(
                            asyncio.CancelledError,
                        ):
                            await task

    async def test_busy_sibling_stale_target_recovers(self) -> None:
        poll: float = 5.0
        reconcile: float = 60.0
        for case in ('stale', 'failed_post', 'orphan_cooldown'):
            with self.subTest(case=case):
                fake: FakeBulkExchange = FakeBulkExchange()
                clock: _FakeClock = _FakeClock(1000.0)
                recorder: _PostRecording = _PostRecording(fake, clock)
                batch_size: int = 2 if case == 'failed_post' else 1
                settings: SimpleNamespace = _poll_settings(
                    bulk_batch_size=batch_size,
                    partial_batch_interval_seconds=300.0,
                    max_active_bulk_jobs=1,
                    scrape_upload_poll_seconds=poll,
                    scrape_upload_reconcile_seconds=reconcile,
                )
                with (
                    tempfile.TemporaryDirectory() as dir0,
                    tempfile.TemporaryDirectory() as dir1,
                    fake.patched(),
                    patch(
                        'tools.scrape_upload.monotonic', new=clock,
                    ),
                ):
                    fm0: AssetFileManagement = self._fm(dir0)
                    fm1: AssetFileManagement = self._fm(dir1)
                    target0: scrape_upload.AssetUploadTarget = (
                        self._target(fm0)
                    )
                    target1: scrape_upload.AssetUploadTarget = (
                        self._target(fm1)
                    )
                    path0: Path = Path(dir0)
                    path1: Path = Path(dir1)
                    if case == 'stale':
                        before: int = path1.stat().st_mtime_ns
                        target1.upload.listing = _StaleListing([])
                        target1.upload.pass_ended = True
                        target1.upload.candidate_mtime_ns = before
                        await self._write(fm1, 'late')
                        os.utime(path1, ns=(before, before))
                    elif case == 'failed_post':
                        await self._write(fm1, 'a', 'b')
                        fake.fail_posts = 1
                        await scrape_upload.drain_bulk_target_once(
                            settings=settings,
                            target=target1,
                            client=object(),
                        )
                        await self._gather(target1)
                        self.assertEqual(len(recorder.attempts), 1)
                        self.assertFalse(recorder.attempts[0][2])
                    else:
                        await self._write(fm1, 'a')
                        await self._write_orphan(fm1)
                        target1.upload.resume_retry_at = clock() + 30.0
                    baseline: list[scrape_upload.TargetPollState] = (
                        scrape_upload.take_poll_baseline(
                            [target0, target1], clock(),
                            stat=lambda path: path.stat(),
                        )
                    )
                    if case == 'failed_post':
                        expected: str = 'asset-b.json.br'
                    elif case == 'stale':
                        expected = 'asset-late.json.br'
                    else:
                        expected = 'asset-a.json.br'

                    def bump(directory: Path = path0) -> None:
                        self._bump_mtime(directory)

                    def is_posted(
                        rec: _PostRecording = recorder,
                        name: str = expected,
                    ) -> bool:
                        return rec.posted(name)

                    async def resume(
                        fm: AssetFileManagement, *args: Any,
                        **kwargs: Any,
                    ) -> None:
                        del args, kwargs
                        for state in list_bulk_states(fm):
                            await delete_bulk_state(fm, state.job_id)

                    with contextlib.ExitStack() as stack:
                        if case == 'orphan_cooldown':
                            stack.enter_context(patch(
                                'tools.scrape_upload'
                                '.resume_pending_bulk_uploads',
                                side_effect=resume,
                            ))
                        await self._poll(
                            clock=clock,
                            settings=settings,
                            targets=[target0, target1],
                            baseline=baseline,
                            polls=100,
                            on_sleep=bump,
                            stop=is_posted,
                        )
                when: float = recorder.success_time(expected)
                self.assertLessEqual(
                    when, 1000.0 + reconcile + poll,
                )
                if case == 'orphan_cooldown':
                    self.assertGreaterEqual(when, 1000.0 + 30.0)
                else:
                    self.assertGreaterEqual(when, 1000.0 + reconcile)

    async def test_reconcile_idle_target_one_pass(self) -> None:
        clock: _FakeClock = _FakeClock(1000.0)
        poll: float = 5.0
        reconcile: float = 20.0
        settings: SimpleNamespace = _poll_settings(
            scrape_upload_poll_seconds=poll,
            scrape_upload_reconcile_seconds=reconcile,
        )
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch('tools.scrape_upload.monotonic', new=clock),
        ):
            fm: AssetFileManagement = self._fm(tmp)
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            baseline: list[scrape_upload.TargetPollState] = (
                scrape_upload.take_poll_baseline(
                    [target], clock(), stat=lambda path: path.stat(),
                )
            )
            drains: list[float] = []
            with self._count_passes() as passes:
                await self._poll(
                    clock=clock,
                    settings=settings,
                    targets=[target],
                    baseline=baseline,
                    polls=10,
                    drain_times=drains,
                )
            target_passes: int = passes.get(Path(tmp), 0)
        self.assertEqual(drains, [1020.0, 1040.0])
        self.assertEqual(target_passes, 2)
        self.assertFalse(target.upload.force_pass)

    async def test_partial_batch_through_poller(self) -> None:
        for case in ('partial', 'full'):
            with self.subTest(case=case):
                fake: FakeBulkExchange = FakeBulkExchange()
                clock: _FakeClock = _FakeClock(1000.0)
                poll: float = 5.0
                interval: float = 300.0
                batch_size: int = 1000 if case == 'partial' else 2
                settings: SimpleNamespace = _poll_settings(
                    bulk_batch_size=batch_size,
                    partial_batch_interval_seconds=interval,
                    scrape_upload_poll_seconds=poll,
                    scrape_upload_reconcile_seconds=10000.0,
                )
                recorder: _PostRecording = _PostRecording(fake, clock)
                with (
                    tempfile.TemporaryDirectory() as tmp,
                    fake.patched(),
                    patch(
                        'tools.scrape_upload.monotonic', new=clock,
                    ),
                ):
                    fm: AssetFileManagement = self._fm(tmp)
                    await self._write(fm, 'a')
                    target: scrape_upload.AssetUploadTarget = (
                        self._target(fm)
                    )
                    await scrape_upload.drain_bulk_target_once(
                        settings=settings,
                        target=target,
                        client=object(),
                    )
                    await self._gather(target)
                    self.assertEqual(len(recorder.attempts), 1)
                    baseline: list[scrape_upload.TargetPollState] = (
                        scrape_upload.take_poll_baseline(
                            [target], clock(),
                            stat=lambda path: path.stat(),
                        )
                    )
                    if case == 'partial':
                        await self._write(fm, 'b')
                        expected: str = 'asset-b.json.br'
                    else:
                        await self._write(fm, 'b', 'c')
                        expected = 'asset-c.json.br'

                    def is_posted(
                        rec: _PostRecording = recorder,
                        name: str = expected,
                    ) -> bool:
                        return rec.posted(name)

                    await self._poll(
                        clock=clock,
                        settings=settings,
                        targets=[target],
                        baseline=baseline,
                        polls=100,
                        stop=is_posted,
                    )
                when: float = recorder.success_time(expected)
                self.assertEqual(len(recorder.attempts), 2)
                names: list[str] = [
                    name
                    for ts, batch in recorder.successes
                    if ts == when
                    for name in batch
                ]
                if case == 'partial':
                    self.assertGreaterEqual(
                        when, 1000.0 + interval,
                    )
                    self.assertLessEqual(
                        when, 1000.0 + interval + poll,
                    )
                    self.assertEqual(names, ['asset-b.json.br'])
                else:
                    self.assertGreaterEqual(when, 1000.0 + poll)
                    self.assertLessEqual(when, 1000.0 + poll)
                    self.assertEqual(
                        set(names),
                        {'asset-b.json.br', 'asset-c.json.br'},
                    )


if __name__ == '__main__':
    unittest.main()
