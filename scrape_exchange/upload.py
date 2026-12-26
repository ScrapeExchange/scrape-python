'''
Reusable upload-tool helpers.

This module sits above :mod:`scrape_exchange.bulk_upload`: it keeps the
HTTP bulk-upload protocol in ``bulk_upload.py`` and collects the small
helpers ``tools/scrape_upload.py`` uses to validate, POST and reconcile
batches.
'''

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import orjson

from scrape_exchange.asset_files import FileIdentity, FileReplacedError
from scrape_exchange.bulk_upload import (
    BulkBatchOutcome,
    finalize_bulk_batch,
    post_bulk_batch,
)
from scrape_exchange.exchange_client import ExchangeClient
from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.schema_validator import SchemaValidator
from scrape_exchange.worker_id import get_worker_id


@dataclass(frozen=True)
class BulkUploadConfig:
    schema_owner: str
    schema_version: str
    platform: str
    entity: str
    exchange_url: str
    progress_timeout_seconds: float
    filename_prefix: str


def ndjson_line(record: dict) -> bytes:
    return orjson.dumps(record) + b'\n'


async def mark_invalid_file(
    fm: AssetFileManagement,
    filename: str,
    *,
    warning: str,
    log_extra: dict[str, Any] | None = None,
    identity: FileIdentity | None = None,
) -> None:
    '''Mark *filename* invalid; log *warning* if that fails.

    :param identity: only mark this file.
    :raises FileReplacedError: if another file is there.
    :raises FileNotFoundError: if *identity* is given and the file is
        gone.
    '''
    try:
        await fm.mark_invalid(filename, expected=identity)
    except FileReplacedError:
        raise
    except OSError as exc:
        if identity is not None and isinstance(exc, FileNotFoundError):
            raise
        extra: dict[str, Any] = {'filename': filename}
        if log_extra:
            extra.update(log_extra)
        logging.warning(warning, exc=exc, extra=extra)


async def validate_upload_record(
    record: dict,
    validator: SchemaValidator,
    fm: AssetFileManagement,
    filename: str,
    *,
    invalid_log_message: str,
    mark_invalid_warning: str,
    log_extra: dict[str, Any] | None = None,
    identity: FileIdentity | None = None,
) -> bool:
    '''Whether *record* is valid. If not, mark its file invalid, see
    :func:`mark_invalid_file`.'''
    err: str | None = validator.validate(record)
    if err is None:
        return True
    extra: dict[str, Any] = {
        'filename': filename,
        'validation_error': err,
    }
    if log_extra:
        extra.update(log_extra)
    logging.warning(invalid_log_message, extra=extra)
    await mark_invalid_file(
        fm,
        filename,
        warning=mark_invalid_warning,
        log_extra=extra,
        identity=identity,
    )
    return False


async def post_prepared_bulk_batch(
    batch_buf: bytes,
    batch_records: list[tuple[str, str]],
    config: BulkUploadConfig,
    client: ExchangeClient,
    fm: AssetFileManagement,
    companions: dict[str, list[str]] | None = None,
    identities: dict[str, FileIdentity] | None = None,
) -> tuple[str, str, BulkBatchOutcome | None]:
    '''POST one prepared batch (see :func:`post_bulk_batch`) using the
    schema identity and URL in *config*. Returns ``(job_id, batch_id,
    None)`` when accepted, else ``('', '', outcome)``.'''
    return await post_bulk_batch(
        batch_buf,
        batch_records,
        schema_owner=config.schema_owner,
        schema_version=config.schema_version,
        platform=config.platform,
        entity=config.entity,
        exchange_url=config.exchange_url,
        client=client,
        fm=fm,
        filename_prefix=config.filename_prefix,
        companions=companions,
        identities=identities,
    )


async def finalize_prepared_bulk_batch(
    job_id: str,
    batch_id: str,
    err: BulkBatchOutcome | None,
    batch_records: list[tuple[str, str]],
    config: BulkUploadConfig,
    client: ExchangeClient,
    fm: AssetFileManagement,
    *,
    exchange_set: Any | None = None,
    companions: dict[str, list[str]] | None = None,
    identities: dict[str, FileIdentity] | None = None,
) -> BulkBatchOutcome:
    '''Wait for *job_id*, fetch and apply its results (see
    :func:`finalize_bulk_batch`) using *config*'s URL and timeout.
    If *err* is not None, return it unchanged without calling the
    underlying finalize function.'''
    if err is not None:
        return err
    return await finalize_bulk_batch(
        job_id,
        batch_id,
        batch_records,
        exchange_url=config.exchange_url,
        client=client,
        fm=fm,
        progress_timeout_seconds=config.progress_timeout_seconds,
        exchange_set=exchange_set,
        platform=config.platform,
        entity=config.entity,
        companions=companions,
        identities=identities,
    )


async def emit_bulk_batch_metrics(
    outcome: BulkBatchOutcome,
    *,
    platform: str,
    scraper: str,
    entity: str,
    batches_counter: Any,
    uploaded_counter: Any,
    failed_counter: Any,
    missing_result_counter: Any,
    on_success_id: Callable[[str], Awaitable[None]] | None = None,
    on_success_ids: Callable[[list[str]], Awaitable[None]] | None = None,
    duplicates_counter: Any | None = None,
    failed_ratio_threshold: float = 0.30,
) -> None:
    batches_counter.labels(
        platform=platform,
        scraper=scraper,
        entity=entity,
        mode='bulk',
        worker_id=get_worker_id(),
        outcome=outcome.status,
    ).inc()
    if outcome.success:
        if on_success_ids is not None:
            await on_success_ids(sorted(outcome.success_ids))
        elif on_success_id is not None:
            for content_id in outcome.success_ids:
                await on_success_id(content_id)
        uploaded_counter.labels(
            platform=platform,
            scraper=scraper,
            entity=entity,
            mode='bulk',
            status='success',
            worker_id=get_worker_id(),
        ).inc(outcome.success)
    if outcome.duplicate and duplicates_counter is not None:
        duplicates_counter.labels(
            platform=platform,
            entity=entity,
        ).inc(outcome.duplicate)
    total: int = outcome.success + outcome.failed + outcome.missing
    if outcome.failed and total > 0 and (
        outcome.failed / total >= failed_ratio_threshold
    ):
        failed_counter.labels(
            platform=platform,
            scraper=scraper,
            entity=entity,
            mode='bulk',
            worker_id=get_worker_id(),
        ).inc(outcome.failed)
    if outcome.missing:
        missing_result_counter.labels(
            platform=platform,
            scraper=scraper,
            entity=entity,
            mode='bulk',
            worker_id=get_worker_id(),
        ).inc(outcome.missing)
