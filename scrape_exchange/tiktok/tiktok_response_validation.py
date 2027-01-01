'''
Per-endpoint validation of TikTok responses.

Each validator takes the HTTP status (``int | None``; ``None`` when
the transport did not expose it) and the parsed body (``dict | None``;
``None`` or an empty dict means the body was empty) and returns a
:class:`ResponseOutcome`. :func:`raise_for_outcome` turns every
outcome other than ``ok`` and ``valid_empty`` into a
:class:`TikTokResponseValidationError`, which the error classifier
maps to a failure reason before it tries its substring table. That
keeps a malformed or empty-but-legitimate response from being counted
as a rate limit (which opens the creator bot-detection circuit) or as
a success.

Exception messages never carry the response body.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

from enum import StrEnum
from typing import Any, Callable


class ResponseOutcome(StrEnum):
    '''Result of validating one TikTok response.'''

    OK = 'ok'
    VALID_EMPTY = 'valid_empty'
    HTTP_ERROR = 'http_error'
    SOFT_BLOCK = 'soft_block'
    FINAL = 'final'
    RESTRICTED = 'restricted'
    MALFORMED = 'malformed'


# User-detail statuses that belong to the account, not the session:
# 10221 (banned) and 10202 (does not exist). Other endpoints have no
# known final codes.
USER_DETAIL_FINAL_STATUSES: frozenset[int] = frozenset({10221, 10202})
# The account exists, but the anonymous profile page does not show it.
USER_DETAIL_RESTRICTED_STATUS: int = 209002
# A private account. The response still carries the whole profile.
USER_DETAIL_PRIVATE_STATUS: int = 10222

ENDPOINT_USER_DETAIL: str = 'user_detail'
ENDPOINT_ITEM_LIST: str = 'item_list'
ENDPOINT_VIDEO_DETAIL: str = 'video_detail'


class TikTokResponseValidationError(RuntimeError):
    '''A TikTok response failed validation.

    ``outcome`` and ``endpoint`` drive the classifier; ``http_status``
    refines ``http_error``. The message holds no response body.
    '''

    def __init__(
        self,
        message: str,
        *,
        outcome: ResponseOutcome,
        endpoint: str,
        http_status: int | None = None,
    ) -> None:
        super().__init__(message)
        self.outcome: ResponseOutcome = outcome
        self.endpoint: str = endpoint
        self.http_status: int | None = http_status


def internal_status(body: dict | None) -> int | None:
    '''Return TikTok's in-body status code, or None when absent.'''
    if not isinstance(body, dict):
        return None
    value: Any = body.get('statusCode', body.get('status_code'))
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def http_outcome(status: int | None) -> ResponseOutcome | None:
    '''HTTP_ERROR for a known non-2xx status, else None.'''
    if status is not None and not 200 <= status < 300:
        return ResponseOutcome.HTTP_ERROR
    return None


def validate_user_detail(
    status: int | None, body: dict | None,
) -> ResponseOutcome:
    '''Validate a ``webapp.user-detail`` / ``api/user/detail`` body.'''
    http: ResponseOutcome | None = http_outcome(status)
    if http is not None:
        return http
    if not body:
        return ResponseOutcome.SOFT_BLOCK
    code: int | None = internal_status(body)
    if code in USER_DETAIL_FINAL_STATUSES:
        return ResponseOutcome.FINAL
    if code == USER_DETAIL_RESTRICTED_STATUS:
        return ResponseOutcome.RESTRICTED
    if code not in (None, 0, USER_DETAIL_PRIVATE_STATUS):
        return ResponseOutcome.MALFORMED
    user_info: Any = body.get('userInfo')
    if not isinstance(user_info, dict):
        return ResponseOutcome.MALFORMED
    user: Any = user_info.get('user')
    if not isinstance(user, dict):
        return ResponseOutcome.MALFORMED
    if not user and code == USER_DETAIL_PRIVATE_STATUS:
        return ResponseOutcome.MALFORMED
    if not user:
        # TikTok's signature for a request it chose not to serve.
        return ResponseOutcome.SOFT_BLOCK
    return ResponseOutcome.OK


def validate_item_list(
    status: int | None, body: dict | None,
) -> ResponseOutcome:
    '''Validate a ``post/item_list`` or ``repost/item_list`` body.'''
    http: ResponseOutcome | None = http_outcome(status)
    if http is not None:
        return http
    if not body:
        return ResponseOutcome.SOFT_BLOCK
    if internal_status(body) not in (None, 0):
        return ResponseOutcome.MALFORMED
    items: Any = body.get('itemList')
    if not isinstance(items, list):
        return ResponseOutcome.MALFORMED
    if items:
        return ResponseOutcome.OK
    if body.get('hasMore'):
        # Nothing returned yet TikTok says there is more.
        return ResponseOutcome.MALFORMED
    return ResponseOutcome.VALID_EMPTY


def video_item_from_response(body: dict | None) -> dict | None:
    '''Return the item payload from the common response wrappers.'''
    if not isinstance(body, dict):
        return None
    item_info: Any = body.get('itemInfo')
    if isinstance(item_info, dict):
        struct: Any = item_info.get('itemStruct')
        if isinstance(struct, dict):
            return struct
    struct = body.get('itemStruct')
    if isinstance(struct, dict):
        return struct
    item: Any = body.get('item')
    if isinstance(item, dict):
        return item
    if 'id' in body and isinstance(body.get('author'), dict):
        return body
    return None


def validate_video_detail(
    status: int | None, body: dict | None,
) -> ResponseOutcome:
    '''Validate an item-detail body (page state or API).'''
    http: ResponseOutcome | None = http_outcome(status)
    if http is not None:
        return http
    if not body:
        return ResponseOutcome.SOFT_BLOCK
    if internal_status(body) not in (None, 0):
        return ResponseOutcome.MALFORMED
    if video_item_from_response(body) is None:
        return ResponseOutcome.MALFORMED
    return ResponseOutcome.OK


_VALIDATORS: dict[
    str, Callable[[int | None, dict | None], ResponseOutcome],
] = {
    ENDPOINT_USER_DETAIL: validate_user_detail,
    ENDPOINT_ITEM_LIST: validate_item_list,
    ENDPOINT_VIDEO_DETAIL: validate_video_detail,
}


def raise_for_outcome(
    outcome: ResponseOutcome,
    endpoint: str,
    http_status: int | None = None,
    message: str | None = None,
) -> None:
    '''Raise TikTokResponseValidationError unless the outcome is
    ``ok`` or ``valid_empty``.'''
    if outcome in (ResponseOutcome.OK, ResponseOutcome.VALID_EMPTY):
        return
    if message is None:
        message = (
            f'tiktok response validation failed: endpoint={endpoint} '
            f'outcome={outcome.value} http_status={http_status}'
        )
    raise TikTokResponseValidationError(
        message,
        outcome=outcome,
        endpoint=endpoint,
        http_status=http_status,
    )


def check_response(
    endpoint: str, status: int | None, body: dict | None,
) -> ResponseOutcome:
    '''Validate *body* for *endpoint*; raise unless usable.

    Returns ``ok`` or ``valid_empty``.
    '''
    outcome: ResponseOutcome = _VALIDATORS[endpoint](status, body)
    raise_for_outcome(outcome, endpoint, status)
    return outcome
