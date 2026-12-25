"""When to ask PostHog to erase a deleted account, kept on its ``account_deletions/{uid}`` row.

A finished wipe arms the first request in the same write that completes it, so nothing older is ever
picked up. Apps can send events late or keep using the old account id, and PostHog then creates the
person again: the request repeats every week until one finds nobody.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from google.cloud import firestore

from database._client import run_transactional
from database.account_deletion_marker import account_deletion_collection, account_deletion_firestore_client

ANALYTICS_ERASE_REPEAT_AFTER = timedelta(days=7)
ANALYTICS_ERASE_HELD_RETRY_AFTER = timedelta(days=1)
_RETRY_BASE_DELAY = timedelta(minutes=5)
_RETRY_MAX_DELAY = timedelta(hours=6)


def armed_analytics_erase(now: datetime) -> dict[str, Any]:
    """Fields the completing write sets: the first request is due at once."""
    return {'analytics_erase_due_at': now, 'analytics_erase_requests': 0, 'analytics_erase_failures': 0}


def list_due_analytics_erases(
    limit: int, *, after: datetime | None = None, firestore_client: Any = None, now: datetime | None = None
) -> list[dict[str, Any]]:
    """The longest-due rows; a finished or stopped erase drops ``analytics_erase_due_at`` and leaves this query."""
    query = (
        account_deletion_collection(firestore_client=firestore_client)
        .where('analytics_erase_due_at', '<=', now or datetime.now(timezone.utc))
        .order_by('analytics_erase_due_at')
    )
    if after is not None:
        query = query.start_after({'analytics_erase_due_at': after})
    return [(doc.to_dict() or {}) | {'uid': doc.id} for doc in query.limit(limit).stream()]


def _settle(row: dict[str, Any], patch: dict[str, Any], firestore_client: Any) -> bool:
    """Write the outcome unless the row was armed again since it was read."""
    client = account_deletion_firestore_client(firestore_client=firestore_client)
    doc_ref = account_deletion_collection(firestore_client=client).document(row['uid'])

    @firestore.transactional
    def _write(transaction) -> bool:
        snapshot = doc_ref.get(transaction=transaction)
        data = (snapshot.to_dict() or {}) if snapshot.exists else {}
        if data.get('analytics_erase_due_at') != row['analytics_erase_due_at']:
            return False
        transaction.update(doc_ref, patch)
        return True

    return bool(run_transactional(client, _write, transient=True))


def record_analytics_erase(
    row: dict[str, Any], persons_found: int, *, firestore_client: Any = None, now: datetime | None = None
) -> bool:
    """PostHog accepted the request. True when no further request is needed."""
    ts = now or datetime.now(timezone.utc)
    requests = int(row.get('analytics_erase_requests') or 0) + 1
    # The first request finds the account itself; only a later one can show that nothing came back.
    finished = requests > 1 and persons_found == 0
    _settle(
        row,
        {
            'analytics_erase_requests': requests,
            'analytics_erase_failures': 0,
            'analytics_erase_last_at': ts,
            'analytics_erase_due_at': firestore.DELETE_FIELD if finished else ts + ANALYTICS_ERASE_REPEAT_AFTER,
        },
        firestore_client,
    )
    return finished


def record_analytics_erase_failure(
    row: dict[str, Any], *, firestore_client: Any = None, now: datetime | None = None
) -> int:
    """Retry later, 5 minutes at first and at most 6 hours apart. Returns the failures in a row."""
    failures = int(row.get('analytics_erase_failures') or 0) + 1
    delay = min(_RETRY_BASE_DELAY * 2 ** min(failures - 1, 10), _RETRY_MAX_DELAY)
    _settle(
        row,
        {
            'analytics_erase_failures': failures,
            'analytics_erase_due_at': (now or datetime.now(timezone.utc)) + delay,
        },
        firestore_client,
    )
    return failures


def defer_held_analytics_erase(
    row: dict[str, Any], *, firestore_client: Any = None, now: datetime | None = None
) -> None:
    """A legal hold is active: look again tomorrow, so the erase follows its release."""
    due_at = (now or datetime.now(timezone.utc)) + ANALYTICS_ERASE_HELD_RETRY_AFTER
    _settle(row, {'analytics_erase_due_at': due_at}, firestore_client)


def stop_analytics_erase(row: dict[str, Any], *, firestore_client: Any = None) -> None:
    """The account is not a finished deletion any more. A new completion arms it again."""
    _settle(row, {'analytics_erase_due_at': firestore.DELETE_FIELD}, firestore_client)
