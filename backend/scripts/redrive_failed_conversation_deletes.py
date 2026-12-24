#!/usr/bin/env python3
"""Finish a closed list of conversation deletes that people asked for and that stopped half-way.

A cascade delete records its marker (``users/{uid}/deleted_conversations/{id}``) first. If a later step failed, the
conversation stayed and nothing retried it. ``complete_half_deleted_conversations.py`` scans every marker; this tool
touches only the reviewed list it is given.

The default is a read-only check that prints counts per state and never an id. ``--execute`` needs the digest of a
check with the same list and runtime. It re-checks each conversation, then calls ``accept_deletion``: one commit hides
the conversation and owes its full erasure, and the regular runner erases it after checking the legal hold again.
The erasure cannot be undone.

Run the check again later: ``erased`` is the finished state, and ``accepted`` means the runner still owes the erasure.

    python scripts/redrive_failed_conversation_deletes.py --targets T --exclusions E --protected P
    python scripts/redrive_failed_conversation_deletes.py ... --execute --confirm <digest> --limit 1

``--targets`` is a JSON list of ``{"uid", "conversation_id", "marked_at", "mode", "cleared"}``. ``marked_at`` is the
marker's own time, ``mode`` must be ``cascade`` (the marker does not store it, so the list has to prove it), and
``cleared`` names the checks a person has decided for this one conversation: ``excluded`` or ``changed_since``.
``--exclusions`` and ``--protected`` are any text files with account ids. ``protected`` cannot be cleared.
"""

import argparse
import hashlib
import json
import re
import stat
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.complete_half_deleted_conversations import runtime_bindings, runtime_client, runtime_digest

CLEARABLE = frozenset({'excluded', 'changed_since'})
FIELDS = {'uid', 'conversation_id', 'marked_at', 'mode', 'cleared'}
MAX_LIST_AGE = timedelta(hours=24)


class Refused(Exception):
    """The run must not start or go on. The text never holds an id."""


def private_text(path: str) -> str:
    file = Path(path)
    if not file.is_file() or stat.S_IMODE(file.stat().st_mode) & 0o077:
        raise Refused('input files must exist and be readable by their owner only')
    return file.read_text()


def account_ids(path: str, *, fresh: bool) -> set[str]:
    text = private_text(path)
    age = datetime.now(timezone.utc) - datetime.fromtimestamp(Path(path).stat().st_mtime, timezone.utc)
    if fresh and age > MAX_LIST_AGE:
        raise Refused('the exclusion list is older than 24 hours')
    # Any whole word counts, so an unexpected format excludes too much rather than too little.
    found = {word for word in re.split(r'[^A-Za-z0-9_-]+', text) if len(word) >= 20}
    if not found:
        raise Refused('an account list is empty')
    return found


def load_targets(path: str) -> list[dict]:
    targets = json.loads(private_text(path))
    if not isinstance(targets, list) or not targets:
        raise Refused('the target list is empty')
    for target in targets:
        if set(target) != FIELDS or not target['uid'] or not target['conversation_id']:
            raise Refused('a target has missing or unknown fields')
        if not set(target['cleared']) <= CLEARABLE:
            raise Refused('a target clears a check that cannot be cleared')
        target['marked_at'] = datetime.fromisoformat(target['marked_at'])
        if target['marked_at'].tzinfo is None:
            raise Refused('marked_at needs a UTC offset')
    if len({(target['uid'], target['conversation_id']) for target in targets}) != len(targets):
        raise Refused('a target is listed twice')
    return targets


def state(client, target: dict, excluded: set[str], protected: set[str]) -> str:
    """What this conversation is now. Only ``ready`` may be executed. Reads at most five documents."""
    from database.account_deletion_policy import account_deletion_blocks_access, normalize_account_deletion_status
    from database.conversation_batch_purge_jobs import TOMBSTONES, erasure_job_ref
    from database.legal_holds import LegalHoldActive, assert_account_deletion_permitted

    uid, conversation_id = target['uid'], target['conversation_id']
    user = client.collection('users').document(uid)
    marker = user.collection(TOMBSTONES).document(conversation_id).get(field_paths=['deleted_at'])
    row = user.collection('conversations').document(conversation_id).get(field_paths=['deleted', 'sync_merged_into'])
    owed = erasure_job_ref(client, uid, conversation_id).get(field_paths=['due_at']).exists
    data = row.to_dict() or {}
    if marker.exists and not row.exists:
        return 'erased_job_open' if owed else 'erased'
    if data.get('sync_merged_into'):
        return 'merged'
    if data.get('deleted') is True:
        return 'accepted' if owed else 'accepted_without_job'
    if owed:
        return 'job_already_owed'
    if not marker.exists:
        return 'no_marker'
    if uid in protected:
        return 'protected'
    if uid in excluded and 'excluded' not in target['cleared']:
        return 'excluded'
    account = client.collection('account_deletions').document(uid).get(field_paths=['wipe_status'])
    status = normalize_account_deletion_status(
        marker_exists=account.exists, raw_status=(account.to_dict() or {}).get('wipe_status')
    )
    if account_deletion_blocks_access(status):
        return 'account_deletion'
    try:
        assert_account_deletion_permitted(uid)
    except LegalHoldActive:
        return 'held'
    if target['mode'] != 'cascade':
        return 'unknown_mode'
    if (marker.to_dict() or {}).get('deleted_at') != target['marked_at']:
        return 'marker_changed'
    # The row does not say who changed it. A write after the request could be the person's, so it needs a decision.
    if row.update_time > target['marked_at'] and 'changed_since' not in target['cleared']:
        return 'changed_since'
    return 'ready'


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--targets', required=True)
    parser.add_argument('--exclusions', required=True, help='account ids that must not be erased, under 24 hours old')
    parser.add_argument('--protected', required=True, help='account ids that this tool may never erase')
    parser.add_argument('--execute', action='store_true', help='accept the erasure of each ready conversation')
    parser.add_argument('--confirm', help='digest printed by a check with the same list and runtime')
    parser.add_argument('--limit', type=int, default=1, help='most conversations to accept in this run')
    parser.add_argument('--pause', type=float, default=5.0, help='seconds between two conversations')
    args = parser.parse_args(argv)
    try:
        return run(args)
    except Refused as error:
        print(f'refused: {error}', file=sys.stderr)
    except Exception as error:  # noqa: BLE001 - Firestore errors can name a document path, so only the type is printed
        print(f'failed: {type(error).__name__}', file=sys.stderr)
    return 2


def run(args) -> int:
    targets = load_targets(args.targets)
    excluded, protected = account_ids(args.exclusions, fresh=True), account_ids(args.protected, fresh=False)
    client = runtime_client()
    bindings = runtime_bindings(client)
    listed = hashlib.sha256(json.dumps(targets, sort_keys=True, default=str).encode()).hexdigest()
    digest = runtime_digest({**bindings, 'targets': listed})
    states = [state(client, target, excluded, protected) for target in targets]
    people = len({target['uid'] for target in targets})
    print(f'project={bindings["firestore_project"]} database={bindings["firestore_database"]} digest={digest}')
    print(f'conversations={len(targets)} people={people} {json.dumps(Counter(states), sort_keys=True)}')
    if not args.execute:
        return 0

    from database import conversation_tombstones
    from utils.conversations.deletion_batch_purge import accepts_conversation_deletes

    if args.confirm != digest:
        raise Refused('--confirm does not match this list and runtime')
    if not accepts_conversation_deletes():
        raise Refused('this runtime cannot dispatch the erasure')
    done = 0
    for target in [target for target, found in zip(targets, states) if found == 'ready'][: max(0, args.limit)]:
        if done:
            time.sleep(args.pause)
        now = state(client, target, excluded, protected)
        if now != 'ready':
            raise Refused(f'a conversation became {now} after the check; accepted={done}')
        try:
            conversation_tombstones.accept_deletion(target['uid'], target['conversation_id'], expected_exists=True)
        except Exception as error:  # noqa: BLE001 - its text can hold an id, so only the type is printed
            raise Refused(f'stopped at the first failure: {type(error).__name__}; accepted={done}') from None
        done += 1
    print(f'accepted={done}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
