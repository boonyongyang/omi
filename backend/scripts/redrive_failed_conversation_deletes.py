#!/usr/bin/env python3
"""Finish a closed list of conversation deletes that people asked for and that stopped half-way.

A cascade delete records its marker (``users/{uid}/deleted_conversations/{id}``) first. If a later step failed, the
conversation stayed and nothing retried it. ``complete_half_deleted_conversations.py`` scans every marker; this tool
touches only the reviewed list it is given.

The default is a read-only check that prints counts per state and never an id. ``--execute`` needs the digest of a
check with the same input files and runtime. It checks each conversation again right before it, then calls
``accept_deletion``: one commit hides the conversation and owes its full erasure, and it refuses if the row or the
marker changed since that check. The regular runner erases it after checking the legal hold again.
The erasure cannot be undone.

A conversation is ``ready`` only if nothing shows that the person used it after asking: no write to the row, no new
speech, no new or changed task, and no trace of an own edit at any time (title, summary, star, folder, sharing,
transcript, speaker, calendar event, task). An own edit has no time, so it counts even if it may be older than the
request. Opening a conversation, removing a task, and editing its memories leave nothing this tool can see. An edit of
the events or tasks inside the row left no stamp before Nov 20 2026, and the December 2026 database copy reset the
write times: of those edits it sees only a confirmed event and the times of a task.

The cascade erases the conversation, its audio, also that of recordings merged into it, its tasks and its memories: every
memory that names it as a source, also one that other sources support. A conversation with such a memory is
``shared_memories``: the tool leaves it alone, and no target can clear that. The report counts both kinds of memories.

The commit compares the row and the marker, not the tasks and memories. The runner erases some minutes later, or much
later if it has to retry. A task or a memory written after the last check is erased too, and once a conversation is
accepted only a legal hold or an account deletion stops its erasure, not the two lists.

Run the check again later: ``erased`` is the finished state, and ``accepted`` means the runner still owes the erasure.

    python scripts/redrive_failed_conversation_deletes.py --targets T --exclusions E --protected P
    python scripts/redrive_failed_conversation_deletes.py ... --execute --confirm <digest> --limit 1

``--targets`` is a JSON list of ``{"uid", "conversation_id", "marked_at", "reviewed_at", "mode", "cleared"}``.
``marked_at`` is the marker's own time. ``reviewed_at`` is when a person looked at this conversation: any later write
stops it. ``mode`` must be ``cascade`` (the marker does not store it, so the list has to prove it). ``cleared`` lists
the checks a person has decided for this one conversation: ``excluded`` or ``used_after_request``.
``--exclusions`` and ``--protected`` are any text files with account ids. ``protected`` cannot be cleared. Only the
exclusion list has to be fresh. Compare the two printed counts with the files: a swapped pair would make ``protected``
clearable.
"""

import argparse
import hashlib
import json
import logging
import re
import stat
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from google.cloud.firestore_v1.base_query import FieldFilter

from database.owner_edit_fields import OWNER_EDIT_FIELDS
from scripts.complete_half_deleted_conversations import runtime_bindings, runtime_client, runtime_digest

CLEARABLE = frozenset({'excluded', 'used_after_request'})
FIELDS = {'uid', 'conversation_id', 'marked_at', 'reviewed_at', 'mode', 'cleared'}
MAX_LIST_AGE = timedelta(hours=24)
# The move to another region wrote every row again. A row with that single write was not touched since.
DATABASE_COPY_ENDED = datetime(2026, 12, 8, tzinfo=timezone.utc)
# Traces of a person's own edit, or of another conversation that took over its recordings. Tested, never printed.
OWN_EDITS = (*OWNER_EDIT_FIELDS, 'updated_at')
ROW_FIELDS = (
    *('deleted', 'sync_merged_into', 'merge_job_id', 'visibility', 'created_at', 'finished_at'),
    *('structured.events', 'structured.action_items', *OWN_EDITS),
)
TASK_TIMES = ('created_at', 'updated_at', 'completed_at')
TASK_LIMIT = 200


class Refused(Exception):
    """The run must not start or go on. The text never holds an id."""


def private_text(path: str) -> str:
    file = Path(path)
    if not file.is_file() or stat.S_IMODE(file.stat().st_mode) & 0o077:
        raise Refused('input files must exist and be readable by their owner only')
    return file.read_text()


def account_list(path: str, *, fresh: bool) -> str:
    """The raw text. An account is listed if its id occurs anywhere in it, so an odd format cannot hide one."""
    text = private_text(path)
    age = datetime.now(timezone.utc) - datetime.fromtimestamp(Path(path).stat().st_mtime, timezone.utc)
    if fresh and not timedelta(minutes=-1) <= age <= MAX_LIST_AGE:
        raise Refused('the exclusion list is older than 24 hours or dated in the future')
    if not listed_ids(text):
        raise Refused('an account list is empty')
    return text


def listed_ids(text: str) -> int:
    return len({word for word in re.split(r'[^A-Za-z0-9_-]+', text) if len(word) >= 20})


def load_targets(path: str) -> list[dict]:
    targets = json.loads(private_text(path))
    if not isinstance(targets, list) or not targets:
        raise Refused('the target list is empty')
    for target in targets:
        if set(target) != FIELDS or not target['uid'] or not target['conversation_id']:
            raise Refused('a target has missing or unknown fields')
        if not isinstance(target['cleared'], list) or not set(target['cleared']) <= CLEARABLE:
            raise Refused('a target clears a check that cannot be cleared')
        for name in ('marked_at', 'reviewed_at'):
            target[name] = datetime.fromisoformat(target[name])
            if target[name].tzinfo is None:
                raise Refused(f'{name} needs a UTC offset')
        if target['reviewed_at'] > datetime.now(timezone.utc):
            raise Refused('reviewed_at is in the future')
    if len({(target['uid'], target['conversation_id']) for target in targets}) != len(targets):
        raise Refused('a target is listed twice')
    return targets


def _task_times(user, conversation_id: str) -> list[datetime] | None:
    """When the tasks of this conversation were written, or None if there are too many. Their text is not requested."""
    query = user.collection('action_items').where(filter=FieldFilter('conversation_id', '==', conversation_id))
    tasks = list(query.select(list(TASK_TIMES)).limit(TASK_LIMIT).stream())
    if len(tasks) == TASK_LIMIT:
        return None
    return [_written(task) for task in tasks] + [
        value for task in tasks for value in (task.to_dict() or {}).values() if isinstance(value, datetime)
    ]


def _written(snapshot) -> datetime:
    """The last write, or the beginning of time if that write is only the database copy."""
    if snapshot.create_time == snapshot.update_time <= DATABASE_COPY_ENDED:
        return datetime.min.replace(tzinfo=timezone.utc)
    return snapshot.update_time


def state(client, target: dict, excluded: str, protected: str) -> tuple[str, tuple[datetime, datetime] | None]:
    """What this conversation is now, and for ``ready`` the row and marker times that ``accept_deletion`` must meet."""
    from database.account_deletion_policy import account_deletion_blocks_access, normalize_account_deletion_status
    from database.conversation_batch_purge_jobs import TOMBSTONES, erasure_job_ref
    from database.conversations import has_created_calendar_events
    from database.legal_holds import LegalHoldActive, assert_account_deletion_permitted

    uid, conversation_id = target['uid'], target['conversation_id']
    user = client.collection('users').document(uid)
    marker = user.collection(TOMBSTONES).document(conversation_id).get(field_paths=['deleted_at'])
    row = user.collection('conversations').document(conversation_id).get(field_paths=list(ROW_FIELDS))
    owed = erasure_job_ref(client, uid, conversation_id).get(field_paths=['due_at']).exists
    data = row.to_dict() or {}
    if marker.exists and not row.exists:
        return ('erased_job_open' if owed else 'erased'), None
    if data.get('sync_merged_into') or data.get('merge_job_id'):
        return 'merged', None
    if data.get('deleted') is True:
        return ('accepted' if owed else 'accepted_without_job'), None
    if owed:
        return 'job_already_owed', None
    if not marker.exists:
        return 'no_marker', None
    if uid in protected:
        return 'protected', None
    if uid in excluded and 'excluded' not in target['cleared']:
        return 'excluded', None
    account = client.collection('account_deletions').document(uid).get(field_paths=['wipe_status'])
    status = normalize_account_deletion_status(
        marker_exists=account.exists, raw_status=(account.to_dict() or {}).get('wipe_status')
    )
    if account_deletion_blocks_access(status):
        return 'account_deletion', None
    try:
        assert_account_deletion_permitted(uid)
    except LegalHoldActive:
        return 'held', None
    if target['mode'] != 'cascade':
        return 'unknown_mode', None
    marked_at = (marker.to_dict() or {}).get('deleted_at')
    if not isinstance(marked_at, datetime) or marked_at != target['marked_at']:
        return 'marker_changed', None
    task_times = _task_times(user, conversation_id)
    if task_times is None:
        return 'too_many_tasks', None
    inside = data.get('structured') or {}
    inner = [task.get(name) for task in inside.get('action_items') or [] for name in TASK_TIMES]
    writes = [_written(row), *task_times, *(value for value in inner if isinstance(value, datetime))]
    if max(writes) > target['reviewed_at']:
        return 'changed_since_review', None
    # A row made or spoken after the request is another conversation under the same id.
    times = [data.get('created_at'), data.get('finished_at')]
    used = (
        max(writes) > marked_at
        or any(not isinstance(value, datetime) or value > marked_at for value in times)
        or has_created_calendar_events(inside)
        or data.get('visibility') not in (None, 'private')
        or any(data.get(name) for name in OWN_EDITS)
    )
    if used and 'used_after_request' not in target['cleared']:
        return 'used_after_request', None
    return 'ready', (row.update_time, marked_at)


def live_history(client, uid: str) -> list:
    """The person's memories in the older store, as the cascade reads them."""
    from utils.memory.memory_service import MemoryService

    return MemoryService(db_client=client).history.all_live(uid)


def memories(client, target: dict, history: list) -> tuple[int, int]:
    """How many memories the cascade would erase: made only from this conversation, and supported by other sources too."""
    from models.product_memory import MemoryItemStatus
    from utils.memory.product_memory_read_service import fetch_authoritative_product_memory_items_for_source

    conversation_id, shared = target['conversation_id'], {}
    for item in fetch_authoritative_product_memory_items_for_source(target['uid'], conversation_id, db_client=client):
        here = [conversation_id in (evidence.source_id, evidence.conversation_id) for evidence in item.evidence]
        if item.status != MemoryItemStatus.tombstoned and any(here):
            shared[item.memory_id] = not all(here)
    for record in history:
        memory = record.memory
        here = [item.source_type == 'conversation' and item.source_id == conversation_id for item in memory.evidence]
        if memory.conversation_id == conversation_id or any(here):
            other = memory.conversation_id not in (None, conversation_id) or not all(here)
            shared[memory.id] = shared.get(memory.id, False) or other
    return len(shared) - sum(shared.values()), sum(shared.values())


class QuietParser(argparse.ArgumentParser):
    def error(self, message):
        # The usual message repeats the argument, which can be an id.
        self.exit(2, 'refused: unknown or incomplete arguments\n')


def main(argv=None) -> int:
    parser = QuietParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--targets', required=True)
    parser.add_argument('--exclusions', required=True, help='account ids that must not be erased, under 24 hours old')
    parser.add_argument('--protected', required=True, help='account ids that this tool may never erase')
    parser.add_argument('--execute', action='store_true', help='accept the erasure of each ready conversation')
    parser.add_argument('--confirm', help='digest printed by a check with the same list and runtime')
    parser.add_argument('--limit', type=int, default=1, help='most conversations to accept in this run')
    parser.add_argument('--pause', type=float, default=5.0, help='seconds between two conversations')
    args = parser.parse_args(argv)
    if args.limit < 1 or not 0 <= args.pause <= 3600:
        parser.error('')
    # The shared readers log account and memory ids.
    logging.disable(logging.CRITICAL)
    try:
        return run(args)
    except Refused as error:
        print(f'refused: {error}', file=sys.stderr)
    except KeyboardInterrupt:
        print('interrupted: run the check again', file=sys.stderr)
    except Exception as error:  # noqa: BLE001 - Firestore errors can name a document path, so only the type is printed
        print(f'failed: {type(error).__name__}', file=sys.stderr)
    finally:
        logging.disable(logging.NOTSET)
    return 2


def run(args) -> int:
    from database.account_deletion_marker import account_deletion_firestore_client

    targets = load_targets(args.targets)
    excluded, protected = account_list(args.exclusions, fresh=True), account_list(args.protected, fresh=False)
    client, holds = runtime_client(), account_deletion_firestore_client()
    if (client.project, client._database) != (holds.project, holds._database):
        raise Refused('conversations and legal holds are in different databases')
    bindings = runtime_bindings(client)
    inputs = json.dumps([targets, excluded, protected], sort_keys=True, default=str).encode()
    digest = runtime_digest({**bindings, 'inputs': hashlib.sha256(inputs).hexdigest()})
    histories = {uid: live_history(client, uid) for uid in {target['uid'] for target in targets}}
    counts = [memories(client, target, histories[target['uid']]) for target in targets]
    states = [state(client, target, excluded, protected)[0] for target in targets]
    states = ['shared_memories' if found == 'ready' and count[1] else found for found, count in zip(states, counts)]
    people = len(histories)
    print(f'project={bindings["firestore_project"]} database={bindings["firestore_database"]} digest={digest}')
    print(f'exclusion_ids={listed_ids(excluded)} protected_ids={listed_ids(protected)}')
    print(f'conversations={len(targets)} people={people} {json.dumps(Counter(states), sort_keys=True)}')
    only, shared = (sum(count[kind] for count in counts) for kind in (0, 1))
    print(f'memories_only_here={only} memories_with_other_sources={shared} in={sum(count[1] > 0 for count in counts)}')
    if not args.execute:
        return 0

    from database import conversation_tombstones
    from utils.conversations.deletion_batch_purge import accepts_conversation_deletes

    if args.confirm != digest:
        raise Refused('--confirm does not match these input files and runtime')
    if not accepts_conversation_deletes():
        raise Refused('this runtime cannot dispatch the erasure')
    ready = [target for target, found in zip(targets, states) if found == 'ready'][: args.limit]
    done, committing = 0, False
    try:
        for target in ready:
            if done:
                time.sleep(args.pause)
            if memories(client, target, live_history(client, target['uid']))[1]:
                raise Refused('a conversation became shared_memories after the check')
            now, reviewed = state(client, target, excluded, protected)
            if now != 'ready':
                raise Refused(f'a conversation became {now} after the check')
            committing = True
            conversation_tombstones.accept_deletion(
                target['uid'], target['conversation_id'], expected_exists=True, reviewed=reviewed
            )
            done, committing = done + 1, False
    finally:
        # A lost reply can hide a commit, so the last one stays unknown until the next check.
        print(f'accepted={done}' + (' last=unknown, run the check again' if committing else ''))
    return 0 if done else 1


if __name__ == '__main__':
    raise SystemExit(main())
