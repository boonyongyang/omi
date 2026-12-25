#!/usr/bin/env python3
"""Finish a closed list of conversation deletes that people asked for and that stopped half-way.

A cascade delete records its marker (``users/{uid}/deleted_conversations/{id}``) first. If a later step failed, the
conversation stayed and nothing retried it. This tool touches only the reviewed list it is given.

The default is a read-only check that prints counts, never an id. ``--execute`` needs the digest of a check that found
the same, so every run needs its own, and the file of accounts that a person cleared. Right before each
``accept_deletion`` it reads all account files again and judges the conversation again: one commit hides it and owes its
erasure, and refuses if the row or the marker changed since. The regular runner checks the legal hold again and erases
the conversation with its transcript, corrections, photos, screen frames, search entries, audio and tasks, and the
memories and voice samples learned from it. That cannot be undone.

``ready`` means that nothing shows the person used it after asking. ``used_after_request`` means that something does,
and ``signs`` counts what. ``reprocessed`` means that its summary or an app ran again; a machine can ask for that too.
``memory_by_person`` is a memory from it that a person added, corrected or reviewed, ``memory_changed`` one that a
person or a machine changed. An own edit of the row has no time, so it counts even if it is older than the request. So
do ``calendar_event`` and ``capture_group_exclusions`` (a separation from another conversation), unless the whole row
is older. A time that cannot be read counts as later. Check one target alone to see its signs.

``account_not_cleared`` means that nothing else stops it, but its account is not in ``--cleared-accounts``.

A target can clear only these signs and ``excluded``. Three of the other states need another decision:

  shared_memories            Another source supports one of its memories. The older store erases such a memory. The
                             canonical store refuses: the ordinary delete answers 503 and leaves the marker, the
                             conversation and the memory, so this can be why the delete stopped half-way.
  has_merged_sources         Other recordings were merged into it. Their memories, tasks and rows would go too,
                             unjudged.
  feeds_other_conversations  It is a hidden v3 recording, or its claims name another conversation or cannot be read.
                             Its audio would go, and the conversations that play it would lose theirs.

A v3 card can be ``ready``. As in the ordinary delete, the runner gives up its claims and marks only its own part of
each recording as deleted. What another card claims stays. A recording that no card claims any more loses its audio.

It cannot see:

- that the person opened the conversation, or removed a task or a memory;
- a merge that left no ``sync_merged_from``: one that the person made (``external_data.merge_metadata``), or v3 cards
  that became one (``v3_refined``). The hidden rows and memories of those cards stay;
- from before mid-October 2026, that the summary or an app ran again: it left no dated claim then;
- from before Nov 20 2026, a change of the events or tasks inside the row, except a confirmed event and task times;
- from before the database copy of December 2026, which reset the row's own time, an edit that was undone.

A task or a memory written after the last check is erased too, but if a canonical memory gets another source by then,
the erasure fails and stays owed. After the commit only a legal hold or an account deletion stops it, not the account
files. ``accepted`` means that the runner still owes it, ``erased`` that the conversation is gone; late copies of its
raw audio can take another day.

    python scripts/redrive_failed_conversation_deletes.py --targets T LISTS
    python scripts/redrive_failed_conversation_deletes.py --targets T LISTS CLEARED
    python scripts/redrive_failed_conversation_deletes.py --targets T LISTS CLEARED --execute --confirm <digest>

``LISTS`` is ``--exclusions E --exclusion-ids 12 --protected P --protected-ids 3``.
``CLEARED`` is ``--cleared-accounts C --cleared-account-ids 5``. A check works without it, but its digest does not
allow ``--execute``.
``--targets`` is a JSON list of ``{"uid", "conversation_id", "marked_at", "reviewed_at", "mode", "cleared"}``.
``marked_at`` is the marker's own time. ``reviewed_at`` is when a person looked at this conversation: any later write
stops it. ``mode`` must be ``cascade`` (the marker does not store it, so the list has to prove it). ``cleared`` names
what a person decided for this one conversation: ``excluded``, or the exact signs.
``--exclusions`` and ``--protected`` are any text files with account ids. ``protected`` cannot be cleared. Only the
exclusion list has to be fresh.
``--cleared-accounts`` names the accounts that another person compared with the records whose account is unknown. It
holds one account id per line and nothing else.
The ``-ids`` arguments say how many different accounts each file must name. Count them where the list comes from, not in
the file: then a file that is cut short, swapped, only a header or full of hashed ids stops the run. Any word of 20 to
42 letters, digits, ``-`` and ``_`` counts, unless it is all hex.
"""

import argparse
import functools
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
from typing import Callable, NamedTuple

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from google.cloud.firestore_v1.base_query import FieldFilter

from database.owner_edit_fields import OWNER_EDIT_FIELDS
from scripts.complete_half_deleted_conversations import _aware, runtime_bindings, runtime_client, runtime_digest

FIELDS = {'uid', 'conversation_id', 'marked_at', 'reviewed_at', 'mode', 'cleared'}
MAX_LIST_AGE = timedelta(hours=24)
# The move to another region wrote every row again. A row with that single write was not touched since.
DATABASE_COPY_ENDED = datetime(2026, 12, 8, tzinfo=timezone.utc)
# Traces of a person's own edit, or of another conversation that took over its recordings. Tested, never printed.
OWN_EDITS = (*OWNER_EDIT_FIELDS, 'updated_at')
# A person or a machine wrote these, and only the row's own write time can say when.
UNSTAMPED = ('calendar_event', 'capture_group_exclusions')
SIGNS = (
    *('row_written', 'new_speech', 'reprocessed', 'task_changed', 'event_confirmed', 'visibility'),
    *('memory_by_person', 'memory_changed', *OWN_EDITS, *UNSTAMPED),
)
CLEARABLE = frozenset({'excluded', *SIGNS})
ROW_FIELDS = (
    *('deleted', 'sync_merged_into', 'merge_job_id', 'sync_merged_from', 'recording', 'claims'),
    *('visibility', 'created_at', 'finished_at'),
    *('structured.events', 'structured.action_items', 'user_corrections_compressed', *OWN_EDITS, *UNSTAMPED),
)
TASK_TIMES = ('created_at', 'updated_at', 'completed_at')
TASK_LIMIT = 200


class Refused(Exception):
    """The run must not start or go on. The text never holds an id."""


class Found(NamedTuple):
    state: str
    signs: tuple[str, ...] = ()
    memories: int = 0
    # For ``ready``: the row and marker times that ``accept_deletion`` must meet.
    reviewed: tuple[datetime, datetime] | None = None


class Memory(NamedTuple):
    id: str
    shared: bool
    changed_at: datetime
    by_person: bool


def private_text(path: str) -> str:
    file = Path(path)
    if not file.is_file() or stat.S_IMODE(file.stat().st_mode) & 0o077:
        raise Refused('input files must exist and be readable by their owner only')
    return file.read_text()


def account_list(path: str, expected: int, *, fresh: bool) -> str:
    """The raw text. An account is listed if its id occurs anywhere in it, so an odd format cannot hide one."""
    text = private_text(path)
    age = datetime.now(timezone.utc) - datetime.fromtimestamp(Path(path).stat().st_mtime, timezone.utc)
    if fresh and not timedelta(minutes=-1) <= age <= MAX_LIST_AGE:
        raise Refused('the exclusion list is older than 24 hours or dated in the future')
    if listed_ids(text) != expected:
        raise Refused('an account list does not name the expected number of accounts')
    return text


def account_lists(args) -> tuple[str, str, str | None]:
    exclusions = account_list(args.exclusions, args.exclusion_ids, fresh=True)
    return exclusions, account_list(args.protected, args.protected_ids, fresh=False), cleared_accounts(args)


def cleared_accounts(args) -> str | None:
    """The raw text, one account id per line and nothing else: here a loose match would erase more, not less."""
    if args.cleared_accounts is None:
        return None
    text = account_list(args.cleared_accounts, args.cleared_account_ids, fresh=False)
    if not all(map(is_account_id, text.splitlines())):
        raise Refused('the file of cleared accounts must hold one account id per line and nothing else')
    return text


def is_account_id(word: str) -> bool:
    """It can be one. A digest cannot: it is all hex, or 43 characters of base64."""
    return bool(re.fullmatch(r'[A-Za-z0-9_-]{20,42}', word)) and not re.fullmatch('[0-9a-fA-F]+', word)


def listed_ids(text: str) -> int:
    return len(set(filter(is_account_id, re.split(r'[^A-Za-z0-9_-]+', text))))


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


def _time(value) -> datetime | None:
    """None if it cannot be read. That counts as later than the request."""
    return value if isinstance(value, datetime) else None


def _feeds_others(row: dict, conversation_id: str) -> bool:
    """A hidden recording holds the audio of the cards that its claims name. What cannot be read counts as one."""
    claims = row.get('claims')
    if row.get('recording') not in (None, False) or not isinstance(claims, (list, type(None))):
        return True
    return any(not isinstance(claim, dict) or claim.get('conversation_id') != conversation_id for claim in claims or ())


def _reprocess_times(user, conversation_id: str) -> list[datetime | None]:
    """When a new summary or an app run was asked for. The database copy kept this time, but not the row's own."""
    row = user.collection('conversations').document(conversation_id)
    claims = row.collection('processing_retry_claims').select(['created_at']).stream()
    return [_time((claim.to_dict() or {}).get('created_at')) for claim in claims]


def _task_times(user, conversation_id: str) -> list[datetime | None] | None:
    """When the tasks of this conversation were written, or None if there are too many. Their text is not requested."""
    query = user.collection('action_items').where(filter=FieldFilter('conversation_id', '==', conversation_id))
    tasks = list(query.select(list(TASK_TIMES)).limit(TASK_LIMIT).stream())
    if len(tasks) == TASK_LIMIT:
        return None
    return [_written(task) for task in tasks] + [
        _time(value) for task in tasks for value in (task.to_dict() or {}).values() if value is not None
    ]


def _written(snapshot) -> datetime:
    """The last write, or the beginning of time if that write is only the database copy."""
    if snapshot.create_time == snapshot.update_time <= DATABASE_COPY_ENDED:
        return datetime.min.replace(tzinfo=timezone.utc)
    return snapshot.update_time


def state(client, target: dict, excluded: str, protected: str, compared: str | None, history: Callable) -> Found:
    """What this conversation is now. Its memories are read only if nothing about the row or the account stops it."""
    from database.account_deletion_policy import account_deletion_blocks_access, normalize_account_deletion_status
    from database.conversation_batch_purge_jobs import TOMBSTONES, erasure_job_ref
    from database.conversations import has_created_calendar_events
    from database.legal_holds import LegalHoldActive, assert_account_deletion_permitted
    from utils.batch_pipeline.missing_target_placement_guard import user_edited

    uid, conversation_id = target['uid'], target['conversation_id']
    user = client.collection('users').document(uid)
    marker = user.collection(TOMBSTONES).document(conversation_id).get(field_paths=['deleted_at'])
    row = user.collection('conversations').document(conversation_id).get(field_paths=list(ROW_FIELDS))
    owed = erasure_job_ref(client, uid, conversation_id).get(field_paths=['due_at']).exists
    data = row.to_dict() or {}
    if marker.exists and not row.exists:
        return Found('erased_job_open' if owed else 'erased')
    if data.get('sync_merged_into') or data.get('merge_job_id'):
        return Found('merged')
    if data.get('deleted') is True:
        return Found('accepted' if owed else 'accepted_without_job')
    if owed:
        return Found('job_already_owed')
    if not marker.exists:
        return Found('no_marker')
    if uid in protected:
        return Found('protected')
    if uid in excluded and 'excluded' not in target['cleared']:
        return Found('excluded')
    account = client.collection('account_deletions').document(uid).get(field_paths=['wipe_status'])
    status = normalize_account_deletion_status(
        marker_exists=account.exists, raw_status=(account.to_dict() or {}).get('wipe_status')
    )
    if account_deletion_blocks_access(status):
        return Found('account_deletion')
    try:
        assert_account_deletion_permitted(uid)
    except LegalHoldActive:
        return Found('held')
    if target['mode'] != 'cascade':
        return Found('unknown_mode')
    marked_at = (marker.to_dict() or {}).get('deleted_at')
    if not isinstance(marked_at, datetime) or marked_at != target['marked_at']:
        return Found('marker_changed')
    if _feeds_others(data, conversation_id):
        return Found('feeds_other_conversations')
    if data.get('sync_merged_from'):
        return Found('has_merged_sources')
    # The slow read comes first, so a task or a new summary that arrives during it is still seen.
    learned = memories(client, target, history(client, uid))
    task_times = _task_times(user, conversation_id)
    if task_times is None:
        return Found('too_many_tasks')
    inside = data.get('structured') or {}
    inner = [task.get(name) for task in inside.get('action_items') or [] for name in TASK_TIMES]
    written = {
        'row_written': [_written(row)],
        'reprocessed': _reprocess_times(user, conversation_id),
        'task_changed': [*task_times, *(_time(value) for value in inner if value is not None)],
        'memory_by_person': [memory.changed_at for memory in learned if memory.by_person],
        'memory_changed': [memory.changed_at for memory in learned if not memory.by_person],
    }
    if any(value and value > target['reviewed_at'] for values in written.values() for value in values):
        return Found('changed_since_review')
    if any(memory.shared for memory in learned):
        return Found('shared_memories')
    signs = {name for name, values in written.items() if any(value is None or value > marked_at for value in values)}
    if row.update_time > marked_at:  # Also if that write was only the database copy: it hides the time before.
        signs.update(name for name in UNSTAMPED if data.get(name))
    # A row made or spoken after the request is another conversation under the same id.
    times = [data.get('created_at'), data.get('finished_at')]
    if any(not isinstance(value, datetime) or value > marked_at for value in times):
        signs.add('new_speech')
    if has_created_calendar_events(inside):
        signs.add('event_confirmed')
    if data.get('visibility') not in (None, 'private'):
        signs.add('visibility')
    signs.update(name for name in OWN_EDITS if data.get(name))
    # An empty list of corrections is stored packed, which is not empty.
    if not user_edited({name: data.get(name) for name in ('user_corrections', 'user_corrections_compressed')}, uid):
        signs.discard('user_corrections')
    signs -= set(target['cleared'])
    if signs:
        return Found('used_after_request', tuple(sorted(signs)))
    if compared is not None and uid not in compared.splitlines():
        return Found('account_not_cleared')
    return Found('ready', (), len({memory.id for memory in learned}), (row.update_time, marked_at))


def live_history(client, uid: str) -> list:
    """The person's memories in the older store, as the cascade reads them."""
    from utils.memory.memory_service import MemoryService

    return MemoryService(db_client=client).history.all_live(uid)


def memories(client, target: dict, history: list) -> list[Memory]:
    """Every memory that names this conversation as a source, in both stores. One memory can be in both."""
    from models.product_memory import MemoryItemStatus
    from utils.memory.product_memory_read_service import fetch_authoritative_product_memory_items_for_source

    conversation_id, found = target['conversation_id'], []
    for item in fetch_authoritative_product_memory_items_for_source(target['uid'], conversation_id, db_client=client):
        here = [conversation_id in (evidence.source_id, evidence.conversation_id) for evidence in item.evidence]
        if item.status != MemoryItemStatus.tombstoned and any(here):
            by_person = item.user_asserted or (item.promotion or {}).get('user_review') is not None
            found.append(Memory(item.memory_id, not all(here), item.updated_at, by_person))
    for memory in (record.memory for record in history):
        here = [item.source_type == 'conversation' and item.source_id == conversation_id for item in memory.evidence]
        if memory.conversation_id == conversation_id or any(here):
            shared = memory.conversation_id not in (None, conversation_id) or not all(here)
            # Every row of this store says ``reviewed``, so that flag says nothing. Old times can lack a zone.
            by_person = memory.manually_added or memory.edited or memory.user_review is not None
            found.append(Memory(memory.id, shared, _aware(memory.updated_at), by_person))
    return found


class QuietParser(argparse.ArgumentParser):
    def error(self, message):
        # The usual message repeats the argument, which can be an id.
        self.exit(2, 'refused: unknown or incomplete arguments\n')


def _count(text: str) -> int:
    if int(text) < 1:
        raise ValueError
    return int(text)


def main(argv=None) -> int:
    parser = QuietParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--targets', required=True)
    parser.add_argument('--exclusions', required=True, help='account ids that must not be erased, under 24 hours old')
    parser.add_argument('--exclusion-ids', type=_count, required=True, help='how many accounts that list must name')
    parser.add_argument('--protected', required=True, help='account ids that this tool may never erase')
    parser.add_argument('--protected-ids', type=_count, required=True, help='how many accounts that list must name')
    parser.add_argument('--cleared-accounts', help='the only accounts --execute may erase from, one id per line')
    parser.add_argument('--cleared-account-ids', type=_count, help='how many accounts that file must name')
    parser.add_argument('--execute', action='store_true', help='accept the erasure of each ready conversation')
    parser.add_argument('--confirm', help='digest printed by a check with the same list and runtime')
    parser.add_argument('--limit', type=_count, default=1, help='most conversations to accept in this run')
    parser.add_argument('--pause', type=float, default=5.0, help='seconds between two conversations')
    args = parser.parse_args(argv)
    if (args.cleared_accounts is None) != (args.cleared_account_ids is None) or not 0 <= args.pause <= 3600:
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

    if args.execute and args.cleared_accounts is None:
        raise Refused('--execute needs --cleared-accounts and --cleared-account-ids')
    targets, lists = load_targets(args.targets), account_lists(args)
    client, holds = runtime_client(), account_deletion_firestore_client()
    if (client.project, client._database) != (holds.project, holds._database):
        raise Refused('conversations and legal holds are in different databases')
    history = functools.cache(live_history)
    found = [state(client, target, *lists, history) for target in targets]
    bindings = runtime_bindings(client)
    seen = json.dumps([targets, lists, found], sort_keys=True, default=str).encode()
    digest = runtime_digest({**bindings, 'seen': hashlib.sha256(seen).hexdigest()})
    states, signs = Counter(one.state for one in found), Counter(sign for one in found for sign in one.signs)
    print(f'project={bindings["firestore_project"]} database={bindings["firestore_database"]} digest={digest}')
    print(f'exclusion_ids={listed_ids(lists[0])} protected_ids={listed_ids(lists[1])}')
    print(f'cleared_account_ids={"not given" if lists[2] is None else listed_ids(lists[2])}')
    print(f'conversations={len(targets)} people={len({target["uid"] for target in targets})}')
    print(f'states={json.dumps(states, sort_keys=True)}')
    print(f'signs={json.dumps(signs, sort_keys=True)}')
    print(f'memories_of_ready={sum(one.memories for one in found)}')
    if not args.execute:
        return 0

    from database import conversation_tombstones
    from utils.conversations.deletion_batch_purge import accepts_conversation_deletes

    if args.confirm != digest:
        raise Refused('--confirm is not the digest of a check that found the same')
    if not accepts_conversation_deletes():
        raise Refused('this runtime cannot dispatch the erasure')
    ready = [target for target, one in zip(targets, found) if one.state == 'ready'][: args.limit]
    done, committing = 0, False
    try:
        for target in ready:
            if done:
                time.sleep(args.pause)
            now = state(client, target, *lists, live_history)
            if now.state != 'ready':
                raise Refused(f'a conversation became {now.state} after the check')
            if account_lists(args) != lists:
                raise Refused('an account list changed after the check')
            committing = True
            conversation_tombstones.accept_deletion(
                target['uid'], target['conversation_id'], expected_exists=True, reviewed=now.reviewed
            )
            done, committing = done + 1, False
    finally:
        # A lost reply can hide a commit, so the last one stays unknown until the next check.
        print(f'accepted={done}' + (' last=unknown, run the check again' if committing else ''))
    return 0 if done else 1


if __name__ == '__main__':
    raise SystemExit(main())
