"""The redrive tool accepts only reviewed, unchanged, permitted conversations, and never prints an id."""

import base64
import hashlib
import json
import logging
import os
import zlib
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from database.conversation_batch_purge_jobs import erasure_job_id
from database.legal_holds import LegalHoldActive, LegalHoldAuthorityUnavailable
from models.product_memory import MemoryItemStatus
from scripts import redrive_failed_conversation_deletes as tool

READ_CANONICAL = 'utils.memory.product_memory_read_service.fetch_authoritative_product_memory_items_for_source'
UID, CID, SECOND = 'synthetic-owner-000000000001', 'synthetic-conversation-1', 'synthetic-conversation-2'
OTHER, NOBODY = 'synthetic-owner-000000000002', 'synthetic-owner-000000000009'
MARKED = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
REVIEWED = MARKED + timedelta(days=2)
SPOKEN = {'created_at': MARKED - timedelta(minutes=9), 'finished_at': MARKED - timedelta(minutes=5)}
TASK_TIMES = ['created_at', 'updated_at', 'completed_at']
CLAIMS = 'processing_retry_claims'
MARKER, ROW = f'users/{UID}/deleted_conversations/{CID}', f'users/{UID}/conversations/{CID}'
JOB = f'conversation_erasure_jobs/{erasure_job_id(UID, CID)}'


class FakeStore:
    project, _database = 'demo-redrive', '(default)'

    def __init__(self, docs):
        self.docs, self.written, self.created = docs, {}, {}

    def collection(self, name):
        return FakeRef(self, name)


class FakeRef:
    count = 2  # a query must set its own limit; the claims of one conversation are read without one

    def __init__(self, store, path):
        self.store, self.path = store, path

    def document(self, name):
        return FakeRef(self.store, f'{self.path}/{name}')

    collection = document

    def get(self, field_paths=None):
        data = self.store.docs.get(self.path)
        if data is not None and field_paths is not None:  # like Firestore, only what was asked for
            data = {name: value for name, value in data.items() if name in {path.split('.')[0] for path in field_paths}}
            nested = {path.split('.')[1] for path in field_paths if path.startswith('structured.')}
            if 'structured' in data:
                data['structured'] = {name: value for name, value in data['structured'].items() if name in nested}
        before = MARKED - timedelta(days=1)
        return SimpleNamespace(
            exists=data is not None,
            to_dict=lambda: data,
            update_time=self.store.written.get(self.path, before),
            create_time=self.store.created.get(self.path, before - timedelta(hours=1)),
        )

    def where(self, *, filter):
        assert self.path.endswith('/action_items')
        assert (filter.field_path, filter.op_string) == ('conversation_id', '==')
        assert filter.value in (CID, SECOND)
        self.count = None
        return self

    def select(self, fields):
        self.fields = fields
        return self

    def limit(self, count):
        self.count = count
        return self

    def stream(self):
        assert self.count and self.path.endswith(('/action_items', f'/{CID}/{CLAIMS}', f'/{SECOND}/{CLAIMS}'))
        return [
            self.document(name).get(self.fields) for name in ('t1', 't2') if f'{self.path}/{name}' in self.store.docs
        ][: self.count]


@pytest.fixture
def world(monkeypatch, tmp_path):
    store = FakeStore({MARKER: {'deleted_at': MARKED}, ROW: SPOKEN})
    held, accepted = set(), []

    def permitted(uid):
        if uid in held:
            raise LegalHoldActive('held')

    monkeypatch.setattr(tool, 'runtime_client', lambda: store)
    canonical, history = [], []
    monkeypatch.setattr(tool, 'live_history', lambda client, uid: list(history))
    monkeypatch.setattr(
        READ_CANONICAL,
        lambda uid, cid, *, db_client: list(canonical),
    )
    monkeypatch.setattr('database.account_deletion_marker.account_deletion_firestore_client', lambda: store)
    monkeypatch.setattr('database.legal_holds.assert_account_deletion_permitted', permitted)
    monkeypatch.setattr('utils.conversations.deletion_batch_purge.accepts_conversation_deletes', lambda: True)
    monkeypatch.setattr(
        'database.conversation_tombstones.accept_deletion',
        lambda uid, cid, *, expected_exists, reviewed: accepted.append((uid, cid, expected_exists, reviewed)),
    )

    def write(name, text, mode=0o600):
        path = tmp_path / name
        path.write_text(text)
        path.chmod(mode)
        return str(path)

    def targets(*changes):
        base = {
            'uid': UID,
            'conversation_id': CID,
            'marked_at': MARKED.isoformat(),
            'reviewed_at': REVIEWED.isoformat(),
            'mode': 'cascade',
            'cleared': [],
        }
        return write('targets.json', json.dumps([{**base, **change} for change in changes or ({},)]))

    write('exclusions.csv', f'uid,reason\n{OTHER},dispute\n')
    write('protected.json', json.dumps({'accounts': {OTHER: 1}}))

    write('cleared.txt', f'{UID}\n{OTHER}\n')

    def run(*extra, exclusion_ids=1, protected_ids=1, cleared_ids=2):
        lists = ['--exclusions', str(tmp_path / 'exclusions.csv'), '--protected', str(tmp_path / 'protected.json')]
        lists += ['--exclusion-ids', str(exclusion_ids), '--protected-ids', str(protected_ids)]
        if cleared_ids is not None:
            lists += ['--cleared-accounts', str(tmp_path / 'cleared.txt'), '--cleared-account-ids', str(cleared_ids)]
        return tool.main(['--targets', str(tmp_path / 'targets.json'), *lists, *extra])

    targets()
    return SimpleNamespace(
        store=store,
        held=held,
        accepted=accepted,
        write=write,
        targets=targets,
        run=run,
        folder=tmp_path,
        canonical=canonical,
        history=history,
    )


def digest(capsys):
    return capsys.readouterr().out.split('digest=')[1].split()[0]


def states(capsys):
    return counts(capsys)[0]


def counts(capsys):
    """The counts per state and per sign."""
    out = capsys.readouterr().out
    return [json.loads(out.split(f'{name}=')[1].splitlines()[0]) for name in ('states', 'signs')]


def test_check_is_read_only_and_prints_no_id(world, capsys):
    assert world.run() == 0
    out = capsys.readouterr().out
    assert 'states={"ready": 1}\nsigns={}\n' in out and 'people=1\n' in out
    assert UID not in out and CID not in out
    assert world.run('--confirm', out.split('digest=')[1].split()[0]) == 0  # only --execute accepts anything
    assert world.accepted == []


@pytest.mark.parametrize(
    'docs, expected',
    [
        ({ROW: None}, 'erased'),
        ({ROW: None, JOB: {}}, 'erased_job_open'),
        ({ROW: {'deleted': True}, JOB: {}}, 'accepted'),
        ({ROW: {'deleted': True}}, 'accepted_without_job'),
        ({ROW: {'sync_merged_into': 'survivor'}}, 'merged'),
        ({ROW: {'status': 'merging', 'merge_job_id': 'job'}}, 'merged'),
        ({ROW: {**SPOKEN, 'sync_merged_from': ['donor']}}, 'has_merged_sources'),
        ({JOB: {}}, 'job_already_owed'),
        ({MARKER: None}, 'no_marker'),
        ({MARKER: {'deleted_at': MARKED + timedelta(seconds=1)}}, 'marker_changed'),
        ({f'account_deletions/{UID}': {'wipe_status': 'pending_deletion'}}, 'account_deletion'),
        ({f'account_deletions/{UID}': {'wipe_status': 'in_progress'}}, 'account_deletion'),
        ({f'account_deletions/{UID}': {'wipe_status': 'an-unknown-value'}}, 'account_deletion'),
        ({f'account_deletions/{UID}': {'wipe_status': 'cancelled'}}, 'ready'),
        (
            {ROW: {**SPOKEN, 'structured': {'events': [{'created': False}], 'action_items': [{'completed': True}]}}},
            'ready',
        ),
    ],
)
def test_only_an_untouched_failed_delete_is_ready(world, capsys, docs, expected):
    world.store.docs.update(docs)
    world.targets({'cleared': sorted(tool.CLEARABLE)})
    assert world.run() == 0
    assert states(capsys) == {expected: 1}


OWN = {'conversation_id': CID, 'start': MARKED, 'end': MARKED}


@pytest.mark.parametrize(
    'fields, expected',
    [
        ({'recording': True, 'claims': [{**OWN, 'conversation_id': SECOND}]}, 'feeds_other_conversations'),
        ({'recording': True, 'claims': []}, 'feeds_other_conversations'),
        ({'recording': True, 'claims': [OWN]}, 'feeds_other_conversations'),
        ({'claims': [OWN, {**OWN, 'conversation_id': SECOND}]}, 'feeds_other_conversations'),
        ({'recording': True, 'sync_merged_from': ['donor']}, 'feeds_other_conversations'),
        *[({'recording': odd}, 'feeds_other_conversations') for odd in ('false', '', 1, [], {})],
        *[
            ({'claims': odd}, 'feeds_other_conversations')
            for odd in ('', {}, 0, False, {CID: 1}, [CID], [None], [{}], [{'conversation_id': None}])
        ],
        ({'recording': False, 'claims': [OWN]}, 'ready'),
        ({'recording': None, 'claims': None}, 'ready'),
        ({'v3_derived': True, 'v3_recording_ids': ['recording'], 'claims': []}, 'ready'),
    ],
)
def test_a_recording_that_other_conversations_play_is_never_ready(world, capsys, fields, expected):
    world.store.docs[ROW] = {**SPOKEN, **fields}
    world.targets({'cleared': sorted(tool.CLEARABLE)})
    world.run()
    assert counts(capsys) == [{expected: 1}, {}]


TASK = f'users/{UID}/action_items/t1'
RETRIED = f'{ROW}/{CLAIMS}/t1'
# Written out here, so a field that leaves the shared list fails.
EDITS = [
    *('user_title', 'user_overview', 'user_corrections', 'has_transcript_corrections', 'transcript_correction_overlay'),
    *('manual_speaker_assignments', 'starred', 'folder_user_set', 'photos', 'has_photos', 'sync_relevance_user_kept'),
    *('v3_claims_transferred_to', 'user_action_items_revision', 'user_events_revision', 'updated_at'),
]
UNSTAMPED = ['calendar_event', 'capture_group_exclusions']
LATER = MARKED + timedelta(microseconds=1)
COPIED = tool.DATABASE_COPY_ENDED - timedelta(days=3)


# What an empty and a filled list of corrections look like once stored (``conversations._protect_json_value``).
EMPTY, FILLED = (zlib.compress(json.dumps(value).encode()) for value in ([], [{'original': 'a', 'corrected': 'b'}]))


@pytest.mark.parametrize(
    'docs, written, signs',
    [
        ({}, {ROW: LATER}, ['row_written']),
        ({ROW: {**SPOKEN, 'finished_at': LATER}}, {}, ['new_speech']),
        ({ROW: {**SPOKEN, 'created_at': LATER}}, {}, ['new_speech']),
        ({ROW: {'finished_at': SPOKEN['finished_at']}}, {}, ['new_speech']),
        ({ROW: {}}, {}, ['new_speech']),
        ({ROW: {**SPOKEN, 'structured': {'events': [{}, {'created': True}]}}}, {}, ['event_confirmed']),
        *[
            ({ROW: {**SPOKEN, 'structured': {'action_items': [{}, {name: value}]}}}, {}, ['task_changed'])
            for name in TASK_TIMES
            for value in (LATER, 'yesterday', 0)
        ],
        ({ROW: {**SPOKEN, 'visibility': 'shared'}}, {}, ['visibility']),
        *[({ROW: {**SPOKEN, name: 'set'}}, {}, [name]) for name in EDITS],
        (
            {ROW: {**SPOKEN, 'user_corrections': FILLED, 'user_corrections_compressed': True}},
            {},
            ['user_corrections'],
        ),
        ({ROW: {**SPOKEN, 'user_corrections': EMPTY}}, {}, ['user_corrections']),  # not readable without its flag
        ({TASK: {}}, {TASK: LATER}, ['task_changed']),
        ({TASK: {'created_at': MARKED - timedelta(days=1), 'updated_at': LATER}}, {}, ['task_changed']),
        *[({TASK: {'completed_at': value}}, {}, ['task_changed']) for value in (LATER, LATER.isoformat(), 0)],
        ({RETRIED: {'created_at': LATER}}, {}, ['reprocessed']),
        ({f'{ROW}/{CLAIMS}/t2': {'created_at': LATER}, RETRIED: {'created_at': MARKED}}, {}, ['reprocessed']),
        *[({RETRIED: odd}, {}, ['reprocessed']) for odd in ({}, {'created_at': None}, {'created_at': 'now'})],
        *[({ROW: {**SPOKEN, name: ['set']}}, {ROW: LATER}, ['row_written', name]) for name in UNSTAMPED],
        ({ROW: {**SPOKEN, 'starred': True, 'photos': ['p']}}, {}, ['photos', 'starred']),
    ],
)
def test_each_sign_of_use_needs_its_own_decision(world, capsys, docs, written, signs):
    world.store.docs.update(docs)
    world.store.written.update(written)
    others = sorted(tool.CLEARABLE - set(signs))
    world.targets({'cleared': others})
    world.run()
    assert counts(capsys) == [{'used_after_request': 1}, dict.fromkeys(signs, 1)]
    world.targets({'cleared': [*others, *signs[1:]]})
    world.run()
    assert counts(capsys) == [{'used_after_request': 1}, {signs[0]: 1}]
    world.targets({'cleared': signs})
    world.run()
    assert counts(capsys) == [{'ready': 1}, {}]


def test_an_empty_stored_list_of_corrections_is_no_sign(world, capsys):
    world.store.docs[ROW] = {**SPOKEN, 'user_corrections': EMPTY, 'user_corrections_compressed': True}
    world.run()
    assert states(capsys) == {'ready': 1}


def test_a_summary_before_the_request_and_empty_task_times_are_no_sign(world, capsys):
    world.store.docs.update(
        {
            RETRIED: {'created_at': MARKED, 'completed_at': LATER},
            TASK: {'created_at': MARKED, 'completed_at': None},
            ROW: {**SPOKEN, 'structured': {'action_items': [{'completed_at': None}]}},
        }
    )
    world.run()
    assert counts(capsys) == [{'ready': 1}, {}]


@pytest.mark.parametrize('name', UNSTAMPED)
def test_what_the_database_copy_left_without_a_date_needs_its_own_decision(world, capsys, name):
    marked = COPIED - timedelta(days=25)
    world.store.docs.update(
        {MARKER: {'deleted_at': marked}, ROW: {'created_at': marked, 'finished_at': marked, name: ['set']}}
    )
    # Only copied, or also written later: either way nobody can say when this field was set.
    for written, signs in ((COPIED, {name: 1}), (COPIED + timedelta(days=9), {name: 1, 'row_written': 1})):
        world.store.created[ROW], world.store.written[ROW] = COPIED, written
        world.targets({'marked_at': marked.isoformat()})
        world.run()
        assert counts(capsys) == [{'used_after_request': 1}, signs]
        world.targets({'marked_at': marked.isoformat(), 'cleared': sorted(tool.CLEARABLE - {name})})
        world.run()
        assert counts(capsys) == [{'used_after_request': 1}, {name: 1}]
        world.targets({'marked_at': marked.isoformat(), 'cleared': sorted(signs)})
        world.run()
        assert counts(capsys) == [{'ready': 1}, {}]
    # A row whose last write is older than the request had the field before it, also when both are from those days.
    world.store.written[ROW] = COPIED
    for marked in (COPIED + timedelta(hours=1), MARKED):
        world.store.docs[MARKER] = {'deleted_at': marked}
        world.targets({'marked_at': marked.isoformat()})
        world.run()
        assert counts(capsys) == [{'ready': 1}, {}]


def test_app_results_alone_do_not_stop_a_copied_conversation(world, capsys):
    marked = COPIED - timedelta(days=25)
    row = {'created_at': marked, 'finished_at': marked, 'apps_results': [{'app_id': 'a', 'content': 'c'}]}
    world.store.docs.update({MARKER: {'deleted_at': marked}, ROW: row})
    world.store.created[ROW] = world.store.written[ROW] = COPIED
    world.targets({'marked_at': marked.isoformat()})
    world.run()
    assert counts(capsys) == [{'ready': 1}, {}]
    # A run of an app leaves a claim, and an edit of its result sets ``updated_at``. The copy kept both times.
    world.store.docs.update({RETRIED: {'created_at': marked + timedelta(days=1)}, ROW: {**row, 'updated_at': marked}})
    world.run()
    assert counts(capsys) == [{'used_after_request': 1}, {'reprocessed': 1, 'updated_at': 1}]


@pytest.mark.parametrize('path', [ROW, TASK, RETRIED, 'inside', 'canonical', 'history'])
def test_a_write_after_the_review_cannot_be_cleared(world, capsys, path):
    late = REVIEWED + timedelta(microseconds=1)
    if path == 'inside':
        world.store.docs[ROW] = {**SPOKEN, 'structured': {'action_items': [{'completed_at': late}]}}
    elif path == 'canonical':
        world.canonical.append(item('m1', CID, changed=late))
    elif path == 'history':
        world.history.append(old('m1', CID, changed=late))
    elif path == RETRIED:
        world.store.docs[RETRIED] = {'created_at': late}
    else:
        world.store.docs.setdefault(TASK, {})
        world.store.written[path] = late
    world.targets({'cleared': sorted(tool.CLEARABLE)})
    world.run()
    assert states(capsys) == {'changed_since_review': 1}


def test_a_write_at_the_very_time_of_the_request_or_the_review_is_not_later(world, capsys):
    world.store.docs[ROW] = {**SPOKEN, 'calendar_event': {'id': 'event'}}
    world.store.written[ROW] = MARKED
    world.run()
    assert counts(capsys) == [{'ready': 1}, {}]
    world.store.written[ROW] = REVIEWED
    world.run()
    assert counts(capsys) == [{'used_after_request': 1}, {'calendar_event': 1, 'row_written': 1}]


def test_the_database_copy_is_not_a_change_but_a_write_after_it_is(world, capsys):
    marked = COPIED - timedelta(days=25)
    world.store.docs.update(
        {
            MARKER: {'deleted_at': marked},
            ROW: {'created_at': marked, 'finished_at': marked, 'visibility': 'private', 'starred': False},
            TASK: {},
        }
    )
    world.store.created.update({ROW: COPIED, TASK: COPIED})
    world.store.written.update({ROW: COPIED, TASK: COPIED})
    world.targets({'marked_at': marked.isoformat()})
    world.run()
    assert states(capsys) == {'ready': 1}
    world.store.written[ROW] = COPIED + timedelta(seconds=1)
    world.run()
    assert states(capsys) == {'used_after_request': 1}
    # One single write after the copy is a row that came back, not a copied one.
    world.store.created[ROW] = world.store.written[ROW] = tool.DATABASE_COPY_ENDED + timedelta(microseconds=1)
    world.run()
    assert states(capsys) == {'used_after_request': 1}


BEFORE = MARKED - timedelta(minutes=1)


def item(name, *sources, status=MemoryItemStatus.active, changed=BEFORE, asserted=False, review=None, named=False):
    evidence = [
        SimpleNamespace(source_id='segment' if named else source, conversation_id=source if named else None)
        for source in sources
    ]
    promotion = None if review is None else {'user_review': review}
    return SimpleNamespace(
        memory_id=name,
        status=status,
        evidence=evidence,
        updated_at=changed,
        user_asserted=asserted,
        promotion=promotion,
    )


def old(name, conversation, *sources, changed=BEFORE, **flags):
    """Every row of the older store says it was reviewed, also one that nobody looked at."""
    evidence = [SimpleNamespace(source_type=kind, source_id=source) for kind, source in sources]
    flags = {'reviewed': True, 'manually_added': False, 'edited': False, 'user_review': None, **flags}
    memory = SimpleNamespace(id=name, conversation_id=conversation, evidence=evidence, updated_at=changed, **flags)
    return SimpleNamespace(memory=memory)


@pytest.mark.parametrize(
    'canonical, history, count',
    [
        ([], [], 0),
        ([item('m1', CID)], [], 1),
        ([item('m1', CID, CID)], [old('m2', CID)], 2),
        ([item('m1', CID, named=True)], [], 1),
        ([item('m1', CID)], [old('m1', CID)], 1),
        ([item('m1', CID, 'another-conversation')], [], None),
        ([item('m1', CID, None)], [], None),
        ([item('m1', CID, 'another-conversation', status=MemoryItemStatus.tombstoned)], [], 0),
        ([item('m1', CID, 'another-conversation', status=MemoryItemStatus.superseded)], [], None),
        ([item('m1', CID, 'another-conversation', status=MemoryItemStatus.hidden)], [], None),
        ([item('m1', CID, status=MemoryItemStatus.superseded), item('m2', CID, status=MemoryItemStatus.hidden)], [], 2),
        ([], [old('m1', 'another-conversation', ('conversation', CID))], None),
        ([], [old('m1', CID, ('conversation', CID), ('manual', None))], None),
        ([], [old('m1', CID, ('import', CID))], None),
        ([], [old('m1', 'another-conversation', ('conversation', 'another-conversation'))], 0),
        ([], [old('m1', None, ('import', CID))], 0),
        ([item('m1', CID)], [old('m1', CID, ('conversation', 'another-conversation'))], None),
        ([item('m1', CID, 'another-conversation')], [old('m1', CID)], None),
    ],
)
def test_a_memory_with_other_sources_keeps_the_conversation(world, capsys, canonical, history, count):
    world.canonical += canonical
    world.history += history
    world.targets({'cleared': sorted(tool.CLEARABLE)})
    assert world.run() == 0
    out = capsys.readouterr().out
    assert f'memories_of_ready={count or 0}\n' in out
    assert ('states={"shared_memories": 1}' if count is None else 'states={"ready": 1}') in out
    assert world.run('--execute', '--confirm', out.split('digest=')[1].split()[0]) == (1 if count is None else 0)
    assert len(world.accepted) == (0 if count is None else 1)


@pytest.mark.parametrize(
    'store, change, sign',
    [
        ('canonical', item('m1', CID, changed=LATER), 'memory_changed'),
        ('canonical', item('m1', CID, changed=LATER, asserted=True), 'memory_by_person'),
        ('canonical', item('m1', CID, changed=LATER, review=True), 'memory_by_person'),
        ('canonical', item('m1', CID, changed=LATER, review=False), 'memory_by_person'),
        ('canonical', item('m1', CID, changed=MARKED, asserted=True), None),
        ('history', old('m1', CID, changed=LATER), 'memory_changed'),
        ('history', old('m1', CID, changed=LATER.replace(tzinfo=None)), 'memory_changed'),
        ('history', old('m1', CID, changed=LATER, edited=True), 'memory_by_person'),
        ('history', old('m1', CID, changed=LATER, manually_added=True), 'memory_by_person'),
        ('history', old('m1', CID, changed=LATER, user_review=True), 'memory_by_person'),
        ('history', old('m1', CID, changed=MARKED, edited=True, user_review=True), None),
    ],
)
def test_a_memory_changed_after_the_request_is_a_sign_of_use(world, capsys, store, change, sign):
    getattr(world, store).append(change)
    world.run()
    assert counts(capsys) == ([{'used_after_request': 1}, {sign: 1}] if sign else [{'ready': 1}, {}])
    world.targets({'cleared': [sign or 'excluded']})
    world.run()
    assert counts(capsys) == [{'ready': 1}, {}]


def test_signs_are_counted_per_conversation_and_memories_only_for_ready_ones(world, capsys):
    world.store.docs.update(
        {
            ROW: {**SPOKEN, 'starred': True, 'visibility': 'shared'},
            f'users/{OTHER}/conversations/{CID}': {**SPOKEN, 'starred': True},
            f'users/{OTHER}/deleted_conversations/{CID}': {'deleted_at': MARKED},
        }
    )
    world.canonical += [item('m1', CID), item('m2', CID)]
    world.write('exclusions.csv', NOBODY)
    world.write('protected.json', NOBODY)
    world.targets({}, {'uid': OTHER})
    world.run()
    out = capsys.readouterr().out
    assert 'signs={"starred": 2, "visibility": 1}\nmemories_of_ready=0\n' in out and 'people=2\n' in out
    assert UID not in out and CID not in out
    world.targets({}, {'uid': OTHER, 'cleared': ['starred']})
    world.run()
    out = capsys.readouterr().out
    assert 'states={"ready": 1, "used_after_request": 1}\n' in out and 'memories_of_ready=2\n' in out


@pytest.mark.parametrize('stop', ['protected', 'excluded', 'held', 'erased', 'has_merged_sources'])
def test_the_memories_of_a_stopped_conversation_are_not_read(world, monkeypatch, capsys, stop):
    monkeypatch.setattr(tool, 'live_history', never)
    monkeypatch.setattr(READ_CANONICAL, never)
    if stop in ('protected', 'excluded'):
        world.write({'protected': 'protected.json', 'excluded': 'exclusions.csv'}[stop], UID)
    elif stop == 'held':
        world.held.add(UID)
    else:
        world.store.docs[ROW] = None if stop == 'erased' else {**SPOKEN, 'sync_merged_from': ['donor']}
    assert world.run() == 0
    assert states(capsys) == {stop: 1}


def two_ready(world):
    world.store.docs.update({path.replace(CID, SECOND): world.store.docs[path] for path in (ROW, MARKER)})
    world.targets({}, {'conversation_id': SECOND})


def test_a_person_with_several_conversations_is_read_once_per_check(world, monkeypatch):
    reads = []
    monkeypatch.setattr(tool, 'live_history', lambda client, uid: reads.append(uid) or [])
    two_ready(world)
    assert world.run() == 0
    assert reads == [UID]


@pytest.mark.parametrize(
    'late, became',
    [
        (old('m1', CID, ('conversation', 'another-conversation')), 'shared_memories'),
        (old('m1', CID, edited=True, changed=LATER), 'used_after_request'),
    ],
)
def test_a_memory_that_changes_after_the_check_stops_the_run(world, monkeypatch, capsys, late, became):
    world.run()
    confirm = digest(capsys)
    reads = iter([[], [late]])
    monkeypatch.setattr(tool, 'live_history', lambda client, uid: next(reads))
    assert world.run('--execute', '--confirm', confirm) == 2
    assert world.accepted == [] and f'became {became}' in capsys.readouterr().err


@pytest.mark.parametrize('path, sign', [(TASK, 'task_changed'), (RETRIED, 'reprocessed')])
def test_what_arrives_during_the_slow_memory_read_is_still_seen(world, monkeypatch, capsys, path, sign):
    def slow(client, uid):
        world.store.docs[path] = {'created_at': LATER}
        return []

    monkeypatch.setattr(tool, 'live_history', slow)
    world.run()
    assert counts(capsys) == [{'used_after_request': 1}, {sign: 1}]


def test_a_reader_that_logs_ids_stays_silent_and_logging_comes_back(world, monkeypatch, caplog):
    def noisy(client, uid):
        logging.getLogger('utils.memory').warning('skipping uid=%s', uid)
        return []

    noisy(None, UID)
    assert len(caplog.records) == 1
    monkeypatch.setattr(tool, 'live_history', noisy)
    assert world.run() == 0
    assert len(caplog.records) == 1
    noisy(None, UID)
    assert len(caplog.records) == 2


def test_too_many_tasks_hold_back_only_that_conversation(world, monkeypatch, capsys):
    monkeypatch.setattr(tool, 'TASK_LIMIT', 1)
    world.store.docs.update(
        {
            TASK: {},
            f'users/{OTHER}/conversations/{CID}': SPOKEN,
            f'users/{OTHER}/deleted_conversations/{CID}': {'deleted_at': MARKED},
        }
    )
    world.write('exclusions.csv', NOBODY)
    world.write('protected.json', NOBODY)
    world.targets({'cleared': sorted(tool.CLEARABLE)}, {'uid': OTHER})
    assert world.run() == 0
    assert states(capsys) == {'too_many_tasks': 1, 'ready': 1}


@pytest.mark.parametrize('form', ['uid_{}', '{}_dispute', 'dispute-{}', '{}-2026', '"{}"', '{}'])
def test_an_account_is_listed_whatever_surrounds_its_id(world, capsys, form):
    world.write('exclusions.csv', form.format(UID))
    world.run()
    assert states(capsys) == {'excluded': 1}
    world.write('protected.json', form.format(UID))
    world.run()
    assert states(capsys) == {'protected': 1}


def test_exclusion_can_be_cleared_and_protection_cannot(world, capsys):
    world.write('exclusions.csv', f'{UID}\n{UID}\n')  # two rows, one account
    world.run()
    assert states(capsys) == {'excluded': 1}
    world.targets({'cleared': ['excluded']})
    world.run()
    assert states(capsys) == {'ready': 1}
    world.store.docs[ROW] = {**SPOKEN, 'starred': True}
    world.run()
    assert states(capsys) == {'used_after_request': 1}
    world.store.docs[ROW] = SPOKEN
    world.write('protected.json', json.dumps([UID]))
    world.run()
    assert states(capsys) == {'protected': 1}
    for cleared in (['protected'], {'excluded': False}, 'excluded'):
        world.targets({'cleared': cleared})
        assert world.run() == 2


def test_hold_and_unproven_mode_are_not_ready(world, capsys):
    world.targets({'mode': 'unknown'})
    world.run()
    assert states(capsys) == {'unknown_mode': 1}
    world.held.add(UID)
    world.run()
    assert states(capsys) == {'held': 1}


def test_execute_needs_the_digest_of_the_same_inputs_and_runtime(world, capsys, monkeypatch):
    world.run()
    confirmed = digest(capsys)
    assert world.run('--execute') == 2
    world.targets({'cleared': ['excluded']})
    assert world.run('--execute', '--confirm', confirmed) == 2
    world.targets()
    for name, other in (('exclusions.csv', NOBODY), ('protected.json', NOBODY), ('cleared.txt', f'{UID}\n{NOBODY}')):
        right = (world.folder / name).read_text()
        world.write(name, other)
        assert world.run('--execute', '--confirm', confirmed) == 2
        assert 'not the digest' in capsys.readouterr().err
        world.write(name, right)
    with monkeypatch.context() as patch:
        patch.setenv('PINECONE_INDEX_NAME', 'another-index')
        assert world.run('--execute', '--confirm', confirmed) == 2
    assert world.accepted == []
    assert world.run('--execute', '--confirm', confirmed) == 0
    assert world.accepted == [(UID, CID, True, (MARKED - timedelta(days=1), MARKED))]


def test_execute_refuses_a_check_that_found_something_else(world, capsys):
    two_ready(world)
    world.run()
    confirmed = digest(capsys)
    world.store.docs[ROW.replace(CID, SECOND)] = {**SPOKEN, 'starred': True}
    assert world.run('--execute', '--confirm', confirmed) == 2
    assert 'not the digest' in capsys.readouterr().err and world.accepted == []


@pytest.mark.parametrize('change', ['exclusions.csv', 'protected.json', 'cleared.txt', 'stale'])
def test_the_account_lists_are_read_again_before_each_erasure(world, capsys, monkeypatch, change):
    two_ready(world)
    pauses = []

    def meanwhile(seconds):
        pauses.append(seconds)
        if change == 'stale':
            yesterday = (datetime.now(timezone.utc) - timedelta(hours=25)).timestamp()
            os.utime(world.folder / 'exclusions.csv', (yesterday, yesterday))
        else:
            world.write(change, f'{NOBODY}\n{OTHER}\n' if change == 'cleared.txt' else UID)

    monkeypatch.setattr(tool.time, 'sleep', meanwhile)
    world.run()
    assert world.run('--execute', '--limit', '2', '--pause', '7', '--confirm', digest(capsys)) == 2
    printed = capsys.readouterr()
    assert 'accepted=1\n' in printed.out
    assert ('older than 24 hours' if change == 'stale' else 'changed after the check') in printed.err
    assert pauses == [7] and [entry[1] for entry in world.accepted] == [CID]


def test_holds_in_another_database_are_refused(world, capsys, monkeypatch):
    other = SimpleNamespace(project='demo-redrive', _database='other')
    monkeypatch.setattr('database.account_deletion_marker.account_deletion_firestore_client', lambda: other)
    assert world.run() == 2
    assert 'different databases' in capsys.readouterr().err


def test_an_unreadable_hold_stops_the_run(world, capsys, monkeypatch):
    def down(uid):
        raise LegalHoldAuthorityUnavailable('down')

    monkeypatch.setattr('database.legal_holds.assert_account_deletion_permitted', down)
    assert world.run() == 2
    assert capsys.readouterr().err == 'failed: LegalHoldAuthorityUnavailable\n'


def test_execute_accepts_one_by_default_and_skips_the_rest(world, capsys):
    held = 'synthetic-owner-000000000003'
    world.store.docs.update(
        {
            f'users/{held}/conversations/{CID}': {'sync_merged_into': 'survivor'},
            f'users/{OTHER}/conversations/{CID}': SPOKEN,
            f'users/{OTHER}/deleted_conversations/{CID}': {'deleted_at': MARKED},
        }
    )
    world.write('exclusions.csv', held)
    world.write('protected.json', held)
    world.targets({'uid': held}, {}, {'uid': OTHER})
    world.run()
    confirmed = digest(capsys)
    assert world.run('--execute', '--confirm', confirmed) == 0
    assert [entry[0] for entry in world.accepted] == [UID]
    assert 'accepted=1\n' in capsys.readouterr().out


def test_execute_with_nothing_ready_is_not_a_success(world, capsys):
    world.held.add(UID)
    world.run()
    assert world.run('--execute', '--confirm', digest(capsys)) == 1
    assert 'accepted=0\n' in capsys.readouterr().out


def test_execute_stops_when_a_conversation_changes_after_the_check(world, capsys, monkeypatch):
    world.run()
    confirmed = digest(capsys)
    monkeypatch.setattr('utils.conversations.deletion_batch_purge.accepts_conversation_deletes', lambda: use(world))
    assert world.run('--execute', '--confirm', confirmed) == 2
    printed = capsys.readouterr()
    assert 'became used_after_request' in printed.err and 'accepted=0\n' in printed.out
    assert world.accepted == []


def use(world):
    world.store.docs[ROW] = {**SPOKEN, 'starred': True}
    return True


def test_execute_stops_at_the_first_failure_without_its_text(world, capsys, monkeypatch):
    def fail(uid, cid, **_):
        raise RuntimeError(f'{uid} {cid}')

    monkeypatch.setattr('database.conversation_tombstones.accept_deletion', fail)
    world.run()
    confirmed = digest(capsys)
    assert world.run('--execute', '--confirm', confirmed) == 2
    printed = capsys.readouterr()
    assert printed.err == 'failed: RuntimeError\n' and 'accepted=0 last=unknown' in printed.out
    assert UID not in printed.out + printed.err and CID not in printed.out + printed.err


@pytest.mark.parametrize(
    'error, text', [(ConnectionError(ROW), 'failed: ConnectionError'), (KeyboardInterrupt(ROW), 'interrupted')]
)
def test_a_stopped_read_prints_no_id(world, capsys, monkeypatch, error, text):
    def fail(*args):
        raise error

    monkeypatch.setattr(tool, 'state', fail)
    assert world.run() == 2
    printed = capsys.readouterr().err
    assert printed.startswith(text) and UID not in printed


def test_wrong_arguments_are_not_repeated(world, capsys):
    for extra in (
        ['--uid', UID],
        ['--limit', UID],
        ['--limit', '-1'],
        ['--limit', '0'],
        ['--pause', '-1'],
        ['--pause', 'nan'],
        ['--exclusion-ids', '0'],
        ['--protected-ids', '0'],
        ['--protected-ids', UID],
        ['--cleared-account-ids', '0'],
        ['--cleared-account-ids', UID],
    ):
        with pytest.raises(SystemExit) as stopped:
            world.run(*extra)
        assert stopped.value.code == 2 and UID not in capsys.readouterr().err


def test_execute_refuses_a_runtime_that_cannot_dispatch(world, capsys, monkeypatch):
    monkeypatch.setattr('utils.conversations.deletion_batch_purge.accepts_conversation_deletes', lambda: False)
    world.run()
    confirmed = digest(capsys)
    assert world.run('--execute', '--confirm', confirmed) == 2
    assert world.accepted == []


@pytest.mark.parametrize('name', ['exclusions.csv', 'protected.json'])
def test_a_list_must_name_the_expected_number_of_accounts(world, capsys, name):
    count = {'exclusions.csv': 'exclusion_ids', 'protected.json': 'protected_ids'}[name]
    ids = [f'synthetic-owner-{number:012}' for number in range(3)]
    rows = 'an_account_identifier,why\n' + ''.join(f'{uid},dispute\n' for uid in ids)
    world.write(name, rows)
    assert world.run(**{count: 4}) == 0  # its header is as long as an id, so it counts too
    assert f'{count}=4' in capsys.readouterr().out
    hashed = [hashlib.new(kind, uid.encode()) for kind in ('md5', 'sha1', 'sha256') for uid in ids]
    packed = [base64.urlsafe_b64encode(one.digest()).decode() for one in hashed[-3:]]
    for text, expected in (
        (rows, 3),
        (rows, 5),
        ('an_account_identifier,why\n', 3),
        (json.dumps([one.hexdigest() for one in hashed]), 9),
        (json.dumps(packed), 3),
        ('uid,why\nshort-id,dispute\n', 1),
    ):
        world.write(name, text)
        assert world.run(**{count: expected}) == 2
        printed = capsys.readouterr()
        assert 'expected number' in printed.err and printed.out == ''


@pytest.mark.parametrize('missing', ['--targets', '--exclusions', '--exclusion-ids', '--protected', '--protected-ids'])
def test_every_input_is_required(world, capsys, missing):
    given = {'--targets': 'targets.json', '--exclusions': 'exclusions.csv', '--protected': 'protected.json'}
    given = {name: str(world.folder / file) for name, file in given.items()}
    given |= {'--exclusion-ids': '1', '--protected-ids': '1'}
    assert tool.main([part for pair in given.items() for part in pair]) == 0
    del given[missing]
    with pytest.raises(SystemExit) as stopped:
        tool.main([part for pair in given.items() for part in pair])
    assert stopped.value.code == 2


def never(*args, **kwargs):
    raise AssertionError('read')


def test_execute_needs_the_cleared_accounts_and_a_check_does_not(world, capsys, monkeypatch):
    assert world.run(cleared_ids=None) == 0
    out = capsys.readouterr().out
    assert 'cleared_account_ids=not given\n' in out and 'states={"ready": 1}\n' in out
    confirm = ('--execute', '--confirm', out.split('digest=')[1].split()[0])
    assert world.run(*confirm) == 2  # that check did not see the file
    assert 'not the digest' in capsys.readouterr().err
    monkeypatch.setattr(tool, 'runtime_client', never)
    assert world.run(*confirm, cleared_ids=None) == 2
    needs = 'refused: --execute needs --cleared-accounts and --cleared-account-ids\n'
    assert capsys.readouterr() == ('', needs)
    for half in (['--cleared-accounts', str(world.folder / 'cleared.txt')], ['--cleared-account-ids', '2']):
        with pytest.raises(SystemExit) as stopped:
            world.run(*half, cleared_ids=None)
        assert stopped.value.code == 2
    assert world.accepted == []


def test_a_word_is_an_account_id_by_its_length_and_letters():
    letters = 'synthetic-Owner_0000000000000000000000000000'
    assert [size for size in range(len(letters)) if tool.is_account_id(letters[:size])] == list(range(20, 43))
    digest = hashlib.md5(b'synthetic').hexdigest()
    assert not any(map(tool.is_account_id, (digest, digest.upper(), '1' * 28)))


def test_only_a_cleared_account_is_erased(world, capsys):
    world.store.docs.update(
        {
            f'users/{OTHER}/conversations/{CID}': SPOKEN,
            f'users/{OTHER}/deleted_conversations/{CID}': {'deleted_at': MARKED},
        }
    )
    for name in ('exclusions.csv', 'protected.json'):
        world.write(name, NOBODY)
    world.canonical += [item('m1', CID), item('m2', CID)]
    world.targets({'cleared': sorted(tool.CLEARABLE)}, {'uid': OTHER})
    world.write('cleared.txt', f'{UID}-2026\n{UID[:-1]}\n{OTHER}')  # a longer or a shorter id is another account
    world.run(cleared_ids=3)
    out = capsys.readouterr().out
    assert 'cleared_account_ids=3\n' in out and 'memories_of_ready=2\n' in out
    assert 'states={"account_not_cleared": 1, "ready": 1}\nsigns={}\n' in out
    execute = ('--execute', '--limit', '5', '--confirm', out.split('digest=')[1].split()[0])
    assert world.run(*execute, cleared_ids=3) == 0
    assert [entry[0] for entry in world.accepted] == [OTHER]
    printed = capsys.readouterr()
    assert not any(uid in out + printed.out + printed.err for uid in (UID, OTHER))

    world.write('cleared.txt', NOBODY)
    world.run(cleared_ids=1)
    assert world.run(*execute[:-1], digest(capsys), cleared_ids=1) == 1
    assert states(capsys) == {'account_not_cleared': 2} and len(world.accepted) == 1
    # It counts only what nothing else stops, and a target cannot clear it.
    world.store.docs[ROW] = {**SPOKEN, 'starred': True}
    world.targets()
    world.run(cleared_ids=1)
    assert states(capsys) == {'used_after_request': 1}
    world.targets({'cleared': ['account_not_cleared']})
    assert world.run(cleared_ids=1) == 2


ONLY_IDS, WRONG_COUNT = 'one account id per line and nothing else', 'expected number'


@pytest.mark.parametrize(
    'text, mode, ids, error',
    [
        (None, None, 2, 'must exist'),
        ('', 0o600, 1, WRONG_COUNT),
        (f'{UID}\n{OTHER}\n', 0o000, 2, 'failed: PermissionError'),
        *[(f'{UID}\n{OTHER}\n', mode, 2, 'readable by their owner only') for mode in (0o644, 0o640, 0o604)],
        *[(f'{UID}\n{OTHER}\n', 0o600, ids, WRONG_COUNT) for ids in (1, 3)],
        (f'{UID}\n{UID}\n', 0o600, 2, WRONG_COUNT),
        (f'uid\n{UID}\n', 0o600, 1, ONLY_IDS),
        (f'{UID}\n\n', 0o600, 1, ONLY_IDS),
        (f'{UID},{OTHER}\n', 0o600, 2, ONLY_IDS),
        (f'{UID}\n{OTHER} not yet\n', 0o600, 2, ONLY_IDS),
        (f'{UID}\n{hashlib.md5(OTHER.encode()).hexdigest()}\n', 0o600, 1, ONLY_IDS),
    ],
)
def test_a_bad_file_of_cleared_accounts_stops_every_run(world, capsys, monkeypatch, text, mode, ids, error):
    if mode == 0 and os.geteuid() == 0:
        pytest.skip('root reads every file')
    world.run()
    confirmed = digest(capsys)
    monkeypatch.setattr(tool, 'runtime_client', never)
    path = world.folder / 'cleared.txt'
    path.unlink()
    if text is not None:
        world.write('cleared.txt', text, mode)
    for extra in ((), ('--execute', '--confirm', confirmed)):
        assert world.run(*extra, cleared_ids=ids) == 2
        printed = capsys.readouterr()
        assert printed.out == '' and error in printed.err and UID not in printed.err
    assert world.accepted == []


def test_unsafe_input_files_are_refused(world):
    os.chmod(world.folder / 'targets.json', 0o644)
    assert world.run() == 2
    world.targets()
    world.write('protected.json', '{}')
    assert world.run() == 2
    world.write('protected.json', OTHER)
    for hours in (-25, 1):
        moment = (datetime.now(timezone.utc) + timedelta(hours=hours)).timestamp()
        os.utime(world.folder / 'exclusions.csv', (moment, moment))
        assert world.run() == 2
    world.write('exclusions.csv', OTHER)
    for name in ('protected.json', 'cleared.txt'):  # these lists have no age limit
        os.utime(world.folder / name, (0, 0))
    for bad in (
        *({'note': 'x'}, {'uid': ''}, {'conversation_id': ''}, {'cleared': ['used_after_request']}),
        *({'marked_at': '2026-12-20T12:00:00'}, {'reviewed_at': '2026-12-22T12:00:00'}),
    ):
        world.targets(bad)
        assert world.run() == 2
    world.targets({}, {})
    assert world.run() == 2
    world.targets({'reviewed_at': (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()})
    assert world.run() == 2
    world.targets()
    assert world.run() == 0
