"""The redrive tool accepts only reviewed, unchanged, permitted conversations, and never prints an id."""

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
MARKER, ROW = f'users/{UID}/deleted_conversations/{CID}', f'users/{UID}/conversations/{CID}'
JOB = f'conversation_erasure_jobs/{erasure_job_id(UID, CID)}'


class FakeStore:
    project, _database = 'demo-redrive', '(default)'

    def __init__(self, docs):
        self.docs, self.written, self.created = docs, {}, {}

    def collection(self, name):
        return FakeRef(self, name)


class FakeRef:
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
        assert (filter.field_path, filter.op_string) == ('conversation_id', '==')
        assert filter.value in (CID, SECOND)
        return self

    def select(self, fields):
        self.fields = fields
        return self

    def limit(self, count):
        self.count = count
        return self

    def stream(self):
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

    def run(*extra):
        lists = ['--exclusions', str(tmp_path / 'exclusions.csv'), '--protected', str(tmp_path / 'protected.json')]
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


TASK = f'users/{UID}/action_items/t1'
# Written out here, so a field that leaves the shared list fails.
EDITS = [
    *('user_title', 'user_overview', 'user_corrections', 'has_transcript_corrections', 'transcript_correction_overlay'),
    *('manual_speaker_assignments', 'starred', 'folder_user_set', 'photos', 'has_photos', 'sync_relevance_user_kept'),
    *('v3_claims_transferred_to', 'user_action_items_revision', 'user_events_revision', 'updated_at'),
]
UNSTAMPED = ['calendar_event', 'apps_results', 'capture_group_exclusions']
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
            ({ROW: {**SPOKEN, 'structured': {'action_items': [{}, {name: LATER}]}}}, {}, ['task_changed'])
            for name in TASK_TIMES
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
        ({TASK: {'completed_at': LATER}}, {}, ['task_changed']),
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


@pytest.mark.parametrize('name', UNSTAMPED)
def test_what_the_database_copy_left_without_a_date_is_never_ready(world, capsys, name):
    marked = COPIED - timedelta(days=25)
    world.store.docs.update(
        {MARKER: {'deleted_at': marked}, ROW: {'created_at': marked, 'finished_at': marked, name: ['set']}}
    )
    world.targets({'marked_at': marked.isoformat(), 'cleared': sorted(tool.CLEARABLE)})
    # Only copied, or also written later: either way nobody can say when this field was set.
    for written in (COPIED, COPIED + timedelta(days=9)):
        world.store.created[ROW], world.store.written[ROW] = COPIED, written
        world.run()
        assert counts(capsys) == [{'unknown_edits': 1}, {name: 1}]
    # A row whose last write is older than the request had the field before it, also when both are from those days.
    world.store.written[ROW] = COPIED
    for marked in (COPIED + timedelta(hours=1), MARKED):
        world.store.docs[MARKER] = {'deleted_at': marked}
        world.targets({'marked_at': marked.isoformat()})
        world.run()
        assert counts(capsys) == [{'ready': 1}, {}]


@pytest.mark.parametrize('path', [ROW, TASK, 'inside', 'canonical', 'history'])
def test_a_write_after_the_review_cannot_be_cleared(world, capsys, path):
    late = REVIEWED + timedelta(microseconds=1)
    if path == 'inside':
        world.store.docs[ROW] = {**SPOKEN, 'structured': {'action_items': [{'completed_at': late}]}}
    elif path == 'canonical':
        world.canonical.append(item('m1', CID, changed=late))
    elif path == 'history':
        world.history.append(old('m1', CID, changed=late))
    else:
        world.store.docs.setdefault(TASK, {})
        world.store.written[path] = late
    world.targets({'cleared': sorted(tool.CLEARABLE)})
    world.run()
    assert states(capsys) == {'changed_since_review': 1}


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
    def never(*args, **kwargs):
        raise AssertionError('read')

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
    world.write('exclusions.csv', f'{UID}\n{OTHER}\n')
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
    for name in ('exclusions.csv', 'protected.json'):
        right = (world.folder / name).read_text()
        world.write(name, right + '\nanother-account-0000001')
        assert world.run('--execute', '--confirm', confirmed) == 2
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


@pytest.mark.parametrize('change', ['exclusions.csv', 'protected.json', 'stale'])
def test_the_account_lists_are_read_again_before_each_erasure(world, capsys, monkeypatch, change):
    two_ready(world)
    pauses = []

    def meanwhile(seconds):
        pauses.append(seconds)
        if change == 'stale':
            yesterday = (datetime.now(timezone.utc) - timedelta(hours=25)).timestamp()
            os.utime(world.folder / 'exclusions.csv', (yesterday, yesterday))
        else:
            world.write(change, f'{OTHER} {UID}')

    monkeypatch.setattr(tool.time, 'sleep', meanwhile)
    world.run()
    assert world.run('--execute', '--limit', '2', '--pause', '7', '--confirm', digest(capsys)) == 2
    printed = capsys.readouterr()
    assert 'accepted=1\n' in printed.out and 'list' in printed.err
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
    os.utime(world.folder / 'protected.json', (0, 0))  # this list has no age limit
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
