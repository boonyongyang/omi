"""The redrive tool accepts only reviewed, unchanged, permitted conversations, and never prints an id."""

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from database.conversation_batch_purge_jobs import erasure_job_id
from database.legal_holds import LegalHoldActive, LegalHoldAuthorityUnavailable
from models.product_memory import MemoryItemStatus
from scripts import redrive_failed_conversation_deletes as tool

UID, CID = 'synthetic-owner-000000000001', 'synthetic-conversation-1'
OTHER = 'synthetic-owner-000000000002'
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
            create_time=self.store.created.get(self.path, before),
        )

    def where(self, *, filter):
        assert (filter.field_path, filter.op_string, filter.value) == ('conversation_id', '==', CID)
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
        'utils.memory.product_memory_read_service.fetch_authoritative_product_memory_items_for_source',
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
    return json.loads('{' + capsys.readouterr().out.split('{', 1)[1].split('}')[0] + '}')


def test_check_is_read_only_and_prints_no_id(world, capsys):
    assert world.run() == 0
    out = capsys.readouterr().out
    assert '{"ready": 1}' in out and 'people=1' in out
    assert UID not in out and CID not in out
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
    assert world.run() == 0
    assert states(capsys) == {expected: 1}


TASK = f'users/{UID}/action_items/t1'
# Written out here, so a field that leaves the shared list fails.
EDITS = [
    *('user_title', 'user_overview', 'user_corrections', 'has_transcript_corrections', 'transcript_correction_overlay'),
    *('manual_speaker_assignments', 'starred', 'folder_user_set', 'photos', 'has_photos', 'sync_relevance_user_kept'),
    *('v3_claims_transferred_to', 'user_action_items_revision', 'user_events_revision', 'updated_at'),
]
LATER = MARKED + timedelta(microseconds=1)
COPIED = tool.DATABASE_COPY_ENDED - timedelta(days=3)


@pytest.mark.parametrize(
    'docs, written',
    [
        ({}, {ROW: LATER}),
        ({ROW: {**SPOKEN, 'finished_at': LATER}}, {}),
        ({ROW: {**SPOKEN, 'created_at': LATER}}, {}),
        ({ROW: {'finished_at': SPOKEN['finished_at']}}, {}),
        ({ROW: {}}, {}),
        ({ROW: {**SPOKEN, 'structured': {'events': [{'created': False}, {'created': True}]}}}, {}),
        *[({ROW: {**SPOKEN, 'structured': {'action_items': [{}, {name: LATER}]}}}, {}) for name in TASK_TIMES],
        ({ROW: {**SPOKEN, 'visibility': 'shared'}}, {}),
        *[({ROW: {**SPOKEN, name: 'set'}}, {}) for name in EDITS],
        ({TASK: {}}, {TASK: LATER}),
        ({TASK: {'created_at': MARKED - timedelta(days=1), 'updated_at': LATER}}, {}),
        ({TASK: {'completed_at': LATER}}, {}),
    ],
)
def test_any_sign_of_use_needs_a_decision_for_that_conversation(world, capsys, docs, written):
    world.store.docs.update(docs)
    world.store.written.update(written)
    world.run()
    assert states(capsys) == {'used_after_request': 1}
    world.targets({'cleared': ['used_after_request']})
    world.run()
    assert states(capsys) == {'ready': 1}


@pytest.mark.parametrize('path', [ROW, TASK])
def test_a_write_after_the_review_cannot_be_cleared(world, capsys, path):
    world.store.docs.setdefault(TASK, {})
    world.store.written[path] = REVIEWED + timedelta(microseconds=1)
    world.targets({'cleared': ['used_after_request']})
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


def item(name, *sources, status=MemoryItemStatus.active):
    evidence = [SimpleNamespace(source_id=source, conversation_id=None) for source in sources]
    return SimpleNamespace(memory_id=name, status=status, evidence=evidence)


def old(name, conversation, *sources):
    evidence = [SimpleNamespace(source_type=kind, source_id=source) for kind, source in sources]
    return SimpleNamespace(memory=SimpleNamespace(id=name, conversation_id=conversation, evidence=evidence))


@pytest.mark.parametrize(
    'canonical, history, only, shared',
    [
        ([], [], 0, 0),
        ([item('m1', CID)], [], 1, 0),
        ([item('m1', CID, CID)], [old('m2', CID)], 2, 0),
        ([item('m1', CID, 'another-conversation')], [], 0, 1),
        ([item('m1', CID, None)], [], 0, 1),
        ([item('m1', CID, 'another-conversation', status=MemoryItemStatus.tombstoned)], [], 0, 0),
        ([], [old('m1', 'another-conversation', ('conversation', CID))], 0, 1),
        ([], [old('m1', CID, ('conversation', CID), ('manual', None))], 0, 1),
        ([], [old('m1', 'another-conversation', ('conversation', 'another-conversation'))], 0, 0),
        ([item('m1', CID)], [old('m1', CID, ('conversation', 'another-conversation'))], 0, 1),
    ],
)
def test_a_memory_with_other_sources_keeps_the_conversation(world, capsys, canonical, history, only, shared):
    world.canonical += canonical
    world.history += history
    world.targets({'cleared': sorted(tool.CLEARABLE)})
    assert world.run() == 0
    out = capsys.readouterr().out
    assert f'memories_only_here={only} memories_with_other_sources={shared} in={min(shared, 1)}' in out
    assert ('"shared_memories": 1' in out) is bool(shared) and ('"ready": 1' in out) is not bool(shared)
    assert world.run('--execute', '--confirm', out.split('digest=')[1].split()[0]) == (1 if shared else 0)
    assert len(world.accepted) == (0 if shared else 1)


def test_a_source_added_after_the_check_stops_the_run(world, monkeypatch, capsys):
    world.run()
    confirm = digest(capsys)
    reads = iter([[], [old('m1', CID, ('conversation', 'another-conversation'))]])
    monkeypatch.setattr(tool, 'live_history', lambda client, uid: next(reads))
    assert world.run('--execute', '--confirm', confirm) == 2
    assert world.accepted == [] and 'shared_memories' in capsys.readouterr().err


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
    world.write('exclusions.csv', 'synthetic-owner-000000000009')
    world.write('protected.json', 'synthetic-owner-000000000009')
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
    for bad in ({'note': 'x'}, {'marked_at': '2026-12-20T12:00:00'}, {'reviewed_at': '2026-12-22T12:00:00'}):
        world.targets(bad)
        assert world.run() == 2
    world.targets({}, {})
    assert world.run() == 2
    world.targets({'reviewed_at': (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()})
    assert world.run() == 2
    world.targets()
    assert world.run() == 0
