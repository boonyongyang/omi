"""A delete that really failed half-way is finished by the redrive tool and the regular runner, and nothing else is.

Real route, account gate, transactions, legal hold and runner on the Firestore emulator. Run as
``test_conversation_batch_purge_emulator.py`` says.
"""

from datetime import datetime, timezone
import json

from fastapi.testclient import TestClient
import pytest

from database import conversation_batch_purge_jobs as jobs
from database import conversation_tombstones
from database.legal_holds import place_legal_hold
from models.memory_evidence import MemoryEvidence
from models.product_memory import MemoryItem
from scripts import redrive_failed_conversation_deletes as tool
from tests.integration.test_conversation_batch_purge_emulator import (  # noqa: F401  (pytest fixtures)
    _conversation,
    _drain_erasures,
    plane,
    route,
)
from utils.memory.memory_service import MemoryService

pytestmark = pytest.mark.integration
NEIGHBOUR = 'synthetic-other-owner-0001'


@pytest.fixture
def check(plane, tmp_path, capsys):  # noqa: F811
    def write(name, text):
        path = tmp_path / name
        path.write_text(text)
        path.chmod(0o600)
        return str(path)

    reviewed = {}

    def run(cids, *extra):
        reviewed_at = reviewed.setdefault(tuple(cids), datetime.now(timezone.utc).isoformat())
        user = plane.client.collection('users').document(plane.uid)
        targets = [
            {
                'uid': plane.uid,
                'conversation_id': cid,
                'marked_at': user.collection('deleted_conversations').document(cid).get().get('deleted_at').isoformat(),
                'reviewed_at': reviewed_at,
                'mode': 'cascade',
                'cleared': [],
            }
            for cid in cids
        ]
        lists = ['--exclusions', write('exclusions', NEIGHBOUR), '--protected', write('protected', NEIGHBOUR)]
        code = tool.main(['--targets', write('targets', json.dumps(targets)), *lists, *extra])
        out = capsys.readouterr()
        assert plane.uid not in out.out + out.err and not any(cid in out.out + out.err for cid in cids)
        found = json.loads('{' + out.out.split('{', 1)[1].split('}')[0] + '}')
        return code, found, out.out.split('digest=')[1].split()[0]

    return run


def _fail_deletes(monkeypatch, route, plane, cids):  # noqa: F811
    """The production shape: the marker commits, then memory retraction fails and the request answers an error."""

    def lost(*args, **kwargs):
        raise RuntimeError('synthetic retraction failure')

    rows = plane.client.collection('users').document(plane.uid).collection('conversations')
    for cid in cids:
        _conversation(plane, cid)
        now = datetime.now(timezone.utc)
        rows.document(cid).update({'created_at': now, 'finished_at': now})
    with monkeypatch.context() as patch:
        patch.setattr(MemoryService, 'retract_conversation_memories', lost)
        patch.setattr(route.routes, 'retraction_can_be_skipped', lambda *args, **kwargs: False)
        with TestClient(route.app, raise_server_exceptions=False) as client:
            for cid in cids:
                assert client.delete(f'/v1/conversations/{cid}?cascade=true').status_code == 500


def test_a_failed_delete_is_accepted_then_erased_by_the_runner(plane, route, monkeypatch, check):  # noqa: F811
    cids = ['failed-1', 'failed-2']
    _fail_deletes(monkeypatch, route, plane, cids)
    _conversation(plane, 'kept')
    rows = plane.client.collection('users').document(plane.uid).collection('conversations')
    assert not any('deleted' in rows.document(cid).get().to_dict() for cid in cids)
    assert not any(jobs.erasure_job_ref(plane.client, plane.uid, cid).get().exists for cid in cids)

    code, found, digest = check(cids)
    assert (code, found) == (0, {'ready': 2})
    assert not any('deleted' in rows.document(cid).get().to_dict() for cid in cids)

    assert check(cids, '--execute', '--confirm', digest)[0] == 0  # one conversation by default
    assert check(cids)[1] == {'accepted': 1, 'ready': 1}
    assert check(cids, '--execute', '--confirm', digest, '--limit', '5')[0] == 0
    assert check(cids)[1] == {'accepted': 2}

    assert _drain_erasures(monkeypatch, route) == ['erased', 'erased']
    assert check(cids)[1] == {'erased': 2}
    assert [row.id for row in rows.stream()] == ['kept']


def test_use_after_the_request_and_a_later_hold_both_stop_the_erasure(plane, route, monkeypatch, check):  # noqa: F811
    cids = ['edited', 'task', 'held']
    _fail_deletes(monkeypatch, route, plane, cids)
    user = plane.client.collection('users').document(plane.uid)
    rows = user.collection('conversations')
    rows.document('edited').update({'structured': {'title': 'renamed by the person'}})
    user.collection('action_items').document('new').set({'conversation_id': 'task', 'description': 'added later'})

    found, digest = check(cids)[1:]
    assert found == {'used_after_request': 2, 'ready': 1}
    assert check(cids, '--execute', '--confirm', digest, '--limit', '5')[0] == 0

    # A hold that lands after the acceptance is checked again by the runner, before anything is erased.
    place_legal_hold(plane.uid, issuer='admin', firestore_client=plane.client)
    assert _drain_erasures(monkeypatch, route, passes=1) == ['held']
    assert all(rows.document(cid).get().exists for cid in cids)


@pytest.mark.parametrize('change', ['edit', 'marker'])
def test_a_change_between_the_last_check_and_the_commit_is_refused(
    plane, route, monkeypatch, check, change  # noqa: F811
):
    _fail_deletes(monkeypatch, route, plane, ['raced'])
    user = plane.client.collection('users').document(plane.uid)
    row, marker = (user.collection(name).document('raced') for name in ('conversations', 'deleted_conversations'))
    digest = check(['raced'])[2]
    accept = conversation_tombstones.accept_deletion

    def late(*args, **kwargs):
        row.update({'starred': True}) if change == 'edit' else marker.delete()
        accept(*args, **kwargs)

    monkeypatch.setattr(conversation_tombstones, 'accept_deletion', late)
    code, found, _ = check(['raced'], '--execute', '--confirm', digest)
    assert (code, found) == (2, {'ready': 1})
    assert 'deleted' not in row.get().to_dict()
    assert marker.get().exists is (change == 'edit')
    assert not jobs.erasure_job_ref(plane.client, plane.uid, 'raced').get().exists


def _memory(plane, memory_id, *conversations):  # noqa: F811
    now = datetime.now(timezone.utc)
    evidence = [
        MemoryEvidence(
            evidence_id=f'{memory_id}-{index}',
            source_type='conversation',
            source_id=cid,
            source_version='v1',
            conversation_id=cid,
            artifact_preservation='preserved',
        )
        for index, cid in enumerate(conversations)
    ]
    item = MemoryItem(
        memory_id=memory_id,
        uid=plane.uid,
        version=1,
        ledger_commit_id='synthetic-prior',
        ledger_sequence=1,
        tier='long_term',
        status='active',
        processing_state='processed',
        content='Lives in the invented Toytown.',
        evidence=evidence,
        source_state='active',
        sensitivity_labels=[],
        visibility='private',
        user_asserted=False,
        captured_at=now,
        updated_at=now,
    ).model_dump(mode='python')
    plane.client.collection('users').document(plane.uid).collection('memory_items').document(memory_id).set(item)


def test_a_memory_that_another_conversation_supports_is_never_erased(plane, route, monkeypatch, check):  # noqa: F811
    cids = ['syn-one', 'syn-two', 'syn-three']
    _fail_deletes(monkeypatch, route, plane, cids)
    _memory(plane, 'm-alone', 'syn-one')
    _memory(plane, 'm-shared', 'syn-two', 'syn-kept')
    now = datetime.now(timezone.utc)
    source = {'evidence_id': 'e', 'source_type': 'conversation', 'source_id': 'syn-kept', 'independence_group': 'g'}
    old = {'id': 'm-old', 'uid': plane.uid, 'content': 'Likes invented tea.', 'category': 'interesting'}
    old |= {'created_at': now, 'updated_at': now, 'conversation_id': 'syn-three', 'evidence': [source]}
    plane.client.collection('users').document(plane.uid).collection('memories').document('m-old').set(old)

    found, digest = check(cids)[1:]
    assert found == {'ready': 1, 'shared_memories': 2}
    assert check(cids, '--execute', '--confirm', digest, '--limit', '5')[0] == 0
    assert check(cids)[1] == {'accepted': 1, 'shared_memories': 2}
    rows = plane.client.collection('users').document(plane.uid).collection('conversations')
    assert not any('deleted' in rows.document(cid).get().to_dict() for cid in cids[1:])
