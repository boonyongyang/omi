"""A delete that really failed half-way is finished by the redrive tool and the regular runner, and nothing else is.

Real route, account gate, transactions, legal hold and runner on the Firestore emulator. Run as
``test_conversation_batch_purge_emulator.py`` says.
"""

import json

from fastapi.testclient import TestClient
import pytest

from database import conversation_batch_purge_jobs as jobs
from database.legal_holds import place_legal_hold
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

    def run(cids, *extra):
        user = plane.client.collection('users').document(plane.uid)
        targets = [
            {
                'uid': plane.uid,
                'conversation_id': cid,
                'marked_at': user.collection('deleted_conversations').document(cid).get().get('deleted_at').isoformat(),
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

    for cid in cids:
        _conversation(plane, cid)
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


def test_a_later_write_and_a_later_hold_both_stop_the_erasure(plane, route, monkeypatch, check):  # noqa: F811
    _fail_deletes(monkeypatch, route, plane, ['edited', 'held'])
    rows = plane.client.collection('users').document(plane.uid).collection('conversations')
    rows.document('edited').update({'structured': {'title': 'renamed by the person'}})

    found, digest = check(['edited', 'held'])[1:]
    assert found == {'changed_since': 1, 'ready': 1}
    assert check(['edited', 'held'], '--execute', '--confirm', digest, '--limit', '5')[0] == 0

    # A hold that lands after the acceptance is checked again by the runner, before anything is erased.
    place_legal_hold(plane.uid, issuer='admin', firestore_client=plane.client)
    assert _drain_erasures(monkeypatch, route, passes=1) == ['held']
    assert rows.document('held').get().exists and rows.document('edited').get().exists
