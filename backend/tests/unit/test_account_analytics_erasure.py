"""A finished account deletion is erased from PostHog, repeated until nobody comes back, and never blocks the wipe."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from google.cloud import firestore
import httpx
import pytest

from database import account_deletion_analytics as erase_db
from database import account_deletion_transitions as transitions
from database import legal_holds
from services.users import account_analytics_erasure as erasure
from tests.unit.fixtures.strict_firestore_transaction import StrictFirestore

NOW = datetime(2026, 12, 25, 12, 0, tzinfo=timezone.utc)
UID = 'uid-sensitive-42'
KEY = 'phx_secret_value'
ROW = ('account_deletions', UID)


def _row(**fields):
    return {'wipe_status': 'completed', **erase_db.armed_analytics_erase(NOW), **fields}


@pytest.fixture
def world(monkeypatch):
    state = SimpleNamespace(
        db=StrictFirestore({ROW: _row()}),
        now=NOW,
        answers=[],
        sent=[],
        sign_in=False,
        hold=False,
        gate=[],
    )

    real_datetime = datetime

    class _Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return state.now

    def post(url, *, json, headers, timeout):
        state.sent.append((url, json, headers, timeout, list(state.gate)))
        answer = state.answers.pop(0) if state.answers else (202, {'persons_found': 1, 'deletion_errors': []})
        if isinstance(answer, Exception):
            raise answer
        status, body = answer
        return httpx.Response(status, json=body) if body is not None else httpx.Response(status, text='<html>')

    @contextmanager
    def gate(uid):
        if state.hold:
            raise legal_holds.LegalHoldActive('held')
        state.gate.append('open')
        try:
            yield
        finally:
            state.gate.clear()

    def due(limit, *, after=None, firestore_client=None, now=None):
        rows = [data | {'uid': path[1]} for path, data in state.db.rows.items() if path[0] == 'account_deletions']
        rows = [row for row in rows if isinstance(row['analytics_erase_due_at'], real_datetime)]
        rows = [row for row in rows if row['analytics_erase_due_at'] <= state.now]
        return sorted(rows, key=lambda row: row['analytics_erase_due_at'])[:limit]

    monkeypatch.setenv('POSTHOG_PERSON_ERASE_API_KEY', KEY)
    monkeypatch.setattr(erase_db, 'datetime', _Clock)
    monkeypatch.setattr(erase_db, 'account_deletion_firestore_client', lambda firestore_client=None: state.db)
    monkeypatch.setattr(
        erase_db, 'account_deletion_collection', lambda firestore_client=None: state.db.collection('account_deletions')
    )
    monkeypatch.setattr(erase_db, 'list_due_analytics_erases', due)
    monkeypatch.setattr(
        erasure, 'read_account_deletion_marker', lambda uid: state.db.rows.get(('account_deletions', uid))
    )
    monkeypatch.setattr(erasure, 'sign_in_exists', lambda uid: state.sign_in)
    monkeypatch.setattr(erasure.httpx, 'post', post)
    monkeypatch.setattr(legal_holds, 'background_erase_gate', gate)
    monkeypatch.setattr(legal_holds, 'assert_background_erase_permitted', lambda uid: state.gate.append('renewed'))
    erasure._SCAN.reset()
    return state


def test_completing_a_wipe_arms_the_first_request(monkeypatch):
    written = {}
    monkeypatch.setattr(transitions, 'write_account_authority', lambda _tx, _ref, data, **_kw: written.update(data))
    db = StrictFirestore({ROW: {'wipe_status': 'running'}})
    transitions.mark_wipe_completed(
        db.transaction(), db.collection('account_deletions').document(UID), operation_id='op-1'
    )

    assert written['wipe_status'] == 'completed'
    assert written['analytics_erase_due_at'] == written['wipe_completed_at']
    assert (written['analytics_erase_requests'], written['analytics_erase_failures']) == (0, 0)


def test_the_person_events_and_recordings_are_deleted_inside_the_hold_gate(world):
    assert erasure.reconcile_account_analytics_erases() == {'handled': 1, 'failed': 0}

    [(url, body, headers, timeout, gate)] = world.sent
    assert url == 'https://us.posthog.com/api/projects/302298/persons/bulk_delete/'
    assert body == {'distinct_ids': [UID], 'delete_events': True, 'delete_recordings': True}
    assert headers == {'Authorization': f'Bearer {KEY}'}
    assert timeout == legal_holds.ERASE_RPC_SECONDS
    assert gate == ['open', 'renewed']


def test_the_request_repeats_weekly_until_nobody_comes_back(world):
    for found, due_again in ((1, True), (1, True), (0, False)):
        world.answers = [(202, {'persons_found': found, 'deletion_errors': []})]
        assert erasure.reconcile_account_analytics_erases()['handled'] == 1
        due_at = world.db.rows[ROW]['analytics_erase_due_at']
        assert due_at == (world.now + timedelta(days=7) if due_again else firestore.DELETE_FIELD)
        assert erasure.reconcile_account_analytics_erases()['handled'] == 0
        world.now += timedelta(days=7)
    assert len(world.sent) == 3
    assert world.db.rows[ROW]['analytics_erase_requests'] == 3


def test_an_account_posthog_never_knew_is_still_asked_about_a_week_later(world):
    world.answers = [(202, {'persons_found': 0})]
    erasure.reconcile_account_analytics_erases()
    assert world.db.rows[ROW]['analytics_erase_due_at'] == NOW + timedelta(days=7)


@pytest.mark.parametrize(
    'answer, reason',
    [
        ((401, {}), 'http_401'),
        ((403, {}), 'http_403'),
        ((429, {}), 'http_429'),
        ((500, {}), 'http_500'),
        ((202, None), 'unreadable_answer'),
        ((202, {'detail': 'x'}), 'unreadable_answer'),
        ((202, {'persons_found': 1, 'deletion_errors': [{'person': 'x'}]}), 'partial'),
        (httpx.ReadTimeout('slow'), 'ReadTimeout'),
    ],
)
def test_a_failed_request_is_counted_retried_later_and_logged_without_the_account(world, caplog, answer, reason):
    world.answers = [answer]
    with caplog.at_level('INFO'):
        assert erasure.reconcile_account_analytics_erases() == {'handled': 0, 'failed': 1}

    row = world.db.rows[ROW]
    assert row['wipe_status'] == 'completed'
    assert row['analytics_erase_requests'] == 0 and row['analytics_erase_failures'] == 1
    assert row['analytics_erase_due_at'] == NOW + timedelta(minutes=5)
    assert f'outcome=failed reason={reason} failures=1' in caplog.text
    assert UID not in caplog.text and KEY not in caplog.text


def test_retries_slow_down_to_six_hours_and_raise_the_deletion_alarm(world, caplog):
    delays = []
    for _ in range(9):
        world.answers = [(500, {})]
        with caplog.at_level('ERROR'):
            erasure.reconcile_account_analytics_erases()
        due = world.db.rows[ROW]['analytics_erase_due_at']
        delays.append(int((due - world.now).total_seconds() // 60))
        assert ('event=account_deletion_recheck_failed stage=analytics' in caplog.text) is (len(delays) >= 5)
        world.now = due
    assert delays == [5, 10, 20, 40, 80, 160, 320, 360, 360]

    erasure.reconcile_account_analytics_erases()
    assert world.db.rows[ROW]['analytics_erase_failures'] == 0


def test_one_failing_account_does_not_stop_the_next(world):
    world.db.rows[('account_deletions', 'second')] = _row(analytics_erase_due_at=NOW - timedelta(seconds=1))
    world.answers = [(500, {}), (202, {'persons_found': 1})]
    assert erasure.reconcile_account_analytics_erases() == {'handled': 1, 'failed': 1}


def test_a_held_account_is_not_sent_and_is_looked_at_again_tomorrow(world):
    world.hold = True
    assert erasure.reconcile_account_analytics_erases() == {'handled': 1, 'failed': 0}
    assert world.sent == []
    assert world.db.rows[ROW]['analytics_erase_due_at'] == NOW + timedelta(days=1)
    assert world.db.rows[ROW]['analytics_erase_requests'] == 0

    world.hold, world.now = False, NOW + timedelta(days=1)
    erasure.reconcile_account_analytics_erases()
    assert len(world.sent) == 1


@pytest.mark.parametrize('change', ['restored', 'reopened', 'gone'])
def test_an_account_that_is_not_a_finished_deletion_any_more_is_never_sent(world, monkeypatch, change):
    if change == 'restored':
        world.sign_in = True
    else:
        # The row changed after the scan read it.
        fresh = None if change == 'gone' else {'wipe_status': 'failed'}
        monkeypatch.setattr(erasure, 'read_account_deletion_marker', lambda _uid: fresh)
    erasure.reconcile_account_analytics_erases()

    assert world.sent == []
    assert world.db.rows[ROW]['analytics_erase_due_at'] is firestore.DELETE_FIELD


def test_a_failed_sign_in_check_is_retried_not_sent(world, monkeypatch):
    def unavailable(_uid):
        raise ConnectionError('auth is down')

    monkeypatch.setattr(erasure, 'sign_in_exists', unavailable)
    assert erasure.reconcile_account_analytics_erases() == {'handled': 0, 'failed': 1}
    assert world.sent == []
    assert world.db.rows[ROW]['analytics_erase_due_at'] == NOW + timedelta(minutes=5)


def test_a_new_completion_during_the_request_keeps_its_own_first_request(world, monkeypatch):
    again = NOW + timedelta(seconds=3)

    def rearm(*_args, **_kwargs):
        world.db.rows[ROW] = _row(analytics_erase_due_at=again)
        return httpx.Response(202, json={'persons_found': 1})

    monkeypatch.setattr(erasure.httpx, 'post', rearm)
    erasure.reconcile_account_analytics_erases()
    assert world.db.rows[ROW] == _row(analytics_erase_due_at=again)


def test_nothing_runs_without_the_key(world, monkeypatch):
    monkeypatch.setenv('POSTHOG_PERSON_ERASE_API_KEY', ' ')
    assert not erasure.analytics_erase_configured()
    assert erasure.reconcile_account_analytics_erases() == {}
    assert world.sent == [] and world.db.rows[ROW] == _row()
