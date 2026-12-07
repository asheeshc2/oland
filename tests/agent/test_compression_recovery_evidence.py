"""Logical compression recovery: real storage publication, ownership reads and evidence scopes."""

from contextlib import contextmanager
import sqlite3
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from agent import conversation_compression as compression
from agent import route_verdicts as evidence
from agent.conversation_compression_store import _session_was_rotated_by_compression
from persistence.conversation.lineage import CompressionChild
from persistence.conversation.messages import NewMessage
from tests.agent.test_compression_adoption_evidence import (
    adoption_case,
    contents,
)
from tests.agent.test_route_rejection_evidence import (
    _status_error,
    active_call,
    agent_factory,
    assert_no_swallowed_observer_errors,
    observe,
)
from tests.fixtures.storage_holder import raw_holder
from tests.fixtures.storage_read import conversation, session_row
from tests.fixtures.storage_seed import seed_messages, seed_session
from tests.gateway.fixtures.storage_handles import close_storage_handles


@pytest.fixture
def pending_case(adoption_case):
    case = adoption_case
    case.parent, case.child = "pending-parent", "pending-child"
    seed_session(case.db, case.parent, "cli")
    seed_messages(case.db, case.parent, {"role": "user", "content": "durable parent"})
    case.db.sessions.end(case.parent, "compression")
    with evidence.runtime_session_mutation(case.agent):
        case.agent.session_id = case.parent
    case.holder = "test-compression-publisher"
    assert case.db.coordination.try_acquire_compression_lock(
        session_id=case.parent, holder=case.holder, ttl_seconds=300)
    return case


def publish_separately(case):
    """The legacy end/create/append sequence, using actual persistence APIs."""
    seed_session(case.db, case.child, "cli", parent_session_id=case.parent)
    case.db.messages.append_batch(case.child, [NewMessage.from_live(m) for m in case.handoff])


def replace_wait(monkeypatch, callback):
    # Replace only this module's clock reference, not process-wide time.sleep.
    monkeypatch.setattr(compression, "time", SimpleNamespace(
        sleep=callback, time=time.time, monotonic=time.monotonic))


@contextmanager
def old_attempt(case, blocked=False):
    with active_call(case.agent) as call:
        call._observe_stream_control_rejection(_status_error())
        assert len(evidence.get_runtime_rejection_evidence(case.agent)) == 1
        if blocked:
            with evidence.runtime_evidence_transition(case.agent):
                pass
        checks = []

        def boundary(stage):
            before = evidence.get_runtime_rejection_evidence(case.agent)
            call._observe_stream_control_rejection(_status_error())
            after = evidence.get_runtime_rejection_evidence(case.agent)
            checks.append((stage, before == (), after == ()))

        yield boundary, call
        # Outside production exception suppression: a broken boundary cannot hide the assertion.
        assert checks and all(before and after for _, before, after in checks), checks


def assert_reset_recovers(case):
    assert observe(case.agent) == ()
    case.agent.reset_session_state()
    assert len(observe(case.agent)) == 1


@pytest.mark.parametrize("misses", [1, 3])
@pytest.mark.parametrize("blocked", [False, True])
def test_pending_publication_is_one_logical_recovery(pending_case, monkeypatch, misses, blocked):
    case = pending_case
    waits, tips = [], []
    real_tip = case.db.lineage.tip
    with old_attempt(case, blocked) as (boundary, old):
        def tip(sid):
            boundary("tip")
            tips.append(sid)
            return real_tip(sid)

        def wait(seconds):
            boundary("wait")
            waits.append(seconds)
            # A second thread can take the observation lock during the wait callback.
            done = threading.Event()
            reader = threading.Thread(target=lambda: (evidence.get_runtime_rejection_evidence(case.agent), done.set()))
            reader.start()
            try:
                assert done.wait(10), "observation lock held across wait"
            finally:
                reader.join(timeout=10)
            if len(waits) == misses:
                publish_separately(case)

        monkeypatch.setattr(case.db.lineage, "tip", tip)
        replace_wait(monkeypatch, wait)
        result = compression.recover_rotated_compression_session(case.agent)
        boundary("after recovery")
        old._observe_stream_control_rejection(_status_error())
    assert waits == [0.05] * misses
    assert len(tips) == misses + 2  # successful resolution plus revalidation
    assert contents(result) == contents(case.handoff)
    assert case.agent.session_id == case.child
    assert case.agent._flushed_db_message_session_id == case.child
    assert case.agent._last_flushed_db_idx == len(result)
    assert case.agent._flushed_db_message_ids == {id(m) for m in result}
    assert session_row(case.db, case.parent)["end_reason"] == "compression"
    assert session_row(case.db, case.child)["parent_session_id"] == case.parent
    assert contents(conversation(case.db, case.child)) == contents(case.handoff)
    assert bool(observe(case.agent)) is (not blocked)
    case.agent.reset_session_state()
    assert len(observe(case.agent)) == 1


@pytest.mark.parametrize("finish", ["exhausted", "holder_gone", "holder_raises"])
def test_pending_recovery_terminal_outcomes(pending_case, monkeypatch, finish):
    case = pending_case
    waits, tips = [], []
    real_tip, real_holder = case.db.lineage.tip, case.db.coordination.get_compression_lock_holder
    with old_attempt(case) as (boundary, _):
        def tip(sid):
            boundary("tip")
            tips.append(sid)
            return real_tip(sid)

        def holder(**kwargs):
            boundary("holder")
            if finish == "holder_raises":
                raise RuntimeError("holder read failed")
            return real_holder(**kwargs)

        def wait(seconds):
            boundary("wait")
            waits.append(seconds)
            if finish == "holder_gone":
                case.db.coordination.release_compression_lock(session_id=case.parent, holder=case.holder)

        monkeypatch.setattr(case.db.lineage, "tip", tip)
        monkeypatch.setattr(case.db.coordination, "get_compression_lock_holder", holder)
        replace_wait(monkeypatch, wait)
        assert compression.recover_rotated_compression_session(case.agent) is None
        boundary("terminal")
    attempts = {"exhausted": 21, "holder_gone": 2, "holder_raises": 1}[finish]
    assert len(tips) == attempts
    assert waits == [0.05] * (attempts - 1)
    assert case.agent.session_id == case.parent
    assert session_row(case.db, case.child) is None
    parent = session_row(case.db, case.parent)
    if finish == "holder_gone":
        assert parent["ended_at"] is None  # existing real orphan reopening is preserved
    else:
        assert parent["end_reason"] == "compression"
    assert_reset_recovers(case)


@pytest.mark.parametrize("failure", [
    "invalid_child", "revalidation", "malformed_tip", "empty_tip", "false_tip",
    "numeric_tip", "mapping_tip", "nested",
])
def test_genuine_failure_stays_sticky_after_later_adoption(pending_case, monkeypatch, failure):
    case = pending_case
    if failure != "nested":
        publish_separately(case)
    real_get, real_tip = case.db.sessions.get, case.db.lineage.tip
    calls, waits = [], []
    malformed_tips = {
        "malformed_tip": [], "empty_tip": "", "false_tip": False,
        "numeric_tip": 42, "mapping_tip": {"id": case.child},
    }
    with old_attempt(case) as (boundary, _):
        def get(sid):
            if sid == case.child:
                boundary("child")
                if failure == "invalid_child" and not waits:
                    return SimpleNamespace(ended_at=1, system_prompt=None)
            return real_get(sid)

        def tip(sid):
            boundary("tip")
            calls.append(sid)
            if failure in malformed_tips and len(calls) == 1:
                return malformed_tips[failure]
            if failure == "revalidation" and len(calls) == 2:
                return case.parent
            return real_tip(sid)

        def wait(seconds):
            boundary("wait")
            waits.append(seconds)
            if failure == "nested":
                with evidence.runtime_evidence_transition(case.agent):
                    pass
                publish_separately(case)

        monkeypatch.setattr(case.db.sessions, "get", get)
        monkeypatch.setattr(case.db.lineage, "tip", tip)
        replace_wait(monkeypatch, wait)
        result = compression.recover_rotated_compression_session(case.agent)
        boundary("after success")
    assert waits == [0.05]
    assert case.agent.session_id == case.child
    assert contents(result) == contents(case.handoff)
    assert_reset_recovers(case)


@pytest.mark.parametrize("entry", ["recover", "contender"])
@pytest.mark.parametrize("status", ["raises", "missing", "ended", "contradictory", "live"])
@pytest.mark.parametrize("blocked", [False, True])
def test_parent_ownership_read_is_inside_transition(adoption_case, monkeypatch, entry, status, blocked):
    case = adoption_case
    if status == "live":
        with evidence.runtime_session_mutation(case.agent):
            case.agent.session_id = case.child
    sid = case.agent.session_id
    before = session_row(case.db, sid)
    real_get = case.db.sessions.get
    lease = SimpleNamespace(db=case.db, sid=sid, store=case.db, release=Mock())
    attempt = SimpleNamespace(started_at=time.monotonic(), seed={})
    with old_attempt(case, blocked) as (boundary, _):
        def get(requested):
            if requested == sid:
                boundary("parent")
                if status == "raises":
                    raise RuntimeError("parent ownership unreadable")
                if status == "missing":
                    return None
                if status == "ended":
                    return SimpleNamespace(ended_at=1, end_reason="session_reset")
                if status == "contradictory":
                    return SimpleNamespace(ended_at=None, end_reason="compression")
            return real_get(requested)

        with monkeypatch.context() as patcher:
            patcher.setattr(case.db.sessions, "get", get)
            if entry == "recover":
                result = compression.recover_rotated_compression_session(case.agent)
            else:
                result = compression._adopt_if_parent_rotated(
                    case.agent, lease, case.history, "system", attempt=attempt, approx_tokens=100)
        boundary("after ownership check")
    if entry == "contender" and status == "raises":
        assert result[0] is case.history
        lease.release.assert_called_once_with()
    else:
        assert result is None
        lease.release.assert_not_called()
    assert case.agent.session_id == sid
    assert session_row(case.db, sid) == before
    assert bool(observe(case.agent)) is (status == "live" and not blocked)
    case.agent.reset_session_state()
    assert len(observe(case.agent)) == 1


@pytest.mark.parametrize("reader", ["absent", "missing", "incomplete", "live"])
def test_legacy_ownership_reader_does_not_conflate_unknown_and_live(adoption_case, monkeypatch, reader):
    case = adoption_case
    with old_attempt(case) as (boundary, _):
        class LegacyDB:
            def get_session(self, sid):
                boundary("legacy parent")
                return {"missing": None, "incomplete": {}, "live": {"ended_at": None}}[reader]

        db = object() if reader == "absent" else LegacyDB()
        monkeypatch.setattr(case.agent, "persistence", None)
        monkeypatch.setattr(case.agent, "_session_db", db)
        assert compression.recover_rotated_compression_session(case.agent) is None
        boundary("legacy result")
    assert bool(observe(case.agent)) is (reader == "live")
    # The old Boolean predicate still returns False for both cases; callers use the explicit status now.
    assert _session_was_rotated_by_compression(db, case.parent) is False


def test_atomic_publication_is_invisible_until_commit(adoption_case, monkeypatch):
    from persistence.sqlite.conversation._store import compression as sqlite_compression

    case = adoption_case
    parent, child = "atomic-parent", "atomic-child"
    seed_session(case.db, parent, "cli")
    with evidence.runtime_session_mutation(case.agent):
        case.agent.session_id = parent
    holder = "atomic-publisher"
    assert case.db.coordination.try_acquire_compression_lock(session_id=parent, holder=holder)
    prepared, release = threading.Event(), threading.Event()
    real_publish = sqlite_compression._publish_compression_child_on_conn
    failures = []

    def pause_before_commit(*args, **kwargs):
        real_publish(*args, **kwargs)
        prepared.set()
        if not release.wait(10):
            raise RuntimeError("reader did not release publication")

    def publish():
        try:
            case.db.lineage.publish_compression_child(
                parent, CompressionChild(session_id=child, source="cli"),
                [NewMessage.from_live(m) for m in case.handoff], compression_lock_holder=holder)
        except BaseException as exc:
            failures.append(exc)

    monkeypatch.setattr(sqlite_compression, "_publish_compression_child_on_conn", pause_before_commit)
    with sqlite3.connect(f"file:{raw_holder(case.db).db_path}?mode=ro", uri=True) as reader:
        worker = threading.Thread(target=publish)
        worker.start()
        try:
            assert prepared.wait(10)
            assert reader.execute("SELECT ended_at FROM sessions WHERE id=?", (parent,)).fetchone() == (None,)
            assert reader.execute("SELECT id FROM sessions WHERE id=?", (child,)).fetchone() is None
            assert reader.execute("SELECT count(*) FROM messages WHERE session_id=?", (child,)).fetchone() == (0,)
        finally:
            release.set()
            worker.join(timeout=10)
        assert not worker.is_alive()
        assert not failures
        assert reader.execute("SELECT end_reason FROM sessions WHERE id=?", (parent,)).fetchone() == ("compression",)
        assert reader.execute("SELECT parent_session_id FROM sessions WHERE id=?", (child,)).fetchone() == (parent,)
    with old_attempt(case) as (boundary, _):
        result = compression.recover_rotated_compression_session(case.agent)
        boundary("committed adoption")
    assert contents(result) == contents(case.handoff)
    assert case.agent.session_id == child
    assert len(observe(case.agent)) == 1
