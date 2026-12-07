"""Adoption fences precede lineage I/O through real persistence/compression entry points."""

from types import SimpleNamespace

import pytest

from agent import conversation_compression as compression
from agent import route_verdicts as evidence
from agent import session_persistence
from agent.conversation_compression_manual import compress_now, parse_compress_args
from persistence import CompressionClosed
from persistence.conversation.lineage import CompressionChild
from persistence.conversation.messages import NewMessage
from tests.agent.test_compression_concurrent_fork import _build_agent_with_db
from tests.agent.test_route_rejection_evidence import (
    _status_error,
    active_call,
    agent_factory,
    assert_no_swallowed_observer_errors,
    observe,
)
from tests.fixtures.storage_read import conversation, session_row
from tests.fixtures.storage_seed import seed_session
from tests.gateway.fixtures.storage_handles import (
    close_storage_handles,
    storage_handle,
)


def contents(messages):
    return [(m["role"], m["content"]) for m in messages]


@pytest.fixture
def adoption_case(tmp_path, monkeypatch, agent_factory):
    db = storage_handle(tmp_path)
    parent, child = "adoption-parent", "published-child"
    seed_session(db, parent, "cli", title="Original parent")
    agent = _build_agent_with_db(db, parent)
    route = agent_factory()
    for name in ("provider", "requested_provider", "model", "api_mode", "api_key", "base_url",
                 "client", "_client_kwargs", "_credential_pool_entry_id", "_credential_pool"):
        monkeypatch.setattr(agent, name, getattr(route, name), raising=False)
    evidence.initialize_runtime_rejection_evidence(agent)
    # Finish the parent's normal lazy initialization before another owner rotates it.
    agent._ensure_db_session()
    handoff = [{"role": "user", "content": "[CONTEXT COMPACTION] durable summary"},
               {"role": "assistant", "content": "Ready to continue"}]
    db.lineage.publish_compression_child(
        parent, CompressionChild(session_id=child, source="cli"),
        [NewMessage.from_live(m) for m in handoff], require_compression_lease=False,
    )
    # A known-rotated parent must be adopted without invoking a summarizer.
    agent.context_compressor.compress.side_effect = AssertionError("Unexpected summary request")
    history = [{"role": "user", "content": "old question " * 1000},
               {"role": "assistant", "content": "old answer " * 1000},
               {"role": "user", "content": "follow-up question " * 1000},
               {"role": "assistant", "content": "follow-up answer " * 1000}]
    pending = [{"role": "user", "content": "new input for the child"}]

    def invoke(entry):
        if entry == "flush":
            return agent._flush_messages_to_session_db(pending, [])
        if entry == "recover":
            return compression.recover_rotated_compression_session(agent)
        return compress_now(agent, history, parse_compress_args(""), task_id=parent)

    return SimpleNamespace(agent=agent, db=db, parent=parent, child=child, handoff=handoff,
                           history=history, pending=pending, invoke=invoke)


def install_fault(case, monkeypatch, fault, old_call):
    """Inject below the production adoption helpers, recording rather than swallowing assertions."""
    tip, get, read = case.db.lineage.tip, case.db.sessions.get, case.db.messages.read_conversation
    checks, tip_calls = [], []

    def boundary(stage):
        before = evidence.get_runtime_rejection_evidence(case.agent)
        old_call._observe_stream_control_rejection(_status_error())
        after = evidence.get_runtime_rejection_evidence(case.agent)
        checks.append((stage, before == (), after == ()))

    def resolve(sid):
        boundary("tip")
        tip_calls.append(sid)
        if fault == "tip_raise" or (fault == "revalidate_raise" and len(tip_calls) == 2):
            raise RuntimeError("controlled lineage read failure")
        if fault == "tip_none":
            return None
        if fault == "tip_parent" or (fault == "revalidate_changed" and len(tip_calls) == 2):
            return case.parent
        return tip(sid)

    def row(sid):
        if sid == case.child:
            boundary("row")
            if fault == "row_raise":
                raise RuntimeError("controlled child row failure")
            if fault == "row_none":
                return None
            if fault == "row_ended":
                return SimpleNamespace(ended_at=1, system_prompt=None)
        return get(sid)

    def transcript(sid, *args, **kwargs):
        if sid == case.child:
            boundary("transcript")
            if fault == "load_raise":
                raise RuntimeError("controlled child transcript failure")
            if fault == "load_empty":
                return []
        return read(sid, *args, **kwargs)

    def after_identity(*args, **kwargs):
        boundary("handoff")
        assert case.agent.session_id == case.child
        raise RuntimeError("controlled post-identity handoff failure")

    monkeypatch.setattr(case.db.lineage, "tip", resolve)
    monkeypatch.setattr(case.db.sessions, "get", row)
    monkeypatch.setattr(case.db.messages, "read_conversation", transcript)
    if fault == "handoff_raise":
        monkeypatch.setattr(compression, "_hand_off_metrics_segment", after_identity)
    return checks, tip_calls


FAILURES = ["tip_raise", "tip_none", "tip_parent", "row_raise", "row_none", "row_ended"]


@pytest.mark.parametrize("entry", ["flush", "recover", "compress"])
@pytest.mark.parametrize("fault", FAILURES)
def test_adoption_invalidates_before_lookup_and_validation(adoption_case, monkeypatch, entry, fault):
    case = adoption_case
    parent_before, child_before = session_row(case.db, case.parent), session_row(case.db, case.child)
    with active_call(case.agent) as old_call:
        old_call._observe_stream_control_rejection(_status_error())
        assert len(evidence.get_runtime_rejection_evidence(case.agent)) == 1
        with monkeypatch.context() as patcher:
            checks, calls = install_fault(case, patcher, fault, old_call)
            if entry == "compress" and fault in ("tip_raise", "row_raise"):
                with pytest.raises(RuntimeError, match="controlled"):
                    case.invoke(entry)
                result = None
            else:
                result = case.invoke(entry)
        assert checks and all(before and after for _, before, after in checks)
        assert calls  # The real entry point reached adoption, not an earlier no-op.
        old_call._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(case.agent) == ()
    assert case.agent.session_id == case.parent
    assert session_row(case.db, case.parent) == parent_before
    assert session_row(case.db, case.child) == child_before
    assert contents(conversation(case.db, case.child)) == contents(case.handoff)
    if entry == "flush":
        assert result is False
        assert not case.pending[0].get("_db_persisted")
    elif entry == "recover":
        assert result is None
    elif result is not None:
        assert contents(result.after_messages) == contents(case.history)
    assert observe(case.agent) == ()
    case.agent.reset_session_state()
    assert len(observe(case.agent)) == 1


@pytest.mark.parametrize("outcome", ["true", "false", "none", "closed", "raises"])
@pytest.mark.parametrize("blocked", [False, True])
def test_adoption_retry_flush_outcome_and_publication_boundary(adoption_case, monkeypatch, outcome, blocked):
    case = adoption_case
    agent = case.agent
    parent_before = session_row(case.db, case.parent)
    real_flush = agent._flush_messages_to_session_db_unlocked
    real_append, real_tip = case.db.messages.append_batch, case.db.lineage.tip
    real_failed = session_persistence._db_flush_failed
    submissions, retries, tips, checks = [], [], [], []
    escaped = RuntimeError("controlled retry error-handler failure")

    with active_call(agent) as old_call:
        old_call._observe_stream_control_rejection(_status_error())
        assert len(evidence.get_runtime_rejection_evidence(agent)) == 1
        if blocked:
            with evidence.runtime_evidence_transition(agent):
                pass

        def boundary(stage, fresh=False):
            before = evidence.get_runtime_rejection_evidence(agent)
            old_call._observe_stream_control_rejection(_status_error())
            after = evidence.get_runtime_rejection_evidence(agent)
            new = observe(agent) if fresh else ()
            checks.append((stage, before, after, new))

        def flush(messages, conversation_history=None, _adoption_budget=1):
            if _adoption_budget == 0:
                retries.append((agent.session_id, _adoption_budget))
                boundary("retry entry", fresh=True)
                if outcome == "none":
                    agent._persist_disabled = True
            return real_flush(messages, conversation_history, _adoption_budget=_adoption_budget)

        def append(sid, messages, **kwargs):
            submissions.append(sid)
            if sid == case.child:
                boundary("child append", fresh=True)
                if outcome == "closed":
                    raise CompressionClosed(sid, sid)
                if outcome in {"false", "raises"}:
                    raise RuntimeError("controlled child append failure")
            return real_append(sid, messages, **kwargs)

        def tip(sid):
            tips.append(sid)
            return real_tip(sid)

        def failed(owner, error, rows, budget, messages):
            if owner.session_id == case.parent:
                boundary("classification")
            elif outcome == "raises":
                # Append exceptions normally become False; a classifier exception escapes.
                raise escaped
            return real_failed(owner, error, rows, budget, messages)

        with monkeypatch.context() as patcher:
            patcher.setattr(agent, "_flush_messages_to_session_db_unlocked", flush)
            patcher.setattr(case.db.messages, "append_batch", append)
            patcher.setattr(case.db.lineage, "tip", tip)
            patcher.setattr(session_persistence, "_db_flush_failed", failed)
            if outcome == "raises":
                with pytest.raises(RuntimeError) as caught:
                    case.invoke("flush")
                assert caught.value is escaped
            else:
                result = case.invoke("flush")
                assert result is {"true": True, "false": False, "none": None, "closed": False}[outcome]
        boundary("returned")

    # Outside every production catch: a swallowed assertion cannot fake a passing boundary.
    assert [stage for stage, *_ in checks] == (
        ["classification", "retry entry"]
        + ([] if outcome == "none" else ["child append"])
        + ["returned"]
    )
    assert all(before == after == new == () for _, before, after, new in checks), checks
    assert retries == [(case.child, 0)]
    assert tips == [case.parent]
    assert submissions == [case.parent] + ([] if outcome == "none" else [case.child])
    assert agent.session_id == case.child
    assert session_row(case.db, case.parent) == parent_before
    assert bool(case.pending[0].get("_db_persisted")) is (outcome == "true")
    expected = case.handoff + case.pending if outcome == "true" else case.handoff
    assert contents(conversation(case.db, case.child)) == contents(expected)
    failed_retry = outcome in {"false", "closed", "raises"}
    assert bool(observe(agent)) is (not blocked and not failed_retry)
    if outcome == "closed":
        assert agent._compression_adoption_failed is True

    agent._persist_disabled = False
    # Ordinary persistence can finish the transcript but cannot heal lifecycle failure.
    assert case.invoke("flush") is True
    assert case.invoke("flush") is True
    assert contents(conversation(case.db, case.child)) == contents(case.handoff + case.pending)
    assert bool(observe(agent)) is (not blocked and not failed_retry)
    agent.reset_session_state()
    assert len(observe(agent)) == 1


@pytest.mark.parametrize("failure", ["nested_adoption", "retry_append"])
def test_adoption_retry_keeps_nested_failure_after_successful_outer_completion(adoption_case, monkeypatch, failure):
    case = adoption_case
    real_tip, real_append = case.db.lineage.tip, case.db.messages.append_batch
    tips, writes = [], []

    def tip(sid):
        tips.append(sid)
        if failure == "nested_adoption":
            with evidence.runtime_evidence_transition(case.agent):
                pass
        return real_tip(sid)

    def append(sid, messages, **kwargs):
        writes.append(sid)
        if sid == case.child and failure == "retry_append":
            raise RuntimeError("controlled child append failure")
        return real_append(sid, messages, **kwargs)

    with evidence.runtime_evidence_transition(case.agent) as outer:
        with monkeypatch.context() as patcher:
            patcher.setattr(case.db.lineage, "tip", tip)
            patcher.setattr(case.db.messages, "append_batch", append)
            assert case.invoke("flush") is (failure == "nested_adoption")
        case.agent.reset_session_state()  # Even successful nested establishment cannot clear root failure.
        outer.complete()
    assert tips == [case.parent]
    assert writes == [case.parent, case.child]
    assert case.agent.session_id == case.child
    assert observe(case.agent) == ()
    assert case.invoke("flush") is True
    assert observe(case.agent) == ()
    case.agent.reset_session_state()
    assert len(observe(case.agent)) == 1


def test_live_session_recovery_noop_invalidates_records_without_blocking(adoption_case):
    case = adoption_case
    with evidence.runtime_session_mutation(case.agent):
        case.agent.session_id = case.child
    with active_call(case.agent) as old_call:
        old_call._observe_stream_control_rejection(_status_error())
        before = evidence.get_runtime_rejection_evidence(case.agent)
        assert len(before) == 1
        assert case.invoke("recover") is None
        assert evidence.get_runtime_rejection_evidence(case.agent) == ()
        old_call._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(case.agent) == ()
    assert len(observe(case.agent)) == 1


@pytest.mark.parametrize("fault", ["load_raise", "load_empty", "revalidate_raise",
                                   "revalidate_changed", "handoff_raise"])
def test_turn_start_adoption_loading_revalidation_and_partial_failure(adoption_case, monkeypatch, fault):
    case = adoption_case
    with active_call(case.agent) as old_call:
        old_call._observe_stream_control_rejection(_status_error())
        with monkeypatch.context() as patcher:
            checks, calls = install_fault(case, patcher, fault, old_call)
            assert case.invoke("recover") is None
        assert checks and all(before and after for _, before, after in checks)
        if fault.startswith("revalidate"):
            assert len(calls) == 2
        assert case.agent.session_id == (case.child if fault == "handoff_raise" else case.parent)
        old_call._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(case.agent) == ()
    assert contents(conversation(case.db, case.child)) == contents(case.handoff)
    assert observe(case.agent) == ()
    case.agent.reset_session_state()
    assert len(observe(case.agent)) == 1


@pytest.mark.parametrize("entry", ["flush", "recover"])
@pytest.mark.parametrize("fault", ["tip_raise", "none"])
@pytest.mark.parametrize("prior_failure", [False, True])
def test_nested_adoption_preserves_parent_failure(adoption_case, monkeypatch, entry, fault, prior_failure):
    case = adoption_case
    with active_call(case.agent) as old_call:
        old_call._observe_stream_control_rejection(_status_error())
        with evidence.runtime_evidence_transition(case.agent) as parent:
            if prior_failure:
                evidence.fail_runtime_evidence_transition(case.agent)
            with monkeypatch.context() as patcher:
                checks, _ = install_fault(case, patcher, fault, old_call)
                result = case.invoke(entry)
            assert checks and all(before and after for _, before, after in checks)
            parent.complete()
        old_call._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(case.agent) == ()
    failed = prior_failure or fault != "none"
    assert bool(observe(case.agent)) is (not failed)
    assert case.agent.session_id == (case.parent if fault != "none" else case.child)
    if fault != "none":
        assert result is (False if entry == "flush" else None)
    else:
        assert result
    case.agent.reset_session_state()
    assert len(observe(case.agent)) == 1


@pytest.mark.parametrize("entry", ["flush", "recover", "compress"])
@pytest.mark.parametrize("blocked", [False, True])
def test_coherent_adoption_preserves_history_and_does_not_heal_blocking(adoption_case, monkeypatch, entry, blocked):
    case = adoption_case
    parent_before, child_before = session_row(case.db, case.parent), session_row(case.db, case.child)
    with active_call(case.agent) as old_call:
        old_call._observe_stream_control_rejection(_status_error())
        if blocked:
            with evidence.runtime_evidence_transition(case.agent):
                pass
        with monkeypatch.context() as patcher:
            checks, _ = install_fault(case, patcher, "none", old_call)
            result = case.invoke(entry)
        assert checks and all(before and after for _, before, after in checks)
        old_call._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(case.agent) == ()
    assert case.agent.session_id == case.child
    assert session_row(case.db, case.parent) == parent_before
    # A successful flush updates child counters, but never the lineage relationship.
    assert session_row(case.db, case.child)["parent_session_id"] == child_before["parent_session_id"]
    expected = case.handoff + case.pending if entry == "flush" else case.handoff
    assert contents(conversation(case.db, case.child)) == contents(expected)
    if entry == "flush":
        assert result is True
        assert case.pending[0].get("_db_persisted")
    elif entry == "recover":
        assert contents(result) == contents(case.handoff)
    else:
        assert result.status == "compressed"
        assert contents(result.after_messages) == contents(case.handoff)
    case.agent.context_compressor.compress.assert_not_called()
    assert bool(observe(case.agent)) is (not blocked)
    case.agent.reset_session_state()
    assert len(observe(case.agent)) == 1
