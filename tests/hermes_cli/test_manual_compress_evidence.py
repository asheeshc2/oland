"""CLI handoff evidence follows actual compression/adoption and SQLite flush outcomes."""

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from agent import conversation_compression_manual as manual
from agent import route_verdicts as evidence
from hermes_cli.cli_session_mixin import CLISessionMixin
from persistence.conversation.lineage import CompressionChild
from persistence.conversation.messages import NewMessage
from tests.agent.test_compression_concurrent_fork import _build_agent_with_db
from tests.agent.test_route_rejection_evidence import (
    agent_factory,
    assert_no_swallowed_observer_errors,
    observe,
)
from tests.fixtures.storage_read import conversation, session_row
from tests.fixtures.storage_seed import seed_session
from tests.gateway.fixtures.storage_handles import close_storage_handles, storage_handle


def _contents(messages):
    return [(message["role"], message["content"]) for message in messages]


@pytest.fixture
def handoff_case(tmp_path, monkeypatch, agent_factory):
    """Real agent facade, manual dispatcher, adoption/publication and flush; no summarizer API."""
    db = storage_handle(tmp_path)
    parent = "manual-parent"
    seed_session(db, parent, "cli", title="Original title")
    agent = _build_agent_with_db(db, parent)
    # Borrow the existing real SDK fixture's static route. No coherence predicate is mocked.
    route = agent_factory()
    for name in ("provider", "requested_provider", "model", "api_mode", "api_key", "base_url",
                 "client", "_client_kwargs", "_credential_pool_entry_id", "_credential_pool"):
        monkeypatch.setattr(agent, name, getattr(route, name), raising=False)
    evidence.initialize_runtime_rejection_evidence(agent)
    handoff = [
        {"role": "user", "content": "[CONTEXT COMPACTION] compacted head"},
        {"role": "assistant", "content": "Ready to continue"},
    ]
    # Replace the nearby concurrent-fork fixture's deliberate sleep with deterministic output.
    agent.context_compressor.compress.side_effect = lambda *args, **kwargs: [dict(m) for m in handoff]
    history = [
        {"role": "user", "content": "old question " * 1000},
        {"role": "assistant", "content": "old answer " * 1000},
        {"role": "user", "content": "retained question absent from the child"},
        {"role": "assistant", "content": "retained answer absent from the child"},
    ]
    cli = SimpleNamespace(
        agent=agent, session_id=parent, conversation_history=history, _pending_title="pending",
        _busy_command=lambda *args, **kwargs: nullcontext(), _write_terminal_breadcrumb=Mock(),
    )
    events, flushes, appends, returned, handoff_checks = [], [], [], [], []
    agent.context_compressor.on_session_start.side_effect = lambda *args, **kwargs: events.append("notify")
    real_compress, real_flush, real_append = manual.compress_now, agent._flush_messages_to_session_db, db.messages.append_batch
    controls = SimpleNamespace(fail_session=None, disable_child_flush=False)

    def compress(*args, **kwargs):
        result = real_compress(*args, **kwargs)
        returned.append(result)
        events.append("compressed")
        return result

    def append(session_id, messages, **kwargs):
        appends.append((session_id, list(messages)))
        if session_id == controls.fail_session:
            raise RuntimeError("synthetic append failure")
        return real_append(session_id, messages, **kwargs)

    def flush(messages, conversation_history=None):
        child = agent.session_id != parent
        before = conversation(db, agent.session_id)
        writes_before = len(appends)
        if child:
            handoff_checks.append((cli.session_id == agent.session_id,
                                   cli.conversation_history is messages, observe(agent)))
            agent._persist_disabled = controls.disable_child_flush
        result = real_flush(messages, conversation_history)
        flushes.append((agent.session_id, result, before, len(appends) - writes_before))
        events.append("child-flush" if child else "parent-flush")
        return result

    monkeypatch.setattr(manual, "compress_now", compress)
    monkeypatch.setattr(db.messages, "append_batch", append)
    monkeypatch.setattr(agent, "_flush_messages_to_session_db", flush)
    old, = observe(agent)
    yield SimpleNamespace(
        agent=agent, cli=cli, db=db, parent=parent, handoff=handoff, history=history,
        events=events, flushes=flushes, appends=appends, returned=returned, controls=controls, old=old,
        handoff_checks=handoff_checks,
        invoke=lambda: CLISessionMixin._manual_compress(cli, "/compress here 1"),
    )


@pytest.mark.parametrize("flush_outcome", ["failure", "success", "disabled"])
def test_partial_compress_adoption_tail_flush(handoff_case, flush_outcome, capsys):
    case = handoff_case
    child = "already-published-child"
    case.db.lineage.publish_compression_child(
        case.parent, CompressionChild(session_id=child, source="cli"),
        [NewMessage.from_live(message) for message in case.handoff], require_compression_lease=False,
    )
    tail = case.history[-2:]
    assert all(not m.get("_db_persisted") for m in tail)
    assert _contents(conversation(case.db, child)) == _contents(case.handoff)
    case.controls.fail_session = child if flush_outcome == "failure" else None
    case.controls.disable_child_flush = flush_outcome == "disabled"

    case.invoke()

    assert case.returned[0].status == "compressed"
    assert case.cli.session_id == case.agent.session_id == child
    assert case.cli._pending_title is None
    case.cli._write_terminal_breadcrumb.assert_called_once_with()
    assert _contents(case.cli.conversation_history) == _contents(case.handoff + tail)
    assert case.cli.conversation_history[-2:] == tail
    case.agent.context_compressor.compress.assert_not_called()
    assert case.events == ["notify", "compressed", "child-flush"]
    sid, result, before, writes = case.flushes[-1]
    assert sid == child
    assert _contents(before) == _contents(case.handoff)
    expected_result = {"failure": False, "success": True, "disabled": None}[flush_outcome]
    assert result is expected_result
    assert writes == (0 if flush_outcome == "disabled" else 1)
    if writes:
        assert [(m.role, m.content) for m in case.appends[-1][1]] == _contents(tail)
    persisted = case.handoff + tail if flush_outcome == "success" else case.handoff
    assert _contents(conversation(case.db, child)) == _contents(persisted)
    output = capsys.readouterr().out
    assert case.returned[0].summary["headline"] in output
    assert "synthetic append failure" not in output
    if flush_outcome == "failure":
        assert observe(case.agent) == ()
        # A later clean, non-establishing operation must not repair this failure.
        with evidence.runtime_evidence_transition(case.agent) as transition:
            transition.complete(True, reestablished=False)
        assert observe(case.agent) == ()
        epoch = case.old.session_reset_epoch
        case.agent.reset_session_state()
        recovered, = observe(case.agent)
        assert recovered.session_reset_epoch == epoch + 1
    else:
        recovered, = observe(case.agent)
    assert recovered.session_id == child
    assert recovered.scope_generation > case.old.scope_generation
    assert case.handoff_checks == [(True, True, ())]


@pytest.mark.parametrize("parent_flush_fails", [False, True])
def test_normal_compress_child_is_durable_before_cli_flush(handoff_case, parent_flush_fails, capsys):
    case = handoff_case
    case.controls.fail_session = case.parent if parent_flush_fails else None

    case.invoke()

    assert case.returned[0].status == "compressed"
    child = case.agent.session_id
    assert case.cli.session_id == child != case.parent
    assert session_row(case.db, case.parent)["end_reason"] == "compression"
    assert session_row(case.db, child)["parent_session_id"] == case.parent
    case.agent.context_compressor.compress.assert_called_once()
    assert case.events == ["parent-flush", "compressed", "child-flush", "notify"]
    assert case.flushes[0][1] is (False if parent_flush_fails else True)
    sid, result, before, writes = case.flushes[-1]
    assert sid == child and result is True
    assert writes == 0
    assert all(sid == case.parent for sid, _ in case.appends)
    assert _contents(before) == _contents(case.cli.conversation_history)
    assert _contents(before)[-2:] == _contents(case.history[-2:])
    assert _contents(conversation(case.db, child)) == _contents(before)
    assert all(m.get("_db_persisted") is True for m in case.cli.conversation_history)
    assert case.returned[0].summary["headline"] in capsys.readouterr().out
    if parent_flush_fails:
        assert observe(case.agent) == ()  # Successful CLI flush cannot heal the earlier D1 failure.
        case.agent.reset_session_state()
    current, = observe(case.agent)
    assert current.session_id == child
    assert case.handoff_checks == [(True, True, ())]
