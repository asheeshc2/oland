"""Regression tests for tool-guardrail state across committed context rewrites."""

from types import SimpleNamespace

import pytest

from agent.tool_guardrails import ToolCallGuardrailConfig, ToolCallGuardrailController


@pytest.fixture
def controller():
    return ToolCallGuardrailController(
        ToolCallGuardrailConfig(
            hard_stop_enabled=True, no_progress_warn_after=2, no_progress_block_after=2
        )
    )


def _record_read(
    controller, result='{"success":true,"name":"ops","content":"skill body"}'
):
    args = {"name": "ops"}
    assert controller.before_call("skill_view", args).action == "allow"
    controller.after_call("skill_view", args, result, failed=False)
    return args


def test_context_boundary_resets_window_local_repeat_evidence(controller):
    args = {"name": "ops"}
    result = '{"success":true,"name":"ops","content":"skill body"}'
    _record_read(controller, result)
    assert controller.after_call("skill_view", args, result, failed=False).count == 2
    assert controller._no_progress

    controller.reset_read_progress_after_context_boundary()

    assert controller._no_progress == {}
    assert controller._identical_streak_sig is None
    assert controller._identical_streak_result_hash == ""
    assert controller._identical_streak_count == 0
    assert not controller._call_history
    assert controller.before_call("skill_view", args).action == "allow"


def test_context_boundary_preserves_whole_turn_loop_ceiling(controller):
    args = {"name": "ops"}
    result = '{"success":true,"name":"ops","content":"skill body"}'
    _record_read(controller, result)

    # Each boundary evicts the previous body from context. A legitimate reload is
    # allowed, but the same no-content result still accumulates against the whole turn.
    for _ in range(controller.config.no_progress_block_after * 4):
        controller.reset_read_progress_after_context_boundary()
        assert controller.before_call("skill_view", args).action == "allow"
        controller.after_call("skill_view", args, result, failed=False)

    controller.reset_read_progress_after_context_boundary()
    blocked = controller.before_call("skill_view", args)
    assert blocked.action == "block"
    assert blocked.code == "idempotent_no_progress_block"
    assert blocked.count == controller.config.no_progress_block_after * 4


def test_context_boundary_counts_explicit_no_content_dedup_markers(controller):
    args = {"name": "ops"}
    marker = '{"status":"unchanged","dedup":true,"content_returned":false}'
    controller.after_call("skill_view", args, marker, failed=False)
    key = next(iter(controller._no_progress))
    assert controller._turn_no_progress[key] == 1


def test_context_boundary_counts_read_file_guardrail_refusals_as_no_content(controller):
    from agent.tool_guardrails import ToolCallSignature

    args = {"path": "/tmp/unchanged.txt", "offset": 0}
    refusal = (
        '{"error":"BLOCKED: already read","already_read":3,"guardrail_refusal":true}'
    )
    controller.after_call("read_file", args, refusal, failed=False)
    signature = ToolCallSignature.from_call("read_file", args)
    assert controller._turn_no_progress[signature] == 1


def test_context_boundary_preserves_failure_caps_and_persisted_result_state(controller):
    from agent.tool_guardrails import ToolCallSignature

    failure_signature = ToolCallSignature.from_call("read_file", {"path": "a.txt"})
    controller._turn_web_search_count = 7
    controller._turn_subagent_count = 4
    controller._persisted_result_paths["call-1"] = "/tmp/result.txt"
    controller._exact_failure_counts[failure_signature] = 3
    controller._same_tool_failure_counts["terminal"] = 4
    controller._progress_since_failure[failure_signature] = True
    halt = controller._decide(
        "block", "idempotent_no_progress_block", "read_file", 2, failure_signature
    )

    controller.reset_read_progress_after_context_boundary()

    assert controller._turn_web_search_count == 7
    assert controller._turn_subagent_count == 4
    assert controller._persisted_result_paths == {"call-1": "/tmp/result.txt"}
    assert controller._exact_failure_counts[failure_signature] == 3
    assert controller._same_tool_failure_counts["terminal"] == 4
    assert controller._progress_since_failure[failure_signature] is True
    assert controller.halt_decision is halt


def test_committed_compaction_boundary_resets_guardrail_only_when_context_was_rewritten(
    monkeypatch, controller
):
    import agent.conversation_compression as compression

    cache_resets = []
    monkeypatch.setattr(
        compression, "estimate_request_tokens_rough", lambda *a, **k: 123
    )
    monkeypatch.setattr(compression, "set_usage_anchor", lambda *a, **k: None)
    monkeypatch.setattr(
        compression,
        "_reset_read_dedup_caches",
        lambda *a, **k: cache_resets.append((a, k)),
    )

    agent = SimpleNamespace(
        session_id="session-1",
        context_compressor=SimpleNamespace(compression_count=0),
        tools=None,
        _memory_manager=None,
        event_callback=None,
        platform="cli",
        log_prefix="",
        _tool_guardrails=controller,
    )
    _record_read(controller)

    def finish(rewritten):
        return compression._finish_compaction_boundary(
            agent,
            [],
            new_system_prompt="",
            old_session_id=None,
            in_place=False,
            compacted_in_place=False,
            session_commit_succeeded=False,
            defer_context_engine_notification=False,
            compression_made_progress=False,
            compression_used_fallback=False,
            compression_feasibility_skip=False,
            task_id="task-1",
            context_rewritten=rewritten,
        )

    finish(False)
    assert controller._no_progress
    assert len(cache_resets) == 1  # existing dedup reset remains unconditional

    finish(True)
    assert not controller._no_progress
    assert len(cache_resets) == 2


def test_committed_proactive_prune_resets_guardrail(monkeypatch, controller):
    import agent.compaction_events as events
    import agent.turn_preflight as preflight

    cache_resets = []
    monkeypatch.setattr(
        preflight,
        "_reset_read_dedup_caches",
        lambda *a, **k: cache_resets.append((a, k)),
    )
    monkeypatch.setattr(events, "publish_prune", lambda *a, **k: None)

    def prune(messages, *, current_tokens, turn_start=None):
        return [*messages, {"role": "tool", "content": "pruned"}], 1

    agent = SimpleNamespace(
        compression_checkpoint_required=False,
        session_id="session-1",
        _tool_guardrails=controller,
    )
    _record_read(controller)
    result = preflight._proactive_tool_result_prune(
        agent,
        SimpleNamespace(prune_tool_results_only=prune),
        [{"role": "user", "content": "x"}],
        1000,
        effective_task_id="task-1",
    )

    assert len(result) == 2
    assert not controller._no_progress
    assert len(cache_resets) == 1


def test_post_turn_micro_compaction_resets_guardrail(monkeypatch, controller):
    import logging
    import agent.conversation_compression as compression
    from agent.turn_finalizer import _micro_compact_after_turn

    cache_resets = []
    monkeypatch.setattr(
        compression,
        "_reset_read_dedup_caches",
        lambda *a, **k: cache_resets.append((a, k)),
    )

    def micro_compact(messages, *, turn_session_id=None):
        return [*messages, {"role": "assistant", "content": "summary"}]

    compressor = SimpleNamespace(
        _micro_compact_enabled=True,
        _micro_compact=micro_compact,
        _flush_scan_cursor_invalidated=False,
    )
    agent = SimpleNamespace(
        context_compressor=compressor,
        compression_checkpoint_required=False,
        _persist_disabled=False,
        _inflight_turn_session_id=None,
        session_id="session-1",
        _tool_guardrails=controller,
    )
    _record_read(controller)
    messages = [{"role": "user", "content": "hello"}]
    _micro_compact_after_turn(
        agent, messages, "done", logging.getLogger("test"), "task-1"
    )

    assert len(messages) == 2
    assert not controller._no_progress
    assert len(cache_resets) == 1


def test_codex_app_server_native_compaction_resets_guardrail(monkeypatch, controller):
    import agent.compaction_events as events
    import agent.conversation_compression as compression
    from agent import codex_runtime

    cache_resets = []
    monkeypatch.setattr(codex_runtime, "set_usage_anchor", lambda *a, **k: None)
    monkeypatch.setattr(
        compression,
        "_reset_read_dedup_caches",
        lambda *a, **k: cache_resets.append((a, k)),
    )
    monkeypatch.setattr(events, "publish_provider_native", lambda *a, **k: None)

    agent = SimpleNamespace(
        session_id="session-1",
        platform="codex",
        context_compressor=None,
        _current_task_id="task-1",
        _emit_status=lambda *a, **k: None,
        event_callback=None,
        _tool_guardrails=controller,
    )
    _record_read(controller)
    turn = SimpleNamespace(
        compacted=True, thread_id="thread-1", turn_id="turn-1", token_usage_last={}
    )

    assert codex_runtime._record_codex_app_server_compaction(agent, turn) is True
    assert not controller._no_progress
    assert len(cache_resets) == 1


def test_new_turn_resets_whole_turn_no_content_evidence(controller):
    from agent.tool_guardrails import ToolCallSignature

    signature = ToolCallSignature.from_call("skill_view", {"name": "ops"})
    controller._turn_no_progress[signature] = 7
    controller._turn_result_hashes[signature] = {"digest"}

    controller.reset_for_turn()

    assert controller._turn_no_progress == {}
    assert controller._turn_result_hashes == {}


def test_rotated_compression_child_adoption_resets_guardrail(monkeypatch, controller):
    from contextlib import nullcontext
    import agent.conversation_compression as compression

    class SessionDB:
        def get_compression_tip(self, parent_id):
            return "child-session"

        def get_session(self, session_id):
            return {"ended_at": None, "system_prompt": None}

        def get_messages_as_conversation(self, session_id):
            return [{"role": "user", "content": "continued"}]

    cache_resets = []
    monkeypatch.setattr(
        compression, "runtime_session_mutation", lambda agent: nullcontext()
    )
    monkeypatch.setattr(compression, "_rebind_session_context", lambda *a, **k: None)
    monkeypatch.setattr(compression, "_hand_off_metrics_segment", lambda *a, **k: None)
    monkeypatch.setattr(
        compression,
        "_reset_read_dedup_caches",
        lambda *a, **k: cache_resets.append((a, k)),
    )

    agent = SimpleNamespace(
        session_id="parent-session",
        context_compressor=SimpleNamespace(),
        _memory_manager=None,
        _tool_guardrails=controller,
        _current_task_id="task-1",
        platform="cli",
        _gateway_session_key=None,
    )
    _record_read(controller)

    outcome = compression._attempt_compression_child_adoption(
        agent, SessionDB(), "parent-session"
    )

    assert outcome.status == "adopted"
    assert agent.session_id == "child-session"
    assert not controller._no_progress
    assert len(cache_resets) == 1


def test_responses_native_checkpoint_materialization_resets_guardrail(
    monkeypatch, controller
):
    import agent.codex_responses_adapter as adapter
    import agent.chat_completion_helpers as helpers
    import agent.conversation_compression as compression
    from agent import usage_anchor
    import agent.reasoning_carriers as carriers

    cache_resets = []
    monkeypatch.setattr(
        adapter, "has_replayable_native_compaction_checkpoint", lambda *a, **k: True
    )
    monkeypatch.setattr(
        helpers, "_assistant_reasoning_text", lambda *a, **k: "reasoning"
    )
    monkeypatch.setattr(
        helpers, "_assistant_content_for_storage", lambda *a, **k: "hello"
    )
    monkeypatch.setattr(helpers, "stamp_message_timestamp", lambda message: message)
    monkeypatch.setattr(helpers, "redact_reasoning_fields", lambda message: None)
    monkeypatch.setattr(carriers, "carrier_record", lambda *a, **k: None)
    monkeypatch.setattr(usage_anchor, "set_usage_anchor", lambda *a, **k: None)
    monkeypatch.setattr(
        compression,
        "_reset_read_dedup_caches",
        lambda *a, **k: cache_resets.append((a, k)),
    )

    compressor = SimpleNamespace(note_native_compaction_checkpoint=lambda: None)
    agent = SimpleNamespace(
        context_compressor=compressor,
        _current_task_id="task-1",
        session_id="session-1",
        _tool_guardrails=controller,
    )
    _record_read(controller)
    assistant_message = SimpleNamespace(
        content="hello",
        tool_calls=None,
        reasoning_details=None,
        reasoning_content=None,
        model_extra=None,
        codex_reasoning_items=[{"type": "reasoning", "text": "checkpoint"}],
    )

    result = helpers.build_assistant_message(agent, assistant_message, "stop")

    assert result["codex_reasoning_items"] == assistant_message.codex_reasoning_items
    assert not controller._no_progress
    assert len(cache_resets) == 1
