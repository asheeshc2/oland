"""Regression coverage for strict child tool scopes and Qwen JSON tool-call recovery."""

import json
from types import SimpleNamespace
from unittest.mock import patch

from agent.turn_response_intake import (
    _parse_scoped_json_tool_call,
    _recover_scoped_json_tool_call,
)


def test_explicit_child_scope_never_inherits_unlisted_mcp_tools_even_when_enabled():
    from tools.delegate_tool_toolsets import _resolve_child_toolsets

    parent = SimpleNamespace(
        enabled_toolsets=["web", "browser", "mcp-MiniMax"], disabled_toolsets=None
    )
    with patch(
        "tools.delegate_tool_config._load_config",
        return_value={"inherit_mcp_toolsets": True},
    ):
        enabled, _disabled = _resolve_child_toolsets(parent, ["web"], "leaf")
    assert enabled == ["web"]


def test_child_without_explicit_scope_still_inherits_parent_mcp_tools():
    from tools.delegate_tool_toolsets import _resolve_child_toolsets

    parent = SimpleNamespace(
        enabled_toolsets=["web", "mcp-MiniMax"], disabled_toolsets=None
    )
    enabled, _disabled = _resolve_child_toolsets(parent, None, "leaf")
    assert "web" in enabled and "mcp-MiniMax" in enabled


def test_qwen_json_text_envelope_is_parsed_for_recovery():
    content = '{"name":"read_file","arguments":{"path":"/tmp/qwen-scope-probe.txt"}}'
    assert _parse_scoped_json_tool_call(content, {"read_file"}) == (
        "read_file",
        {"path": "/tmp/qwen-scope-probe.txt"},
    )


def test_qwen_fenced_json_and_string_arguments_are_recognized():
    content = (
        '```json\n{"name":"read_file","arguments":"{\\"path\\":\\"/tmp/a\\"}"}\n```'
    )
    assert _parse_scoped_json_tool_call(content, {"read_file"}) == (
        "read_file",
        {"path": "/tmp/a"},
    )


def test_json_tool_text_outside_current_scope_is_not_recovered_or_executed():
    content = '{"name":"terminal","arguments":{"command":"id"}}'
    assert _parse_scoped_json_tool_call(content, {"read_file"}) is None


def test_plain_json_and_prose_are_not_misclassified():
    assert _parse_scoped_json_tool_call('{"status":"ok"}', {"read_file"}) is None
    assert (
        _parse_scoped_json_tool_call("I will read the file now.", {"read_file"}) is None
    )
    assert (
        _parse_scoped_json_tool_call(
            '{"name":"read_file","arguments":[]}', {"read_file"}
        )
        is None
    )


def test_recovery_promotes_only_in_scope_json_to_structured_tool_call():
    message = SimpleNamespace(
        finish_reason="stop",
        tool_calls=None,
        content='{"name":"read_file","arguments":{"path":"/tmp/a"}}',
    )
    agent = SimpleNamespace(valid_tool_names={"read_file"}, model="qwen2.5-coder:7b")
    assert _recover_scoped_json_tool_call(agent, message) is True
    assert message.finish_reason == "tool_calls"
    assert message.content is None
    assert len(message.tool_calls) == 1
    assert message.tool_calls[0].name == "read_file"
    assert json.loads(message.tool_calls[0].arguments) == {"path": "/tmp/a"}


def test_recovery_refuses_disabled_tool_names():
    message = SimpleNamespace(
        finish_reason="stop",
        tool_calls=None,
        content='{"name":"terminal","arguments":{"command":"id"}}',
    )
    agent = SimpleNamespace(valid_tool_names={"read_file"}, model="qwen2.5-coder:7b")
    assert _recover_scoped_json_tool_call(agent, message) is False
    assert message.finish_reason == "stop" and message.tool_calls is None


def test_normalize_model_response_promotes_scoped_qwen_json_envelope():
    from agent.turn_response_intake import normalize_model_response

    message = SimpleNamespace(
        finish_reason="stop",
        tool_calls=None,
        content='{"name":"read_file","arguments":{"path":"/tmp/a"}}',
    )
    agent = SimpleNamespace(
        _empty_response_retry_hint=None,
        valid_tool_names={"read_file"},
        model="qwen2.5-coder:7b",
        api_mode="chat_completions",
        tool_progress_callback=None,
        quiet_mode=True,
        _codex_incomplete_retries=0,
        _codex_reasoning_only_streak=0,
    )
    with (
        patch("agent.turn_response_intake.normalize_response_for_agent", return_value=message),
        patch("agent.turn_response_intake._fire_post_api_request_hook"),
        patch("hermes_cli.observability.shared_metrics_harness.record_reply_content"),
    ):
        verdict = normalize_model_response(
            agent, response=object(), messages=[], api_messages=[], conversation_history=None,
            api_call_count=1, api_duration=0.0, api_start_time=0.0, api_request_id="test",
            effective_task_id="test", turn_id="test",
        )
    assert verdict.action == "fallthrough"
    assert verdict.finish_reason == "tool_calls"
    assert verdict.assistant_message.tool_calls[0].name == "read_file"
