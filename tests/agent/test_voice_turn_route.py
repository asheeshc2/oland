"""``auxiliary.voice_chat``: a voice turn runs on the voice model, the next turn on the main one.

Two real loopback providers; the agent talks HTTP to both, so the assertion is on what each
server actually received rather than on agent attributes.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from agent import route_verdicts as evidence
from agent import voice_turn_route
from run_agent import AIAgent
from tests.agent.test_route_rejection_evidence import (
    assert_no_swallowed_observer_errors,
    observe,
)
from tests.fakes.fake_llm_provider import FakeLLMServer, Text, write_hermes_home


def _agent(home: Path, main_url: str):
    return AIAgent(
        model="fake-model", provider="custom", base_url=main_url, api_key="sk-fake-e2e",
        quiet_mode=True, skip_context_files=True, skip_memory=True, enabled_toolsets=["memory"],
    )


@pytest.mark.parametrize("voice_window_ok", [True, False])
def test_voice_turn_routes_then_restores(tmp_path, monkeypatch, voice_window_ok):
    with FakeLLMServer([Text("main one"), Text("main two")]) as main, \
            FakeLLMServer([Text("voice reply")]) as voice:
        context = "128000" if voice_window_ok else "1000"
        home = write_hermes_home(tmp_path / ".hermes", main.base_url, extra_config=(
            "auxiliary:\n  voice_chat:\n    provider: custom\n"
            f"    base_url: {voice.base_url}\n    model: voice-model\n    api_key: sk-fake-voice\n"
            "custom_providers:\n  - name: voice\n"
            f"    base_url: {voice.base_url}\n    models:\n      voice-model:\n        context_length: {context}\n"
        ))
        monkeypatch.setenv("HERMES_HOME", str(home))
        agent = _agent(home, main.base_url)

        first = agent.run_conversation("typed question")
        # Verdicts the main route earned: the voice route starts without them, main gets them back.
        agent._stream_options_unsupported = True
        agent._codex_reasoning_replay_enabled, agent._codex_reasoning_replay_rejected = False, True
        agent._voice_turn_pending = True
        spoken = agent.run_conversation("spoken question", conversation_history=first["messages"])
        agent.run_conversation("typed again", conversation_history=spoken["messages"])
        assert agent._stream_options_unsupported is True
        assert (agent._codex_reasoning_replay_enabled, agent._codex_reasoning_replay_rejected) == (False, True)
        assert "stream_options" not in main.main_requests()[-1]

        main_models = [r["model"] for r in main.main_requests()]
        voice_models = [r["model"] for r in voice.main_requests()]
        if voice_window_ok:
            assert voice_models == ["voice-model"]
            assert "stream_options" in voice.main_requests()[0]
            # Unconfigured effort: the voice turn goes out with reasoning off, the main turns untouched.
            assert voice.main_requests()[0]["reasoning_effort"] == "none"
            assert {r["reasoning_effort"] for r in main.main_requests()} == {"medium"}
            assert main_models == ["fake-model", "fake-model"]
            assert spoken["model"] == "voice-model"
        else:  # too large for the voice model's window: the main model answers, nothing compacts
            assert voice_models == []
            assert main_models == ["fake-model"] * 3
        assert agent.model == "fake-model"
        assert agent.base_url.rstrip("/") == main.base_url.rstrip("/")
        assert agent._fallback_activated is False


@pytest.mark.parametrize("model,api_mode,expected", [
    ("gpt-6-astra", "codex_responses", "low"),        # Responses ladder has no "none"
    ("claude-opus-5-5", "anthropic_messages", "low"),  # mandatory thinking
    ("gpt-5.6-sol", "codex_responses", None),          # "none" is on its ladder: stays off
    ("claude-sonnet-4-6", "anthropic_messages", None),  # accepts thinking.type=disabled
])
def test_reasoning_off_falls_to_the_lowest_valid_level(model, api_mode, expected):
    from types import SimpleNamespace

    from agent.voice_turn_route import _voice_reasoning

    agent = SimpleNamespace(model=model, api_mode=api_mode, provider="custom",
                            base_url="https://api.openai.com/v1" if "gpt" in model else "https://api.anthropic.com")
    got = _voice_reasoning(agent, {"enabled": False})
    assert got == ({"enabled": True, "effort": expected} if expected else {"enabled": False})


def test_session_runtime_view_preserves_requested_provider_during_voice_turn():
    from agent.voice_turn_route import session_runtime_view

    main = SimpleNamespace(
        model="voice-model", provider="custom", requested_provider="custom:voice",
        base_url="https://voice.example/v1", api_mode="chat_completions",
        reasoning_config={"enabled": False}, _voice_route_state=None,
    )
    main._voice_route_state = {
        "snapshot": {
            "model": "main-model", "provider": "custom", "requested_provider": "custom:main",
            "base_url": "https://main.example/v1", "api_mode": "chat_completions",
        },
        "reasoning_config": {"enabled": True},
    }
    view = session_runtime_view(main)
    assert (view.provider, view.requested_provider) == ("custom", "custom:main")


def test_voice_usage_never_becomes_the_session_route(tmp_path):
    from persistence.conversation.usage import BillingRoute, TokenCounts, UsageDelta
    from persistence_assembly import open_persistence, profile_scope
    from tests.fixtures.storage_read import session_row
    from tests.fixtures.storage_seed import seed_session

    with open_persistence(profile_scope(home=tmp_path)) as db:
        seed_session(db, "s1", "cli", model="main-model")
        db.usage.queue_usage("s1", UsageDelta(tokens=TokenCounts(input_tokens=10, output_tokens=5), api_call_count=1,
                                              route=BillingRoute(model="voice-model", billing_provider="voicep"),
                                              task="voice_chat"))
        assert db.usage.flush_usage()
        row = session_row(db, "s1")
        assert row["model"] == "main-model"
        assert row["input_tokens"] == 10
        assert db.usage.auxiliary_usage_by_task("s1")["voice_chat"].tokens.input_tokens == 10
        assert db.usage.recent_route("s1") is None


@pytest.mark.parametrize("separate_voice_model", [False, True])
def test_mid_voice_turn_reports_the_sessions_own_route(tmp_path, monkeypatch, separate_voice_model):
    """Desktop adopts session.info's effort/model into the composer that seeds new chats: a live
    voice turn's reasoning-off (and voice model) must never be reported or persisted as the chat's."""
    from agent.voice_turn_route import begin_voice_turn_route, end_voice_turn_route
    from tui_gateway.server import _runtime_model_config, _session_info

    with FakeLLMServer([]) as main, FakeLLMServer([]) as voice:
        extra = ("auxiliary:\n  voice_chat:\n    provider: custom\n"
                 f"    base_url: {voice.base_url}\n    model: voice-model\n    api_key: sk-fake-voice\n"
                 if separate_voice_model else "")
        home = write_hermes_home(tmp_path / ".hermes", main.base_url, extra_config=extra)
        monkeypatch.setenv("HERMES_HOME", str(home))
        agent = _agent(home, main.base_url)
        agent.reasoning_config = {"enabled": True, "effort": "low"}
        agent._voice_turn_pending = True
        begin_voice_turn_route(agent, [{"role": "user", "content": "hi"}], "system")
        try:
            assert agent.reasoning_config == {"enabled": False}  # the voice turn itself still runs off
            assert agent.model == ("voice-model" if separate_voice_model else "fake-model")
            info = _session_info(agent, {})
            persisted = _runtime_model_config(agent)
            assert (info["reasoning_effort"], info["model"]) == ("low", "fake-model")
            assert persisted["reasoning_config"] == {"enabled": True, "effort": "low"}
            assert persisted["model"] == "fake-model"
        finally:
            end_voice_turn_route(agent)
        assert _session_info(agent, {})["reasoning_effort"] == "low"


@pytest.fixture
def cleanup_case(tmp_path, monkeypatch):
    with FakeLLMServer([]) as main, FakeLLMServer([]) as voice:
        home = write_hermes_home(tmp_path / ".hermes", main.base_url, extra_config=(
            "auxiliary:\n  voice_chat:\n    provider: custom\n"
            f"    base_url: {voice.base_url}\n    model: voice-model\n    api_key: sk-fake-voice\n"
        ))
        monkeypatch.setenv("HERMES_HOME", str(home))
        agent = _agent(home, main.base_url)
        reasoning = {"enabled": True, "effort": "low"}
        agent.reasoning_config = dict(reasoning)
        assert len(observe(agent)) == 1  # A coherent real route, not an always-empty observer.
        try:
            yield SimpleNamespace(agent=agent, main=main, voice=voice, reasoning=reasoning)
        finally:
            agent.client.close()


def _start_cleanup_voice_turn(case):
    case.agent._voice_turn_pending = True
    voice_turn_route.begin_voice_turn_route(case.agent, [{"role": "user", "content": "hi"}], "system")
    assert case.agent.model == "voice-model"
    assert "snapshot" in case.agent._voice_route_state


@pytest.mark.parametrize("blocked", [False, True])
def test_reasoning_only_cleanup_preserves_evidence_blocking_and_is_idempotent(cleanup_case, blocked):
    case, agent = cleanup_case, cleanup_case.agent
    agent._voice_route_state = {"reasoning_config": dict(case.reasoning)}
    agent.reasoning_config = {"enabled": False}
    if blocked:
        with evidence.runtime_evidence_transition(agent):
            pass
        assert observe(agent) == ()
    voice_turn_route.end_voice_turn_route(agent)
    assert agent.reasoning_config == case.reasoning
    assert agent._voice_route_state is None
    assert agent._turn_route_task == ""
    assert agent.model == "fake-model"
    records = observe(agent)
    assert bool(records) is (not blocked)
    voice_turn_route.end_voice_turn_route(agent)
    assert evidence.get_runtime_rejection_evidence(agent) == records
    assert bool(observe(agent)) is (not blocked)
    agent.reset_session_state()
    assert len(observe(agent)) == 1


@pytest.mark.parametrize("previously_blocked", [False, True])
def test_successful_voice_cleanup_reestablishes_the_restored_route(cleanup_case, previously_blocked):
    case, agent = cleanup_case, cleanup_case.agent
    _start_cleanup_voice_turn(case)
    snapshot = agent._voice_route_state["snapshot"]
    if previously_blocked:
        with evidence.runtime_evidence_transition(agent):
            pass
    voice_turn_route.end_voice_turn_route(agent)
    assert (agent.provider, agent.requested_provider, agent.model, agent.base_url, agent.api_mode) == tuple(
        snapshot[name] for name in ("provider", "requested_provider", "model", "base_url", "api_mode"))
    assert str(agent.client.base_url).rstrip("/") == case.main.base_url.rstrip("/")
    assert agent.reasoning_config == case.reasoning
    assert agent._fallback_activated is False
    assert agent._voice_route_state is None and agent._turn_route_task == ""
    # A standalone successful establishment may heal an old block under the existing API.
    restored, = observe(agent)
    assert restored.submitted_model == snapshot["model"]
    voice_turn_route.end_voice_turn_route(agent)
    assert evidence.get_runtime_rejection_evidence(agent) == (restored,)
    assert case.main.main_requests() == case.voice.main_requests() == []


@pytest.mark.parametrize("failure", ["reinstall", "reasoning_floor"])
def test_failed_voice_cleanup_preserves_warning_fallback_and_blocking(cleanup_case, monkeypatch, caplog, failure):
    from agent import auxiliary_reasoning_floor

    case, agent = cleanup_case, cleanup_case.agent
    _start_cleanup_voice_turn(case)
    calls = []

    def fail(*args):
        calls.append(failure)
        raise RuntimeError("controlled voice restoration failure")

    if failure == "reinstall":
        monkeypatch.setattr(voice_turn_route, "_reinstall", fail)
    else:
        agent._reasoning_floor_required = True
        monkeypatch.setattr(auxiliary_reasoning_floor, "remember_reasoning_floor", fail)
    voice_turn_route.end_voice_turn_route(agent)
    assert calls == [failure]
    assert "Voice turn route restore failed; the next turn re-resolves the main runtime" in caplog.text
    assert agent._fallback_activated is True
    assert agent.reasoning_config == case.reasoning
    assert agent._voice_route_state is None and agent._turn_route_task == ""
    assert observe(agent) == ()
    voice_turn_route.end_voice_turn_route(agent)
    assert calls == [failure] and agent._fallback_activated is True
    assert observe(agent) == ()
    agent.reset_session_state()
    assert len(observe(agent)) == 1


def test_successful_voice_cleanup_cannot_heal_an_enclosing_transition_failure(cleanup_case):
    case, agent = cleanup_case, cleanup_case.agent
    _start_cleanup_voice_turn(case)
    with evidence.runtime_evidence_transition(agent) as outer:
        evidence.fail_runtime_evidence_transition(agent)
        voice_turn_route.end_voice_turn_route(agent)
        assert agent.model == "fake-model"
        assert observe(agent) == ()
        outer.complete()
    assert observe(agent) == ()
    agent.reset_session_state()
    assert len(observe(agent)) == 1
