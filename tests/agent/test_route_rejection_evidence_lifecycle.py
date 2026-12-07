"""Phase 2B-1 ownership, transition and worker-lifetime contracts.

These tests exercise the real guards and selected production lifecycle entry points.
They do not launch the complete CLI, middleware stack, or stream watchdog; those
end-to-end integrations need separate coverage. Worker ordering uses events, not sleeps.
"""

import asyncio
from contextlib import ExitStack, contextmanager, nullcontext
from contextvars import copy_context
from copy import copy
import threading
from types import MethodType, SimpleNamespace
from unittest.mock import Mock

import pytest
import httpx
from openai import APIStatusError

from agent import route_verdicts as evidence
from agent.activity_tracking import ActivityTrackingMixin
from agent.agent_runtime_helpers import _restore_switch_snapshot
from agent.chat_completion_helpers import _StreamingCall
from agent.client_lifecycle import ClientLifecycleMixin
from agent import compression_automation, conversation_compression as compression
from agent.interrupt_control import InterruptControlMixin
from agent.session_persistence import SessionPersistenceMixin
from agent.turn_facade_lease import DurableTurnLease
from hermes_cli import cli_model_switch_mixin, cli_session_mixin
from tests.agent.test_route_rejection_evidence import (
    _status_error,
    active_call,
    agent_factory,  # pytest fixture shared without changing conftest.py
    assert_no_swallowed_observer_errors,
    capture_call,
    observe,
)


@contextmanager
def worker(callback, release):
    """Propagate worker failures and always release/join a bounded test worker."""
    errors = []

    def run():
        try:
            callback()
        except BaseException as error:
            errors.append(error)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        yield thread
    finally:
        release.set()
        thread.join(timeout=10)
        assert not thread.is_alive(), "Evidence worker did not finish"
        if errors:
            raise errors[0]


def reestablish(agent):
    with evidence.runtime_evidence_transition(agent) as transition:
        transition.complete()


@pytest.fixture
def bind_session_reset(monkeypatch):
    from agent import prompt_cache_lifecycle
    from run_agent import AIAgent

    monkeypatch.setattr(prompt_cache_lifecycle, "reset_prompt_cache_session", Mock())
    monkeypatch.setattr(prompt_cache_lifecycle, "session_totals_lock", lambda _agent: nullcontext())

    def bind(agent):
        agent._transition_context_engine_session = MethodType(AIAgent._transition_context_engine_session, agent)
        agent.reset_session_state = MethodType(AIAgent.reset_session_state, agent)

    return bind


@pytest.fixture
def session_command_case(agent_factory, bind_session_reset, monkeypatch):
    import cli as cli_module
    from hermes_cli import cli_commands_mixin as commands, kanban_resume_guard
    from tools import approval_yolo

    def make(command, failure):
        agent = agent_factory()
        bind_session_reset(agent)
        agent.context_compressor = None
        agent._cached_system_prompt = None if failure == "parent_prompt" else "unchanged prompt"
        history = [{"role": "user", "content": "original conversation"}]
        resumed = [{"role": "user", "content": "resumed conversation"}]
        stages = []

        def operation(name, result=None):
            def call(*_args, **_kwargs):
                stages.append((name, evidence.get_runtime_rejection_evidence(agent),
                               evidence.runtime_rejection_scope(agent)))
                if failure == name:
                    raise RuntimeError(f"failed {name}")
                return result
            return Mock(side_effect=call)

        db = SimpleNamespace(
            end_session=operation("end"), get_resume_conversations=operation("load", (resumed, resumed)),
            reopen_session=operation("reopen"), create_session=operation("create"),
            append_messages_batch=operation("copy"),
            set_session_title=operation("title", failure != "title_false"),
            get_session=operation("parent_prompt", {"system_prompt": "stored prompt"}),
        )
        agent._flush_messages_to_session_db = operation("flush")
        agent._invalidate_system_prompt = operation("sync")
        agent._memory_manager = SimpleNamespace(on_session_switch=operation("memory"))
        cli = SimpleNamespace(
            agent=agent, session_id=agent.session_id, conversation_history=history, _session_db=db,
            model=agent.model, max_turns=5, reasoning_config=None,
            _resolve_resume_target=Mock(return_value=("resumed-session", {})),
            _new_session_id=operation("mint", "branch-session"),
            _display_resumed_history=operation("display"),
            _restore_session_cwd=operation("cwd"), _restore_session_yolo=operation("yolo"),
            _restore_session_model=operation("model"),
        )
        monkeypatch.setattr(cli_module, "_sync_process_session_id", operation("process_session"))
        monkeypatch.setattr(kanban_resume_guard, "kanban_resume_refusal", Mock(return_value=None))
        monkeypatch.setattr(commands, "_gateway_open", operation("attach", ("resumed-session", None)))
        monkeypatch.setattr(commands, "_cp", Mock(return_value=None))
        monkeypatch.setattr(approval_yolo, "transfer_session_yolo", operation("transfer"))
        invoke = getattr(commands.CLICommandsMixin, f"_handle_{command}_command")
        return SimpleNamespace(agent=agent, cli=cli, db=db, stages=stages, history=history,
                               resumed=resumed, invoke=lambda: invoke(cli, f"/{command} chosen"))

    return make


@pytest.mark.parametrize("command,failure", [
    ("resume", None), ("resume", "attach"), ("resume", "flush"), ("resume", "end"),
    ("resume", "load"), ("resume", "reopen"), ("resume", "sync"), ("resume", "memory"),
    ("resume", "cwd"), ("resume", "yolo"), ("resume", "model"),
    ("branch", None), ("branch", "mint"), ("branch", "create"), ("branch", "parent_prompt"),
    ("branch", "flush"), ("branch", "end"), ("branch", "copy"), ("branch", "title"), ("branch", "title_false"),
    ("branch", "transfer"), ("branch", "sync"), ("branch", "memory"),
])
def test_session_commands_fence_entire_transition_and_recover(session_command_case, command, failure):
    case = session_command_case(command, failure)
    agent = case.agent
    propagated = {"attach", "load", "sync", "cwd", "yolo", "model", "transfer"}
    with active_call(agent) as stale:
        stale._observe_stream_control_rejection(_status_error())
        old, = evidence.get_runtime_rejection_evidence(agent)
        if failure in propagated:
            with pytest.raises(RuntimeError, match=f"failed {failure}"):
                case.invoke()
        else:
            assert case.invoke() is None
        # Every external operation, including ones after the nested handoff, remains fenced.
        assert case.stages
        assert all(records == () and scope is None for _, records, scope in case.stages)
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        stale._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(agent) == ()
    if failure:
        assert ("title" if failure == "title_false" else failure) in [name for name, *_ in case.stages]
        assert observe(agent) == ()
    else:
        current, = observe(agent)
        assert current.session_id == ("resumed-session" if command == "resume" else "branch-session")
        assert current.scope_generation > old.scope_generation
    if failure == "load":
        assert case.cli.session_id == "resumed-session"
        assert agent.session_id == "session-a"  # preserve the existing partial-failure behavior
    if failure in {"mint", "create"}:
        case.db.end_session.assert_not_called()  # creation still precedes ending the parent
        assert case.cli.session_id == agent.session_id == "session-a"
    if failure is None:
        case.db.end_session.assert_called_once_with("session-a", "resumed_other" if command == "resume" else "branched")
        if command == "resume":
            assert case.cli.conversation_history == case.resumed
        else:
            assert case.cli.conversation_history == case.history
            case.db.set_session_title.assert_called_once_with("branch-session", "chosen")
            copied = case.db.append_messages_batch.call_args.args[1]
            assert [(m["role"], m["content"]) for m in copied] == [("user", "original conversation")]
    # Recovery uses the real reset entry point, without a synthetic establishment or latch repair.
    epoch = agent._session_reset_epoch
    agent.reset_session_state()
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    stale._observe_stream_control_rejection(_status_error())
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    recovered, = observe(agent)
    assert recovered.session_reset_epoch == epoch + 1
    assert recovered.scope_generation > old.scope_generation
    assert recovered.stream_attempt_id > old.stream_attempt_id


@pytest.mark.parametrize("command", ["resume", "branch"])
def test_busy_session_commands_leave_existing_evidence_intact(session_command_case, command):
    case = session_command_case(command, None)
    case.cli._agent_running = True
    before = observe(case.agent)
    assert before
    assert case.invoke() is None
    assert case.stages == []
    assert evidence.get_runtime_rejection_evidence(case.agent) == before


@pytest.mark.parametrize("previous_failure", [False, True])
def test_resume_explicit_refusal_is_non_reestablishing(session_command_case, monkeypatch, previous_failure):
    from hermes_cli import cli_commands_mixin as commands

    case = session_command_case("resume", None)
    agent = case.agent
    old, = observe(agent)
    if previous_failure:
        with evidence.runtime_evidence_transition(agent):
            pass  # An earlier incomplete transition must not be repaired by a refusal.
    refusal = "viewer cannot resume this session"
    gateway_open = Mock(return_value=("resumed-session", refusal))
    end_session = Mock(wraps=commands._end_current_session)
    adopt_session = Mock(wraps=commands._sync_agent_to_session)
    monkeypatch.setattr(commands, "_gateway_open", gateway_open)
    monkeypatch.setattr(commands, "_end_current_session", end_session)
    monkeypatch.setattr(commands, "_sync_agent_to_session", adopt_session)

    assert case.invoke() is None

    gateway_open.assert_called_once_with(case.db, "resumed-session")
    commands._cp.assert_called_once_with(
        f"  {commands._gt('resume.switch_failed')} resumed-session ({refusal})")
    assert case.cli.session_id == agent.session_id == old.session_id
    assert agent._session_reset_epoch == old.session_reset_epoch
    assert case.cli.conversation_history is case.history
    end_session.assert_not_called()
    adopt_session.assert_not_called()
    assert case.stages == []
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    if previous_failure:
        assert observe(agent) == ()
    else:
        current, = observe(agent)
        assert current.session_id == old.session_id
        assert current.session_reset_epoch == old.session_reset_epoch
        assert current.scope_generation > old.scope_generation


@pytest.mark.parametrize("outcome", ["success", "build_failure", "retirement_exception", "incoherent_client"])
@pytest.mark.parametrize("move_endpoint", [False, True])
def test_real_nested_credential_replacement_and_restoration(agent_factory, outcome, move_endpoint):
    agent = agent_factory()
    original = agent.client
    original_key, original_url = agent.api_key, agent.base_url
    target_url = "https://replacement.invalid/v1" if move_endpoint else original_url
    target_key = "replacement-key"
    replacement = agent_factory(
        key="wrong-key" if outcome == "incoherent_client" else target_key, endpoint=target_url).client
    agent._stream_options_unsupported = True
    for name in ("_openai_client_lock", "_client_log_context", "_sync_client_kwargs_credentials",
                 "_replace_primary_openai_client", "_adopt_openai_credentials"):
        setattr(agent, name, MethodType(getattr(ClientLifecycleMixin, name), agent))
    during_build = []

    def create(kwargs, **_options):
        during_build.append((dict(kwargs), evidence.get_runtime_rejection_evidence(agent), observe(agent)))
        if len(during_build) > 1:
            return original
        if outcome == "build_failure":
            raise RuntimeError("construction failed")
        return replacement

    agent._create_openai_client = Mock(side_effect=create)
    agent._retire_shared_openai_client = Mock(
        side_effect=[RuntimeError("retirement failed"), None] if outcome == "retirement_exception" else None)
    with active_call(agent) as stale:
        stale._observe_stream_control_rejection(_status_error())
        old, = evidence.get_runtime_rejection_evidence(agent)
        if outcome == "retirement_exception":
            with pytest.raises(RuntimeError, match="retirement failed"):
                agent._adopt_openai_credentials(target_key, target_url, reason="test-replacement")
        else:
            result = agent._adopt_openai_credentials(target_key, target_url, reason="test-replacement")
            assert result is (outcome != "build_failure")
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        stale._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(agent) == ()
    assert (agent.api_key, agent.base_url) == (target_key, target_url)
    assert agent.client is (original if outcome == "build_failure" else replacement)
    assert agent._stream_options_unsupported is (not move_endpoint)
    assert during_build == [({"api_key": target_key, "base_url": target_url}, (), ())]
    if outcome == "success":
        current, = observe(agent)
        assert current.scope_generation > old.scope_generation
    else:
        assert observe(agent) == ()
        # Even repairing local coherence cannot bypass the failed transition latch.
        agent.api_key, agent.base_url, agent.client = original_key, original_url, original
        agent._sync_client_kwargs_credentials()
        assert observe(agent) == ()

    assert agent._adopt_openai_credentials(original_key, original_url, reason="test-restoration") is True
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    stale._observe_stream_control_rejection(_status_error())
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    fresh, = observe(agent)
    assert fresh.scope_generation > old.scope_generation
    assert fresh.stream_attempt_id > old.stream_attempt_id
    assert len(during_build) == 2
    assert during_build[1][1:] == ((), ())


@pytest.mark.parametrize("failure", [None, "on_session_end", "on_session_reset"])
def test_cli_new_session_failure_stays_blocked_until_real_reset(
    agent_factory, bind_session_reset, monkeypatch, failure,
):
    import cli as cli_module
    from hermes_cli import cli_model_switch_mixin, cli_session_mixin

    agent = agent_factory()
    bind_session_reset(agent)
    engine = SimpleNamespace(on_session_end=Mock(), on_session_reset=Mock())
    if failure:
        getattr(engine, failure).side_effect = RuntimeError("session hook failed")
    agent.context_compressor = engine
    cli = SimpleNamespace(
        agent=agent, session_id=agent.session_id, conversation_history=[{"role": "user", "content": "hello"}],
        _session_db=None, reasoning_config=None, _notify_session_boundary=Mock(),
        _new_session_id=lambda _now: "new-session",
    )
    cli._launch_session_boundary_memory_flush = MethodType(
        cli_session_mixin.CLISessionMixin._launch_session_boundary_memory_flush, cli)
    monkeypatch.setattr(cli_module, "CLI_CONFIG", {"agent": {}})
    monkeypatch.setattr(cli_module, "_sync_process_session_id", Mock())
    monkeypatch.setattr(cli_session_mixin, "_reset_model_to_config_default", Mock())
    monkeypatch.setattr(cli_model_switch_mixin, "_resolve_cli_reasoning", Mock())
    with active_call(agent) as stale:
        stale._observe_stream_control_rejection(_status_error())
        old, = evidence.get_runtime_rejection_evidence(agent)
        cli_session_mixin.CLISessionMixin.new_session(cli, silent=True)
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        stale._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(agent) == ()
    assert (agent.session_id, agent._session_reset_epoch) == ("new-session", 4)
    assert cli.conversation_history == []
    engine.on_session_end.assert_called_once_with("session-a", [{"role": "user", "content": "hello"}])
    engine.on_session_reset.assert_called_once_with()
    if failure:
        assert observe(agent) == ()
        getattr(engine, failure).side_effect = None
    else:
        assert len(observe(agent)) == 1
    agent.reset_session_state()
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    fresh, = observe(agent)
    assert (fresh.session_id, fresh.session_reset_epoch) == ("new-session", 5)
    assert fresh.scope_generation > old.scope_generation


@pytest.mark.parametrize("failure", [None, "parent_flush", "title_transfer"])
def test_compaction_partial_failure_stays_blocked_until_real_reset(
    agent_factory, bind_session_reset, monkeypatch, failure,
):
    from agent import compression_automation, conversation_compression as compression

    agent = agent_factory()
    bind_session_reset(agent)
    agent.context_compressor = None
    agent._session_init_model_config = {}
    agent._anthropic_rejected_thinking = (agent.session_id, set())
    agent._session_db = SimpleNamespace(
        get_session=Mock(return_value={"source": "cli"}),
        get_active_message_watermark=Mock(return_value=0),
        get_session_title=Mock(return_value="Parent title"),
        get_session_title_source=Mock(return_value="user"),
        publish_compression_child=Mock(), set_session_title=Mock(), set_session_title_source=Mock(),
    )
    during_flush = []

    def flush(*_args, **_kwargs):
        during_flush.append((evidence.get_runtime_rejection_evidence(agent), observe(agent)))
        if failure == "parent_flush":
            raise RuntimeError("parent flush failed")

    agent._flush_messages_to_session_db = Mock(side_effect=flush)
    if failure == "title_transfer":
        agent._session_db.set_session_title.side_effect = RuntimeError("title transfer failed")
    monkeypatch.setattr(compression, "mint_session_id", lambda: "compression-child")
    monkeypatch.setattr(compression, "_rebind_session_context", Mock())
    # Automation sidecars are unrelated external effects; keep the actual title-transfer path.
    monkeypatch.setattr(compression_automation, "carry_compression_automation", Mock())
    with active_call(agent) as stale:
        stale._observe_stream_control_rejection(_status_error())
        old, = evidence.get_runtime_rejection_evidence(agent)
        compression._publish_rotated_compaction(
            agent, [], [], new_system_prompt="unchanged prompt",
            lease=SimpleNamespace(holder=None, ttl=30, watermark=None),
            old_session_id=agent.session_id, compressed_user_turn_outcome="already_present",
        )
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        stale._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(agent) == ()
    assert during_flush == [((), ())]
    assert agent.session_id == "compression-child"
    assert agent._session_db_created is True
    agent._session_db.publish_compression_child.assert_called_once()
    agent._session_db.set_session_title.assert_called_once_with("compression-child", "Parent title")
    if failure:
        assert observe(agent) == ()
    else:
        assert len(observe(agent)) == 1
    agent.reset_session_state()
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    fresh, = observe(agent)
    assert fresh.session_id == "compression-child"
    assert fresh.scope_generation > old.scope_generation


@pytest.mark.parametrize("borrow_state", [False, True])
def test_equal_session_ids_do_not_authorize_a_different_owner(agent_factory, borrow_state):
    agent = agent_factory()
    other = copy(agent) if borrow_state else agent_factory()
    with active_call(agent) as call:
        assert call._rejection_attempt is not None
        call.agent = other
        call._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(other) == ()
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        call.agent = agent
        call._observe_stream_control_rejection(_status_error())
    record, = evidence.get_runtime_rejection_evidence(agent)
    if not borrow_state:
        other_record, = observe(other)
        assert other_record.session_id == record.session_id
        assert other_record.owner_id != record.owner_id


@pytest.mark.parametrize("field,value", [
    ("provider", "other-provider"), ("requested_provider", "other-alias"),
    ("model", "other-model"), ("api_mode", "other-mode"),
    ("session_id", "other-session"), ("_session_reset_epoch", 4),
    ("_route_visit", 8), ("_credential_pool_entry_id", "other-entry"), ("client", None),
])
def test_identity_drift_prevents_stale_attempt_publication(agent_factory, field, value):
    """A last-line identity check still rejects drift outside a supported transition."""
    agent = agent_factory()
    with active_call(agent) as call:
        assert call._rejection_attempt is not None
        setattr(agent, field, value)
        call._observe_stream_control_rejection(_status_error())
    assert evidence.get_runtime_rejection_evidence(agent) == ()


@pytest.mark.parametrize("mismatch", ["key", "endpoint", "profile", "opaque_auth"])
def test_incoherent_request_client_or_profile_cannot_supply_an_attempt(agent_factory, monkeypatch, mismatch):
    agent = agent_factory()
    request_client = agent.client
    if mismatch == "key":
        request_client = agent_factory(key="different-key").client
    elif mismatch == "endpoint":
        request_client = agent_factory(endpoint="https://different.invalid/v1").client
    elif mismatch == "profile":
        monkeypatch.setattr(evidence, "hermes_home_key", lambda: "different-profile")
    else:
        request_client._api_key_provider = Mock(side_effect=AssertionError("Must not refresh opaque auth"))
    with active_call(agent, client=request_client) as call:
        assert call._rejection_attempt is None
        call._observe_stream_control_rejection(_status_error())
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    if mismatch == "opaque_auth":
        request_client._api_key_provider.assert_not_called()


@pytest.mark.parametrize("matched", [True, False])
def test_pool_entry_is_recorded_only_when_the_key_match_is_reliable(agent_factory, matched):
    from agent.credential_pool import CredentialPool

    agent = agent_factory()
    # Only the in-memory read interface is needed; avoid the pool constructor's config lookup.
    pool = CredentialPool.__new__(CredentialPool)
    pool._lock = threading.RLock()
    pool._current_id = None
    pool._entries = [SimpleNamespace(id="entry-a", runtime_api_key=agent.api_key)]
    agent._credential_pool = pool
    agent._credential_pool_entry_id = "entry-a" if matched else "stale-id"
    record, = observe(agent)
    assert record.credential_pool_entry_id == ("entry-a" if matched else None)


@pytest.mark.parametrize("field,value", [
    ("is_subagent", True), ("_delegate_depth", 1), ("side_agent", True),
    ("_turn_origin", "background-review"), ("_loop_aux_task", "summary"),
])
def test_auxiliary_and_delegated_owners_are_ineligible(agent_factory, field, value):
    agent = agent_factory()
    setattr(agent, field, value)
    with active_call(agent) as call:
        assert call._rejection_attempt is None
    assert evidence.get_runtime_rejection_evidence(agent) == ()


def test_unscoped_call_cannot_borrow_main_route_authority(agent_factory):
    agent = agent_factory()
    with evidence.runtime_rejection_stream(agent) as (scope, token):
        call = capture_call(agent, scope, token)
        assert call._rejection_attempt is None
        call._observe_stream_control_rejection(_status_error())
    assert evidence.get_runtime_rejection_evidence(agent) == ()


def test_nested_transition_cannot_reopen_capture_before_outer_completion(agent_factory):
    agent = agent_factory()
    old, = observe(agent)
    with evidence.runtime_evidence_transition(agent) as outer:
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        # Invalidation must erase storage, not merely hide stale records behind the accessor.
        assert agent._runtime_rejection_state.records == ()
        with evidence.runtime_evidence_transition(agent) as inner:
            agent.model = "new-model"
            inner.complete()
        assert observe(agent) == ()
        outer.complete()
        assert observe(agent) == ()
    new, = observe(agent)
    assert new.submitted_model == "new-model"
    assert new.scope_generation > old.scope_generation


def test_independent_thread_overlap_with_copied_context_stays_disabled(agent_factory):
    agent = agent_factory()
    entered, release, launch = threading.Event(), threading.Event(), threading.Event()

    def concurrent_transition():
        with evidence.runtime_evidence_transition(agent) as transition:
            entered.set()
            assert release.wait(5), "Overlapping transition was not released"
            transition.complete()

    def copied_context_transition():
        assert launch.wait(5)
        context.run(concurrent_transition)

    # Copying the parent ContextVar stack must not make a different thread look nested.
    with worker(copied_context_transition, release):
        with evidence.runtime_evidence_transition(agent) as outer:
            context = copy_context()
            launch.set()
            assert entered.wait(5)
            outer.complete()
        assert observe(agent) == ()
        release.set()
    assert observe(agent) == ()
    reestablish(agent)
    assert len(observe(agent)) == 1


def test_independent_async_task_overlap_is_not_nested(agent_factory):
    agent = agent_factory()

    async def scenario():
        entered, release = asyncio.Event(), asyncio.Event()

        async def concurrent_transition():
            with evidence.runtime_evidence_transition(agent) as transition:
                entered.set()
                await asyncio.wait_for(release.wait(), timeout=5)
                transition.complete()

        task = None
        try:
            with evidence.runtime_evidence_transition(agent) as outer:
                task = asyncio.create_task(concurrent_transition())
                await asyncio.wait_for(entered.wait(), timeout=5)
                outer.complete()
            assert observe(agent) == ()
        finally:
            release.set()
            if task is not None:
                await asyncio.wait_for(task, timeout=5)

    asyncio.run(scenario())
    assert observe(agent) == ()
    reestablish(agent)
    assert len(observe(agent)) == 1


def test_failed_switch_and_successful_nested_rollback_do_not_restore_evidence(agent_factory):
    agent = agent_factory()
    agent._stream_options_unsupported = True
    saved = {"model": agent.model, "_stream_options_unsupported": True}
    old, = observe(agent)
    with pytest.raises(RuntimeError, match="failed build"):
        with evidence.runtime_evidence_transition(agent):
            agent.model = "candidate"
            try:
                raise RuntimeError("failed build")
            finally:
                _restore_switch_snapshot(agent, saved)
    assert agent.model == saved["model"]
    assert agent._stream_options_unsupported is True
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    assert observe(agent) == ()
    # A subsequent completed restoration is an establishment, not revival of its old evidence.
    _restore_switch_snapshot(agent, saved)
    new, = observe(agent)
    assert new.scope_generation > old.scope_generation


def test_swallowed_nested_failure_and_noop_cannot_reenable_capture(agent_factory):
    agent = agent_factory()
    assert observe(agent)
    with evidence.runtime_evidence_transition(agent) as outer:
        try:
            with evidence.runtime_evidence_failure_guard(agent):
                raise RuntimeError("callback failed")
        except RuntimeError:
            pass
        outer.complete()
    assert observe(agent) == ()
    with evidence.runtime_evidence_transition(agent) as no_op:
        no_op.complete(reestablished=False)
    assert observe(agent) == ()
    reestablish(agent)
    assert len(observe(agent)) == 1


def test_failed_rollback_stays_disabled_despite_legacy_exception_suppression(agent_factory):
    class RejectingRestore(SimpleNamespace):
        def __setattr__(self, name, value):
            if name == "model" and value == "unrestorable":
                raise RuntimeError("restore refused")
            super().__setattr__(name, value)

    agent = RejectingRestore(**vars(agent_factory()))
    evidence.initialize_runtime_rejection_evidence(agent)
    assert observe(agent)
    _restore_switch_snapshot(agent, {"model": "unrestorable"})
    assert agent.model == "arbitrary/model-v2"
    assert observe(agent) == ()
    _restore_switch_snapshot(agent, {"model": "restored-model"})
    record, = observe(agent)
    assert record.submitted_model == "restored-model"


def test_completed_transition_with_incoherent_credentials_stays_disabled(agent_factory):
    agent = agent_factory()
    with evidence.runtime_evidence_transition(agent) as transition:
        agent.api_key = "unbound-key"
        transition.complete()
    assert observe(agent) == ()
    agent.api_key = agent._client_kwargs["api_key"]
    assert observe(agent) == ()  # fixing a field alone is not an establishment
    reestablish(agent)
    assert len(observe(agent)) == 1


def test_same_endpoint_credential_adoption_invalidates_evidence_but_keeps_legacy_verdict(agent_factory):
    agent = agent_factory()
    replacement = agent_factory(key="test-key-b")
    agent._stream_options_unsupported = True
    agent._sync_client_kwargs_credentials = MethodType(ClientLifecycleMixin._sync_client_kwargs_credentials, agent)

    def replace(**_kwargs):
        agent.client = replacement.client
        return True

    agent._replace_primary_openai_client = replace
    with active_call(agent) as stale:
        stale._observe_stream_control_rejection(_status_error())
        old, = evidence.get_runtime_rejection_evidence(agent)
        assert ClientLifecycleMixin._adopt_openai_credentials(
            agent, replacement.api_key, agent.base_url, reason="test-adoption") is True
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        stale._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(agent) == ()
    assert agent._stream_options_unsupported is True
    new, = observe(agent)
    assert new.scope_generation > old.scope_generation


def test_failed_credential_adoption_suppresses_capture_after_manual_rollback(agent_factory):
    agent = agent_factory()
    original_key = agent.api_key
    agent._sync_client_kwargs_credentials = MethodType(ClientLifecycleMixin._sync_client_kwargs_credentials, agent)
    agent._replace_primary_openai_client = Mock(return_value=False)
    assert observe(agent)
    assert ClientLifecycleMixin._adopt_openai_credentials(
        agent, "replacement-key", agent.base_url, reason="test-failure") is False
    agent.api_key = original_key
    agent._sync_client_kwargs_credentials()
    assert observe(agent) == ()
    reestablish(agent)
    assert len(observe(agent)) == 1


def test_session_round_trip_and_reset_epoch_never_revalidate_old_attempt(agent_factory):
    agent = agent_factory()
    with active_call(agent) as old:
        old._observe_stream_control_rejection(_status_error())
        for session_id in ("session-b", "session-a"):
            with evidence.runtime_evidence_transition(agent) as transition:
                with evidence.runtime_session_mutation(agent):
                    agent.session_id = session_id
                    agent._session_reset_epoch += 1
                transition.complete()
            old._observe_stream_control_rejection(_status_error())
            assert evidence.get_runtime_rejection_evidence(agent) == ()
    record, = observe(agent)
    assert (record.session_id, record.session_reset_epoch) == ("session-a", 5)


def test_cli_session_handoff_and_same_id_reset_use_real_reset_epoch(agent_factory, monkeypatch):
    from agent import prompt_cache_lifecycle
    from hermes_cli.cli_session_switch import _sync_agent_to_session
    from run_agent import AIAgent

    agent = agent_factory()
    agent.context_compressor = None
    agent._transition_context_engine_session = MethodType(AIAgent._transition_context_engine_session, agent)
    agent.reset_session_state = MethodType(AIAgent.reset_session_state, agent)
    monkeypatch.setattr(prompt_cache_lifecycle, "reset_prompt_cache_session", Mock())
    monkeypatch.setattr(prompt_cache_lifecycle, "session_totals_lock", lambda _agent: nullcontext())
    cli = SimpleNamespace(agent=agent, conversation_history=[])
    with active_call(agent) as old:
        old._observe_stream_control_rejection(_status_error())
        _sync_agent_to_session(cli, "resumed-session", parent_session_id="session-a", reason="resume")
        old._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(agent) == ()
    first, = observe(agent)
    assert (first.session_id, first.session_reset_epoch) == ("resumed-session", 4)
    agent.reset_session_state()
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    second, = observe(agent)
    assert (second.session_id, second.session_reset_epoch) == ("resumed-session", 5)


@pytest.mark.parametrize("close_boundary", ["request", "stream"])
def test_delayed_worker_cannot_publish_after_owning_scope_closes(agent_factory, close_boundary):
    agent = agent_factory()
    entered, release = threading.Event(), threading.Event()
    start, finished = threading.Event(), threading.Event()

    def delayed_publication():
        assert start.wait(5)
        entered.set()
        assert release.wait(5)
        try:
            call._observe_stream_control_rejection(_status_error())
        finally:
            finished.set()

    # The worker starts after capture and returns only after the selected scope closes.
    with worker(delayed_publication, release):
        with ExitStack() as stream_lifetime:
            with evidence.runtime_rejection_request(agent, "request-a"):
                scope, token = stream_lifetime.enter_context(evidence.runtime_rejection_stream(agent))
                call = capture_call(agent, scope, token)
                assert call._rejection_attempt is not None
                start.set()
                assert entered.wait(5)
                if close_boundary == "stream":
                    stream_lifetime.close()
                    release.set()
                    assert finished.wait(5)
            if close_boundary == "request":
                # Keep the stream token alive: only the parent request has closed.
                release.set()
                assert finished.wait(5)
    assert evidence.get_runtime_rejection_evidence(agent) == ()


@pytest.mark.parametrize("invalidation", ["cancelled", "interrupt", "abandoned", "superseded", "delivered"])
def test_ineligible_physical_attempt_cannot_publish(agent_factory, invalidation):
    agent = agent_factory()
    with active_call(agent) as call:
        captured = call._rejection_attempt
        assert captured is not None
        if invalidation == "cancelled":
            call._cancel_current_stream_attempt("test-cancel")
        elif invalidation == "interrupt":
            call._uncounted_stale_attempt = lambda: 0
            call._shutdown_stale_attempt_socket = Mock()
            call._monitor_interrupted = {"yes": False}
            call._abort_for_interrupt(0.0)
            assert call._request_cancelled["value"] is True
        elif invalidation == "abandoned":
            call._same_attempt_kills = 2
            call._call_done = threading.Event()
            call._abandon_wedged_worker(10.0, captured.number, "stale")
            assert call._call_done.is_set()
        elif invalidation == "superseded":
            call._start_stream_attempt()
            call._rejection_attempt = captured  # a delayed completion from the previous attempt
        else:
            call.deltas_were_sent["yes"] = True
        call._observe_stream_control_rejection(_status_error())
    assert evidence.get_runtime_rejection_evidence(agent) == ()


def test_overlapping_streams_revoke_both_handles_until_reestablishment(agent_factory):
    agent = agent_factory()
    with active_call(agent) as original:
        assert original._rejection_attempt is not None
        with evidence.runtime_rejection_stream(agent) as (other_scope, _token):
            assert other_scope is None
            original._observe_stream_control_rejection(_status_error())
        original._observe_stream_control_rejection(_status_error())
    assert observe(agent) == ()
    reestablish(agent)
    assert len(observe(agent)) == 1


def test_overlapping_main_calls_invalidate_both_owners_of_the_scope(agent_factory):
    agent = agent_factory()
    with active_call(agent) as original:
        assert original._rejection_attempt is not None
        with active_call(agent) as overlapping:
            assert overlapping._rejection_attempt is None
            original._observe_stream_control_rejection(_status_error())
        original._observe_stream_control_rejection(_status_error())
    assert observe(agent) == ()
    reestablish(agent)
    assert len(observe(agent)) == 1


def test_new_stream_token_cannot_authorize_a_superseded_stream_worker(agent_factory):
    agent = agent_factory()
    with evidence.runtime_rejection_request(agent, "shared-logical-request"):
        with evidence.runtime_rejection_stream(agent) as (scope, token):
            old = capture_call(agent, scope, token)
            assert old._rejection_attempt is not None
        with evidence.runtime_rejection_stream(agent) as (scope, token):
            current = capture_call(agent, scope, token)
            assert current._rejection_attempt is not None
            old._observe_stream_control_rejection(_status_error())
            assert evidence.get_runtime_rejection_evidence(agent) == ()
            current._observe_stream_control_rejection(_status_error())
    record, = evidence.get_runtime_rejection_evidence(agent)
    assert (record.api_request_id, record.stream_attempt_id) == ("shared-logical-request", 2)


def test_sequential_scopes_keep_unique_ids_and_reject_stale_or_cancelled_attempts(agent_factory):
    agent = agent_factory()
    request_id = "same-logical-request"
    with active_call(agent, request_id=request_id) as old:
        old._observe_stream_control_rejection(_status_error())
    first, = evidence.get_runtime_rejection_evidence(agent)

    with active_call(agent, request_id=request_id, options={"include_usage": False}) as current:
        assert old._rejection_attempt.number == current._rejection_attempt.number == 1
        # Use a different control so deduplication cannot conceal stale publication.
        old._observe_stream_control_rejection(_status_error({
            "code": "unknown_parameter", "param": "stream_options.include_usage"}))
        assert evidence.get_runtime_rejection_evidence(agent) == (first,)
        current._observe_stream_control_rejection(_status_error())
    records = evidence.get_runtime_rejection_evidence(agent)
    first, second = records
    assert first.api_request_id == second.api_request_id == request_id
    assert first.scope_generation == second.scope_generation
    assert (first.stream_attempt_id, second.stream_attempt_id) == (1, 2)

    with active_call(agent, request_id=request_id, options={}) as cancelled:
        assert cancelled._rejection_attempt.physical_id == 3
        assert cancelled._rejection_attempt.number == 1
        cancelled._cancel_current_stream_attempt("test-cancel")
        cancelled._observe_stream_control_rejection(_status_error())
    assert evidence.get_runtime_rejection_evidence(agent) == records


def test_physical_ids_are_owner_local_and_survive_evidence_invalidation(agent_factory):
    agent, other = agent_factory(), agent_factory()
    first, = observe(agent)
    independent, = observe(other)
    assert first.stream_attempt_id == independent.stream_attempt_id == 1
    assert first.owner_id != independent.owner_id
    reestablish(agent)
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    second, = observe(agent)
    assert second.owner_id == first.owner_id
    assert second.scope_generation > first.scope_generation
    assert second.stream_attempt_id == first.stream_attempt_id + 1


def test_session_mutation_and_publication_share_a_critical_section(agent_factory):
    agent = agent_factory()
    trying, acquired, release = threading.Event(), threading.Event(), threading.Event()
    main_thread = threading.get_ident()
    lock = threading.RLock()

    class SignallingLock:
        def __enter__(self):
            if threading.get_ident() != main_thread:
                trying.set()
            lock.acquire()
            if threading.get_ident() != main_thread:
                acquired.set()
            return self

        def __exit__(self, *_exception):
            lock.release()

    # Observe lock acquisition rather than inferring ordering from short sleeps.
    agent._runtime_rejection_state.lock = SignallingLock()
    with active_call(agent) as call:
        assert call._rejection_attempt is not None
        with worker(lambda: release.wait(5) and call._observe_stream_control_rejection(_status_error()), release):
            with evidence.runtime_session_mutation(agent):
                release.set()
                assert trying.wait(5)
                assert not acquired.is_set()  # the mutator still owns the lock
                agent.session_id = "new-session"
                agent._session_reset_epoch += 1
        assert acquired.is_set()
        assert evidence.get_runtime_rejection_evidence(agent) == ()
    record, = observe(agent)
    assert (record.session_id, record.session_reset_epoch) == ("new-session", 4)


@pytest.fixture
def interrupt_agent(agent_factory, bind_session_reset):
    agent = agent_factory()
    bind_session_reset(agent)
    for name in ("interrupt", "hard_interrupt", "clear_interrupt", "redirect", "steer"):
        setattr(agent, name, MethodType(getattr(InterruptControlMixin, name), agent))
    agent._liveness_activity_lock = MethodType(ActivityTrackingMixin._liveness_activity_lock, agent)
    agent._pending_redirect_lock = threading.Lock()
    agent._pending_redirect = None
    agent._interrupt_requested = False
    agent._hard_interrupt_requested = threading.Event()
    agent._execution_thread_id = None
    agent._active_children_lock = threading.Lock()
    agent._active_children = []
    agent._model_request_active = threading.Event()
    agent._model_request_active.set()
    agent.quiet_mode = True
    agent.context_compressor = None
    agent._create_request_openai_client = lambda **_kwargs: agent.client
    agent._close_request_openai_client = Mock()
    agent._touch_activity = Mock()
    agent._is_provider_stream_parse_error = lambda _error: False
    return agent


def accept_interrupt(agent, kind):
    """Call real admission, including the lease's last-resort acceptance path."""
    if kind == "redirect":
        assert agent.redirect("correct this request") is True
    elif kind == "hard_wrapper":
        assert agent.hard_interrupt() is None
    elif kind == "lease_fallback":
        original = agent.interrupt
        agent.interrupt = Mock(side_effect=RuntimeError("interrupt admission failed"))
        try:
            lease = DurableTurnLease(agent, None, agent.session_id, "test-holder")
            lease.turn_active = True
            lease._interrupt_turn("lease lost")
            agent.interrupt.assert_called_once()
        finally:
            agent.interrupt = original
    else:
        assert agent.interrupt(hard_cancel=kind == "hard", require_generation=0 if kind == "claimed" else None)
    assert agent._interrupt_requested is True


@pytest.mark.parametrize("kind", ["soft", "hard", "hard_wrapper", "claimed", "redirect", "lease_fallback"])
@pytest.mark.parametrize("publication_first", [False, True])
def test_d3_interrupt_orders_actual_sdk_rejection(interrupt_agent, monkeypatch, kind, publication_first):
    agent = interrupt_agent
    submitted, release = threading.Event(), threading.Event()
    original_identity = (agent.session_id, agent._session_reset_epoch, agent.client, agent.api_key, agent._route_visit)

    def reject(_transport, request):
        submitted.set()
        assert release.wait(10), "SDK response was not released"
        return httpx.Response(400, request=request, json={"error": {
            "code": "unsupported_parameter", "param": "stream_options"}})

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", reject)
    with evidence.runtime_rejection_request(agent, "interrupted-request"):
        with evidence.runtime_rejection_stream(agent) as (scope, token):
            kwargs = {"model": agent.model, "messages": [{"role": "user", "content": "hello"}], "stream": True}
            call = _StreamingCall(agent, kwargs, None)
            call._rejection_scope, call._rejection_token = scope, token
            number = call._start_stream_attempt()
            finished = threading.Event()

            def submit():
                try:
                    with pytest.raises(APIStatusError) as caught:
                        call._open_chat_stream(dict(kwargs))  # the only physical capture
                    assert call._handle_stream_error(caught.value, number, 1) is False
                    assert call.result["error"] is caught.value
                finally:
                    finished.set()

            with worker(submit, release):
                assert submitted.wait(10)
                attempt = call._rejection_attempt
                assert attempt is not None
                assert attempt.number == number == attempt.physical_id == 1
                if publication_first:
                    release.set()
                    assert finished.wait(10)
                    old, = evidence.get_runtime_rejection_evidence(agent)
                    assert old.stream_attempt_id == attempt.physical_id
                local_state = (call.stream_attempt_state["current"], set(call.stream_attempt_state["cancelled"]))
                accept_interrupt(agent, kind)
                assert evidence.get_runtime_rejection_evidence(agent) == ()
                assert (call.stream_attempt_state["current"], call.stream_attempt_state["cancelled"]) == local_state
                assert call._request_cancelled["value"] is False  # monitor has not polled yet
                release.set()
                assert finished.wait(10)
            assert evidence.get_runtime_rejection_evidence(agent) == ()
    assert (agent.session_id, agent._session_reset_epoch, agent.client, agent.api_key, agent._route_visit) == original_identity
    assert agent._hard_interrupt_requested.is_set() is (kind in {"hard", "hard_wrapper"})
    assert agent.clear_interrupt() is True
    agent.reset_session_state()  # real, existing recovery; no evidence latch repair
    with active_call(agent) as fresh:
        assert fresh._rejection_attempt.physical_id == attempt.physical_id + 1
        assert fresh._rejection_attempt.number == 1
        fresh._observe_stream_control_rejection(_status_error())
        current = evidence.get_runtime_rejection_evidence(agent)
        assert len(current) == 1
        assert current[0].session_reset_epoch == original_identity[1] + 1
        # A different control prevents deduplication from concealing a stale publication.
        call._observe_stream_control_rejection(_status_error({
            "code": "unknown_parameter", "param": "stream_options.include_usage"}))
        assert evidence.get_runtime_rejection_evidence(agent) == current


@pytest.mark.parametrize("first", ["publication", "interrupt"])
def test_d3_publication_and_acceptance_contend_on_owner_lock(interrupt_agent, first):
    agent = interrupt_agent
    held, contending, release = threading.Event(), threading.Event(), threading.Event()
    role = threading.local()
    state = agent._runtime_rejection_state
    lock = state.lock
    snapshots = []

    class OrderedLock:
        def __enter__(self):
            name = getattr(role, "name", None)
            if name and name != first:
                contending.set()
            lock.acquire()
            if name == first and not held.is_set():
                held.set()
                if not release.wait(10):
                    lock.release()
                    pytest.fail("Contender never reached observation lock")
            return self

        def __exit__(self, *_error):
            if getattr(role, "name", None) == first and not snapshots:
                snapshots.append((bool(state.records), agent._interrupt_requested))
            lock.release()

    with active_call(agent) as call:
        state.lock = OrderedLock()

        def perform(name):
            role.name = name
            if name == "publication":
                call._observe_stream_control_rejection(_status_error())
            else:
                accept_interrupt(agent, "claimed")
                assert evidence.get_runtime_rejection_evidence(agent) == ()

        second = "interrupt" if first == "publication" else "publication"
        with worker(lambda: perform(first), release):
            assert held.wait(10)
            with worker(lambda: perform(second), release):
                assert contending.wait(10)
                release.set()
        assert snapshots == [(first == "publication", first == "interrupt")]
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        call._observe_stream_control_rejection(_status_error())
        assert evidence.get_runtime_rejection_evidence(agent) == ()


def test_d3_multiple_pending_attempts_stay_revoked_in_later_scope(interrupt_agent):
    agent = interrupt_agent
    release = threading.Event()
    ready = [threading.Event(), threading.Event()]
    calls = []

    def complete(index):
        ready[index].set()
        assert release.wait(10)
        calls[index]._observe_stream_control_rejection(_status_error({
            "code": "unknown_parameter", "param": "stream_options.include_usage"}))

    with ExitStack() as workers:
        with active_call(agent) as old:
            calls.append(old)
            workers.enter_context(worker(lambda: complete(0), release))
            assert ready[0].wait(10)
        # The old worker outlives its scope, as an abandoned worker may. The second is still active.
        with active_call(agent) as current:
            calls.append(current)
            workers.enter_context(worker(lambda: complete(1), release))
            assert ready[1].wait(10)
            assert [c._rejection_attempt.physical_id for c in calls] == [1, 2]
            accept_interrupt(agent, "soft")
            assert evidence.get_runtime_rejection_evidence(agent) == ()
        agent.clear_interrupt()
        agent.reset_session_state()
        with active_call(agent) as fresh:
            fresh._observe_stream_control_rejection(_status_error())
            records = evidence.get_runtime_rejection_evidence(agent)
            assert len(records) == 1 and records[0].stream_attempt_id == 3
            release.set()
            workers.close()  # all older completions run while the new scope is live
            assert evidence.get_runtime_rejection_evidence(agent) == records
            assert [c.stream_attempt_state["current"] for c in calls] == [1, 1]
            assert all(c.stream_attempt_state["cancelled"] == set() for c in calls)


@pytest.mark.parametrize("reason", ["stale_generation", "lost_claim", "empty_redirect", "inactive_redirect", "pending_stop"])
def test_d3_unaccepted_interrupt_preserves_evidence(interrupt_agent, reason):
    agent = interrupt_agent
    before = observe(agent)
    assert len(before) == 1
    if reason == "stale_generation":
        assert agent.interrupt(require_generation=1) is False
    elif reason == "lost_claim":
        class Fence:
            commit_in_flight = True

            def cancel_before_commit(self):
                # Progress between reservation and admission invalidates the claim under its real lock.
                with agent._liveness_activity_lock():
                    agent._turn_liveness_activity_generation = 1
                    agent._turn_liveness_abort_claim = None

        agent._active_compression_commit_fence = Fence()
        assert agent.interrupt(hard_cancel=True, require_generation=0) is False
    else:
        if reason == "inactive_redirect":
            agent._model_request_active.clear()
        elif reason == "pending_stop":
            agent._interrupt_requested = True
        assert agent.redirect("" if reason == "empty_redirect" else "correction") is False
    assert evidence.get_runtime_rejection_evidence(agent) == before


def test_d3_interrupt_does_not_reestablish_failed_transition(interrupt_agent):
    agent = interrupt_agent
    assert observe(agent)
    with evidence.runtime_evidence_transition(agent):
        pass
    accept_interrupt(agent, "soft")
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    agent.clear_interrupt()
    assert observe(agent) == ()
    agent.reset_session_state()
    assert len(observe(agent)) == 1


@pytest.fixture
def d1_transition_case(agent_factory, bind_session_reset, session_command_case, monkeypatch):
    def make(path, outcome):
        if path in {"resume", "branch"}:
            case = session_command_case(path, None)
            agent, db, messages, invoke = case.agent, case.db, case.history, case.invoke
            cli = case.cli
        else:
            agent = agent_factory()
            bind_session_reset(agent)
            agent.context_compressor = None
            messages = [{"role": "user", "content": "original conversation"}]
            db = SimpleNamespace(
                get_session=Mock(return_value={"source": "cli"}),
                get_active_message_watermark=Mock(return_value=0),
                get_session_title=Mock(return_value="Parent title"),
                get_session_title_source=Mock(return_value="user"),
                publish_compression_child=Mock(), set_session_title=Mock(), set_session_title_source=Mock(),
                end_session=Mock(), create_session=Mock(),
            )
            cli = None
            if path == "new":
                import cli as cli_module

                cli = SimpleNamespace(
                    agent=agent, session_id=agent.session_id, conversation_history=messages, _session_db=db,
                    model=agent.model, max_turns=5, reasoning_config=None,
                    _notify_session_boundary=Mock(), _discard_session_if_empty=Mock(),
                    _new_session_id=lambda _now: "new-session",
                )
                cli._launch_session_boundary_memory_flush = MethodType(
                    cli_session_mixin.CLISessionMixin._launch_session_boundary_memory_flush, cli)
                monkeypatch.setattr(cli_module, "CLI_CONFIG", {"agent": {}})
                monkeypatch.setattr(cli_module, "_sync_process_session_id", Mock())
                monkeypatch.setattr(cli_session_mixin, "_reset_model_to_config_default", Mock())
                monkeypatch.setattr(cli_model_switch_mixin, "_resolve_cli_reasoning", Mock())
                invoke = lambda: cli_session_mixin.CLISessionMixin.new_session(cli, silent=True)
            else:
                agent._session_init_model_config = {}
                agent._anthropic_rejected_thinking = (agent.session_id, set())
                monkeypatch.setattr(compression, "mint_session_id", lambda: "compression-child")
                monkeypatch.setattr(compression, "_rebind_session_context", Mock())
                monkeypatch.setattr(compression_automation, "carry_compression_automation", Mock())
                invoke = lambda: compression._publish_rotated_compaction(
                    agent, messages, [{"role": "assistant", "content": "summary"}],
                    new_system_prompt="unchanged prompt", lease=SimpleNamespace(holder=None, ttl=30, watermark=None),
                    old_session_id="session-a", compressed_user_turn_outcome="already_present")
        agent._session_db, agent._session_db_created = db, True
        agent._persist_disabled = outcome == "none"
        # A pending current-turn row must be written even when the CLI passes the history as its prefix.
        messages[0]["_persist_after_admission_interrupt"] = True
        writes, results = [], []

        def write(*args, **kwargs):
            sid = kwargs.get("session_id", args[0] if args else None)
            writes.append(sid)
            if outcome == "false" and sid == "session-a":
                raise RuntimeError("parent database write failed")

        db.append_messages_batch = Mock(side_effect=write)
        agent._flush_messages_to_session_db_unlocked = MethodType(
            SessionPersistenceMixin._flush_messages_to_session_db_unlocked, agent)
        real_flush = MethodType(SessionPersistenceMixin._flush_messages_to_session_db, agent)

        def flush(*args, **kwargs):
            if outcome == "raises":
                raise RuntimeError("flush raised")
            synthetic = {"zero": 0, "empty_text": "", "empty_list": []}
            result = synthetic[outcome] if outcome in synthetic else real_flush(*args, **kwargs)
            results.append(result)
            return result

        agent._flush_messages_to_session_db = Mock(side_effect=flush)
        return SimpleNamespace(agent=agent, db=db, cli=cli, messages=messages, invoke=invoke,
                               writes=writes, results=results)

    return make


@pytest.mark.parametrize("path", ["compression", "nested_compression", "new", "resume", "branch"])
@pytest.mark.parametrize("outcome", ["false", "true", "none", "raises", "zero", "empty_text", "empty_list"])
def test_d1_flush_outcomes_preserve_progression_and_sticky_failure(d1_transition_case, path, outcome):
    case = d1_transition_case(path, outcome)
    agent = case.agent
    old, = observe(agent)
    identity = (agent.client, agent.api_key, agent.model, agent._route_visit)
    parent_epoch = agent._session_reset_epoch
    with evidence.runtime_evidence_transition(agent) if path == "nested_compression" else nullcontext() as outer:
        assert case.invoke() is None
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        if outer is not None:
            agent.reset_session_state()  # later successful nested establishment cannot clear root failure
            outer.complete()
    assert (agent.client, agent.api_key, agent.model, agent._route_visit) == identity
    expected_session = {"compression": "compression-child", "nested_compression": "compression-child",
                        "new": "new-session", "resume": "resumed-session", "branch": "branch-session"}[path]
    assert agent.session_id == expected_session
    assert agent._session_reset_epoch == parent_epoch + (path != "compression")
    assert agent._session_db_created is True
    assert [(m["role"], m["content"]) for m in case.messages] == [("user", "original conversation")]
    agent._flush_messages_to_session_db.assert_called_once()
    if outcome in {"true", "false", "none"}:
        expected = {"true": True, "false": False, "none": None}[outcome]
        assert len(case.results) == 1 and case.results[0] is expected
        assert case.writes.count("session-a") == (outcome != "none")
    if "compression" in path:
        case.db.publish_compression_child.assert_called_once()
        published = case.db.publish_compression_child.call_args.kwargs
        assert (published["parent_session_id"], published["child_session_id"]) == ("session-a", "compression-child")
        assert [(m["role"], m["content"]) for m in published["messages"]] == [("assistant", "summary")]
        case.db.set_session_title.assert_called_once_with("compression-child", "Parent title")
    else:
        case.db.end_session.assert_called_once_with(
            "session-a", {"new": "new_session", "resume": "resumed_other", "branch": "branched"}[path])
        assert case.cli.session_id == expected_session
        if path == "new":
            assert case.cli.conversation_history == []
            case.db.create_session.assert_called_once()
    if outcome in {"false", "raises"}:
        assert observe(agent) == ()
    else:
        current, = observe(agent)
        assert current.session_id == expected_session
    agent.reset_session_state()  # actual production reset, after the failed outer transition has exited
    recovered, = observe(agent)
    assert recovered.session_id == expected_session
    assert recovered.scope_generation > old.scope_generation
    assert recovered.stream_attempt_id > old.stream_attempt_id
