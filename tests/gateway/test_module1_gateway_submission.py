"""A real SessionAuthority submission creates and settles its Module 1 task record."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from agent.orchestration.contracts import EventType, ExecutionState, NativeOwnerType
from gateway.config import Platform
from gateway.session import SessionSource
from gateway.session_authority import LiveSession, SessionAuthority
from gateway.session_contract import SessionActor, SessionRef, Submission
from tests.fixtures.storage_seed import seed_session
from tests.gateway.fixtures.storage_handles import storage_handle


@pytest.mark.asyncio
async def test_gateway_submit_runs_and_settles_correlated_orchestration_task(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    store = storage_handle(tmp_path)
    seed_session(store, "module1-gateway", "telegram")

    async def handle(event):
        return "Runtime integration test completed"

    runner = SimpleNamespace(
        _draining=False,
        config=SimpleNamespace(multiplex_profiles=False),
        _adapter_for_source=lambda source: None,
        _handle_message=handle,
    )
    authority = SessionAuthority(
        runner,
        profile_id="p",
        instance_id="module1-runtime-integration",
        epoch=store.runtime.begin_epoch(instance_id="module1-runtime-integration"),
        persistence=store,
    )
    source = SessionSource(
        platform=Platform.TELEGRAM, chat_id="module1-chat", user_id="human"
    )
    authority.sessions["module1-gateway"] = LiveSession(source, "module1-route")

    try:
        actor = SessionActor("human", "p", frozenset({"session:submit"}), "transport")
        submission = Submission(
            "module1-request",
            SessionRef("p", "module1-gateway"),
            {"text": "private input must not be copied to task ledger"},
            "queue",
        )
        receipt = await authority.submit(actor, submission)
        await asyncio.wait_for(authority.sessions["module1-gateway"].task, timeout=10)

        task_id = "admission-" + receipt.admission_id
        task = store.orchestration.get_task(task_id)
        assert task is not None
        assert "private input" not in repr(task)
        assert (
            store.orchestration.status_projection(task_id).execution
            is ExecutionState.EXECUTION_SUCCEEDED
        )

        events = store.orchestration.events(task_id)
        assert any(event.event_type is EventType.TASK_CREATED for event in events)
        assert any(
            event.event_type is EventType.EXECUTION_STATE_CHANGED
            and event.metadata.get("state") == ExecutionState.RUNNING.value
            for event in events
        )
        assert any(
            event.event_type is EventType.EXECUTION_STATE_CHANGED
            and event.metadata.get("state") == ExecutionState.EXECUTION_SUCCEEDED.value
            for event in events
        )
        refs = store.orchestration.native_refs(task_id)
        assert any(
            ref.owner_type is NativeOwnerType.ADMISSION
            and ref.native_id == receipt.admission_id
            for ref in refs
        )
        assert any(
            ref.owner_type is NativeOwnerType.TURN and ref.native_id.endswith(":1")
            for ref in refs
        )
    finally:
        store.close()
