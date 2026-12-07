"""End-to-end durability test for Module 1 task lifecycle across backend reopen."""

from __future__ import annotations

from agent.orchestration.contracts import (
    EventType,
    ExecutionState,
    NativeOwnerType,
    PrivacyClass,
    RiskClass,
    TaskContract,
    TaskEvent,
    compute_intent_fingerprint,
)
from persistence import ProfileScope
from persistence.sqlite import SQLiteBackend


def test_task_lifecycle_survives_backend_restart(tmp_path):
    scope = ProfileScope(profile_dir=tmp_path, name="module1-e2e")
    db_path = tmp_path / "state.db"
    backend = SQLiteBackend({scope.hermes_home_key: db_path})
    store = backend.open(scope)
    store.ready()
    repo = store.orchestration

    created_at = 1_800_000_000.0
    intent = dict(
        principal_id="module1-e2e-principal",
        objective="Module 1 end-to-end recovery verification",
        included_scope=("task lifecycle", "sqlite persistence"),
        exclusions=("production actions",),
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.LOW,
        required_capabilities=("orchestration_test",),
        acceptance_criteria=("task and lifecycle survive backend reopen",),
        requires_approval=False,
    )
    task = TaskContract(
        task_id="module1-e2e-task",
        principal_id=intent["principal_id"],
        idempotency_scope="module1-e2e",
        idempotency_key="module1-e2e-request",
        objective=intent["objective"],
        payload_fingerprint=compute_intent_fingerprint(**intent),
        created_at=created_at,
        included_scope=intent["included_scope"],
        exclusions=intent["exclusions"],
        privacy_class=intent["privacy_class"],
        risk_class=intent["risk_class"],
        required_capabilities=intent["required_capabilities"],
        acceptance_criteria=intent["acceptance_criteria"],
        requires_approval=intent["requires_approval"],
    )

    recovered_backend = None
    try:
        first, fresh = repo.create_task(task)
        assert fresh is True
        assert first == task

        replay, fresh = repo.create_task(task)
        assert fresh is False
        assert replay == task

        running = TaskEvent(
            event_id="module1-e2e-running",
            task_id=task.task_id,
            event_type=EventType.EXECUTION_STATE_CHANGED,
            source_owner=NativeOwnerType.ORCHESTRATOR,
            occurred_at=created_at + 10,
            recorded_at=created_at + 10,
            metadata={"state": ExecutionState.RUNNING.value},
        )
        assert repo.add_event(running) is True
        assert repo.add_event(running) is False
        assert repo.status_projection(task.task_id).execution is ExecutionState.RUNNING

        completed = TaskEvent(
            event_id="module1-e2e-completed",
            task_id=task.task_id,
            event_type=EventType.EXECUTION_STATE_CHANGED,
            source_owner=NativeOwnerType.WORKER_EXECUTION,
            occurred_at=created_at + 20,
            recorded_at=created_at + 20,
            metadata={"state": ExecutionState.EXECUTION_SUCCEEDED.value},
        )
        assert repo.add_event(completed) is True
        assert (
            repo.status_projection(task.task_id).execution
            is ExecutionState.EXECUTION_SUCCEEDED
        )
        assert len(repo.events(task.task_id)) == 3

        # Close and reconstruct the backend as a process restart would.
        backend.close()
        recovered_backend = SQLiteBackend({scope.hermes_home_key: db_path})
        recovered_store = recovered_backend.open(scope)
        recovered_store.ready()
        recovered_repo = recovered_store.orchestration

        assert recovered_repo.get_task(task.task_id) == task
        assert recovered_repo.create_task(task) == (task, False)
        assert (
            recovered_repo.status_projection(task.task_id).execution
            is ExecutionState.EXECUTION_SUCCEEDED
        )
        recovered_events = recovered_repo.events(task.task_id)
        assert len(recovered_events) == 3
        assert recovered_events[0].event_type is EventType.TASK_CREATED
        assert [item.event_id for item in recovered_events[1:]] == [
            "module1-e2e-running",
            "module1-e2e-completed",
        ]
        assert (
            recovered_store.holder()._conn.execute("PRAGMA quick_check").fetchone()[0]
            == "ok"
        )
    finally:
        if recovered_backend is not None:
            recovered_backend.close()
        backend.close()
