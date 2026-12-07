"""Startup recovery reconciliation for Module 1 task correlation."""

from __future__ import annotations

from agent.orchestration.contracts import EventType, ExecutionState, NativeOwnerType
from gateway.session_orchestration_recovery import reconcile_unknown_admissions
from tests.fixtures.storage_seed import seed_session
from tests.gateway.fixtures.storage_handles import storage_handle


def test_boot_recovery_reconciles_unknown_native_admission_once(tmp_path):
    store = storage_handle(tmp_path)
    try:
        seed_session(store, "module1-recovery", "telegram")
        first_epoch = store.runtime.begin_epoch(instance_id="module1-before-restart")
        admitted, _ = store.admissions.admit(
            epoch=first_epoch,
            principal_id="module1-recovery-principal",
            session_id="module1-recovery",
            request_id="module1-recovery-request",
            payload={"text": "private prompt remains outside the task ledger"},
        )
        claimed = store.admissions.claim(
            epoch=first_epoch, session_id="module1-recovery"
        )
        assert claimed is not None

        next_epoch = store.runtime.begin_epoch(instance_id="module1-after-restart")
        assert store.admissions.recover(epoch=next_epoch) == 1

        assert reconcile_unknown_admissions(store) == 1
        task_id = "admission-" + admitted.admission_id
        task = store.orchestration.get_task(task_id)
        assert task is not None
        assert "private prompt" not in repr(task)
        assert (
            store.orchestration.status_projection(task_id).execution
            is ExecutionState.OUTCOME_UNKNOWN
        )

        events = store.orchestration.events(task_id)
        assert any(event.event_type is EventType.RECOVERY_REQUIRED for event in events)
        assert any(
            event.event_type is EventType.EXECUTION_STATE_CHANGED
            and event.metadata.get("state") == ExecutionState.OUTCOME_UNKNOWN.value
            for event in events
        )
        assert any(
            ref.owner_type is NativeOwnerType.ADMISSION
            and ref.native_id == admitted.admission_id
            for ref in store.orchestration.native_refs(task_id)
        )

        before = len(events)
        assert reconcile_unknown_admissions(store) == 1
        assert len(store.orchestration.events(task_id)) == before
    finally:
        store.close()
