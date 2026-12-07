"""Pure task contract, idempotency and lifecycle projection tests."""

from __future__ import annotations

import pytest

from agent.orchestration.contracts import (
    AcceptanceState,
    ApprovalState,
    EventType,
    ExecutionState,
    IdempotencyDecision,
    NativeOwnerType,
    NativeTaskRef,
    PrivacyClass,
    RiskClass,
    TaskContract,
    TaskEvent,
    TaskStatusProjection,
    VerificationState,
    compute_intent_fingerprint,
    decide_idempotency,
    derive_user_status,
)
from agent.orchestration.projection import NativeObservation, project_execution_state


def _fingerprint(**overrides):
    values = {
        "principal_id": "user-1",
        "objective": "Review the release",
        "included_scope": ("tests", "docs"),
        "exclusions": ("production deploy",),
        "privacy_class": PrivacyClass.INTERNAL,
        "risk_class": RiskClass.MEDIUM,
        "required_capabilities": ("code_review",),
        "acceptance_criteria": ("tests pass",),
    }
    values.update(overrides)
    return compute_intent_fingerprint(**values)


def _task(**overrides):
    values = {
        "task_id": "task-1",
        "principal_id": "user-1",
        "idempotency_scope": "cli:user-1",
        "idempotency_key": "request-1",
        "objective": "Review the release",
        "payload_fingerprint": _fingerprint(),
        "created_at": 1_800_000_000.0,
    }
    values.update(overrides)
    return TaskContract(**values)


def test_intent_fingerprint_is_stable_and_changes_with_intent():
    assert _fingerprint() == _fingerprint()
    assert _fingerprint() != _fingerprint(objective="Deploy the release")
    assert _fingerprint(included_scope=("docs", "tests")) != _fingerprint()


def test_generated_ids_and_timestamps_are_not_part_of_intent_fingerprint():
    first = _task(task_id="task-a", created_at=1_800_000_000.0)
    second = _task(task_id="task-b", created_at=1_800_000_100.0)
    assert first.payload_fingerprint == second.payload_fingerprint


def test_task_contract_rejects_bad_digest_and_self_parent():
    with pytest.raises(ValueError, match="SHA-256"):
        _task(payload_fingerprint="not-a-digest")
    with pytest.raises(ValueError, match="own parent"):
        _task(parent_task_id="task-1")


def test_native_reference_preserves_owner_and_native_identifier():
    ref = NativeTaskRef(
        owner_type=NativeOwnerType.ADMISSION,
        native_id="admission-123",
        role="primary",
        observed_at=1_800_000_000.0,
    )
    assert ref.owner_type is NativeOwnerType.ADMISSION
    assert ref.native_id == "admission-123"


def test_event_metadata_rejects_secret_and_unbounded_payload_fields():
    base = {
        "event_id": "evt-1",
        "task_id": "task-1",
        "event_type": EventType.TASK_CREATED,
        "source_owner": NativeOwnerType.ORCHESTRATOR,
        "occurred_at": 1_800_000_000.0,
        "recorded_at": 1_800_000_001.0,
    }
    with pytest.raises(ValueError, match="sensitive metadata"):
        TaskEvent(**base, metadata={"api_token": "do-not-store"})
    with pytest.raises(ValueError, match="item limit"):
        TaskEvent(**base, metadata={f"field-{i}": i for i in range(25)})


def test_idempotency_distinguishes_create_replay_and_conflict():
    first = _fingerprint()
    changed = _fingerprint(objective="Different objective")
    assert decide_idempotency(None, first) is IdempotencyDecision.CREATE
    assert decide_idempotency(first, first) is IdempotencyDecision.REPLAY
    assert decide_idempotency(first, changed) is IdempotencyDecision.CONFLICT


@pytest.mark.parametrize(
    ("owner", "status", "expected"),
    [
        (NativeOwnerType.TURN, "started", ExecutionState.RUNNING),
        (NativeOwnerType.TURN, "completed", ExecutionState.EXECUTION_SUCCEEDED),
        (NativeOwnerType.ADMISSION, "queued", ExecutionState.READY),
        (NativeOwnerType.ADMISSION, "unknown", ExecutionState.OUTCOME_UNKNOWN),
        (NativeOwnerType.DELEGATION, "pending", ExecutionState.DISPATCHED),
        (NativeOwnerType.WORKER_EXECUTION, "reserved", ExecutionState.DISPATCHED),
        (NativeOwnerType.API_RUN, "failed", ExecutionState.FAILED),
        (NativeOwnerType.ORCHESTRATOR, "blocked", ExecutionState.BLOCKED),
    ],
)
def test_native_status_projection(owner, status, expected):
    observation = NativeObservation(owner, status, 1_800_000_000.0)
    assert project_execution_state(observation) is expected


def test_unknown_native_status_never_guesses_success():
    observation = NativeObservation(
        NativeOwnerType.DELEGATION, "new_status_not_mapped", 1_800_000_000.0
    )
    assert project_execution_state(observation) is ExecutionState.OUTCOME_UNKNOWN


def test_non_durable_success_is_outcome_unknown():
    observation = NativeObservation(
        NativeOwnerType.DELEGATION, "completed", 1_800_000_000.0, durable=False
    )
    assert project_execution_state(observation) is ExecutionState.OUTCOME_UNKNOWN


def test_delivery_success_is_not_acceptance():
    projection = TaskStatusProjection(
        execution=ExecutionState.EXECUTION_SUCCEEDED,
        verification=VerificationState.NOT_STARTED,
        acceptance=AcceptanceState.NOT_READY,
    )
    assert derive_user_status(projection) == "awaiting_verification"


def test_passed_verification_still_waits_for_acceptance():
    projection = TaskStatusProjection(
        execution=ExecutionState.EXECUTION_SUCCEEDED,
        verification=VerificationState.PASSED,
        acceptance=AcceptanceState.PENDING,
    )
    assert derive_user_status(projection) == "awaiting_acceptance"


def test_accepted_requires_success_and_passed_verification():
    projection = TaskStatusProjection(
        execution=ExecutionState.EXECUTION_SUCCEEDED,
        verification=VerificationState.PASSED,
        acceptance=AcceptanceState.ACCEPTED,
    )
    assert derive_user_status(projection) == "accepted"


def test_approval_and_unknown_outcome_take_precedence():
    pending = TaskStatusProjection(approval=ApprovalState.PENDING)
    unknown = TaskStatusProjection(execution=ExecutionState.OUTCOME_UNKNOWN)
    assert derive_user_status(pending) == "awaiting_approval"
    assert derive_user_status(unknown) == "outcome_unknown"


def test_contract_rejects_mutable_scope_lists_and_non_finite_timestamp():
    with pytest.raises(ValueError, match="immutable tuple"):
        _task(included_scope=["tests"])
    with pytest.raises(ValueError, match="finite positive"):
        _task(created_at=float("nan"))


def test_event_metadata_is_copied_and_immutable():
    metadata = {"attempt": 1}
    event = TaskEvent(
        event_id="evt-immutable",
        task_id="task-1",
        event_type=EventType.TASK_CREATED,
        source_owner=NativeOwnerType.ORCHESTRATOR,
        occurred_at=1_800_000_000.0,
        recorded_at=1_800_000_001.0,
        metadata=metadata,
    )
    metadata["attempt"] = 2
    assert event.metadata["attempt"] == 1
    with pytest.raises(TypeError):
        event.metadata["attempt"] = 3


def test_status_projection_rejects_untyped_axis_values():
    with pytest.raises(ValueError, match="ExecutionState"):
        TaskStatusProjection(execution="completed")
