"""Durable cross-channel orchestration task ledger tests."""

from __future__ import annotations

import sqlite3

import pytest

from agent.orchestration.contracts import (
    AcceptanceState,
    ApprovalState,
    EventType,
    EvidenceRef,
    ExecutionState,
    NativeOwnerType,
    NativeTaskRef,
    PrivacyClass,
    RiskClass,
    TaskContract,
    TaskEvent,
    VerificationState,
    compute_intent_fingerprint,
)


def _task(**overrides):
    intent = dict(
        principal_id="user-1",
        objective="Prepare a release report",
        included_scope=("tests", "docs"),
        exclusions=("production deploy",),
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.MEDIUM,
        required_capabilities=("code_review",),
        acceptance_criteria=("tests pass",),
        requires_approval=False,
    )
    fingerprint = compute_intent_fingerprint(**intent)
    values = dict(
        task_id="task-1",
        principal_id="user-1",
        idempotency_scope="cli:user-1",
        idempotency_key="request-1",
        objective=intent["objective"],
        payload_fingerprint=fingerprint,
        created_at=1_800_000_000.0,
        included_scope=intent["included_scope"],
        exclusions=intent["exclusions"],
        privacy_class=intent["privacy_class"],
        risk_class=intent["risk_class"],
        required_capabilities=intent["required_capabilities"],
        acceptance_criteria=intent["acceptance_criteria"],
        requires_approval=intent["requires_approval"],
    )
    values.update(overrides)
    return TaskContract(**values)


@pytest.fixture
def repo(backend, scope_a):
    store = backend.open(scope_a)
    store.ready()
    return store.orchestration, store


def test_create_task_is_atomic_and_idempotent(repo):
    repository, _store = repo
    task = _task()
    created, fresh = repository.create_task(task)
    assert fresh is True
    assert created == task
    replay, fresh = repository.create_task(task)
    assert fresh is False
    assert replay == task
    assert repository.get_task(task.task_id) == task
    events = repository.events(task.task_id)
    assert len(events) == 1
    assert events[0].event_type is EventType.TASK_CREATED


def test_reusing_idempotency_key_for_different_intent_conflicts(repo):
    repository, _store = repo
    repository.create_task(_task())
    changed_fingerprint = compute_intent_fingerprint(
        principal_id="user-1",
        objective="Deploy the release",
        included_scope=("tests", "docs"),
        exclusions=("production deploy",),
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.MEDIUM,
        required_capabilities=("code_review",),
        acceptance_criteria=("tests pass",),
    )
    with pytest.raises(ValueError, match="idempotency key"):
        repository.create_task(
            _task(
                task_id="task-2",
                objective="Deploy the release",
                payload_fingerprint=changed_fingerprint,
            )
        )


def test_native_reference_and_evidence_are_durable(repo):
    repository, _store = repo
    repository.create_task(_task())
    ref = NativeTaskRef(
        NativeOwnerType.ADMISSION, "admission-123", "primary", 1_800_000_010.0
    )
    assert repository.attach_native_ref("task-1", ref, ref_id="ref-1") is True
    assert repository.attach_native_ref("task-1", ref, ref_id="ref-2") is False
    evidence = EvidenceRef(
        "evidence-1",
        "task-1",
        "test_report",
        "file:///reports/test.json",
        "a" * 64,
        128,
        PrivacyClass.INTERNAL,
        1_800_000_020.0,
        "90d",
    )
    assert repository.add_evidence_ref(evidence) is True
    assert repository.add_evidence_ref(evidence) is False
    assert repository.native_refs("task-1") == (ref,)
    assert repository.evidence_refs("task-1") == (evidence,)
    attached = repository.events("task-1")[-1]
    assert attached.event_type is EventType.NATIVE_REF_ATTACHED
    assert attached.native_ref == ref


def test_lifecycle_axes_are_independent_and_aggregate_is_not_stored(repo):
    repository, store = repo
    repository.create_task(_task())
    event = TaskEvent(
        "event-approval",
        "task-1",
        EventType.APPROVAL_STATE_CHANGED,
        NativeOwnerType.ORCHESTRATOR,
        1_800_000_030.0,
        1_800_000_031.0,
        metadata={"state": ApprovalState.APPROVED.value},
    )
    assert repository.add_event(event) is True
    assert repository.add_event(event) is False
    projection = repository.status_projection("task-1")
    assert projection.approval is ApprovalState.APPROVED
    assert projection.execution is ExecutionState.CREATED
    assert projection.verification is VerificationState.NOT_STARTED
    assert projection.acceptance is AcceptanceState.NOT_READY
    stale = TaskEvent(
        "event-approval-stale",
        "task-1",
        EventType.APPROVAL_STATE_CHANGED,
        NativeOwnerType.ORCHESTRATOR,
        1_800_000_029.0,
        1_800_000_029.0,
        metadata={"state": ApprovalState.DENIED.value},
    )
    repository.add_event(stale)
    assert repository.status_projection("task-1").approval is ApprovalState.APPROVED
    columns = {
        row[1]
        for row in store.holder()._conn.execute(
            "PRAGMA table_info(orchestration_tasks)"
        )
    }
    assert "aggregate_status" not in columns


def test_task_intent_and_evidence_references_are_immutable(repo):
    repository, store = repo
    repository.create_task(_task())
    evidence = EvidenceRef(
        "evidence-immutable",
        "task-1",
        "report",
        "file:///report.json",
        "c" * 64,
        32,
        PrivacyClass.INTERNAL,
        1_800_000_010.0,
        "90d",
    )
    repository.add_evidence_ref(evidence)
    ref = NativeTaskRef(
        NativeOwnerType.TURN, "turn-immutable", "primary", 1_800_000_011.0
    )
    repository.attach_native_ref("task-1", ref, ref_id="ref-immutable")
    with pytest.raises(sqlite3.IntegrityError, match="intent is immutable"):
        store.holder()._execute_write(
            lambda conn: conn.execute(
                "UPDATE orchestration_tasks SET objective='rewritten' WHERE task_id='task-1'"
            )
        )
    with pytest.raises(
        sqlite3.IntegrityError, match="evidence references are immutable"
    ):
        store.holder()._execute_write(
            lambda conn: conn.execute(
                "UPDATE orchestration_evidence_refs SET uri='file:///changed' WHERE evidence_id='evidence-immutable'"
            )
        )
    with pytest.raises(sqlite3.IntegrityError, match="native references are immutable"):
        store.holder()._execute_write(
            lambda conn: conn.execute(
                "DELETE FROM orchestration_native_refs WHERE ref_id='ref-immutable'"
            )
        )


def test_event_stream_is_append_only(repo):
    repository, store = repo
    repository.create_task(_task())
    with pytest.raises(sqlite3.IntegrityError, match="append-only"):
        store.holder()._execute_write(
            lambda conn: conn.execute(
                "UPDATE orchestration_events SET metadata_json='{}' WHERE task_id='task-1'"
            )
        )
    with pytest.raises(sqlite3.IntegrityError, match="append-only"):
        store.holder()._execute_write(
            lambda conn: conn.execute(
                "DELETE FROM orchestration_events WHERE task_id='task-1'"
            )
        )
