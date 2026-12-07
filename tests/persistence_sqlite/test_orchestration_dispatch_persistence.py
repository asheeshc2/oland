"""M2-D Phase 2A: immutable dispatch identity and claim lifecycle persistence."""

from __future__ import annotations

import concurrent.futures
import sqlite3
from types import SimpleNamespace

import pytest

from agent.orchestration.contracts import (
    EventType,
    ExecutionState,
    PrivacyClass,
    RiskClass,
    TaskContract,
    WorkerProfile,
    WorkerProfileState,
    compute_intent_fingerprint,
)
from persistence.sqlite.orchestration import OrchestrationIdempotencyConflict
from persistence.sqlite._orchestration_bridge import observe_terminal


NOW = 1_800_000_100.0


def _task():
    intent = {
        "principal_id": "m2d-user",
        "objective": "Run an isolated dispatch acceptance test",
        "privacy_class": PrivacyClass.INTERNAL,
        "risk_class": RiskClass.LOW,
        "requires_approval": False,
    }
    return TaskContract(
        task_id="m2d-task",
        principal_id=intent["principal_id"],
        idempotency_scope="m2d-test",
        idempotency_key="m2d-task-1",
        objective=intent["objective"],
        payload_fingerprint=compute_intent_fingerprint(**intent),
        created_at=NOW - 20,
        privacy_class=intent["privacy_class"],
        risk_class=intent["risk_class"],
        requires_approval=False,
        session_ref="existing-session-ref",
    )


@pytest.fixture
def dispatch_repo(backend, scope_a):
    store = backend.open(scope_a)
    store.ready()
    repo = store.orchestration
    profile = WorkerProfile(
        profile_id="m2d-worker",
        capabilities=("code_review",),
        max_risk=RiskClass.HIGH,
        max_privacy=PrivacyClass.CONFIDENTIAL,
        state=WorkerProfileState.ENABLED,
    )
    repo.register_worker_profile(profile)
    repo.create_task(_task())
    repo.enqueue("m2d-task", enqueued_at=NOW - 10)
    claim = repo.claim_next("m2d-worker", "m2d-epoch", lease_seconds=120, at=NOW)
    assert claim is not None
    return repo, store, claim


def test_exact_worker_profile_version_is_read_without_falling_forward(dispatch_repo):
    repo, _store, claim = dispatch_repo
    version = repo.get_worker_profile_version(
        claim.worker_profile_id, claim.profile_version
    )
    assert version is not None
    assert version.version == claim.profile_version
    assert version.profile.profile_id == claim.worker_profile_id
    assert (
        repo.get_worker_profile_version(
            claim.worker_profile_id, claim.profile_version + 99
        )
        is None
    )
    with pytest.raises(ValueError):
        repo.get_worker_profile_version(claim.worker_profile_id, 0)


def test_dispatch_intent_is_deterministic_idempotent_and_immutable(dispatch_repo):
    repo, store, claim = dispatch_repo
    request_id = "m2d-" + claim.idempotency_token
    intent = repo.record_dispatch_intent(
        claim.claim_id, claim.scheduler_epoch, request_id, at=NOW + 1
    )
    assert intent.claim_id == claim.claim_id
    assert intent.task_id == claim.task_id
    assert intent.dispatch_request_id == request_id
    assert (
        intent.payload_fingerprint == repo.get_task(claim.task_id).payload_fingerprint
    )
    assert (
        repo.record_dispatch_intent(
            claim.claim_id, claim.scheduler_epoch, request_id, at=NOW + 2
        )
        == intent
    )
    assert repo.get_dispatch_intent(claim.claim_id) == intent
    assert repo.status_projection(claim.task_id).execution is ExecutionState.DISPATCHED
    with pytest.raises(OrchestrationIdempotencyConflict):
        repo.record_dispatch_intent(
            claim.claim_id, claim.scheduler_epoch, "m2d-different", at=NOW + 3
        )
    with pytest.raises(sqlite3.IntegrityError, match="immutable"):
        store.holder()._execute_write(
            lambda conn: conn.execute(
                "UPDATE orchestration_dispatch_intents SET dispatch_request_id='changed' WHERE claim_id=?",
                (claim.claim_id,),
            )
        )
    with pytest.raises(sqlite3.IntegrityError, match="immutable"):
        store.holder()._execute_write(
            lambda conn: conn.execute(
                "DELETE FROM orchestration_dispatch_intents WHERE claim_id=?",
                (claim.claim_id,),
            )
        )


def test_concurrent_dispatch_intent_writers_converge_on_one_identity(dispatch_repo):
    repo, store, claim = dispatch_repo
    request_id = "m2d-" + claim.idempotency_token

    def record(index):
        return repo.record_dispatch_intent(
            claim.claim_id, claim.scheduler_epoch, request_id, at=NOW + index + 1
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        intents = list(pool.map(record, range(8)))
    assert len(set(intents)) == 1
    count = store.holder()._read_one(
        "SELECT COUNT(*) AS count FROM orchestration_dispatch_intents WHERE claim_id=?",
        (claim.claim_id,),
    )["count"]
    assert count == 1


def test_dispatch_intent_is_epoch_and_lease_fenced(dispatch_repo):
    repo, _store, claim = dispatch_repo
    request_id = "m2d-" + claim.idempotency_token
    with pytest.raises(ValueError, match="epoch"):
        repo.record_dispatch_intent(
            claim.claim_id, "stale-epoch", request_id, at=NOW + 1
        )
    with pytest.raises(ValueError, match="live lease"):
        repo.record_dispatch_intent(
            claim.claim_id, claim.scheduler_epoch, request_id, at=claim.lease_expires_at
        )
    assert repo.get_dispatch_intent(claim.claim_id) is None


def test_reconciliation_blocks_claim_and_is_idempotent(dispatch_repo):
    repo, store, claim = dispatch_repo
    assert (
        repo.require_claim_reconciliation(
            claim.claim_id,
            claim.scheduler_epoch,
            "gateway_response_unknown",
            at=NOW + 1,
        )
        is True
    )
    assert repo.get_claim(claim.claim_id).state == "reconciliation_required"
    row = store.holder()._read_one(
        "SELECT queue_state FROM orchestration_queue WHERE task_id=?", (claim.task_id,)
    )
    assert row["queue_state"] == "reconciliation_required"
    assert (
        repo.require_claim_reconciliation(
            claim.claim_id,
            claim.scheduler_epoch,
            "gateway_response_unknown",
            at=NOW + 2,
        )
        is False
    )
    assert (
        repo.claim_next("m2d-worker", "next-epoch", lease_seconds=120, at=NOW + 3)
        is None
    )


def test_dispatch_target_ref_resolves_its_scheduler_claim(dispatch_repo):
    repo, _store, claim = dispatch_repo
    repo.record_dispatch_intent(
        claim.claim_id,
        claim.scheduler_epoch,
        "m2d-" + claim.idempotency_token,
        at=NOW + 1,
    )
    from agent.orchestration.contracts import NativeOwnerType, NativeTaskRef

    repo.attach_native_ref(
        claim.task_id,
        NativeTaskRef(
            NativeOwnerType.ADMISSION,
            "gateway-admission-123",
            "dispatch_target",
            NOW + 2,
            parent_native_id=claim.claim_id,
        ),
        ref_id="m2d-target-admission-123",
    )

    assert repo.claim_for_native_admission("gateway-admission-123") == claim
    assert repo.claim_for_native_admission("unrelated-admission") is None


def test_native_terminal_observer_settles_the_linked_dispatch_claim(
    dispatch_repo, monkeypatch
):
    monkeypatch.setattr(
        "persistence.sqlite._orchestration_bridge.time.time", lambda: NOW + 3
    )
    repo, store, claim = dispatch_repo
    repo.record_dispatch_intent(
        claim.claim_id,
        claim.scheduler_epoch,
        "m2d-" + claim.idempotency_token,
        at=NOW + 1,
    )
    from agent.orchestration.contracts import NativeOwnerType, NativeTaskRef

    repo.attach_native_ref(
        claim.task_id,
        NativeTaskRef(
            NativeOwnerType.ADMISSION,
            "gateway-terminal-admission",
            "dispatch_target",
            NOW + 2,
            parent_native_id=claim.claim_id,
        ),
        ref_id="m2d-terminal-target",
    )
    admission = SimpleNamespace(
        admission_id="gateway-terminal-admission",
        principal_id="m2d-user",
        target_session_id="existing-session-ref",
        intent="queue",
        payload={"text": "transient source"},
        generation=3,
        owner_epoch=1,
    )

    observe_terminal(repo, admission, outcome="completed")

    assert repo.get_claim(claim.claim_id).state == "settled"
    assert (
        repo.status_projection(claim.task_id).execution
        is ExecutionState.EXECUTION_SUCCEEDED
    )
    queue = store.holder()._read_one(
        "SELECT queue_state,active_claim_id FROM orchestration_queue WHERE task_id=?",
        (claim.task_id,),
    )
    assert queue["queue_state"] == "settled"
    assert queue["active_claim_id"] is None


def test_settlement_requires_dispatch_intent_and_is_terminal_idempotent(dispatch_repo):
    repo, store, claim = dispatch_repo
    with pytest.raises(ValueError, match="dispatch intent"):
        repo.settle_claim(
            claim.claim_id, claim.scheduler_epoch, "completed", at=NOW + 1
        )

    repo.record_dispatch_intent(
        claim.claim_id,
        claim.scheduler_epoch,
        "m2d-" + claim.idempotency_token,
        at=NOW + 1,
    )
    assert (
        repo.settle_claim(
            claim.claim_id, claim.scheduler_epoch, "completed", at=NOW + 2
        )
        is True
    )
    assert repo.get_claim(claim.claim_id).state == "settled"
    assert (
        repo.status_projection(claim.task_id).execution
        is ExecutionState.EXECUTION_SUCCEEDED
    )
    queue = store.holder()._read_one(
        "SELECT queue_state,active_claim_id FROM orchestration_queue WHERE task_id=?",
        (claim.task_id,),
    )
    assert queue["queue_state"] == "settled"
    assert queue["active_claim_id"] is None
    assert (
        repo.settle_claim(
            claim.claim_id, claim.scheduler_epoch, "completed", at=NOW + 3
        )
        is False
    )
    with pytest.raises(OrchestrationIdempotencyConflict):
        repo.settle_claim(claim.claim_id, claim.scheduler_epoch, "failed", at=NOW + 4)
    with pytest.raises(ValueError, match="terminal"):
        repo.settle_claim(claim.claim_id, claim.scheduler_epoch, "unknown", at=NOW + 5)


def test_reconciliation_required_claim_can_settle_from_native_terminal_evidence(
    dispatch_repo,
):
    repo, _store, claim = dispatch_repo
    repo.record_dispatch_intent(
        claim.claim_id,
        claim.scheduler_epoch,
        "m2d-" + claim.idempotency_token,
        at=NOW + 1,
    )
    repo.require_claim_reconciliation(
        claim.claim_id, claim.scheduler_epoch, "gateway_lookup_unknown", at=NOW + 2
    )
    assert (
        repo.settle_claim(claim.claim_id, claim.scheduler_epoch, "failed", at=NOW + 3)
        is True
    )
    assert repo.get_claim(claim.claim_id).state == "settled"
    assert repo.status_projection(claim.task_id).execution is ExecutionState.FAILED
