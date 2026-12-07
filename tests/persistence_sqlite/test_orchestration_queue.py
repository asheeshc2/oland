"""Durable queue, atomic scheduler claims, and conservative lease recovery tests."""

from __future__ import annotations

import concurrent.futures

from persistence import ProfileScope
from persistence.sqlite import SQLiteBackend

import pytest

from agent.orchestration.contracts import (
    DependencyCondition,
    DependencyPolicy,
    NativeOwnerType,
    NativeTaskRef,
    QueuePriority,
    TaskDependency,
    WorkerProfile,
    TaskContract,
    PrivacyClass,
    RiskClass,
    compute_intent_fingerprint,
)


def _task(task_id: str):
    intent = dict(
        principal_id="queue-user",
        objective=f"Task {task_id}",
        project_ref="queue-project",
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.LOW,
        requires_approval=False,
    )
    return TaskContract(
        task_id=task_id,
        principal_id="queue-user",
        idempotency_scope="queue-test",
        idempotency_key=task_id,
        objective=intent["objective"],
        payload_fingerprint=compute_intent_fingerprint(**intent),
        created_at=1_800_000_000.0,
        project_ref="queue-project",
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.LOW,
        requires_approval=False,
    )


@pytest.fixture
def repo(backend, scope_a):
    store = backend.open(scope_a)
    store.ready()
    for worker in (
        "worker",
        "worker-a",
        "worker-2",
        "worker-epoch-a",
        "worker-epoch-b",
    ):
        store.orchestration.register_worker_profile(
            WorkerProfile(
                profile_id=worker,
                capabilities=(),
                max_risk=RiskClass.CRITICAL,
                max_privacy=PrivacyClass.RESTRICTED,
                max_concurrency=20,
                per_principal_concurrency=20,
                per_project_concurrency=20,
            )
        )
    return store.orchestration, store


def _create(
    repository,
    task_id,
    *,
    priority=QueuePriority.NORMAL,
    deadline=None,
    at=1_800_000_010.0,
):
    repository.create_task(_task(task_id))
    assert repository.enqueue(
        task_id, priority=priority, deadline=deadline, enqueued_at=at
    )


def test_enqueue_is_idempotent_and_priority_ordered(repo):
    repository, _ = repo
    _create(repository, "normal")
    _create(repository, "high", priority=QueuePriority.HIGH)
    _create(repository, "critical", priority=QueuePriority.CRITICAL)
    assert (
        repository.enqueue(
            "critical", priority=QueuePriority.CRITICAL, enqueued_at=1_800_000_010.0
        )
        is False
    )
    claim = repository.claim_next(
        "worker-a", "epoch-1", lease_seconds=60, at=1_800_000_020.0
    )
    assert claim.task_id == "critical"
    assert claim.attempt_number == 1


def test_gateway_claim_filter_requires_exactly_one_admission_input_source(repo):
    repository, _store = repo
    for task_id in ("eligible", "missing-source", "ambiguous-source"):
        _create(repository, task_id)
    source = NativeTaskRef(
        NativeOwnerType.ADMISSION, "admission-eligible", "input_source", 1_800_000_011.0
    )
    repository.attach_native_ref("eligible", source, ref_id="input-eligible")
    for index, admission_id in enumerate(("source-a", "source-b"), start=1):
        repository.attach_native_ref(
            "ambiguous-source",
            NativeTaskRef(
                NativeOwnerType.ADMISSION,
                admission_id,
                "input_source",
                1_800_000_011.0 + index,
            ),
            ref_id=f"input-ambiguous-{index}",
        )

    claim = repository.claim_next(
        "worker",
        "gateway-epoch",
        lease_seconds=30,
        at=1_800_000_020.0,
        require_native_input_source=True,
    )

    assert claim is not None
    assert claim.task_id == "eligible"
    assert (
        repository.claim_next(
            "worker",
            "gateway-epoch",
            lease_seconds=30,
            at=1_800_000_021.0,
            require_native_input_source=True,
        )
        is None
    )


def test_deadline_and_dependency_gate_control_eligibility(repo):
    repository, _ = repo
    _create(repository, "prereq")
    _create(repository, "dependent")
    edge = TaskDependency(
        "dependent",
        "prereq",
        DependencyCondition.ACCEPTED,
        DependencyPolicy.REQUIRED,
        "test",
        1_800_000_011.0,
    )
    repository.add_dependency(edge)
    assert (
        repository.claim_next(
            "worker", "epoch", lease_seconds=20, at=1_800_000_020.0
        ).task_id
        == "prereq"
    )
    assert (
        repository.claim_next("worker", "epoch", lease_seconds=20, at=1_800_000_020.0)
        is None
    )


def test_claim_renewal_and_proven_pre_dispatch_release(repo):
    repository, _ = repo
    _create(repository, "one")
    claim = repository.claim_next(
        "worker", "epoch", lease_seconds=10, at=1_800_000_020.0
    )
    assert repository.get_claim(claim.claim_id) == claim
    assert repository.renew_claim(
        claim.claim_id, "epoch", lease_seconds=20, at=1_800_000_025.0
    )
    with pytest.raises(ValueError, match="proof"):
        repository.release_claim_before_dispatch(
            claim.claim_id, "epoch", proven_not_started=False, at=1_800_000_026.0
        )
    assert repository.release_claim_before_dispatch(
        claim.claim_id, "epoch", proven_not_started=True, at=1_800_000_026.0
    )
    next_claim = repository.claim_next(
        "worker", "epoch-2", lease_seconds=20, at=1_800_000_027.0
    )
    assert next_claim.task_id == "one"
    assert next_claim.attempt_number == 2


def test_expired_claim_requires_reconciliation_and_is_not_requeued(repo):
    repository, _ = repo
    _create(repository, "one")
    claim = repository.claim_next(
        "worker", "epoch", lease_seconds=10, at=1_800_000_020.0
    )
    expired = repository.reconcile_expired_claims(at=1_800_000_031.0)
    assert len(expired) == 1
    assert expired[0].claim_id == claim.claim_id
    assert expired[0].state == "reconciliation_required"
    assert (
        repository.claim_next(
            "worker-2", "epoch-2", lease_seconds=10, at=1_800_000_032.0
        )
        is None
    )
    assert repository.reconcile_expired_claims(at=1_800_000_040.0) == ()


def test_two_competing_claimers_cannot_claim_same_task(repo):
    repository, _ = repo
    _create(repository, "single")

    def claim(epoch):
        return repository.claim_next(
            f"worker-{epoch}", epoch, lease_seconds=30, at=1_800_000_020.0
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, ("epoch-a", "epoch-b")))
    assert sum(result is not None for result in results) == 1
    assert len({result.claim_id for result in results if result}) == 1


def test_queue_and_claim_survive_backend_reopen(tmp_path):
    scope = ProfileScope(profile_dir=tmp_path, name="module2-queue-reopen")
    db_path = tmp_path / "state.db"
    backend = SQLiteBackend({scope.hermes_home_key: db_path})
    store = backend.open(scope)
    store.ready()
    repository = store.orchestration
    repository.register_worker_profile(
        WorkerProfile(
            profile_id="worker",
            capabilities=(),
            max_risk=RiskClass.CRITICAL,
            max_privacy=PrivacyClass.RESTRICTED,
            max_concurrency=20,
            per_principal_concurrency=20,
            per_project_concurrency=20,
        )
    )
    _create(repository, "durable")
    claim = repository.claim_next(
        "worker", "epoch", lease_seconds=30, at=1_800_000_020.0
    )
    backend.close()

    recovered = SQLiteBackend({scope.hermes_home_key: db_path})
    try:
        recovered_store = recovered.open(scope)
        recovered_store.ready()
        recovered_repo = recovered_store.orchestration
        assert recovered_repo.get_claim(claim.claim_id) == claim
        recovered_repo.register_worker_profile(
            WorkerProfile(
                profile_id="worker-2",
                capabilities=(),
                max_risk=RiskClass.CRITICAL,
                max_privacy=PrivacyClass.RESTRICTED,
                max_concurrency=20,
                per_principal_concurrency=20,
                per_project_concurrency=20,
            )
        )
        assert (
            recovered_repo.claim_next(
                "worker-2", "epoch-2", lease_seconds=30, at=1_800_000_021.0
            )
            is None
        )
        assert (
            recovered_store.holder()._conn.execute("PRAGMA quick_check").fetchone()[0]
            == "ok"
        )
    finally:
        recovered.close()
