"""Worker capability, risk/privacy and concurrency policy tests."""

from __future__ import annotations

import time

import pytest

from agent.orchestration.contracts import (
    PrivacyClass,
    QueuePriority,
    RiskClass,
    TaskContract,
    WorkerProfile,
    WorkerProfileState,
    compute_intent_fingerprint,
)


def _task(
    task_id="policy-task",
    *,
    capabilities=("python",),
    risk=RiskClass.LOW,
    privacy=PrivacyClass.INTERNAL,
    project="policy-project",
    principal="policy-user",
    requires_approval=False,
):
    intent = dict(
        principal_id=principal,
        objective="Policy evaluation",
        project_ref=project,
        privacy_class=privacy,
        risk_class=risk,
        requires_approval=requires_approval,
    )
    return TaskContract(
        task_id=task_id,
        principal_id=principal,
        idempotency_scope="policy-test",
        idempotency_key=task_id,
        objective=intent["objective"],
        payload_fingerprint=compute_intent_fingerprint(**intent),
        created_at=1_800_000_000.0,
        project_ref=project,
        privacy_class=privacy,
        risk_class=risk,
        required_capabilities=capabilities,
        requires_approval=requires_approval,
    )


@pytest.fixture
def repo(backend, scope_a):
    store = backend.open(scope_a)
    store.ready()
    return store.orchestration


def _profile(profile_id="worker", **kwargs):
    defaults = dict(
        capabilities=("python",),
        max_risk=RiskClass.MEDIUM,
        max_privacy=PrivacyClass.CONFIDENTIAL,
        max_concurrency=3,
        per_principal_concurrency=2,
        per_project_concurrency=2,
    )
    defaults.update(kwargs)
    return WorkerProfile(profile_id=profile_id, **defaults)


def test_capability_match_and_policy_audit(repo):
    repo.create_task(_task())
    repo.register_worker_profile(_profile())
    decision = repo.evaluate_worker("policy-task", "worker")
    assert decision.allowed
    assert decision.reason_codes == ()
    assert dict(decision.quota_snapshot)["worker_active"] == 0
    assert dict(decision.quota_snapshot)["worker_limit"] == 3
    assert repo.policy_decisions("policy-task") == (decision,)


def test_missing_capability_risk_privacy_and_endpoint_trust_fail_closed(repo):
    repo.create_task(_task(risk=RiskClass.HIGH, privacy=PrivacyClass.RESTRICTED))
    repo.register_worker_profile(
        _profile(
            capabilities=(),
            max_risk=RiskClass.MEDIUM,
            max_privacy=PrivacyClass.INTERNAL,
            endpoint_trust="untrusted",
        )
    )
    decision = repo.evaluate_worker("policy-task", "worker")
    assert not decision.allowed
    assert "missing_capabilities:python" in decision.reason_codes
    assert "risk_ceiling_exceeded" in decision.reason_codes
    assert "privacy_ceiling_exceeded" in decision.reason_codes
    assert "endpoint_trust_insufficient" in decision.reason_codes


def test_disabled_worker_is_denied(repo):
    repo.create_task(_task())
    repo.register_worker_profile(_profile(state=WorkerProfileState.DISABLED))
    decision = repo.evaluate_worker("policy-task", "worker")
    assert not decision.allowed
    assert "worker_disabled" in decision.reason_codes


def test_concurrency_quotas_block_second_claim(repo):
    repo.create_task(_task("one"))
    repo.create_task(_task("two"))
    for task_id in ("one", "two"):
        repo.enqueue(task_id, enqueued_at=1_800_000_010.0)
    repo.register_worker_profile(
        _profile(
            max_concurrency=1, per_principal_concurrency=1, per_project_concurrency=1
        )
    )
    claim = repo.claim_next("worker", "epoch", lease_seconds=30, at=1_800_000_020.0)
    assert claim is not None
    assert (
        repo.claim_next("worker", "epoch", lease_seconds=30, at=1_800_000_021.0) is None
    )
    assert any(
        "worker_concurrency_quota_exceeded" in d.reason_codes
        for d in repo.policy_decisions("two")
    )


def test_unknown_worker_profile_cannot_claim(repo):
    repo.create_task(_task())
    repo.enqueue("policy-task", enqueued_at=1_800_000_010.0)
    with pytest.raises(ValueError, match="registered"):
        repo.claim_next("not-registered", "epoch", lease_seconds=30, at=1_800_000_020.0)


def test_worker_profiles_are_immutable_versioned_and_decisions_pin_version(repo):
    repo.create_task(_task())
    first = _profile()
    repo.register_worker_profile(first)
    first_decision = repo.evaluate_worker("policy-task", "worker")
    updated = _profile(capabilities=("python", "shell"))
    repo.register_worker_profile(updated)
    second_decision = repo.evaluate_worker("policy-task", "worker")

    versions = repo.worker_profile_versions("worker")
    assert [item.version for item in versions] == [1, 2]
    assert versions[0].profile.capabilities == ("python",)
    assert versions[1].profile.capabilities == ("python", "shell")
    assert first_decision.profile_version == 1
    assert second_decision.profile_version == 2
    assert first_decision.policy_version == 1
    assert len(first_decision.policy_fingerprint) == 64
    with pytest.raises(Exception, match="immutable"):
        repo._store.holder()._execute_write(
            lambda conn: conn.execute(
                "UPDATE orchestration_worker_profile_versions SET state='disabled' "
                "WHERE profile_id='worker' AND profile_version=1"
            )
        )


def test_high_risk_task_requires_matching_live_approval_grant(repo):
    repo.create_task(_task(risk=RiskClass.HIGH, privacy=PrivacyClass.CONFIDENTIAL))
    repo.register_worker_profile(
        _profile(max_risk=RiskClass.CRITICAL, max_privacy=PrivacyClass.CONFIDENTIAL)
    )
    denied = repo.evaluate_worker("policy-task", "worker")
    assert not denied.allowed
    assert "approval_required" in denied.reason_codes

    now = time.time()
    grant = repo.create_approval_grant(
        "policy-task",
        approval_ref="approval-live",
        approver_id="security-owner",
        authority="project-approver",
        approved_at=now - 1,
        expires_at=now + 3600,
    )
    assert grant.task_id == "policy-task"
    assert repo.status_projection("policy-task").approval.value == "approved"
    allowed = repo.evaluate_worker("policy-task", "worker")
    assert allowed.allowed
    assert allowed.approval_ref == "approval-live"

    assert repo.revoke_approval_grant(
        "approval-live",
        revoked_at=time.time(),
        revoked_by="security-owner",
        reason_code="approval_withdrawn",
    )
    revoked = repo.evaluate_worker("policy-task", "worker")
    assert not revoked.allowed
    assert "approval_required" in revoked.reason_codes


def test_expired_approval_and_cross_task_grant_reuse_fail_closed(repo):
    repo.create_task(_task(risk=RiskClass.HIGH))
    repo.create_task(_task("other-task", risk=RiskClass.HIGH))
    repo.register_worker_profile(
        _profile(max_risk=RiskClass.CRITICAL, max_privacy=PrivacyClass.CONFIDENTIAL)
    )
    now = time.time()
    repo.create_approval_grant(
        "policy-task",
        approval_ref="approval-expired",
        approver_id="owner",
        authority="project-approver",
        approved_at=now - 7200,
        expires_at=now - 3600,
    )
    expired = repo.evaluate_worker("policy-task", "worker")
    assert not expired.allowed
    assert "approval_required" in expired.reason_codes
    # A grant is task-bound even if two tasks have otherwise identical intent.
    assert not repo.evaluate_worker("other-task", "worker").allowed


def test_fair_scheduler_round_robins_principal_lanes(repo):
    for task_id, principal in (
        ("a1", "principal-a"),
        ("a2", "principal-a"),
        ("b1", "principal-b"),
        ("b2", "principal-b"),
    ):
        repo.create_task(_task(task_id, principal=principal))
        repo.enqueue(task_id, enqueued_at=1_800_000_010.0)
    repo.register_worker_profile(
        _profile(
            max_concurrency=20, per_principal_concurrency=20, per_project_concurrency=20
        )
    )

    principals = []
    for index in range(4):
        claim = repo.claim_next(
            "worker", "fair-epoch", lease_seconds=60, at=1_800_000_100.0 + index
        )
        assert claim is not None
        principals.append(repo.get_task(claim.task_id).principal_id)

    assert principals[0] != principals[1]
    assert principals[1] != principals[2]
    assert principals[2] != principals[3]
    assert set(principals) == {"principal-a", "principal-b"}
    decisions = [
        decision
        for task_id in ("a1", "a2", "b1", "b2")
        for decision in repo.policy_decisions(task_id)
    ]
    selected = [
        decision for decision in decisions if decision.fairness_turn is not None
    ]
    assert len(selected) == 4
    assert all(decision.fairness_lane for decision in selected)


def test_queue_aging_promotes_low_priority_to_high_but_not_critical(repo):
    repo.create_task(_task("aged-low"))
    repo.create_task(_task("recent-normal"))
    repo.enqueue("aged-low", priority=QueuePriority.LOW, enqueued_at=1_800_000_000.0)
    repo.enqueue("recent-normal", enqueued_at=1_800_001_700.0)
    repo.register_worker_profile(
        _profile(
            max_concurrency=10, per_principal_concurrency=10, per_project_concurrency=10
        )
    )
    claim = repo.claim_next(
        "worker", "aging-epoch", lease_seconds=60, at=1_800_001_800.0
    )
    assert claim is not None
    assert claim.task_id == "aged-low"


def test_weighted_deficit_round_robin_honors_lane_weights(repo):
    for index in range(4):
        task_id = f"weighted-a-{index}"
        repo.create_task(_task(task_id, principal="weighted-a"))
        repo.enqueue(task_id, enqueued_at=1_800_000_010.0)
    for index in range(2):
        task_id = f"weighted-b-{index}"
        repo.create_task(_task(task_id, principal="weighted-b"))
        repo.enqueue(task_id, enqueued_at=1_800_000_010.0)

    repo.set_fairness_lane_weight(
        "weighted-a", "policy-project", weight=2, at=1_800_000_020.0
    )
    repo.set_fairness_lane_weight(
        "weighted-b", "policy-project", weight=1, at=1_800_000_020.0
    )
    repo.register_worker_profile(
        _profile(
            max_concurrency=20, per_principal_concurrency=20, per_project_concurrency=20
        )
    )

    served = []
    for index in range(6):
        claim = repo.claim_next(
            "worker", "weighted-epoch", lease_seconds=60, at=1_800_000_100.0 + index
        )
        assert claim is not None
        served.append(repo.get_task(claim.task_id).principal_id)

    assert served.count("weighted-a") == 4
    assert served.count("weighted-b") == 2
    assert any(
        served[index] == served[index + 1] == "weighted-a"
        for index in range(len(served) - 1)
    )


def test_explicit_side_effect_or_spend_flag_requires_approval(repo):
    repo.create_task(_task(requires_approval=True))
    repo.register_worker_profile(_profile())
    denied = repo.evaluate_worker("policy-task", "worker")
    assert not denied.allowed
    assert "approval_required" in denied.reason_codes

    now = time.time()
    repo.create_approval_grant(
        "policy-task",
        approval_ref="approval-explicit",
        approver_id="project-owner",
        authority="project-approver",
        approved_at=now - 1,
        expires_at=now + 3600,
    )
    assert repo.evaluate_worker("policy-task", "worker").allowed


def test_unknown_side_effect_classification_fails_closed(repo):
    repo.create_task(_task(requires_approval=None))
    repo.register_worker_profile(_profile())
    decision = repo.evaluate_worker("policy-task", "worker")
    assert not decision.allowed
    assert "approval_required" in decision.reason_codes
