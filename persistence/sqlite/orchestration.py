"""SQLite implementation of the cross-channel orchestration task ledger."""

from __future__ import annotations

import hashlib
import json
import math
import re
import time
import uuid
from typing import Any

from agent.orchestration.contracts import (
    AcceptanceState,
    DispatchIntent,
    ApprovalGrant,
    ApprovalState,
    EventType,
    EvidenceRef,
    DependencyCondition,
    DependencyPolicy,
    QueuePriority,
    WorkerProfile,
    WorkerProfileVersion,
    WorkerProfileState,
    PolicyDecision,
    SchedulerClaim,
    ExecutionState,
    IdempotencyDecision,
    NativeOwnerType,
    NativeTaskRef,
    PrivacyClass,
    RiskClass,
    TaskContract,
    TaskDependency,
    TaskEvent,
    TaskStatusProjection,
    VerificationState,
    decide_idempotency,
)
from persistence.sqlite._backend import register_repository, translated


class OrchestrationIdempotencyConflict(ValueError):
    """An idempotency identity was reused for a different task intent."""


def _json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _task_from_row(row: Any) -> TaskContract:
    return TaskContract(
        task_id=row["task_id"],
        principal_id=row["principal_id"],
        idempotency_scope=row["idempotency_scope"],
        idempotency_key=row["idempotency_key"],
        objective=row["objective"],
        payload_fingerprint=row["payload_fingerprint"],
        created_at=row["created_at"],
        included_scope=tuple(json.loads(row["included_scope_json"])),
        exclusions=tuple(json.loads(row["exclusions_json"])),
        project_ref=row["project_ref"],
        session_ref=row["session_ref"],
        parent_task_id=row["parent_task_id"],
        privacy_class=PrivacyClass(row["privacy_class"]),
        risk_class=RiskClass(row["risk_class"]),
        required_capabilities=tuple(json.loads(row["required_capabilities_json"])),
        acceptance_criteria=tuple(json.loads(row["acceptance_criteria_json"])),
        requires_approval=(
            None if row["requires_approval"] is None else bool(row["requires_approval"])
        ),
        contract_version=row["contract_version"],
    )


def _event_from_row(row: Any) -> TaskEvent:
    native_ref = None
    if row["native_owner_type"] and row["native_id"]:
        # The event stores the observed native identity. Its detailed role/time remains in native_refs.
        native_ref = NativeTaskRef(
            owner_type=NativeOwnerType(row["native_owner_type"]),
            native_id=row["native_id"],
            role=row["native_role"] or "event",
            observed_at=row["native_observed_at"] or row["occurred_at"],
            parent_native_id=row["native_parent_id"],
        )
    return TaskEvent(
        event_id=row["event_id"],
        task_id=row["task_id"],
        event_type=EventType(row["event_type"]),
        source_owner=NativeOwnerType(row["source_owner"]),
        occurred_at=row["occurred_at"],
        recorded_at=row["recorded_at"],
        native_ref=native_ref,
        metadata=json.loads(row["metadata_json"]),
    )


def _profile_from_row(row: Any) -> WorkerProfile:
    return WorkerProfile(
        profile_id=row["profile_id"],
        capabilities=tuple(json.loads(row["capabilities_json"])),
        max_risk=RiskClass(row["max_risk"]),
        max_privacy=PrivacyClass(row["max_privacy"]),
        max_concurrency=row["max_concurrency"],
        per_principal_concurrency=row["per_principal_concurrency"],
        per_project_concurrency=row["per_project_concurrency"],
        state=WorkerProfileState(row["state"]),
        endpoint_trust=row["endpoint_trust"],
    )


def _decision_from_row(row: Any) -> PolicyDecision:
    return PolicyDecision(
        decision_id=row["decision_id"],
        task_id=row["task_id"],
        worker_profile_id=row["worker_profile_id"],
        allowed=bool(row["allowed"]),
        reason_codes=tuple(json.loads(row["reason_codes_json"])),
        decided_at=row["decided_at"],
        profile_version=row["profile_version"],
        policy_version=row["policy_version"],
        policy_fingerprint=row["policy_fingerprint"],
        scheduler_epoch=row["scheduler_epoch"],
        approval_ref=row["approval_ref"],
        fairness_lane=row["fairness_lane"],
        fairness_turn=row["fairness_turn"],
        quota_snapshot=tuple(sorted(json.loads(row["quota_snapshot_json"]).items())),
    )


_POLICY_VERSION = 1
_POLICY_FINGERPRINT = hashlib.sha256(
    b"hermes-orchestration-policy-v1:exact-capabilities:risk-privacy:endpoint-trust:approval:quotas"
).hexdigest()
_PRIORITY_RANK = {"critical": 0, "high": 1, "normal": 2, "low": 3}
_AGING_INTERVAL_SECONDS = 900


def _fairness_lane_key(principal_id: str, project_ref: str | None) -> str:
    material = _json({"principal_id": principal_id, "project_ref": project_ref or ""})
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _profile_fingerprint(profile: WorkerProfile) -> str:
    payload = {
        "profile_id": profile.profile_id,
        "capabilities": list(profile.capabilities),
        "max_risk": profile.max_risk.value,
        "max_privacy": profile.max_privacy.value,
        "max_concurrency": profile.max_concurrency,
        "per_principal_concurrency": profile.per_principal_concurrency,
        "per_project_concurrency": profile.per_project_concurrency,
        "state": profile.state.value,
        "endpoint_trust": profile.endpoint_trust,
    }
    return hashlib.sha256(_json(payload).encode("utf-8")).hexdigest()


def _approval_fingerprints(task_row: Any) -> tuple[str, str]:
    task_payload = {
        "payload_fingerprint": task_row["payload_fingerprint"],
        "principal_id": task_row["principal_id"],
        "project_ref": task_row["project_ref"],
        "risk_class": task_row["risk_class"],
        "privacy_class": task_row["privacy_class"],
        "requires_approval": task_row["requires_approval"],
    }
    scope_payload = {
        "objective": task_row["objective"],
        "included_scope": json.loads(task_row["included_scope_json"]),
        "exclusions": json.loads(task_row["exclusions_json"]),
        "required_capabilities": json.loads(task_row["required_capabilities_json"]),
        "acceptance_criteria": json.loads(task_row["acceptance_criteria_json"]),
        "session_ref": task_row["session_ref"],
        "parent_task_id": task_row["parent_task_id"],
        "contract_version": task_row["contract_version"],
    }
    return (
        hashlib.sha256(_json(task_payload).encode("utf-8")).hexdigest(),
        hashlib.sha256(_json(scope_payload).encode("utf-8")).hexdigest(),
    )


def _approval_required(task_row: Any) -> bool:
    return (
        task_row["risk_class"] in ("high", "critical")
        or task_row["privacy_class"] == "restricted"
        or task_row["requires_approval"] is None
        or bool(task_row["requires_approval"])
    )


def _claim_from_row(row: Any) -> SchedulerClaim:
    return SchedulerClaim(
        claim_id=row["claim_id"],
        task_id=row["task_id"],
        scheduler_epoch=row["scheduler_epoch"],
        worker_profile_id=row["worker_profile_id"],
        claimed_at=row["claimed_at"],
        lease_expires_at=row["lease_expires_at"],
        attempt_number=row["attempt_number"],
        idempotency_token=row["idempotency_token"],
        state=row["state"],
        profile_version=row["profile_version"],
    )


def _dispatch_intent_from_row(row: Any) -> DispatchIntent:
    return DispatchIntent(
        claim_id=row["claim_id"],
        task_id=row["task_id"],
        scheduler_epoch=row["scheduler_epoch"],
        dispatch_request_id=row["dispatch_request_id"],
        payload_fingerprint=row["payload_fingerprint"],
        created_at=row["created_at"],
    )


def _dependency_from_row(row: Any) -> TaskDependency:
    return TaskDependency(
        task_id=row["task_id"],
        depends_on_task_id=row["depends_on_task_id"],
        condition=DependencyCondition(row["condition"]),
        policy=DependencyPolicy(row["policy"]),
        created_by=row["created_by"],
        created_at=row["created_at"],
        override_ref=row["override_ref"],
    )


class SQLiteOrchestrationTaskRepository:
    def __init__(self, store) -> None:
        self._store = store

    def create_task(self, task: TaskContract) -> tuple[TaskContract, bool]:
        if not isinstance(task, TaskContract):
            raise TypeError("task must be a TaskContract")

        def write(conn):
            existing = conn.execute(
                "SELECT * FROM orchestration_tasks WHERE principal_id=? AND idempotency_scope=? AND idempotency_key=?",
                (task.principal_id, task.idempotency_scope, task.idempotency_key),
            ).fetchone()
            if existing is not None:
                decision = decide_idempotency(
                    existing["payload_fingerprint"], task.payload_fingerprint
                )
                if decision is IdempotencyDecision.CONFLICT:
                    raise OrchestrationIdempotencyConflict(
                        "idempotency key already belongs to different task intent"
                    )
                return _task_from_row(existing), False
            conn.execute(
                """INSERT INTO orchestration_tasks (
                    task_id,contract_version,principal_id,idempotency_scope,idempotency_key,objective,payload_fingerprint,
                    created_at,included_scope_json,exclusions_json,project_ref,session_ref,parent_task_id,privacy_class,
                    risk_class,required_capabilities_json,acceptance_criteria_json,requires_approval,
                    execution_state,approval_state,verification_state,acceptance_state,updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'created','not_required','not_started','not_ready',?)""",
                (
                    task.task_id,
                    task.contract_version,
                    task.principal_id,
                    task.idempotency_scope,
                    task.idempotency_key,
                    task.objective,
                    task.payload_fingerprint,
                    task.created_at,
                    _json(task.included_scope),
                    _json(task.exclusions),
                    task.project_ref,
                    task.session_ref,
                    task.parent_task_id,
                    task.privacy_class.value,
                    task.risk_class.value,
                    _json(task.required_capabilities),
                    _json(task.acceptance_criteria),
                    (
                        None
                        if task.requires_approval is None
                        else int(task.requires_approval)
                    ),
                    task.created_at,
                ),
            )
            event_id = uuid.uuid4().hex
            conn.execute(
                "INSERT INTO orchestration_events(event_id,task_id,event_type,source_owner,occurred_at,recorded_at,metadata_json) VALUES(?,?,?,?,?,?,?)",
                (
                    event_id,
                    task.task_id,
                    EventType.TASK_CREATED.value,
                    NativeOwnerType.ORCHESTRATOR.value,
                    task.created_at,
                    task.created_at,
                    _json({"contract_version": task.contract_version}),
                ),
            )
            return task, True

        with translated():
            return self._store.holder()._execute_write(write)

    def get_task(self, task_id: str) -> TaskContract | None:
        with translated():
            row = self._store.holder()._read_one(
                "SELECT * FROM orchestration_tasks WHERE task_id=?", (task_id,)
            )
            return _task_from_row(row) if row else None

    def _insert_profile_version(
        self, conn, profile: WorkerProfile, version: int, at: float
    ) -> None:
        conn.execute(
            """INSERT INTO orchestration_worker_profile_versions
            (profile_id,profile_version,capabilities_json,max_risk,max_privacy,max_concurrency,
             per_principal_concurrency,per_project_concurrency,state,endpoint_trust,profile_fingerprint,created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                profile.profile_id,
                version,
                _json(profile.capabilities),
                profile.max_risk.value,
                profile.max_privacy.value,
                profile.max_concurrency,
                profile.per_principal_concurrency,
                profile.per_project_concurrency,
                profile.state.value,
                profile.endpoint_trust,
                _profile_fingerprint(profile),
                at,
            ),
        )

    def _ensure_profile_version(self, conn, profile: WorkerProfile, at: float) -> int:
        row = conn.execute(
            "SELECT MAX(profile_version) AS version FROM orchestration_worker_profile_versions WHERE profile_id=?",
            (profile.profile_id,),
        ).fetchone()
        version = row["version"]
        if version is None:
            self._insert_profile_version(conn, profile, 1, at)
            return 1
        return int(version)

    def register_worker_profile(self, profile: WorkerProfile) -> bool:
        if not isinstance(profile, WorkerProfile):
            raise TypeError("profile must be a WorkerProfile")
        now = time.time()
        values = (
            profile.profile_id,
            _json(profile.capabilities),
            profile.max_risk.value,
            profile.max_privacy.value,
            profile.max_concurrency,
            profile.per_principal_concurrency,
            profile.per_project_concurrency,
            profile.state.value,
            profile.endpoint_trust,
            now,
        )

        def write(conn):
            old = conn.execute(
                "SELECT * FROM orchestration_worker_profiles WHERE profile_id=?",
                (profile.profile_id,),
            ).fetchone()
            latest_row = conn.execute(
                "SELECT MAX(profile_version) AS version FROM orchestration_worker_profile_versions WHERE profile_id=?",
                (profile.profile_id,),
            ).fetchone()
            latest = latest_row["version"]
            if old is not None:
                old_profile = _profile_from_row(old)
                if old_profile == profile:
                    if latest is None:
                        self._insert_profile_version(conn, old_profile, 1, now)
                    return False
                if latest is None:
                    # Preserve the pre-versioning descriptor as historical version 1.
                    self._insert_profile_version(conn, old_profile, 1, now)
                    latest = 1
            version = int(latest or 0) + 1
            self._insert_profile_version(conn, profile, version, now)
            conn.execute(
                """INSERT INTO orchestration_worker_profiles
                (profile_id,capabilities_json,max_risk,max_privacy,max_concurrency,per_principal_concurrency,
                 per_project_concurrency,state,endpoint_trust,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)
                 ON CONFLICT(profile_id) DO UPDATE SET capabilities_json=excluded.capabilities_json,
                 max_risk=excluded.max_risk,max_privacy=excluded.max_privacy,max_concurrency=excluded.max_concurrency,
                 per_principal_concurrency=excluded.per_principal_concurrency,
                 per_project_concurrency=excluded.per_project_concurrency,state=excluded.state,
                 endpoint_trust=excluded.endpoint_trust,updated_at=excluded.updated_at""",
                values,
            )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def get_worker_profile_version(
        self, profile_id: str, version: int
    ) -> WorkerProfileVersion | None:
        if not isinstance(profile_id, str) or not profile_id.strip():
            raise ValueError("profile_id is required")
        if type(version) is not int or version < 1:
            raise ValueError("version must be a positive integer")
        with translated():
            row = self._store.holder()._read_one(
                "SELECT * FROM orchestration_worker_profile_versions WHERE profile_id=? AND profile_version=?",
                (profile_id, version),
            )
        if row is None:
            return None
        return WorkerProfileVersion(
            profile_id=row["profile_id"],
            version=row["profile_version"],
            profile=WorkerProfile(
                profile_id=row["profile_id"],
                capabilities=tuple(json.loads(row["capabilities_json"])),
                max_risk=RiskClass(row["max_risk"]),
                max_privacy=PrivacyClass(row["max_privacy"]),
                max_concurrency=row["max_concurrency"],
                per_principal_concurrency=row["per_principal_concurrency"],
                per_project_concurrency=row["per_project_concurrency"],
                state=WorkerProfileState(row["state"]),
                endpoint_trust=row["endpoint_trust"],
            ),
            fingerprint=row["profile_fingerprint"],
            created_at=row["created_at"],
        )

    def worker_profile_versions(
        self, profile_id: str
    ) -> tuple[WorkerProfileVersion, ...]:
        with translated():
            rows = self._store.holder()._read_all(
                "SELECT * FROM orchestration_worker_profile_versions WHERE profile_id=? ORDER BY profile_version",
                (profile_id,),
            )
            return tuple(
                WorkerProfileVersion(
                    profile_id=row["profile_id"],
                    version=row["profile_version"],
                    profile=WorkerProfile(
                        profile_id=row["profile_id"],
                        capabilities=tuple(json.loads(row["capabilities_json"])),
                        max_risk=RiskClass(row["max_risk"]),
                        max_privacy=PrivacyClass(row["max_privacy"]),
                        max_concurrency=row["max_concurrency"],
                        per_principal_concurrency=row["per_principal_concurrency"],
                        per_project_concurrency=row["per_project_concurrency"],
                        state=WorkerProfileState(row["state"]),
                        endpoint_trust=row["endpoint_trust"],
                    ),
                    fingerprint=row["profile_fingerprint"],
                    created_at=row["created_at"],
                )
                for row in rows
            )

    def set_fairness_lane_weight(
        self, principal_id: str, project_ref: str | None, *, weight: int, at: float
    ) -> str:
        if not isinstance(principal_id, str) or not principal_id.strip():
            raise ValueError("principal_id is required")
        if project_ref is not None and (
            not isinstance(project_ref, str) or not project_ref.strip()
        ):
            raise ValueError("project_ref must be null or a non-empty string")
        if type(weight) is not int or not 1 <= weight <= 16:
            raise ValueError("weight must be an integer in [1, 16]")
        if at <= 0:
            raise ValueError("at must be positive")
        lane_key = _fairness_lane_key(principal_id, project_ref)
        with translated():
            self._store.holder()._execute_write(
                lambda conn: conn.execute(
                    """INSERT INTO orchestration_fairness_lanes
                    (lane_key,principal_id,project_ref,weight,deficit,last_served_sequence,updated_at)
                    VALUES(?,?,?,?,0,0,?)
                    ON CONFLICT(lane_key) DO UPDATE SET weight=excluded.weight,updated_at=excluded.updated_at""",
                    (lane_key, principal_id, project_ref or "", weight, at),
                )
            )
        return lane_key

    def create_approval_grant(
        self,
        task_id: str,
        *,
        approval_ref: str,
        approver_id: str,
        authority: str,
        approved_at: float,
        expires_at: float,
    ) -> ApprovalGrant:
        with translated():
            holder = self._store.holder()

            def write(conn):
                task = conn.execute(
                    "SELECT * FROM orchestration_tasks WHERE task_id=?", (task_id,)
                ).fetchone()
                if task is None:
                    raise KeyError(task_id)
                task_fingerprint, scope_fingerprint = _approval_fingerprints(task)
                grant = ApprovalGrant(
                    approval_ref=approval_ref,
                    task_id=task_id,
                    task_fingerprint=task_fingerprint,
                    principal_id=task["principal_id"],
                    project_ref=task["project_ref"],
                    risk_class=RiskClass(task["risk_class"]),
                    privacy_class=PrivacyClass(task["privacy_class"]),
                    scope_fingerprint=scope_fingerprint,
                    approver_id=approver_id,
                    authority=authority,
                    approved_at=approved_at,
                    expires_at=expires_at,
                )
                existing = conn.execute(
                    "SELECT * FROM orchestration_approval_grants WHERE approval_ref=?",
                    (approval_ref,),
                ).fetchone()
                values = (
                    grant.task_id,
                    grant.task_fingerprint,
                    grant.principal_id,
                    grant.project_ref,
                    grant.risk_class.value,
                    grant.privacy_class.value,
                    grant.scope_fingerprint,
                    grant.approver_id,
                    grant.authority,
                    grant.approved_at,
                    grant.expires_at,
                )
                if existing is not None:
                    prior = tuple(
                        existing[k]
                        for k in (
                            "task_id",
                            "task_fingerprint",
                            "principal_id",
                            "project_ref",
                            "risk_class",
                            "privacy_class",
                            "scope_fingerprint",
                            "approver_id",
                            "authority",
                            "approved_at",
                            "expires_at",
                        )
                    )
                    if prior != values:
                        raise OrchestrationIdempotencyConflict(
                            "approval_ref already belongs to a different grant"
                        )
                    return grant
                conn.execute(
                    """INSERT INTO orchestration_approval_grants
                    (approval_ref,task_id,task_fingerprint,principal_id,project_ref,risk_class,privacy_class,
                     scope_fingerprint,approver_id,authority,approved_at,expires_at)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (approval_ref, *values),
                )
                event_id = uuid.uuid5(
                    uuid.NAMESPACE_URL, "hermes-approval:" + approval_ref
                ).hex
                conn.execute(
                    """INSERT INTO orchestration_events
                    (event_id,task_id,event_type,source_owner,occurred_at,recorded_at,metadata_json)
                    VALUES(?,?,?,?,?,?,?)""",
                    (
                        event_id,
                        task_id,
                        EventType.APPROVAL_STATE_CHANGED.value,
                        NativeOwnerType.ORCHESTRATOR.value,
                        approved_at,
                        approved_at,
                        _json(
                            {
                                "state": ApprovalState.APPROVED.value,
                                "approval_ref": approval_ref,
                                "approver_id": approver_id,
                                "authority": authority,
                                "expires_at": expires_at,
                            }
                        ),
                    ),
                )
                conn.execute(
                    "UPDATE orchestration_tasks SET approval_state='approved',updated_at=? WHERE task_id=?",
                    (approved_at, task_id),
                )
                return grant

            return holder._execute_write(write)

    def revoke_approval_grant(
        self, approval_ref: str, *, revoked_at: float, revoked_by: str, reason_code: str
    ) -> bool:
        if not all(
            isinstance(v, str) and v.strip()
            for v in (approval_ref, revoked_by, reason_code)
        ):
            raise ValueError("approval_ref, revoked_by, and reason_code are required")
        if revoked_at <= 0:
            raise ValueError("revoked_at must be positive")

        def write(conn):
            grant = conn.execute(
                "SELECT approval_ref FROM orchestration_approval_grants WHERE approval_ref=?",
                (approval_ref,),
            ).fetchone()
            if grant is None:
                raise KeyError(approval_ref)
            existing = conn.execute(
                "SELECT revoked_at,revoked_by,reason_code FROM orchestration_approval_revocations WHERE approval_ref=?",
                (approval_ref,),
            ).fetchone()
            values = (revoked_at, revoked_by, reason_code)
            if existing is not None:
                if tuple(existing) != values:
                    raise OrchestrationIdempotencyConflict(
                        "approval revocation already recorded with different evidence"
                    )
                return False
            conn.execute(
                """INSERT INTO orchestration_approval_revocations
                (approval_ref,revoked_at,revoked_by,reason_code) VALUES(?,?,?,?)""",
                (approval_ref, *values),
            )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def _matching_approval(self, conn, task, at: float):
        if not _approval_required(task):
            return None
        task_fingerprint, scope_fingerprint = _approval_fingerprints(task)
        return conn.execute(
            """SELECT g.approval_ref FROM orchestration_approval_grants g
            WHERE g.task_id=? AND g.task_fingerprint=? AND g.principal_id=?
              AND g.project_ref IS ? AND g.risk_class=? AND g.privacy_class=?
              AND g.scope_fingerprint=? AND g.approved_at<=? AND g.expires_at>?
              AND NOT EXISTS (SELECT 1 FROM orchestration_approval_revocations r WHERE r.approval_ref=g.approval_ref)
            ORDER BY g.approved_at DESC,g.approval_ref LIMIT 1""",
            (
                task["task_id"],
                task_fingerprint,
                task["principal_id"],
                task["project_ref"],
                task["risk_class"],
                task["privacy_class"],
                scope_fingerprint,
                at,
                at,
            ),
        ).fetchone()

    def _evaluate_worker_in_transaction(
        self,
        conn,
        task_id: str,
        worker_profile_id: str,
        at: float,
        *,
        scheduler_epoch: str | None = None,
        fairness_lane: str | None = None,
        fairness_turn: int | None = None,
        persist: bool = True,
    ) -> PolicyDecision:
        task = conn.execute(
            "SELECT * FROM orchestration_tasks WHERE task_id=?", (task_id,)
        ).fetchone()
        profile_row = conn.execute(
            "SELECT * FROM orchestration_worker_profiles WHERE profile_id=?",
            (worker_profile_id,),
        ).fetchone()
        if task is None:
            raise KeyError(task_id)
        if profile_row is None:
            raise KeyError(worker_profile_id)
        profile = _profile_from_row(profile_row)
        profile_version = self._ensure_profile_version(conn, profile, at)
        reasons = []
        if profile.state is not WorkerProfileState.ENABLED:
            reasons.append("worker_disabled")
        required = set(json.loads(task["required_capabilities_json"]))
        missing = sorted(required - set(profile.capabilities))
        if missing:
            reasons.append("missing_capabilities:" + ",".join(missing))
        risk_order = {"low": 0, "medium": 1, "high": 2, "critical": 3}
        privacy_order = {"public": 0, "internal": 1, "confidential": 2, "restricted": 3}
        if risk_order[task["risk_class"]] > risk_order[profile.max_risk]:
            reasons.append("risk_ceiling_exceeded")
        if privacy_order[task["privacy_class"]] > privacy_order[profile.max_privacy]:
            reasons.append("privacy_ceiling_exceeded")
        if profile.endpoint_trust == "untrusted" and task["privacy_class"] in (
            "confidential",
            "restricted",
        ):
            reasons.append("endpoint_trust_insufficient")
        grant = self._matching_approval(conn, task, at)
        if _approval_required(task) and grant is None:
            reasons.append("approval_required")
        active = conn.execute(
            """SELECT COUNT(*) FROM orchestration_scheduler_claims c
            WHERE c.worker_profile_id=? AND c.state IN ('active','reconciliation_required')""",
            (worker_profile_id,),
        ).fetchone()[0]
        principal_active = conn.execute(
            """SELECT COUNT(*) FROM orchestration_scheduler_claims c
            JOIN orchestration_tasks t ON t.task_id=c.task_id
            WHERE c.worker_profile_id=? AND t.principal_id=? AND c.state IN ('active','reconciliation_required')""",
            (worker_profile_id, task["principal_id"]),
        ).fetchone()[0]
        project_active = 0
        if task["project_ref"] is not None:
            project_active = conn.execute(
                """SELECT COUNT(*) FROM orchestration_scheduler_claims c
                JOIN orchestration_tasks t ON t.task_id=c.task_id
                WHERE c.worker_profile_id=? AND t.project_ref=? AND c.state IN ('active','reconciliation_required')""",
                (worker_profile_id, task["project_ref"]),
            ).fetchone()[0]
        if active >= profile.max_concurrency:
            reasons.append("worker_concurrency_quota_exceeded")
        if principal_active >= profile.per_principal_concurrency:
            reasons.append("principal_concurrency_quota_exceeded")
        if (
            task["project_ref"] is not None
            and project_active >= profile.per_project_concurrency
        ):
            reasons.append("project_concurrency_quota_exceeded")
        decision = PolicyDecision(
            uuid.uuid4().hex,
            task_id,
            worker_profile_id,
            not reasons,
            tuple(reasons),
            at,
            profile_version=profile_version,
            policy_version=_POLICY_VERSION,
            policy_fingerprint=_POLICY_FINGERPRINT,
            scheduler_epoch=scheduler_epoch,
            approval_ref=grant["approval_ref"] if grant else None,
            fairness_lane=fairness_lane,
            fairness_turn=fairness_turn,
            quota_snapshot=tuple(
                sorted(
                    {
                        "worker_active": active,
                        "principal_active": principal_active,
                        "project_active": project_active,
                        "worker_limit": profile.max_concurrency,
                        "principal_limit": profile.per_principal_concurrency,
                        "project_limit": profile.per_project_concurrency,
                    }.items()
                )
            ),
        )
        if persist:
            conn.execute(
                """INSERT INTO orchestration_policy_decisions
            (decision_id,task_id,worker_profile_id,allowed,reason_codes_json,decided_at,
             profile_version,policy_version,policy_fingerprint,scheduler_epoch,approval_ref,
             fairness_lane,fairness_turn,quota_snapshot_json)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    decision.decision_id,
                    task_id,
                    worker_profile_id,
                    int(decision.allowed),
                    _json(decision.reason_codes),
                    at,
                    profile_version,
                    _POLICY_VERSION,
                    _POLICY_FINGERPRINT,
                    scheduler_epoch,
                    decision.approval_ref,
                    fairness_lane,
                    fairness_turn,
                    _json(dict(decision.quota_snapshot)),
                ),
            )
        return decision

    def evaluate_worker(self, task_id: str, worker_profile_id: str) -> PolicyDecision:
        with translated():
            return self._store.holder()._execute_write(
                lambda conn: self._evaluate_worker_in_transaction(
                    conn, task_id, worker_profile_id, time.time()
                )
            )

    def policy_decisions(self, task_id: str) -> tuple[PolicyDecision, ...]:
        with translated():
            rows = self._store.holder()._read_all(
                "SELECT * FROM orchestration_policy_decisions WHERE task_id=? ORDER BY decided_at,decision_id",
                (task_id,),
            )
            return tuple(_decision_from_row(row) for row in rows)

    def enqueue(
        self,
        task_id: str,
        *,
        priority: QueuePriority = QueuePriority.NORMAL,
        deadline: float | None = None,
        enqueued_at: float,
    ) -> bool:
        if not isinstance(priority, QueuePriority):
            raise ValueError("priority must be a QueuePriority")
        if not isinstance(enqueued_at, (int, float)) or enqueued_at <= 0:
            raise ValueError("enqueued_at must be a positive timestamp")
        if deadline is not None and (
            not isinstance(deadline, (int, float)) or deadline <= 0
        ):
            raise ValueError("deadline must be a positive timestamp")

        def write(conn):
            task = conn.execute(
                "SELECT execution_state,approval_state FROM orchestration_tasks WHERE task_id=?",
                (task_id,),
            ).fetchone()
            if task is None:
                raise KeyError(task_id)
            if task["execution_state"] not in ("created", "planned", "ready"):
                raise ValueError("only unstarted tasks can be enqueued")
            if task["approval_state"] in ("pending", "denied", "expired"):
                raise ValueError("task approval gate is not satisfied")
            existing = conn.execute(
                "SELECT * FROM orchestration_queue WHERE task_id=?", (task_id,)
            ).fetchone()
            if existing:
                if (
                    existing["priority"],
                    existing["deadline"],
                    existing["enqueued_at"],
                ) != (priority.value, deadline, enqueued_at):
                    raise OrchestrationIdempotencyConflict(
                        "task is already queued with different scheduling attributes"
                    )
                return False
            conn.execute(
                "INSERT INTO orchestration_queue(task_id,priority,deadline,enqueued_at,queue_state) VALUES(?,?,?,?, 'queued')",
                (task_id, priority.value, deadline, enqueued_at),
            )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def claim_next(
        self,
        worker_profile_id: str,
        scheduler_epoch: str,
        *,
        lease_seconds: float,
        at: float,
        require_native_input_source: bool = False,
    ) -> SchedulerClaim | None:
        if type(require_native_input_source) is not bool:
            raise ValueError("require_native_input_source must be a boolean")
        for name, value in (
            ("worker_profile_id", worker_profile_id),
            ("scheduler_epoch", scheduler_epoch),
        ):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} is required")
        if (
            not isinstance(lease_seconds, (int, float))
            or lease_seconds <= 0
            or not isinstance(at, (int, float))
            or at <= 0
        ):
            raise ValueError("lease_seconds and at must be positive")

        def write(conn):
            profile_row = conn.execute(
                "SELECT * FROM orchestration_worker_profiles WHERE profile_id=?",
                (worker_profile_id,),
            ).fetchone()
            if profile_row is None:
                raise ValueError("worker profile must be registered before claiming")
            profile = _profile_from_row(profile_row)
            profile_version = self._ensure_profile_version(conn, profile, float(at))
            native_input_gate = (
                "AND (SELECT COUNT(*) FROM orchestration_native_refs n "
                "WHERE n.task_id=q.task_id AND n.owner_type='admission' "
                "AND n.role='input_source')=1"
                if require_native_input_source
                else ""
            )
            candidates = conn.execute(
                f"""SELECT q.task_id,q.priority,q.deadline,q.enqueued_at,q.enqueue_seq,
                          t.principal_id,t.project_ref
                FROM orchestration_queue q
                JOIN orchestration_tasks t ON t.task_id=q.task_id
                WHERE q.queue_state='queued' AND t.execution_state IN ('created','planned','ready')
                  AND t.approval_state IN ('not_required','approved')
                  AND (q.deadline IS NULL OR q.deadline > ?)
                  {native_input_gate}
                  AND NOT EXISTS (SELECT 1 FROM orchestration_dependencies d JOIN orchestration_tasks p ON p.task_id=d.depends_on_task_id
                    WHERE d.task_id=q.task_id AND d.policy='required'
                    AND NOT ((d.condition='execution_succeeded' AND p.execution_state='execution_succeeded')
                      OR (d.condition='verified' AND p.execution_state='execution_succeeded' AND p.verification_state='passed')
                      OR (d.condition='accepted' AND p.execution_state='execution_succeeded' AND p.verification_state='passed' AND p.acceptance_state='accepted')))""",
                (at,),
            ).fetchall()

            eligible = []
            for candidate in candidates:
                lane_material = _json(
                    {
                        "principal_id": candidate["principal_id"],
                        "project_ref": candidate["project_ref"] or "",
                    }
                )
                lane_key = hashlib.sha256(lane_material.encode("utf-8")).hexdigest()
                decision = self._evaluate_worker_in_transaction(
                    conn,
                    candidate["task_id"],
                    worker_profile_id,
                    float(at),
                    scheduler_epoch=scheduler_epoch,
                    fairness_lane=lane_key,
                    persist=False,
                )
                if decision.allowed:
                    eligible.append((candidate, lane_key))

            if not eligible:
                # Persist denials so policy rejections remain observable.
                for candidate in candidates:
                    lane_material = _json(
                        {
                            "principal_id": candidate["principal_id"],
                            "project_ref": candidate["project_ref"] or "",
                        }
                    )
                    lane_key = hashlib.sha256(lane_material.encode("utf-8")).hexdigest()
                    self._evaluate_worker_in_transaction(
                        conn,
                        candidate["task_id"],
                        worker_profile_id,
                        float(at),
                        scheduler_epoch=scheduler_epoch,
                        fairness_lane=lane_key,
                    )
                return None

            # Deficit round-robin: a lane receives its weight as quantum when visited.
            # A lane keeps the cursor while it has remaining deficit and queued work.
            lane_keys = sorted({lane for _, lane in eligible})
            conn.execute(
                "UPDATE orchestration_fairness_lanes SET deficit=0 WHERE lane_key NOT IN "
                f"({','.join('?' for _ in lane_keys)})",
                tuple(lane_keys),
            )
            for lane_key in lane_keys:
                candidate = next(c for c, lane in eligible if lane == lane_key)
                conn.execute(
                    """INSERT OR IGNORE INTO orchestration_fairness_lanes
                    (lane_key,principal_id,project_ref,weight,deficit,last_served_sequence,updated_at)
                    VALUES(?,?,?,1,0,0,?)""",
                    (
                        lane_key,
                        candidate["principal_id"],
                        candidate["project_ref"] or "",
                        at,
                    ),
                )
            conn.execute(
                """INSERT OR IGNORE INTO orchestration_fairness_scheduler_state
                (singleton,cursor_lane_key,turn_sequence,updated_at) VALUES(1,NULL,0,?)""",
                (at,),
            )
            scheduler_state = conn.execute(
                "SELECT cursor_lane_key,turn_sequence FROM orchestration_fairness_scheduler_state WHERE singleton=1"
            ).fetchone()
            cursor_lane = scheduler_state["cursor_lane_key"]
            lane_rows = {
                row["lane_key"]: row
                for row in conn.execute(
                    "SELECT lane_key,weight,deficit,last_served_sequence FROM orchestration_fairness_lanes "
                    f"WHERE lane_key IN ({','.join('?' for _ in lane_keys)})",
                    tuple(lane_keys),
                ).fetchall()
            }
            if cursor_lane in lane_rows and lane_rows[cursor_lane]["deficit"] >= 1:
                selected_lane = cursor_lane
            else:
                ordered_lanes = [
                    lane
                    for lane in lane_keys
                    if cursor_lane is None or lane > cursor_lane
                ]
                ordered_lanes += [
                    lane
                    for lane in lane_keys
                    if cursor_lane is not None and lane <= cursor_lane
                ]
                selected_lane = ordered_lanes[0]
                conn.execute(
                    "UPDATE orchestration_fairness_lanes SET deficit=MIN(1024,deficit+weight),updated_at=? WHERE lane_key=?",
                    (at, selected_lane),
                )
            turn = int(scheduler_state["turn_sequence"]) + 1

            lane_candidates = [c for c, lane in eligible if lane == selected_lane]

            def candidate_order(candidate):
                original = _PRIORITY_RANK[candidate["priority"]]
                waited = max(0.0, float(at) - candidate["enqueued_at"])
                promotions = int(waited // _AGING_INTERVAL_SECONDS)
                effective = 0 if original == 0 else max(1, original - promotions)
                deadline = candidate["deadline"]
                return (
                    effective,
                    deadline is None,
                    deadline if deadline is not None else float("inf"),
                    candidate["enqueued_at"],
                    candidate["enqueue_seq"],
                )

            selected = min(lane_candidates, key=candidate_order)
            selected_task_id = selected["task_id"]

            lane_deficit = conn.execute(
                "SELECT deficit FROM orchestration_fairness_lanes WHERE lane_key=?",
                (selected_lane,),
            ).fetchone()["deficit"]
            deficit_after = max(0, lane_deficit - 1)
            remaining_in_lane = len(lane_candidates) > 1
            if not remaining_in_lane:
                deficit_after = 0
            conn.execute(
                """UPDATE orchestration_fairness_lanes
                SET deficit=?,last_served_sequence=?,updated_at=? WHERE lane_key=?""",
                (deficit_after, turn, at, selected_lane),
            )
            conn.execute(
                """UPDATE orchestration_fairness_scheduler_state
                SET cursor_lane_key=?,turn_sequence=?,updated_at=? WHERE singleton=1""",
                (selected_lane, turn, at),
            )

            # Persist one policy decision per considered candidate. The selected decision
            # carries the exact fair-scheduling turn; all records pin the profile/policy versions.
            for candidate, lane_key in eligible:
                self._evaluate_worker_in_transaction(
                    conn,
                    candidate["task_id"],
                    worker_profile_id,
                    float(at),
                    scheduler_epoch=scheduler_epoch,
                    fairness_lane=lane_key,
                    fairness_turn=turn
                    if candidate["task_id"] == selected_task_id
                    else None,
                )
            for candidate in candidates:
                if any(candidate["task_id"] == c["task_id"] for c, _ in eligible):
                    continue
                lane_material = _json(
                    {
                        "principal_id": candidate["principal_id"],
                        "project_ref": candidate["project_ref"] or "",
                    }
                )
                lane_key = hashlib.sha256(lane_material.encode("utf-8")).hexdigest()
                self._evaluate_worker_in_transaction(
                    conn,
                    candidate["task_id"],
                    worker_profile_id,
                    float(at),
                    scheduler_epoch=scheduler_epoch,
                    fairness_lane=lane_key,
                )

            attempt = conn.execute(
                "SELECT COALESCE(MAX(attempt_number),0)+1 FROM orchestration_scheduler_claims WHERE task_id=?",
                (selected_task_id,),
            ).fetchone()[0]
            claim_id, token = uuid.uuid4().hex, uuid.uuid4().hex
            expires = float(at) + float(lease_seconds)
            conn.execute(
                """INSERT INTO orchestration_scheduler_claims
                (claim_id,task_id,scheduler_epoch,worker_profile_id,profile_version,claimed_at,
                 lease_expires_at,attempt_number,idempotency_token,state,updated_at)
                VALUES(?,?,?,?,?,?,?, ?,?,'active',?)""",
                (
                    claim_id,
                    selected_task_id,
                    scheduler_epoch,
                    worker_profile_id,
                    profile_version,
                    at,
                    expires,
                    attempt,
                    token,
                    at,
                ),
            )
            changed = conn.execute(
                "UPDATE orchestration_queue SET queue_state='claimed',active_claim_id=? WHERE task_id=? AND queue_state='queued'",
                (claim_id, selected_task_id),
            ).rowcount
            if changed != 1:
                raise RuntimeError("queue claim lost its atomic eligibility check")
            return _claim_from_row(
                conn.execute(
                    "SELECT * FROM orchestration_scheduler_claims WHERE claim_id=?",
                    (claim_id,),
                ).fetchone()
            )

        with translated():
            return self._store.holder()._execute_write(write)

    def get_claim(self, claim_id: str) -> SchedulerClaim | None:
        with translated():
            row = self._store.holder()._read_one(
                "SELECT * FROM orchestration_scheduler_claims WHERE claim_id=?",
                (claim_id,),
            )
            return _claim_from_row(row) if row else None

    def record_dispatch_intent(
        self,
        claim_id: str,
        scheduler_epoch: str,
        dispatch_request_id: str,
        *,
        at: float,
    ) -> DispatchIntent:
        for name, value in (
            ("claim_id", claim_id),
            ("scheduler_epoch", scheduler_epoch),
            ("dispatch_request_id", dispatch_request_id),
        ):
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} is required")
        if (
            not isinstance(at, (int, float))
            or isinstance(at, bool)
            or not math.isfinite(at)
            or at <= 0
        ):
            raise ValueError("at must be a positive timestamp")

        def write(conn):
            claim = conn.execute(
                "SELECT * FROM orchestration_scheduler_claims WHERE claim_id=?",
                (claim_id,),
            ).fetchone()
            if claim is None:
                raise KeyError(claim_id)
            expected_request_id = "m2d-" + claim["idempotency_token"]
            if dispatch_request_id != expected_request_id:
                raise OrchestrationIdempotencyConflict(
                    "dispatch request ID does not match the claim idempotency token"
                )
            task = conn.execute(
                "SELECT payload_fingerprint,execution_state,updated_at FROM orchestration_tasks WHERE task_id=?",
                (claim["task_id"],),
            ).fetchone()
            if task is None:
                raise RuntimeError("scheduler claim references a missing task")
            existing = conn.execute(
                "SELECT * FROM orchestration_dispatch_intents WHERE claim_id=?",
                (claim_id,),
            ).fetchone()
            if existing is not None:
                intent = _dispatch_intent_from_row(existing)
                if (
                    intent.scheduler_epoch,
                    intent.dispatch_request_id,
                    intent.payload_fingerprint,
                ) != (
                    scheduler_epoch,
                    expected_request_id,
                    task["payload_fingerprint"],
                ):
                    raise OrchestrationIdempotencyConflict(
                        "claim already has a different immutable dispatch intent"
                    )
                intent_event_id = uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    f"hermes:m2d:event:{claim_id}:dispatch_intent",
                ).hex
                intent_event = conn.execute(
                    "SELECT task_id,event_type,metadata_json FROM orchestration_events WHERE event_id=?",
                    (intent_event_id,),
                ).fetchone()
                expected_metadata = _json(
                    {"claim_id": claim_id, "state": ExecutionState.DISPATCHED.value}
                )
                if (
                    intent_event is None
                    or intent_event["task_id"] != claim["task_id"]
                    or intent_event["event_type"]
                    != EventType.EXECUTION_STATE_CHANGED.value
                    or intent_event["metadata_json"] != expected_metadata
                ):
                    raise RuntimeError(
                        "durable dispatch intent is missing its matching audit event"
                    )
                return intent
            if claim["scheduler_epoch"] != scheduler_epoch:
                raise ValueError("scheduler epoch does not own this claim")
            if claim["state"] != "active" or claim["lease_expires_at"] <= at:
                raise ValueError(
                    "dispatch intent requires an active claim with a live lease"
                )
            if at < claim["updated_at"] or at < task["updated_at"]:
                raise ValueError(
                    "dispatch intent timestamp cannot precede persisted task/claim state"
                )
            if task["execution_state"] not in ("created", "planned", "ready"):
                raise ValueError("task is not in a dispatchable execution state")
            conn.execute(
                """INSERT INTO orchestration_dispatch_intents
                (claim_id,task_id,scheduler_epoch,dispatch_request_id,payload_fingerprint,created_at)
                VALUES(?,?,?,?,?,?)""",
                (
                    claim_id,
                    claim["task_id"],
                    scheduler_epoch,
                    expected_request_id,
                    task["payload_fingerprint"],
                    at,
                ),
            )
            intent_event_id = uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"hermes:m2d:event:{claim_id}:dispatch_intent",
            ).hex
            intent_metadata = {
                "claim_id": claim_id,
                "state": ExecutionState.DISPATCHED.value,
            }
            conn.execute(
                "INSERT INTO orchestration_events(event_id,task_id,event_type,source_owner,occurred_at,recorded_at,metadata_json) VALUES(?,?,?,?,?,?,?)",
                (
                    intent_event_id,
                    claim["task_id"],
                    EventType.EXECUTION_STATE_CHANGED.value,
                    NativeOwnerType.ORCHESTRATOR.value,
                    at,
                    at,
                    _json(intent_metadata),
                ),
            )
            projected = conn.execute(
                "UPDATE orchestration_tasks SET execution_state=?,updated_at=? WHERE task_id=? AND updated_at<=?",
                (ExecutionState.DISPATCHED.value, at, claim["task_id"], at),
            ).rowcount
            if projected != 1:
                raise RuntimeError(
                    "dispatch intent could not advance the task execution projection"
                )
            return _dispatch_intent_from_row(
                conn.execute(
                    "SELECT * FROM orchestration_dispatch_intents WHERE claim_id=?",
                    (claim_id,),
                ).fetchone()
            )

        with translated():
            return self._store.holder()._execute_write(write)

    def get_dispatch_intent(self, claim_id: str) -> DispatchIntent | None:
        with translated():
            row = self._store.holder()._read_one(
                "SELECT * FROM orchestration_dispatch_intents WHERE claim_id=?",
                (claim_id,),
            )
        return _dispatch_intent_from_row(row) if row else None

    def claim_for_native_admission(self, admission_id: str) -> SchedulerClaim | None:
        if not isinstance(admission_id, str) or not admission_id.strip():
            raise ValueError("admission_id is required")
        with translated():
            row = self._store.holder()._read_one(
                """SELECT c.* FROM orchestration_scheduler_claims c
                JOIN orchestration_native_refs n
                  ON n.task_id=c.task_id AND n.parent_native_id=c.claim_id
                WHERE n.owner_type='admission' AND n.native_id=?
                  AND n.role='dispatch_target'
                ORDER BY n.observed_at DESC LIMIT 1""",
                (admission_id,),
            )
        return _claim_from_row(row) if row else None

    def settle_claim(
        self, claim_id: str, scheduler_epoch: str, native_outcome: str, *, at: float
    ) -> bool:
        state_by_outcome = {
            "completed": ExecutionState.EXECUTION_SUCCEEDED,
            "failed": ExecutionState.FAILED,
            "interrupted": ExecutionState.CANCELLED,
            "cancelled": ExecutionState.CANCELLED,
            "rejected": ExecutionState.REJECTED,
        }
        execution_state = state_by_outcome.get(native_outcome)
        if execution_state is None:
            raise ValueError("native_outcome must be a known terminal outcome")
        if (
            not isinstance(at, (int, float))
            or isinstance(at, bool)
            or not math.isfinite(at)
            or at <= 0
        ):
            raise ValueError("at must be a positive timestamp")
        event_id = uuid.uuid5(
            uuid.NAMESPACE_URL, f"hermes:m2d:event:{claim_id}:native_terminal"
        ).hex

        def write(conn):
            claim = conn.execute(
                "SELECT * FROM orchestration_scheduler_claims WHERE claim_id=?",
                (claim_id,),
            ).fetchone()
            if claim is None:
                raise KeyError(claim_id)
            if claim["scheduler_epoch"] != scheduler_epoch:
                return False
            if claim["state"] == "settled":
                event = conn.execute(
                    "SELECT metadata_json FROM orchestration_events WHERE event_id=?",
                    (event_id,),
                ).fetchone()
                if (
                    event is None
                    or json.loads(event["metadata_json"]).get("native_outcome")
                    != native_outcome
                ):
                    raise OrchestrationIdempotencyConflict(
                        "claim was settled with a different native outcome"
                    )
                return False
            if claim["state"] not in ("active", "reconciliation_required"):
                return False
            if at < claim["updated_at"]:
                raise ValueError(
                    "settlement timestamp cannot precede persisted claim state"
                )
            intent = conn.execute(
                "SELECT 1 FROM orchestration_dispatch_intents WHERE claim_id=?",
                (claim_id,),
            ).fetchone()
            if intent is None:
                raise ValueError(
                    "cannot settle a claim without a durable dispatch intent"
                )
            existing = conn.execute(
                "SELECT event_id FROM orchestration_events WHERE event_id=?",
                (event_id,),
            ).fetchone()
            metadata = {
                "claim_id": claim_id,
                "native_outcome": native_outcome,
                "state": execution_state.value,
            }
            if existing is not None:
                raise OrchestrationIdempotencyConflict(
                    "settlement event exists while claim is not settled"
                )
            changed = conn.execute(
                "UPDATE orchestration_scheduler_claims SET state='settled',updated_at=? WHERE claim_id=? AND scheduler_epoch=? AND state IN ('active','reconciliation_required')",
                (at, claim_id, scheduler_epoch),
            ).rowcount
            if changed != 1:
                return False
            queue_changed = conn.execute(
                "UPDATE orchestration_queue SET queue_state='settled',active_claim_id=NULL WHERE task_id=? AND active_claim_id=?",
                (claim["task_id"], claim_id),
            ).rowcount
            if queue_changed != 1:
                raise RuntimeError("settled claim lost its active queue binding")
            conn.execute(
                "INSERT INTO orchestration_events(event_id,task_id,event_type,source_owner,occurred_at,recorded_at,metadata_json) VALUES(?,?,?,?,?,?,?)",
                (
                    event_id,
                    claim["task_id"],
                    EventType.EXECUTION_STATE_CHANGED.value,
                    NativeOwnerType.ORCHESTRATOR.value,
                    at,
                    at,
                    _json(metadata),
                ),
            )
            conn.execute(
                "UPDATE orchestration_tasks SET execution_state=?,updated_at=? WHERE task_id=? AND updated_at<=?",
                (execution_state.value, at, claim["task_id"], at),
            )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def require_claim_reconciliation(
        self, claim_id: str, scheduler_epoch: str, reason_code: str, *, at: float
    ) -> bool:
        if (
            not isinstance(reason_code, str)
            or re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,95}", reason_code) is None
        ):
            raise ValueError("reason_code must be a bounded lowercase code")
        if (
            not isinstance(at, (int, float))
            or isinstance(at, bool)
            or not math.isfinite(at)
            or at <= 0
        ):
            raise ValueError("at must be a positive timestamp")
        event_id = uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"hermes:m2d:event:{claim_id}:dispatch_reconciliation_required",
        ).hex

        def write(conn):
            claim = conn.execute(
                "SELECT * FROM orchestration_scheduler_claims WHERE claim_id=?",
                (claim_id,),
            ).fetchone()
            if claim is None:
                raise KeyError(claim_id)
            if claim["scheduler_epoch"] != scheduler_epoch:
                return False
            if claim["state"] == "reconciliation_required":
                existing = conn.execute(
                    "SELECT task_id,event_type,metadata_json FROM orchestration_events WHERE event_id=?",
                    (event_id,),
                ).fetchone()
                if existing:
                    if (
                        existing["task_id"] != claim["task_id"]
                        or existing["event_type"] != EventType.RECOVERY_REQUIRED.value
                        or json.loads(existing["metadata_json"])
                        != {"claim_id": claim_id, "reason_code": reason_code}
                    ):
                        raise OrchestrationIdempotencyConflict(
                            "claim already has different reconciliation evidence"
                        )
                    has_intent = conn.execute(
                        "SELECT 1 FROM orchestration_dispatch_intents WHERE claim_id=?",
                        (claim_id,),
                    ).fetchone()
                    if has_intent:
                        state_event_id = uuid.uuid5(
                            uuid.NAMESPACE_URL,
                            f"hermes:m2d:event:{claim_id}:execution_outcome_unknown",
                        ).hex
                        state_event = conn.execute(
                            "SELECT task_id,event_type,metadata_json FROM orchestration_events WHERE event_id=?",
                            (state_event_id,),
                        ).fetchone()
                        if (
                            state_event is None
                            or state_event["task_id"] != claim["task_id"]
                            or state_event["event_type"]
                            != EventType.EXECUTION_STATE_CHANGED.value
                            or json.loads(state_event["metadata_json"])
                            != {
                                "claim_id": claim_id,
                                "state": ExecutionState.OUTCOME_UNKNOWN.value,
                            }
                        ):
                            raise RuntimeError(
                                "reconciliation is missing its outcome-unknown projection event"
                            )
                    return False
            elif claim["state"] != "active":
                return False
            if at < claim["updated_at"]:
                raise ValueError(
                    "reconciliation timestamp cannot precede persisted claim state"
                )
            conn.execute(
                "UPDATE orchestration_scheduler_claims SET state='reconciliation_required',updated_at=? WHERE claim_id=? AND scheduler_epoch=? AND state IN ('active','reconciliation_required')",
                (at, claim_id, scheduler_epoch),
            )
            conn.execute(
                "UPDATE orchestration_queue SET queue_state='reconciliation_required' WHERE task_id=? AND active_claim_id=?",
                (claim["task_id"], claim_id),
            )
            conn.execute(
                "INSERT INTO orchestration_events(event_id,task_id,event_type,source_owner,occurred_at,recorded_at,metadata_json) VALUES(?,?,?,?,?,?,?)",
                (
                    event_id,
                    claim["task_id"],
                    EventType.RECOVERY_REQUIRED.value,
                    NativeOwnerType.ORCHESTRATOR.value,
                    at,
                    at,
                    _json({"claim_id": claim_id, "reason_code": reason_code}),
                ),
            )
            has_intent = conn.execute(
                "SELECT 1 FROM orchestration_dispatch_intents WHERE claim_id=?",
                (claim_id,),
            ).fetchone()
            if has_intent:
                state_event_id = uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    f"hermes:m2d:event:{claim_id}:execution_outcome_unknown",
                ).hex
                state_metadata = {
                    "claim_id": claim_id,
                    "state": ExecutionState.OUTCOME_UNKNOWN.value,
                }
                conn.execute(
                    "INSERT INTO orchestration_events(event_id,task_id,event_type,source_owner,occurred_at,recorded_at,metadata_json) VALUES(?,?,?,?,?,?,?)",
                    (
                        state_event_id,
                        claim["task_id"],
                        EventType.EXECUTION_STATE_CHANGED.value,
                        NativeOwnerType.ORCHESTRATOR.value,
                        at,
                        at,
                        _json(state_metadata),
                    ),
                )
                conn.execute(
                    "UPDATE orchestration_tasks SET execution_state=?,updated_at=? WHERE task_id=? AND updated_at<=?",
                    (ExecutionState.OUTCOME_UNKNOWN.value, at, claim["task_id"], at),
                )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def renew_claim(
        self, claim_id: str, scheduler_epoch: str, *, lease_seconds: float, at: float
    ) -> bool:
        if lease_seconds <= 0 or at <= 0:
            raise ValueError("lease_seconds and at must be positive")

        def write(conn):
            return (
                conn.execute(
                    "UPDATE orchestration_scheduler_claims SET lease_expires_at=?,updated_at=? WHERE claim_id=? AND scheduler_epoch=? AND state='active' AND lease_expires_at>?",
                    (at + lease_seconds, at, claim_id, scheduler_epoch, at),
                ).rowcount
                == 1
            )

        with translated():
            return self._store.holder()._execute_write(write)

    def release_claim_before_dispatch(
        self,
        claim_id: str,
        scheduler_epoch: str,
        *,
        proven_not_started: bool,
        at: float,
    ) -> bool:
        if not proven_not_started:
            raise ValueError(
                "claim release requires durable proof execution never started"
            )

        def write(conn):
            row = conn.execute(
                """SELECT task_id FROM orchestration_scheduler_claims
                WHERE claim_id=? AND scheduler_epoch=? AND state='active' AND lease_expires_at>?""",
                (claim_id, scheduler_epoch, at),
            ).fetchone()
            if row is None:
                return False
            changed = conn.execute(
                """UPDATE orchestration_scheduler_claims SET state='released',updated_at=?
                WHERE claim_id=? AND scheduler_epoch=? AND state='active' AND lease_expires_at>?""",
                (at, claim_id, scheduler_epoch, at),
            ).rowcount
            if changed != 1:
                return False
            conn.execute(
                "UPDATE orchestration_queue SET queue_state='queued',active_claim_id=NULL WHERE task_id=? AND active_claim_id=?",
                (row["task_id"], claim_id),
            )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def reconcile_expired_claims(self, *, at: float) -> tuple[SchedulerClaim, ...]:
        def write(conn):
            rows = conn.execute(
                "SELECT * FROM orchestration_scheduler_claims WHERE state='active' AND lease_expires_at<=? ORDER BY lease_expires_at,claim_id",
                (at,),
            ).fetchall()
            for row in rows:
                conn.execute(
                    "UPDATE orchestration_scheduler_claims SET state='reconciliation_required',updated_at=? WHERE claim_id=? AND state='active'",
                    (at, row["claim_id"]),
                )
                conn.execute(
                    "UPDATE orchestration_queue SET queue_state='reconciliation_required' WHERE task_id=? AND active_claim_id=?",
                    (row["task_id"], row["claim_id"]),
                )
            return tuple(
                _claim_from_row(
                    conn.execute(
                        "SELECT * FROM orchestration_scheduler_claims WHERE claim_id=?",
                        (row["claim_id"],),
                    ).fetchone()
                )
                for row in rows
            )

        with translated():
            return self._store.holder()._execute_write(write)

    def add_dependency(self, dependency: TaskDependency) -> bool:
        if not isinstance(dependency, TaskDependency):
            raise TypeError("dependency must be a TaskDependency")

        def write(conn):
            task = conn.execute(
                "SELECT principal_id,project_ref FROM orchestration_tasks WHERE task_id=?",
                (dependency.task_id,),
            ).fetchone()
            prerequisite = conn.execute(
                "SELECT principal_id,project_ref FROM orchestration_tasks WHERE task_id=?",
                (dependency.depends_on_task_id,),
            ).fetchone()
            if task is None:
                raise KeyError(dependency.task_id)
            if prerequisite is None:
                raise KeyError(dependency.depends_on_task_id)
            if (task["principal_id"], task["project_ref"]) != (
                prerequisite["principal_id"],
                prerequisite["project_ref"],
            ):
                raise ValueError(
                    "dependency tasks must share principal and project scope"
                )

            existing = conn.execute(
                "SELECT * FROM orchestration_dependencies WHERE task_id=? AND depends_on_task_id=?",
                (dependency.task_id, dependency.depends_on_task_id),
            ).fetchone()
            expected = (
                dependency.condition.value,
                dependency.policy.value,
                dependency.created_by,
                dependency.created_at,
                dependency.override_ref,
            )
            if existing is not None:
                actual = tuple(
                    existing[k]
                    for k in (
                        "condition",
                        "policy",
                        "created_by",
                        "created_at",
                        "override_ref",
                    )
                )
                if actual != expected:
                    raise OrchestrationIdempotencyConflict(
                        "dependency edge already exists with different attributes"
                    )
                return False

            cycle = conn.execute(
                """WITH RECURSIVE reachable(task_id) AS (
                       SELECT depends_on_task_id FROM orchestration_dependencies WHERE task_id=?
                       UNION
                       SELECT d.depends_on_task_id FROM orchestration_dependencies d
                       JOIN reachable r ON d.task_id=r.task_id
                   ) SELECT 1 FROM reachable WHERE task_id=? LIMIT 1""",
                (dependency.depends_on_task_id, dependency.task_id),
            ).fetchone()
            if cycle is not None:
                raise ValueError("dependency would create a cycle")

            conn.execute(
                "INSERT INTO orchestration_dependencies(task_id,depends_on_task_id,condition,policy,created_by,created_at,override_ref) VALUES(?,?,?,?,?,?,?)",
                (dependency.task_id, dependency.depends_on_task_id, *expected),
            )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def dependencies(self, task_id: str) -> tuple[TaskDependency, ...]:
        with translated():
            rows = self._store.holder()._read_all(
                "SELECT * FROM orchestration_dependencies WHERE task_id=? ORDER BY created_at,depends_on_task_id",
                (task_id,),
            )
            return tuple(_dependency_from_row(row) for row in rows)

    def dependants(self, task_id: str) -> tuple[TaskDependency, ...]:
        with translated():
            rows = self._store.holder()._read_all(
                "SELECT * FROM orchestration_dependencies WHERE depends_on_task_id=? ORDER BY created_at,task_id",
                (task_id,),
            )
            return tuple(_dependency_from_row(row) for row in rows)

    def dependency_graph(self, task_id: str) -> tuple[TaskDependency, ...]:
        with translated():
            rows = self._store.holder()._read_all(
                """WITH RECURSIVE connected(task_id) AS (
                       SELECT task_id FROM orchestration_dependencies WHERE depends_on_task_id=?
                       UNION SELECT depends_on_task_id FROM orchestration_dependencies WHERE task_id=?
                       UNION SELECT d.task_id FROM orchestration_dependencies d JOIN connected c ON d.depends_on_task_id=c.task_id
                       UNION SELECT d.depends_on_task_id FROM orchestration_dependencies d JOIN connected c ON d.task_id=c.task_id
                   )
                   SELECT DISTINCT d.* FROM orchestration_dependencies d
                   WHERE d.task_id IN (SELECT task_id FROM connected)
                      OR d.depends_on_task_id IN (SELECT task_id FROM connected)
                   ORDER BY d.created_at,d.task_id,d.depends_on_task_id""",
                (task_id, task_id),
            )
            return tuple(_dependency_from_row(row) for row in rows)

    def attach_native_ref(
        self, task_id: str, ref: NativeTaskRef, *, ref_id: str
    ) -> bool:
        if (
            not isinstance(ref, NativeTaskRef)
            or not isinstance(ref_id, str)
            or not ref_id.strip()
        ):
            raise ValueError("ref and ref_id are required")

        def write(conn):
            if (
                conn.execute(
                    "SELECT 1 FROM orchestration_tasks WHERE task_id=?", (task_id,)
                ).fetchone()
                is None
            ):
                raise KeyError(task_id)
            row = conn.execute(
                "SELECT * FROM orchestration_native_refs WHERE task_id=? AND owner_type=? AND native_id=? AND role=?",
                (task_id, ref.owner_type.value, ref.native_id, ref.role),
            ).fetchone()
            if row:
                return False
            conn.execute(
                "INSERT INTO orchestration_native_refs(ref_id,task_id,owner_type,native_id,role,observed_at,parent_native_id) VALUES(?,?,?,?,?,?,?)",
                (
                    ref_id,
                    task_id,
                    ref.owner_type.value,
                    ref.native_id,
                    ref.role,
                    ref.observed_at,
                    ref.parent_native_id,
                ),
            )
            conn.execute(
                "INSERT INTO orchestration_events(event_id,task_id,event_type,source_owner,occurred_at,recorded_at,native_owner_type,native_id,native_role,native_observed_at,native_parent_id,metadata_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    uuid.uuid4().hex,
                    task_id,
                    EventType.NATIVE_REF_ATTACHED.value,
                    NativeOwnerType.ORCHESTRATOR.value,
                    ref.observed_at,
                    ref.observed_at,
                    ref.owner_type.value,
                    ref.native_id,
                    ref.role,
                    ref.observed_at,
                    ref.parent_native_id,
                    _json({"role": ref.role}),
                ),
            )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def add_event(self, event: TaskEvent) -> bool:
        if not isinstance(event, TaskEvent):
            raise TypeError("event must be a TaskEvent")

        def write(conn):
            existing = conn.execute(
                "SELECT * FROM orchestration_events WHERE event_id=?", (event.event_id,)
            ).fetchone()
            if existing:
                candidate = (
                    existing["task_id"],
                    existing["event_type"],
                    existing["source_owner"],
                    existing["occurred_at"],
                    existing["recorded_at"],
                    existing["native_owner_type"],
                    existing["native_id"],
                    existing["native_role"],
                    existing["native_observed_at"],
                    existing["native_parent_id"],
                    existing["metadata_json"],
                )
                native = event.native_ref
                expected = (
                    event.task_id,
                    event.event_type.value,
                    event.source_owner.value,
                    event.occurred_at,
                    event.recorded_at,
                    native.owner_type.value if native else None,
                    native.native_id if native else None,
                    native.role if native else None,
                    native.observed_at if native else None,
                    native.parent_native_id if native else None,
                    _json(dict(event.metadata)),
                )
                if candidate != expected:
                    raise OrchestrationIdempotencyConflict(
                        "event_id already belongs to different event"
                    )
                return False
            native_owner = (
                event.native_ref.owner_type.value if event.native_ref else None
            )
            native_id = event.native_ref.native_id if event.native_ref else None
            native_role = event.native_ref.role if event.native_ref else None
            native_observed_at = (
                event.native_ref.observed_at if event.native_ref else None
            )
            native_parent_id = (
                event.native_ref.parent_native_id if event.native_ref else None
            )
            conn.execute(
                "INSERT INTO orchestration_events(event_id,task_id,event_type,source_owner,occurred_at,recorded_at,native_owner_type,native_id,native_role,native_observed_at,native_parent_id,metadata_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    event.event_id,
                    event.task_id,
                    event.event_type.value,
                    event.source_owner.value,
                    event.occurred_at,
                    event.recorded_at,
                    native_owner,
                    native_id,
                    native_role,
                    native_observed_at,
                    native_parent_id,
                    _json(dict(event.metadata)),
                ),
            )
            state_fields = {
                EventType.EXECUTION_STATE_CHANGED: ("execution_state", ExecutionState),
                EventType.APPROVAL_STATE_CHANGED: ("approval_state", ApprovalState),
                EventType.VERIFICATION_STATE_CHANGED: (
                    "verification_state",
                    VerificationState,
                ),
                EventType.ACCEPTANCE_STATE_CHANGED: (
                    "acceptance_state",
                    AcceptanceState,
                ),
            }
            target = state_fields.get(event.event_type)
            if target:
                column, enum = target
                state = enum(event.metadata.get("state"))
                conn.execute(
                    f"UPDATE orchestration_tasks SET {column}=?,updated_at=? WHERE task_id=? AND updated_at<=?",
                    (state.value, event.recorded_at, event.task_id, event.recorded_at),
                )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def add_evidence_ref(self, evidence: EvidenceRef) -> bool:
        if not isinstance(evidence, EvidenceRef):
            raise TypeError("evidence must be an EvidenceRef")

        def write(conn):
            existing = conn.execute(
                "SELECT * FROM orchestration_evidence_refs WHERE evidence_id=?",
                (evidence.evidence_id,),
            ).fetchone()
            values = (
                evidence.task_id,
                evidence.kind,
                evidence.uri,
                evidence.sha256,
                evidence.size_bytes,
                evidence.privacy_class.value,
                evidence.created_at,
                evidence.retention_class,
            )
            if existing:
                prior = tuple(
                    existing[k]
                    for k in (
                        "task_id",
                        "kind",
                        "uri",
                        "sha256",
                        "size_bytes",
                        "privacy_class",
                        "created_at",
                        "retention_class",
                    )
                )
                if prior != values:
                    raise OrchestrationIdempotencyConflict(
                        "evidence_id already belongs to different evidence"
                    )
                return False
            conn.execute(
                "INSERT INTO orchestration_evidence_refs(evidence_id,task_id,kind,uri,sha256,size_bytes,privacy_class,created_at,retention_class) VALUES(?,?,?,?,?,?,?,?,?)",
                (evidence.evidence_id, *values),
            )
            return True

        with translated():
            return self._store.holder()._execute_write(write)

    def native_refs(self, task_id: str) -> tuple[NativeTaskRef, ...]:
        with translated():
            rows = self._store.holder()._read_all(
                "SELECT owner_type,native_id,role,observed_at,parent_native_id "
                "FROM orchestration_native_refs WHERE task_id=? ORDER BY observed_at,ref_id",
                (task_id,),
            )
            return tuple(
                NativeTaskRef(
                    owner_type=NativeOwnerType(row["owner_type"]),
                    native_id=row["native_id"],
                    role=row["role"],
                    observed_at=row["observed_at"],
                    parent_native_id=row["parent_native_id"],
                )
                for row in rows
            )

    def evidence_refs(self, task_id: str) -> tuple[EvidenceRef, ...]:
        with translated():
            rows = self._store.holder()._read_all(
                "SELECT evidence_id,task_id,kind,uri,sha256,size_bytes,privacy_class,created_at,retention_class "
                "FROM orchestration_evidence_refs WHERE task_id=? ORDER BY created_at,evidence_id",
                (task_id,),
            )
            return tuple(
                EvidenceRef(
                    evidence_id=row["evidence_id"],
                    task_id=row["task_id"],
                    kind=row["kind"],
                    uri=row["uri"],
                    sha256=row["sha256"],
                    size_bytes=row["size_bytes"],
                    privacy_class=PrivacyClass(row["privacy_class"]),
                    created_at=row["created_at"],
                    retention_class=row["retention_class"],
                )
                for row in rows
            )

    def status_projection(self, task_id: str) -> TaskStatusProjection | None:
        with translated():
            row = self._store.holder()._read_one(
                "SELECT execution_state,approval_state,verification_state,acceptance_state FROM orchestration_tasks WHERE task_id=?",
                (task_id,),
            )
            if row is None:
                return None
            return TaskStatusProjection(
                execution=ExecutionState(row["execution_state"]),
                approval=ApprovalState(row["approval_state"]),
                verification=VerificationState(row["verification_state"]),
                acceptance=AcceptanceState(row["acceptance_state"]),
            )

    def events(
        self, task_id: str, *, limit: int = 100, before_recorded_at: float | None = None
    ) -> tuple[TaskEvent, ...]:
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("limit must be an integer in [1, 1000]")
        sql = "SELECT * FROM orchestration_events WHERE task_id=?"
        params: list[Any] = [task_id]
        if before_recorded_at is not None:
            sql += " AND recorded_at < ?"
            params.append(before_recorded_at)
        sql += " ORDER BY seq LIMIT ?"
        params.append(limit)
        with translated():
            rows = self._store.holder()._read_all(sql, tuple(params))
            return tuple(_event_from_row(row) for row in rows)


register_repository("orchestration", SQLiteOrchestrationTaskRepository)
