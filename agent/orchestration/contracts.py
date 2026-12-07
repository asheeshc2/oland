"""Versioned, side-effect-free contracts for cross-channel task orchestration."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Mapping


CONTRACT_VERSION = 1
_MAX_TEXT = 4_000
_MAX_ITEMS = 64
_MAX_METADATA_ITEMS = 24
_MAX_METADATA_VALUE = 512
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SENSITIVE_METADATA_KEYS = {
    "authorization",
    "api_key",
    "apikey",
    "credential",
    "password",
    "prompt",
    "secret",
    "token",
    "content",
    "transcript",
    "raw_output",
}


class NativeOwnerType(StrEnum):
    ORCHESTRATOR = "orchestrator"
    TURN = "turn"
    ADMISSION = "admission"
    DELEGATION = "delegation"
    WORKER_EXECUTION = "worker_execution"
    API_RUN = "api_run"


class RiskClass(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class PrivacyClass(StrEnum):
    PUBLIC = "public"
    INTERNAL = "internal"
    CONFIDENTIAL = "confidential"
    RESTRICTED = "restricted"


class ExecutionState(StrEnum):
    CREATED = "created"
    PLANNED = "planned"
    READY = "ready"
    DISPATCHED = "dispatched"
    RUNNING = "running"
    EXECUTION_SUCCEEDED = "execution_succeeded"
    BLOCKED = "blocked"
    FAILED = "failed"
    CANCEL_REQUESTED = "cancel_requested"
    CANCELLED = "cancelled"
    OUTCOME_UNKNOWN = "outcome_unknown"
    REJECTED = "rejected"


class ApprovalState(StrEnum):
    NOT_REQUIRED = "not_required"
    PENDING = "pending"
    APPROVED = "approved"
    DENIED = "denied"
    EXPIRED = "expired"


class VerificationState(StrEnum):
    NOT_STARTED = "not_started"
    PENDING = "pending"
    PARTIAL = "partial"
    PASSED = "passed"
    FAILED = "failed"
    UNAVAILABLE = "unavailable"


class AcceptanceState(StrEnum):
    NOT_READY = "not_ready"
    PENDING = "pending"
    ACCEPTED = "accepted"
    REJECTED = "rejected"


class EventType(StrEnum):
    TASK_CREATED = "task_created"
    NATIVE_REF_ATTACHED = "native_ref_attached"
    EXECUTION_STATE_CHANGED = "execution_state_changed"
    APPROVAL_STATE_CHANGED = "approval_state_changed"
    VERIFICATION_STATE_CHANGED = "verification_state_changed"
    ACCEPTANCE_STATE_CHANGED = "acceptance_state_changed"
    RECOVERY_REQUIRED = "recovery_required"


class DependencyCondition(StrEnum):
    EXECUTION_SUCCEEDED = "execution_succeeded"
    VERIFIED = "verified"
    ACCEPTED = "accepted"


class DependencyPolicy(StrEnum):
    REQUIRED = "required"
    OPTIONAL = "optional"


class IdempotencyDecision(StrEnum):
    CREATE = "create"
    REPLAY = "replay"
    CONFLICT = "conflict"


@dataclass(frozen=True, slots=True)
class TaskContract:
    """Immutable task intent. Native IDs are stored separately as NativeTaskRef values."""

    task_id: str
    principal_id: str
    idempotency_scope: str
    idempotency_key: str
    objective: str
    payload_fingerprint: str
    created_at: float
    included_scope: tuple[str, ...] = ()
    exclusions: tuple[str, ...] = ()
    project_ref: str | None = None
    session_ref: str | None = None
    parent_task_id: str | None = None
    privacy_class: PrivacyClass = PrivacyClass.INTERNAL
    risk_class: RiskClass = RiskClass.MEDIUM
    required_capabilities: tuple[str, ...] = ()
    acceptance_criteria: tuple[str, ...] = ()
    requires_approval: bool | None = None
    contract_version: int = CONTRACT_VERSION

    def __post_init__(self) -> None:
        _required_text("task_id", self.task_id, 128)
        _required_text("principal_id", self.principal_id, 256)
        _required_text("idempotency_scope", self.idempotency_scope, 256)
        _required_text("idempotency_key", self.idempotency_key, 256)
        _required_text("objective", self.objective, _MAX_TEXT)
        if not isinstance(self.privacy_class, PrivacyClass) or not isinstance(
            self.risk_class, RiskClass
        ):
            raise ValueError(
                "privacy_class and risk_class must use their declared enums"
            )
        if not math.isfinite(self.created_at) or self.created_at <= 0:
            raise ValueError("created_at must be a finite positive Unix timestamp")
        if not _SHA256_RE.fullmatch(self.payload_fingerprint):
            raise ValueError(
                "payload_fingerprint must be a lowercase SHA-256 hex digest"
            )
        if (
            self.requires_approval is not None
            and type(self.requires_approval) is not bool
        ):
            raise ValueError("requires_approval must be a boolean or null (unknown)")
        if self.contract_version != CONTRACT_VERSION:
            raise ValueError(
                f"unsupported task contract version: {self.contract_version}"
            )
        if self.parent_task_id is not None:
            _required_text("parent_task_id", self.parent_task_id, 128)
            if self.parent_task_id == self.task_id:
                raise ValueError("a task cannot be its own parent")
        for name in ("project_ref", "session_ref"):
            value = getattr(self, name)
            if value is not None:
                _required_text(name, value, 512)
        for name in (
            "included_scope",
            "exclusions",
            "required_capabilities",
            "acceptance_criteria",
        ):
            _validate_text_items(name, getattr(self, name))


class WorkerProfileState(StrEnum):
    ENABLED = "enabled"
    DISABLED = "disabled"


@dataclass(frozen=True, slots=True)
class WorkerProfile:
    profile_id: str
    capabilities: tuple[str, ...]
    max_risk: RiskClass
    max_privacy: PrivacyClass
    max_concurrency: int = 1
    per_principal_concurrency: int = 1
    per_project_concurrency: int = 1
    state: WorkerProfileState = WorkerProfileState.ENABLED
    endpoint_trust: str = "local"

    def __post_init__(self) -> None:
        _required_text("profile_id", self.profile_id, 128)
        _validate_text_items("capabilities", self.capabilities)
        if not isinstance(self.max_risk, RiskClass) or not isinstance(
            self.max_privacy, PrivacyClass
        ):
            raise ValueError("worker risk and privacy ceilings must use declared enums")
        if not isinstance(self.state, WorkerProfileState):
            raise ValueError("state must be a WorkerProfileState")
        if self.endpoint_trust not in {"local", "trusted", "untrusted"}:
            raise ValueError("invalid endpoint trust classification")
        for name in (
            "max_concurrency",
            "per_principal_concurrency",
            "per_project_concurrency",
        ):
            value = getattr(self, name)
            if type(value) is not int or value < 1 or value > 1024:
                raise ValueError(f"{name} must be an integer in [1, 1024]")


@dataclass(frozen=True, slots=True)
class WorkerProfileVersion:
    profile_id: str
    version: int
    profile: WorkerProfile
    fingerprint: str
    created_at: float

    def __post_init__(self) -> None:
        _required_text("profile_id", self.profile_id, 128)
        if (
            not isinstance(self.profile, WorkerProfile)
            or self.profile.profile_id != self.profile_id
        ):
            raise ValueError("profile must match profile_id")
        if type(self.version) is not int or self.version < 1:
            raise ValueError("version must be a positive integer")
        if not _SHA256_RE.fullmatch(self.fingerprint):
            raise ValueError("fingerprint must be a SHA-256 digest")
        if not math.isfinite(self.created_at) or self.created_at <= 0:
            raise ValueError("created_at must be a positive Unix timestamp")


@dataclass(frozen=True, slots=True)
class PolicyDecision:
    decision_id: str
    task_id: str
    worker_profile_id: str
    allowed: bool
    reason_codes: tuple[str, ...]
    decided_at: float
    profile_version: int = 1
    policy_version: int = 1
    policy_fingerprint: str = "legacy"
    scheduler_epoch: str | None = None
    approval_ref: str | None = None
    fairness_lane: str | None = None
    fairness_turn: int | None = None
    quota_snapshot: tuple[tuple[str, int], ...] = ()

    def __post_init__(self) -> None:
        for name in ("decision_id", "task_id", "worker_profile_id"):
            _required_text(name, getattr(self, name), 256)
        _validate_text_items("reason_codes", self.reason_codes)
        if (
            type(self.allowed) is not bool
            or not math.isfinite(self.decided_at)
            or self.decided_at <= 0
        ):
            raise ValueError("invalid policy decision")
        if type(self.profile_version) is not int or self.profile_version < 1:
            raise ValueError("profile_version must be a positive integer")
        if type(self.policy_version) is not int or self.policy_version < 1:
            raise ValueError("policy_version must be a positive integer")
        if self.policy_fingerprint != "legacy" and not _SHA256_RE.fullmatch(
            self.policy_fingerprint
        ):
            raise ValueError("policy_fingerprint must be a SHA-256 digest")
        if self.scheduler_epoch is not None:
            _required_text("scheduler_epoch", self.scheduler_epoch, 256)
        if self.approval_ref is not None:
            _required_text("approval_ref", self.approval_ref, 256)
        if self.fairness_lane is not None:
            _required_text("fairness_lane", self.fairness_lane, 256)
        if self.fairness_turn is not None and (
            type(self.fairness_turn) is not int or self.fairness_turn < 1
        ):
            raise ValueError("fairness_turn must be a positive integer")
        if not isinstance(self.quota_snapshot, tuple):
            raise ValueError("quota_snapshot must be an immutable tuple")
        for item in self.quota_snapshot:
            if (
                not isinstance(item, tuple)
                or len(item) != 2
                or not isinstance(item[0], str)
                or type(item[1]) is not int
                or item[1] < 0
            ):
                raise ValueError(
                    "quota_snapshot entries must be (name, non-negative integer) pairs"
                )


@dataclass(frozen=True, slots=True)
class ApprovalGrant:
    approval_ref: str
    task_id: str
    task_fingerprint: str
    principal_id: str
    project_ref: str | None
    risk_class: RiskClass
    privacy_class: PrivacyClass
    scope_fingerprint: str
    approver_id: str
    authority: str
    approved_at: float
    expires_at: float

    def __post_init__(self) -> None:
        for name, value, limit in (
            ("approval_ref", self.approval_ref, 256),
            ("task_id", self.task_id, 128),
            ("principal_id", self.principal_id, 256),
            ("approver_id", self.approver_id, 256),
            ("authority", self.authority, 256),
        ):
            _required_text(name, value, limit)
        if not _SHA256_RE.fullmatch(self.task_fingerprint):
            raise ValueError("task_fingerprint must be a SHA-256 digest")
        if not _SHA256_RE.fullmatch(self.scope_fingerprint):
            raise ValueError("scope_fingerprint must be a SHA-256 digest")
        if self.project_ref is not None:
            _required_text("project_ref", self.project_ref, 512)
        if not isinstance(self.risk_class, RiskClass) or not isinstance(
            self.privacy_class, PrivacyClass
        ):
            raise ValueError("risk_class and privacy_class must use declared enums")
        if (
            not math.isfinite(self.approved_at)
            or not math.isfinite(self.expires_at)
            or self.approved_at <= 0
            or self.expires_at <= self.approved_at
        ):
            raise ValueError("approval grant timestamps are invalid")


class QueuePriority(StrEnum):
    CRITICAL = "critical"
    HIGH = "high"
    NORMAL = "normal"
    LOW = "low"


@dataclass(frozen=True, slots=True)
class DispatchIntent:
    """Immutable, durable binding between one scheduler claim and one Gateway request."""

    claim_id: str
    task_id: str
    scheduler_epoch: str
    dispatch_request_id: str
    payload_fingerprint: str
    created_at: float

    def __post_init__(self) -> None:
        for name in ("claim_id", "task_id", "scheduler_epoch", "dispatch_request_id"):
            _required_text(name, getattr(self, name), 256)
        if not _SHA256_RE.fullmatch(self.payload_fingerprint):
            raise ValueError("payload_fingerprint must be a SHA-256 digest")
        if not math.isfinite(self.created_at) or self.created_at <= 0:
            raise ValueError("created_at must be a positive Unix timestamp")


@dataclass(frozen=True, slots=True)
class SchedulerClaim:
    claim_id: str
    task_id: str
    scheduler_epoch: str
    worker_profile_id: str
    claimed_at: float
    lease_expires_at: float
    attempt_number: int
    idempotency_token: str
    state: str = "active"
    profile_version: int = 1

    def __post_init__(self) -> None:
        for name in (
            "claim_id",
            "task_id",
            "scheduler_epoch",
            "worker_profile_id",
            "idempotency_token",
        ):
            _required_text(name, getattr(self, name), 256)
        if (
            self.lease_expires_at <= self.claimed_at
            or not math.isfinite(self.claimed_at)
            or not math.isfinite(self.lease_expires_at)
        ):
            raise ValueError("claim lease must have finite increasing timestamps")
        if type(self.attempt_number) is not int or self.attempt_number < 1:
            raise ValueError("attempt_number must be a positive integer")
        if type(self.profile_version) is not int or self.profile_version < 1:
            raise ValueError("profile_version must be a positive integer")
        if self.state not in {
            "active",
            "expired",
            "released",
            "settled",
            "reconciliation_required",
        }:
            raise ValueError("invalid scheduler claim state")


@dataclass(frozen=True, slots=True)
class TaskDependency:
    """Explicit dependency edge; parent_task_id remains lineage only."""

    task_id: str
    depends_on_task_id: str
    condition: DependencyCondition = DependencyCondition.EXECUTION_SUCCEEDED
    policy: DependencyPolicy = DependencyPolicy.REQUIRED
    created_by: str = "orchestrator"
    created_at: float = 1.0
    override_ref: str | None = None

    def __post_init__(self) -> None:
        _required_text("task_id", self.task_id, 128)
        _required_text("depends_on_task_id", self.depends_on_task_id, 128)
        _required_text("created_by", self.created_by, 256)
        if self.task_id == self.depends_on_task_id:
            raise ValueError("a task cannot depend on itself")
        if not isinstance(self.condition, DependencyCondition):
            raise ValueError("condition must be a DependencyCondition")
        if not isinstance(self.policy, DependencyPolicy):
            raise ValueError("policy must be a DependencyPolicy")
        if not math.isfinite(self.created_at) or self.created_at <= 0:
            raise ValueError("created_at must be a finite positive Unix timestamp")
        if self.override_ref is not None:
            _required_text("override_ref", self.override_ref, 512)


@dataclass(frozen=True, slots=True)
class NativeTaskRef:
    """Correlation pointer to an existing native owner; never replaces its identifier."""

    owner_type: NativeOwnerType
    native_id: str
    role: str
    observed_at: float
    parent_native_id: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.owner_type, NativeOwnerType):
            raise ValueError("owner_type must be a NativeOwnerType")
        _required_text("native_id", self.native_id, 256)
        _required_text("role", self.role, 64)
        if not math.isfinite(self.observed_at) or self.observed_at <= 0:
            raise ValueError("observed_at must be a finite positive Unix timestamp")
        if self.parent_native_id is not None:
            _required_text("parent_native_id", self.parent_native_id, 256)


@dataclass(frozen=True, slots=True)
class TaskEvent:
    """Bounded, metadata-only normalized event; never carries prompts or raw outputs."""

    event_id: str
    task_id: str
    event_type: EventType
    source_owner: NativeOwnerType
    occurred_at: float
    recorded_at: float
    native_ref: NativeTaskRef | None = None
    metadata: Mapping[str, str | int | float | bool | None] = field(
        default_factory=dict
    )

    def __post_init__(self) -> None:
        _required_text("event_id", self.event_id, 128)
        _required_text("task_id", self.task_id, 128)
        if not isinstance(self.event_type, EventType) or not isinstance(
            self.source_owner, NativeOwnerType
        ):
            raise ValueError(
                "event_type and source_owner must use their declared enums"
            )
        if not math.isfinite(self.occurred_at) or not math.isfinite(self.recorded_at):
            raise ValueError("event timestamps must be finite")
        if self.occurred_at <= 0 or self.recorded_at <= 0:
            raise ValueError("event timestamps must be positive Unix timestamps")
        if not isinstance(self.metadata, Mapping):
            raise ValueError("metadata must be a mapping")
        if len(self.metadata) > _MAX_METADATA_ITEMS:
            raise ValueError("event metadata exceeds the item limit")
        for key, value in self.metadata.items():
            _required_text("metadata key", key, 64)
            normalized = key.lower().replace("-", "_")
            if normalized in _SENSITIVE_METADATA_KEYS or any(
                marker in normalized
                for marker in ("password", "secret", "token", "prompt", "transcript")
            ):
                raise ValueError(f"sensitive metadata key is not permitted: {key}")
            if value is not None and not isinstance(value, (str, int, float, bool)):
                raise ValueError("event metadata values must be scalar")
            if isinstance(value, float) and not math.isfinite(value):
                raise ValueError("event metadata numbers must be finite")
            if isinstance(value, str) and len(value) > _MAX_METADATA_VALUE:
                raise ValueError("event metadata string exceeds the value limit")
        object.__setattr__(self, "metadata", MappingProxyType(dict(self.metadata)))


@dataclass(frozen=True, slots=True)
class EvidenceRef:
    """Pointer and digest for bounded evidence; evidence bytes live outside the task ledger."""

    evidence_id: str
    task_id: str
    kind: str
    uri: str
    sha256: str
    size_bytes: int
    privacy_class: PrivacyClass
    created_at: float
    retention_class: str

    def __post_init__(self) -> None:
        for name, value, limit in (
            ("evidence_id", self.evidence_id, 128),
            ("task_id", self.task_id, 128),
            ("kind", self.kind, 64),
            ("uri", self.uri, 1_024),
            ("retention_class", self.retention_class, 64),
        ):
            _required_text(name, value, limit)
        if not isinstance(self.privacy_class, PrivacyClass):
            raise ValueError("privacy_class must be a PrivacyClass")
        if not _SHA256_RE.fullmatch(self.sha256):
            raise ValueError("sha256 must be a lowercase SHA-256 hex digest")
        if self.size_bytes < 0:
            raise ValueError("size_bytes cannot be negative")
        if not math.isfinite(self.created_at) or self.created_at <= 0:
            raise ValueError("created_at must be a finite positive Unix timestamp")


@dataclass(frozen=True, slots=True)
class TaskStatusProjection:
    """Independent lifecycle axes; aggregate status is derived, never stored as authority."""

    execution: ExecutionState = ExecutionState.CREATED
    approval: ApprovalState = ApprovalState.NOT_REQUIRED
    verification: VerificationState = VerificationState.NOT_STARTED
    acceptance: AcceptanceState = AcceptanceState.NOT_READY

    def __post_init__(self) -> None:
        if not isinstance(self.execution, ExecutionState):
            raise ValueError("execution must be an ExecutionState")
        if not isinstance(self.approval, ApprovalState):
            raise ValueError("approval must be an ApprovalState")
        if not isinstance(self.verification, VerificationState):
            raise ValueError("verification must be a VerificationState")
        if not isinstance(self.acceptance, AcceptanceState):
            raise ValueError("acceptance must be an AcceptanceState")


def compute_intent_fingerprint(
    *,
    principal_id: str,
    objective: str,
    included_scope: tuple[str, ...] = (),
    exclusions: tuple[str, ...] = (),
    project_ref: str | None = None,
    session_ref: str | None = None,
    parent_task_id: str | None = None,
    privacy_class: PrivacyClass = PrivacyClass.INTERNAL,
    risk_class: RiskClass = RiskClass.MEDIUM,
    required_capabilities: tuple[str, ...] = (),
    acceptance_criteria: tuple[str, ...] = (),
    requires_approval: bool | None = None,
    contract_version: int = CONTRACT_VERSION,
) -> str:
    """Return a deterministic digest of intent, excluding generated IDs and timestamps."""
    _required_text("principal_id", principal_id, 256)
    _required_text("objective", objective, _MAX_TEXT)
    for name, value, limit in (
        ("project_ref", project_ref, 512),
        ("session_ref", session_ref, 512),
        ("parent_task_id", parent_task_id, 128),
    ):
        if value is not None:
            _required_text(name, value, limit)
    if not isinstance(privacy_class, PrivacyClass) or not isinstance(
        risk_class, RiskClass
    ):
        raise ValueError("privacy_class and risk_class must use their declared enums")
    if requires_approval is not None and type(requires_approval) is not bool:
        raise ValueError("requires_approval must be a boolean or null (unknown)")
    if contract_version != CONTRACT_VERSION:
        raise ValueError(f"unsupported task contract version: {contract_version}")
    for name, values in (
        ("included_scope", included_scope),
        ("exclusions", exclusions),
        ("required_capabilities", required_capabilities),
        ("acceptance_criteria", acceptance_criteria),
    ):
        _validate_text_items(name, values)
    payload = {
        "acceptance_criteria": list(acceptance_criteria),
        "contract_version": contract_version,
        "exclusions": list(exclusions),
        "included_scope": list(included_scope),
        "objective": objective,
        "parent_task_id": parent_task_id,
        "principal_id": principal_id,
        "privacy_class": privacy_class.value,
        "project_ref": project_ref,
        "required_capabilities": list(required_capabilities),
        "requires_approval": requires_approval,
        "risk_class": risk_class.value,
        "session_ref": session_ref,
    }
    canonical = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def decide_idempotency(
    existing_fingerprint: str | None, requested_fingerprint: str
) -> IdempotencyDecision:
    """Pure decision for a key already scoped by the caller."""
    if not _SHA256_RE.fullmatch(requested_fingerprint):
        raise ValueError("requested_fingerprint must be a lowercase SHA-256 hex digest")
    if existing_fingerprint is None:
        return IdempotencyDecision.CREATE
    if not _SHA256_RE.fullmatch(existing_fingerprint):
        raise ValueError("existing_fingerprint must be a lowercase SHA-256 hex digest")
    if existing_fingerprint == requested_fingerprint:
        return IdempotencyDecision.REPLAY
    return IdempotencyDecision.CONFLICT


def derive_user_status(projection: TaskStatusProjection) -> str:
    """Derive a conservative display status without conflating delivery and acceptance."""
    if (
        projection.execution == ExecutionState.REJECTED
        or projection.approval == ApprovalState.DENIED
    ):
        return "rejected"
    if projection.execution == ExecutionState.FAILED:
        return "failed"
    if projection.execution == ExecutionState.OUTCOME_UNKNOWN:
        return "outcome_unknown"
    if projection.execution == ExecutionState.CANCELLED:
        return "cancelled"
    if projection.approval == ApprovalState.EXPIRED:
        return "approval_expired"
    if projection.approval == ApprovalState.PENDING:
        return "awaiting_approval"
    if projection.execution == ExecutionState.BLOCKED:
        return "blocked"
    if projection.execution in (
        ExecutionState.DISPATCHED,
        ExecutionState.RUNNING,
        ExecutionState.CANCEL_REQUESTED,
    ):
        return "in_progress"
    if projection.execution != ExecutionState.EXECUTION_SUCCEEDED:
        return (
            "not_started"
            if projection.execution == ExecutionState.CREATED
            else "in_progress"
        )
    if projection.verification == VerificationState.FAILED:
        return "verification_failed"
    if projection.verification != VerificationState.PASSED:
        return "awaiting_verification"
    if projection.acceptance == AcceptanceState.REJECTED:
        return "acceptance_rejected"
    if projection.acceptance == AcceptanceState.ACCEPTED:
        return "accepted"
    return "awaiting_acceptance"


def _required_text(name: str, value: str, limit: int) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    if len(value) > limit:
        raise ValueError(f"{name} exceeds {limit} characters")


def _validate_text_items(name: str, values: tuple[str, ...]) -> None:
    if not isinstance(values, tuple):
        raise ValueError(f"{name} must be an immutable tuple")
    if len(values) > _MAX_ITEMS:
        raise ValueError(f"{name} exceeds {_MAX_ITEMS} items")
    for value in values:
        _required_text(name, value, _MAX_TEXT)
