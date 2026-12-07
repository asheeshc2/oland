"""Backend-neutral persistence contract for cross-channel task correlation."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, runtime_checkable

from agent.orchestration.contracts import (
    DispatchIntent,
    PolicyDecision,
    QueuePriority,
    WorkerProfile,
    WorkerProfileVersion,
)

if TYPE_CHECKING:
    from agent.orchestration.contracts import (
        EvidenceRef,
        TaskDependency,
        SchedulerClaim,
        NativeTaskRef,
        TaskContract,
        TaskEvent,
        TaskStatusProjection,
    )


@runtime_checkable
class OrchestrationTaskRepository(Protocol):
    """The profile-local task correlation ledger; native execution owners remain authoritative."""

    def create_task(self, task: TaskContract) -> tuple[TaskContract, bool]:
        """Create a task and its TASK_CREATED event atomically; exact idempotent retries replay (False)."""
        ...

    def get_task(self, task_id: str) -> TaskContract | None:
        """Read immutable task intent, or None when absent."""
        ...

    def get_worker_profile_version(
        self, profile_id: str, version: int
    ) -> WorkerProfileVersion | None:
        """Read one exact immutable worker-profile version pinned by a scheduler claim."""
        ...

    def register_worker_profile(self, profile: WorkerProfile) -> bool:
        """Register/update a declared worker profile; capabilities are never inferred from model names."""
        ...

    def evaluate_worker(self, task_id: str, worker_profile_id: str) -> PolicyDecision:
        """Evaluate capability, risk/privacy ceilings and concurrency quotas without dispatching."""
        ...

    def policy_decisions(self, task_id: str) -> tuple[PolicyDecision, ...]: ...

    def enqueue(
        self,
        task_id: str,
        *,
        priority: QueuePriority = QueuePriority.NORMAL,
        deadline: float | None = None,
        enqueued_at: float,
    ) -> bool:
        """Place a task on the durable queue; this does not execute or dispatch it."""
        ...

    def claim_next(
        self,
        worker_profile_id: str,
        scheduler_epoch: str,
        *,
        lease_seconds: float,
        at: float,
        require_native_input_source: bool = False,
    ) -> SchedulerClaim | None:
        """Atomically claim the highest-ranked eligible task for one scheduler epoch.

        When require_native_input_source is true, only tasks with exactly one
        admission/input_source reference are claimable by the Gateway dispatcher.
        """
        ...

    def get_claim(self, claim_id: str) -> SchedulerClaim | None: ...

    def record_dispatch_intent(
        self,
        claim_id: str,
        scheduler_epoch: str,
        dispatch_request_id: str,
        *,
        at: float,
    ) -> DispatchIntent:
        """Durably bind an active claim to its sole deterministic Gateway request identity."""
        ...

    def get_dispatch_intent(self, claim_id: str) -> DispatchIntent | None:
        """Read the immutable dispatch intent, if this claim has one."""
        ...

    def claim_for_native_admission(self, admission_id: str) -> SchedulerClaim | None:
        """Find the scheduler claim whose Gateway dispatch created this admission."""
        ...

    def settle_claim(
        self, claim_id: str, scheduler_epoch: str, native_outcome: str, *, at: float
    ) -> bool:
        """Settle a claim only after its caller has authoritative native terminal evidence."""
        ...

    def require_claim_reconciliation(
        self, claim_id: str, scheduler_epoch: str, reason_code: str, *, at: float
    ) -> bool:
        """Fence an ambiguous claim from redispatch pending native-owner reconciliation."""
        ...

    def renew_claim(
        self, claim_id: str, scheduler_epoch: str, *, lease_seconds: float, at: float
    ) -> bool: ...

    def release_claim_before_dispatch(
        self,
        claim_id: str,
        scheduler_epoch: str,
        *,
        proven_not_started: bool,
        at: float,
    ) -> bool:
        """Release only with explicit proof the native execution owner never started."""
        ...

    def reconcile_expired_claims(self, *, at: float) -> tuple[SchedulerClaim, ...]:
        """Mark expired claims for native-owner reconciliation; never requeue them automatically."""
        ...

    def add_dependency(self, dependency: TaskDependency) -> bool:
        """Add an immutable, cycle-checked dependency edge; exact repeats are no-ops."""
        ...

    def dependencies(self, task_id: str) -> tuple[TaskDependency, ...]:
        """Return dependencies declared by this task in creation order."""
        ...

    def dependants(self, task_id: str) -> tuple[TaskDependency, ...]:
        """Return tasks that explicitly depend on this task."""
        ...

    def dependency_graph(self, task_id: str) -> tuple[TaskDependency, ...]:
        """Return all dependency edges in the connected ancestor/descendant graph."""
        ...

    def attach_native_ref(
        self, task_id: str, ref: NativeTaskRef, *, ref_id: str
    ) -> bool:
        """Attach a native-owner correlation reference; exact retries are no-ops."""
        ...

    def add_event(self, event: TaskEvent) -> bool:
        """Append one metadata-only event; exact event-id retries are no-ops."""
        ...

    def add_evidence_ref(self, evidence: EvidenceRef) -> bool:
        """Store an evidence pointer/digest only; evidence bytes remain outside state.db."""
        ...

    def native_refs(self, task_id: str) -> tuple[NativeTaskRef, ...]:
        """Read the task's correlated native-owner references in observation order."""
        ...

    def evidence_refs(self, task_id: str) -> tuple[EvidenceRef, ...]:
        """Read evidence pointers and digests without loading evidence bytes."""
        ...

    def status_projection(self, task_id: str) -> TaskStatusProjection | None:
        """Read the four independent lifecycle axes; aggregate user status is derived by the contract."""
        ...

    def events(
        self,
        task_id: str,
        *,
        limit: int = 100,
        before_recorded_at: float | None = None,
    ) -> tuple[TaskEvent, ...]:
        """Read the append-only task event stream in recorded order."""
        ...
