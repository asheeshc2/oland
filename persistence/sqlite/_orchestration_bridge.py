"""Best-effort correlation bridge from Hermes' authoritative admission/worker ledgers."""

from __future__ import annotations

import hashlib
import json
import logging
import time
import uuid

from agent.orchestration.contracts import (
    EventType,
    ExecutionState,
    NativeOwnerType,
    NativeTaskRef,
    PrivacyClass,
    RiskClass,
    TaskContract,
    TaskEvent,
    compute_intent_fingerprint,
)

logger = logging.getLogger("hermes_state")
_EVENT_NAMESPACE = uuid.UUID("d9f8f77d-5c6c-4c9c-9a10-4cfe91f20101")


def _task_identity(admission) -> tuple[str, str]:
    return "admission-" + admission.admission_id, admission.admission_id


def _payload_fingerprint(admission) -> str:
    # Hash the canonical envelope in memory; never copy prompt text, attachments or credentials
    # into the orchestration ledger.
    envelope = {
        "principal_id": admission.principal_id,
        "session_id": admission.target_session_id,
        "intent": admission.intent,
        "payload": admission.payload,
    }
    encoded = json.dumps(
        envelope,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def ensure_admission_task(repository, admission):
    """Create/replay the task identity for one durable admission and attach its native reference."""
    task_id, idempotency_key = _task_identity(admission)
    existing = repository.get_task(task_id)
    if existing is not None:
        repository.attach_native_ref(
            existing.task_id,
            NativeTaskRef(
                NativeOwnerType.ADMISSION,
                admission.admission_id,
                "primary",
                existing.created_at,
            ),
            ref_id="admission-ref-" + admission.admission_id,
        )
        return existing
    intent = dict(
        principal_id=admission.principal_id,
        objective="Process a Hermes session input",
        included_scope=("hermes_runtime", "session_admission"),
        exclusions=("raw_prompt_content", "attachments", "credentials"),
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.MEDIUM,
        required_capabilities=("hermes_session_runtime",),
        acceptance_criteria=("native admission outcome is durably correlated",),
    )
    task = TaskContract(
        task_id=task_id,
        principal_id=admission.principal_id,
        idempotency_scope="hermes-admission",
        idempotency_key=idempotency_key,
        objective=intent["objective"],
        payload_fingerprint=_payload_fingerprint(admission),
        created_at=time.time(),
        included_scope=intent["included_scope"],
        exclusions=intent["exclusions"],
        privacy_class=intent["privacy_class"],
        risk_class=intent["risk_class"],
        required_capabilities=intent["required_capabilities"],
        acceptance_criteria=intent["acceptance_criteria"],
        requires_approval=False,
    )
    persisted, _created = repository.create_task(task)
    repository.attach_native_ref(
        persisted.task_id,
        NativeTaskRef(
            NativeOwnerType.ADMISSION,
            admission.admission_id,
            "primary",
            persisted.created_at,
        ),
        ref_id="admission-ref-" + admission.admission_id,
    )
    return persisted


def _event_id(admission_id: str, kind: EventType, discriminator: str) -> str:
    return uuid.uuid5(
        _EVENT_NAMESPACE, f"{admission_id}:{kind.value}:{discriminator}"
    ).hex


def append_admission_event(
    repository,
    admission,
    *,
    event_type: EventType,
    state: str | None = None,
    discriminator: str = "primary",
    metadata: dict | None = None,
) -> bool:
    """Append one deterministic, metadata-only event. Existing exact event ids are left untouched."""
    task = ensure_admission_task(repository, admission)
    event_id = _event_id(admission.admission_id, event_type, discriminator)
    if any(
        item.event_id == event_id
        for item in repository.events(task.task_id, limit=1000)
    ):
        return False
    details = dict(metadata or {})
    if state is not None:
        details["state"] = state
    now = time.time()
    return repository.add_event(
        TaskEvent(
            event_id=event_id,
            task_id=task.task_id,
            event_type=event_type,
            source_owner=NativeOwnerType.ORCHESTRATOR,
            occurred_at=now,
            recorded_at=now,
            metadata=details,
        )
    )


def observe_claim(repository, admission):
    """Correlate the FIFO claim and reflect that execution has started."""
    task = ensure_admission_task(repository, admission)
    generation = admission.generation
    if generation is not None:
        repository.attach_native_ref(
            task.task_id,
            NativeTaskRef(
                NativeOwnerType.TURN,
                f"{admission.target_session_id}:{generation}",
                "session_execution",
                time.time(),
            ),
            ref_id=f"turn-ref-{admission.admission_id}-{generation}",
        )
    return append_admission_event(
        repository,
        admission,
        event_type=EventType.EXECUTION_STATE_CHANGED,
        state=ExecutionState.RUNNING.value,
        discriminator=f"claim:{generation}",
        metadata={"admission_id": admission.admission_id, "generation": generation},
    )


def observe_terminal(repository, admission, *, outcome: str):
    states = {
        "completed": ExecutionState.EXECUTION_SUCCEEDED,
        "failed": ExecutionState.FAILED,
        "interrupted": ExecutionState.CANCELLED,
        "rejected": ExecutionState.REJECTED,
        "cancelled": ExecutionState.CANCELLED,
    }
    state = states.get(outcome)
    if state is None:
        return False
    appended = append_admission_event(
        repository,
        admission,
        event_type=EventType.EXECUTION_STATE_CHANGED,
        state=state.value,
        discriminator=f"terminal:{admission.generation}:{outcome}",
        metadata={
            "admission_id": admission.admission_id,
            "generation": admission.generation,
            "outcome": outcome,
        },
    )
    # M2-D claims remain active until the native Gateway admission reaches a
    # terminal outcome. The dispatch_target ref is the durable correlation edge.
    claim = repository.claim_for_native_admission(admission.admission_id)
    if claim is not None:
        repository.settle_claim(
            claim.claim_id, claim.scheduler_epoch, outcome, at=time.time()
        )
    return appended


def observe_worker_reservation(repository, admission, scope):
    """Attach the already-authorized native worker identity; never stores its secret or process details."""
    task = ensure_admission_task(repository, admission)
    execution_id = str(scope["execution_id"])
    generation = scope["generation"]
    return repository.attach_native_ref(
        task.task_id,
        NativeTaskRef(
            NativeOwnerType.WORKER_EXECUTION,
            execution_id,
            "managed_worker",
            time.time(),
            parent_native_id=admission.admission_id,
        ),
        ref_id=f"worker-ref-{admission.admission_id}-{generation}",
    )


def best_effort(operation: str, callback, *args, **kwargs):
    """Correlation is an observer: it must never break the authoritative Hermes admission/worker path."""
    try:
        return callback(*args, **kwargs)
    except Exception:
        logger.exception("Module 1 runtime correlation failed during %s", operation)
        return None


def observe_recovery(repository, admission, *, reason: str):
    """Ensure recovered unknown admissions are visible and explicitly marked for operator resolution."""
    ensure_admission_task(repository, admission)
    append_admission_event(
        repository,
        admission,
        event_type=EventType.RECOVERY_REQUIRED,
        discriminator=f"recovery:{admission.owner_epoch}:{admission.generation}",
        metadata={
            "admission_id": admission.admission_id,
            "generation": admission.generation,
            "reason": reason,
        },
    )
    return append_admission_event(
        repository,
        admission,
        event_type=EventType.EXECUTION_STATE_CHANGED,
        state=ExecutionState.OUTCOME_UNKNOWN.value,
        discriminator=f"recovery-state:{admission.owner_epoch}:{admission.generation}",
        metadata={
            "admission_id": admission.admission_id,
            "generation": admission.generation,
            "outcome": "unknown",
        },
    )


def observe_claim_returned(repository, admission):
    """A pre-execution claim was returned to the FIFO; it is ready, not running."""
    return append_admission_event(
        repository,
        admission,
        event_type=EventType.EXECUTION_STATE_CHANGED,
        state=ExecutionState.READY.value,
        discriminator=f"claim-returned:{admission.generation}",
        metadata={
            "admission_id": admission.admission_id,
            "generation": admission.generation,
        },
    )


def observe_steer(repository, admission, *, reverted: bool = False):
    """A queued steer is handed to a running native turn, or requeued if delivery did not happen."""
    state = ExecutionState.READY if reverted else ExecutionState.DISPATCHED
    action = "reverted" if reverted else "dispatched"
    return append_admission_event(
        repository,
        admission,
        event_type=EventType.EXECUTION_STATE_CHANGED,
        state=state.value,
        discriminator=f"steer:{admission.generation}:{action}",
        metadata={
            "admission_id": admission.admission_id,
            "generation": admission.generation,
            "steer_state": action,
        },
    )


def observe_steer_terminal(repository, admission, *, outcome: str):
    state = {
        "steered": ExecutionState.EXECUTION_SUCCEEDED,
        "interrupted": ExecutionState.CANCELLED,
    }.get(outcome)
    if state is None:
        return False
    return append_admission_event(
        repository,
        admission,
        event_type=EventType.EXECUTION_STATE_CHANGED,
        state=state.value,
        discriminator=f"steer-terminal:{admission.generation}:{outcome}",
        metadata={
            "admission_id": admission.admission_id,
            "generation": admission.generation,
            "outcome": outcome,
        },
    )
