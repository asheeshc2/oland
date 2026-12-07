"""Pure adapters from native lifecycle observations to orchestration state."""

from __future__ import annotations

import math
from dataclasses import dataclass

from .contracts import ExecutionState, NativeOwnerType


@dataclass(frozen=True, slots=True)
class NativeObservation:
    """A point-in-time native status. It does not mutate or query the native owner."""

    owner_type: NativeOwnerType
    native_status: str
    observed_at: float
    durable: bool = True

    def __post_init__(self) -> None:
        if not isinstance(self.owner_type, NativeOwnerType):
            raise ValueError("owner_type must be a NativeOwnerType")
        if not isinstance(self.native_status, str) or not self.native_status.strip():
            raise ValueError("native_status must be a non-empty string")
        if len(self.native_status) > 96:
            raise ValueError("native_status exceeds 96 characters")
        if not math.isfinite(self.observed_at) or self.observed_at <= 0:
            raise ValueError("observed_at must be a finite positive Unix timestamp")


_STATUS_MAP: dict[NativeOwnerType, dict[str, ExecutionState]] = {
    NativeOwnerType.TURN: {
        "created": ExecutionState.CREATED,
        "started": ExecutionState.RUNNING,
        "running": ExecutionState.RUNNING,
        "completed": ExecutionState.EXECUTION_SUCCEEDED,
        "succeeded": ExecutionState.EXECUTION_SUCCEEDED,
        "failed": ExecutionState.FAILED,
        "cancel_requested": ExecutionState.CANCEL_REQUESTED,
        "cancelled": ExecutionState.CANCELLED,
        "interrupted": ExecutionState.OUTCOME_UNKNOWN,
    },
    NativeOwnerType.ADMISSION: {
        "queued": ExecutionState.READY,
        "admitted": ExecutionState.READY,
        "claimed": ExecutionState.RUNNING,
        "processing": ExecutionState.RUNNING,
        "settled": ExecutionState.EXECUTION_SUCCEEDED,
        "completed": ExecutionState.EXECUTION_SUCCEEDED,
        "failed": ExecutionState.FAILED,
        "cancelled": ExecutionState.CANCELLED,
        "unknown": ExecutionState.OUTCOME_UNKNOWN,
        "outcome_unknown": ExecutionState.OUTCOME_UNKNOWN,
    },
    NativeOwnerType.DELEGATION: {
        "pending": ExecutionState.DISPATCHED,
        "running": ExecutionState.RUNNING,
        "completed": ExecutionState.EXECUTION_SUCCEEDED,
        "succeeded": ExecutionState.EXECUTION_SUCCEEDED,
        "failed": ExecutionState.FAILED,
        "cancelled": ExecutionState.CANCELLED,
        "unknown": ExecutionState.OUTCOME_UNKNOWN,
        "outcome_unknown": ExecutionState.OUTCOME_UNKNOWN,
    },
    NativeOwnerType.WORKER_EXECUTION: {
        "reserved": ExecutionState.DISPATCHED,
        "running": ExecutionState.RUNNING,
        "completed": ExecutionState.EXECUTION_SUCCEEDED,
        "succeeded": ExecutionState.EXECUTION_SUCCEEDED,
        "failed": ExecutionState.FAILED,
        "cancel_requested": ExecutionState.CANCEL_REQUESTED,
        "cancelled": ExecutionState.CANCELLED,
        "unknown": ExecutionState.OUTCOME_UNKNOWN,
        "outcome_unknown": ExecutionState.OUTCOME_UNKNOWN,
    },
    NativeOwnerType.API_RUN: {
        "queued": ExecutionState.READY,
        "running": ExecutionState.RUNNING,
        "completed": ExecutionState.EXECUTION_SUCCEEDED,
        "succeeded": ExecutionState.EXECUTION_SUCCEEDED,
        "failed": ExecutionState.FAILED,
        "cancel_requested": ExecutionState.CANCEL_REQUESTED,
        "cancelled": ExecutionState.CANCELLED,
        "unknown": ExecutionState.OUTCOME_UNKNOWN,
        "outcome_unknown": ExecutionState.OUTCOME_UNKNOWN,
    },
    NativeOwnerType.ORCHESTRATOR: {
        "created": ExecutionState.CREATED,
        "planned": ExecutionState.PLANNED,
        "ready": ExecutionState.READY,
        "blocked": ExecutionState.BLOCKED,
        "rejected": ExecutionState.REJECTED,
        "cancel_requested": ExecutionState.CANCEL_REQUESTED,
        "cancelled": ExecutionState.CANCELLED,
        "outcome_unknown": ExecutionState.OUTCOME_UNKNOWN,
    },
}


def project_execution_state(observation: NativeObservation) -> ExecutionState:
    """Map a known native status conservatively; unknown or non-durable success stays unknown."""
    status = observation.native_status.strip().lower()
    projected = _STATUS_MAP[observation.owner_type].get(status)
    if projected is None:
        return ExecutionState.OUTCOME_UNKNOWN
    if projected == ExecutionState.EXECUTION_SUCCEEDED and not observation.durable:
        return ExecutionState.OUTCOME_UNKNOWN
    return projected
