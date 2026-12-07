"""Evidence-gated native cancellation handshake for Module 2-E.

The orchestration ledger records intent and observations only. Gateway admission
and turn state remain authoritative; a request or interrupt is never proof of
terminal cancellation.
"""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, Protocol

from gateway.session_contract import SessionRef
from persistence.core.errors import AuthorityRefusal

from .contracts import (
    EventType,
    ExecutionState,
    NativeOwnerType,
    NativeTaskRef,
    TaskEvent,
)


class CancellationState(StrEnum):
    CONFIRMED = "confirmed"
    PENDING = "pending"
    ALREADY_TERMINAL = "already_terminal"
    RECONCILIATION_REQUIRED = "reconciliation_required"
    REFUSED = "refused"


@dataclass(frozen=True, slots=True)
class NativeCancellationSnapshot:
    status: str
    outcome: str | None
    execution_generation: int | None

    def __post_init__(self):
        if self.status not in {"queued", "started", "terminal", "unknown"}:
            raise ValueError("native cancellation status is invalid")
        if self.outcome is not None and (
            not isinstance(self.outcome, str)
            or not self.outcome
            or len(self.outcome) > 64
        ):
            raise ValueError("native cancellation outcome must be bounded text or null")
        if self.status == "terminal" and self.outcome is None:
            raise ValueError("terminal native status requires an outcome")
        if self.status != "terminal" and self.outcome is not None:
            raise ValueError("non-terminal native status cannot carry an outcome")
        if self.execution_generation is not None and (
            type(self.execution_generation) is not int or self.execution_generation < 1
        ):
            raise ValueError("execution_generation must be a positive integer or null")


@dataclass(frozen=True, slots=True)
class CancellationResult:
    task_id: str
    request_id: str
    state: CancellationState
    execution_state: ExecutionState
    reason_code: str


class NativeCancellationPort(Protocol):
    async def request_cancel(
        self, *, task, admission_id: str
    ) -> NativeCancellationSnapshot: ...
    async def inspect(
        self, *, task, admission_id: str
    ) -> NativeCancellationSnapshot: ...


class _CancellationTransport:
    """No-viewer transport for one narrowly scoped native control operation."""

    async def send_json(self, _payload):
        return None


class GatewayCancellationPort:
    """Use existing SessionAuthority cancellation, interrupt and receipt boundaries."""

    def __init__(self, authority: Any):
        self.authority = authority

    def _authorized_connection(self, task):
        from gateway.drain_control import restart_wait_open
        from gateway.owner_identity import host_owner_subject, same_owner
        from gateway.runtime_bootstrap import TicketStore
        from gateway.session_authorities import authority_for_profile_id
        from gateway.session_controls import AuthorityConnection

        authority = self.authority
        runner = getattr(authority, "runner", None)
        tickets = getattr(runner, "session_ticket_store", None)
        profile_id = getattr(authority, "profile_id", None)
        if authority is None or runner is None or not isinstance(tickets, TicketStore):
            raise PermissionError("trusted Gateway runtime unavailable")
        if getattr(authority, "retired", False) or getattr(runner, "_draining", False):
            raise AuthorityRefusal("runtime_draining")
        if restart_wait_open(runner):
            raise AuthorityRefusal("runtime_draining")
        if authority_for_profile_id(runner, profile_id) is not authority:
            raise PermissionError("Gateway authority is not the served profile")
        owner = host_owner_subject()
        if not same_owner(task.principal_id, owner):
            raise PermissionError("task principal is not the host owner")
        if tickets.instance_id != authority.instance_id:
            raise PermissionError("Gateway instance binding refused")
        ticket = tickets.mint(
            profile_id=profile_id,
            subject=owner,
            purpose="orchestration-cancel",
            scope="profile",
            refuse_restart_wait=True,
        )
        grant = tickets.redeem(
            ticket, profile_id=profile_id, purpose="orchestration-cancel"
        )
        if (
            grant.get("subject") != owner
            or grant.get("instance_id") != authority.instance_id
            or grant.get("profile_id") != profile_id
            or grant.get("scope") != "profile"
            or grant.get("capabilities")
            != frozenset({"session:submit", "session:control"})
        ):
            raise PermissionError("fresh Gateway cancellation grant refused")
        identity = {
            "user_id": grant["subject"],
            "provider": "local",
            "profile_id": grant["profile_id"],
            "instance_id": grant["instance_id"],
            "capabilities": grant["capabilities"],
            "native_bootstrap": True,
            "profile_scope": grant.get("scope", "profile"),
        }
        connection = AuthorityConnection(authority, _CancellationTransport(), identity)
        actor = connection.actor
        ref = SessionRef(profile_id, task.session_ref)
        try:
            authority.authorize(actor, ref, "session:control")
        except BaseException:
            from gateway.session_local_migration import unbind_native_transport

            unbind_native_transport(authority, actor)
            authority.events.pop(actor.transport_id, None)
            raise
        return authority, actor, ref, connection

    async def inspect(self, *, task, admission_id: str) -> NativeCancellationSnapshot:
        authority, actor, ref, connection = self._authorized_connection(task)
        try:
            receipt = await authority.receipt(actor, ref, admission_id)
            return NativeCancellationSnapshot(
                receipt.status, receipt.outcome, receipt.execution_generation
            )
        finally:
            await connection.close()

    async def request_cancel(
        self, *, task, admission_id: str
    ) -> NativeCancellationSnapshot:
        authority, actor, ref, connection = self._authorized_connection(task)
        try:
            before = await authority.receipt(actor, ref, admission_id)
            if before.status == "queued":
                claimed = await authority.cancel_or_claimed(actor, ref, admission_id)
                if claimed is not None:
                    generation = claimed.get("generation")
                    if type(generation) is not int or generation < 1:
                        return NativeCancellationSnapshot("unknown", None, None)
                    await authority.interrupt(actor, ref, generation)
            elif before.status == "started":
                if before.execution_generation is None:
                    return NativeCancellationSnapshot("unknown", None, None)
                await authority.interrupt(actor, ref, before.execution_generation)
            after = await authority.receipt(actor, ref, admission_id)
            return NativeCancellationSnapshot(
                after.status, after.outcome, after.execution_generation
            )
        finally:
            await connection.close()


class CancellationCoordinator:
    """Persist cancellation intent, invoke native owner once, and project only its evidence."""

    _TERMINAL = {
        ExecutionState.EXECUTION_SUCCEEDED,
        ExecutionState.FAILED,
        ExecutionState.CANCELLED,
        ExecutionState.REJECTED,
    }

    def __init__(self, *, repository, native_port: NativeCancellationPort):
        self.repository = repository
        self.native_port = native_port

    async def request_cancel(
        self, task_id: str, *, request_id: str, at: float
    ) -> CancellationResult:
        if (
            not isinstance(request_id, str)
            or not request_id.strip()
            or len(request_id) > 128
        ):
            raise ValueError(
                "request_id must be non-empty text of at most 128 characters"
            )
        if not math.isfinite(at) or at <= 0:
            raise ValueError("at must be a finite positive Unix timestamp")
        task = self.repository.get_task(task_id)
        if task is None:
            raise ValueError("task not found")
        projection = self.repository.status_projection(task_id)
        if projection is None:
            raise ValueError("task status projection not found")
        if projection.execution in self._TERMINAL:
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.ALREADY_TERMINAL,
                projection.execution,
                "task_already_terminal",
            )

        refs = [
            item
            for item in self.repository.native_refs(task_id)
            if item.owner_type is NativeOwnerType.ADMISSION
            and item.role == "dispatch_target"
        ]
        if len(refs) != 1 or not task.session_ref:
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.REFUSED,
                projection.execution,
                "unique_dispatch_admission_required",
            )
        native_ref = refs[0]
        task_digest = hashlib.sha256(task_id.encode()).hexdigest()[:24]
        request_event_id = f"m2e-cancel-requested-{task_digest}"
        prior_events = self.repository.events(task_id, limit=1000)
        prior_request = next(
            (event for event in prior_events if event.event_id == request_event_id),
            None,
        )
        prior_refusal = next(
            (
                event
                for event in prior_events
                if event.event_id.startswith("m2e-cancel-refused-")
                and event.metadata.get("request_id") == request_id
            ),
            None,
        )
        if (
            prior_request is not None
            and prior_request.metadata.get("request_id") != request_id
        ):
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.REFUSED,
                projection.execution,
                "cancellation_already_bound_to_another_request",
            )
        if prior_refusal is not None:
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.REFUSED,
                projection.execution,
                str(
                    prior_refusal.metadata.get("reason_code") or "native_cancel_refused"
                ),
            )
        if prior_request is not None:
            # A durable intent may already have crossed the native boundary. Never
            # send a second interrupt for this task; inspect only.
            return await self.reconcile_cancel(task_id, request_id=request_id, at=at)
        if projection.execution is ExecutionState.CANCEL_REQUESTED:
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.PENDING,
                projection.execution,
                "cancellation_already_pending",
            )
        if projection.execution is ExecutionState.OUTCOME_UNKNOWN:
            prior_cancel = next(
                (
                    event
                    for event in prior_events
                    if event.event_id.startswith("m2e-cancel-requested-")
                ),
                None,
            )
            if prior_cancel is not None:
                return CancellationResult(
                    task_id,
                    request_id,
                    CancellationState.RECONCILIATION_REQUIRED,
                    projection.execution,
                    "existing_cancellation_requires_reconciliation",
                )
        try:
            created = self._append_state(
                task_id,
                request_id,
                "requested",
                ExecutionState.CANCEL_REQUESTED,
                NativeOwnerType.ORCHESTRATOR,
                at,
                native_ref=None,
            )
        except Exception:
            # Concurrent callers can race between the read and append. The
            # task-scoped event ID makes the first durable request authoritative.
            winner = next(
                (
                    event
                    for event in self.repository.events(task_id, limit=1000)
                    if event.event_id == request_event_id
                ),
                None,
            )
            if winner is not None and winner.metadata.get("request_id") != request_id:
                return CancellationResult(
                    task_id,
                    request_id,
                    CancellationState.REFUSED,
                    self.repository.status_projection(task_id).execution,
                    "cancellation_already_bound_to_another_request",
                )
            raise
        if not created:
            return await self.reconcile_cancel(task_id, request_id=request_id, at=at)
        try:
            snapshot = await self.native_port.request_cancel(
                task=task, admission_id=native_ref.native_id
            )
            if not isinstance(snapshot, NativeCancellationSnapshot):
                raise TypeError("native cancellation port returned an invalid snapshot")
        except (AuthorityRefusal, PermissionError) as exc:
            self._append_state(
                task_id,
                request_id,
                "refused-" + hashlib.sha256(self._reason(exc).encode()).hexdigest()[:8],
                projection.execution,
                NativeOwnerType.ORCHESTRATOR,
                at,
                native_ref=None,
                reason=self._reason(exc),
            )
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.REFUSED,
                projection.execution,
                self._reason(exc),
            )
        except Exception as exc:
            self._append_unknown(task_id, request_id, native_ref, at, self._reason(exc))
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.RECONCILIATION_REQUIRED,
                ExecutionState.OUTCOME_UNKNOWN,
                "native_cancel_outcome_unknown",
            )

        if snapshot.status == "terminal":
            terminal = {
                "cancelled": ExecutionState.CANCELLED,
                "interrupted": ExecutionState.CANCELLED,
                "completed": ExecutionState.EXECUTION_SUCCEEDED,
                "failed": ExecutionState.FAILED,
                "rejected": ExecutionState.REJECTED,
            }.get(snapshot.outcome)
            if terminal is None:
                self._append_unknown(
                    task_id, request_id, native_ref, at, "unrecognized_terminal_outcome"
                )
                return CancellationResult(
                    task_id,
                    request_id,
                    CancellationState.RECONCILIATION_REQUIRED,
                    ExecutionState.OUTCOME_UNKNOWN,
                    "unrecognized_terminal_outcome",
                )
            self._append_state(
                task_id,
                request_id,
                "terminal",
                terminal,
                NativeOwnerType.ADMISSION,
                at,
                native_ref=native_ref,
                outcome=snapshot.outcome,
            )
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.CONFIRMED
                if terminal is ExecutionState.CANCELLED
                else CancellationState.ALREADY_TERMINAL,
                terminal,
                "native_terminal_" + str(snapshot.outcome),
            )

        if snapshot.status == "started":
            self._append_state(
                task_id,
                request_id,
                "pending",
                ExecutionState.CANCEL_REQUESTED,
                NativeOwnerType.ADMISSION,
                at,
                native_ref=native_ref,
                reason="native_cancellation_pending",
            )
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.PENDING,
                ExecutionState.CANCEL_REQUESTED,
                "native_cancellation_pending",
            )

        reason = (
            "native_admission_still_queued_after_cancel_request"
            if snapshot.status == "queued"
            else "native_owner_status_unknown"
        )
        self._append_unknown(task_id, request_id, native_ref, at, reason)
        return CancellationResult(
            task_id,
            request_id,
            CancellationState.RECONCILIATION_REQUIRED,
            ExecutionState.OUTCOME_UNKNOWN,
            reason,
        )

    async def reconcile_cancel(
        self, task_id: str, *, request_id: str, at: float
    ) -> CancellationResult:
        """Inspect native state without issuing another cancellation signal."""
        if (
            not isinstance(request_id, str)
            or not request_id.strip()
            or len(request_id) > 128
        ):
            raise ValueError(
                "request_id must be non-empty text of at most 128 characters"
            )
        if not math.isfinite(at) or at <= 0:
            raise ValueError("at must be a finite positive Unix timestamp")
        task = self.repository.get_task(task_id)
        projection = self.repository.status_projection(task_id)
        if task is None or projection is None:
            raise ValueError("task or status projection not found")
        if projection.execution in self._TERMINAL:
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.ALREADY_TERMINAL,
                projection.execution,
                "task_already_terminal",
            )
        task_digest = hashlib.sha256(task_id.encode()).hexdigest()[:24]
        request_event_id = f"m2e-cancel-requested-{task_digest}"
        prior_request = next(
            (
                event
                for event in self.repository.events(task_id, limit=1000)
                if event.event_id == request_event_id
            ),
            None,
        )
        if (
            prior_request is None
            or prior_request.metadata.get("request_id") != request_id
        ):
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.REFUSED,
                projection.execution,
                "cancellation_request_not_found",
            )
        refs = [
            ref
            for ref in self.repository.native_refs(task_id)
            if ref.owner_type is NativeOwnerType.ADMISSION
            and ref.role == "dispatch_target"
        ]
        if len(refs) != 1 or not task.session_ref:
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.REFUSED,
                projection.execution,
                "unique_dispatch_admission_required",
            )
        native_ref = refs[0]
        prior_refusal = next(
            (
                event
                for event in self.repository.events(task_id, limit=1000)
                if event.event_id.startswith("m2e-cancel-refused-")
                and event.metadata.get("request_id") == request_id
            ),
            None,
        )
        if prior_refusal is not None:
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.REFUSED,
                projection.execution,
                str(
                    prior_refusal.metadata.get("reason_code") or "native_cancel_refused"
                ),
            )
        try:
            snapshot = await self.native_port.inspect(
                task=task, admission_id=native_ref.native_id
            )
            if not isinstance(snapshot, NativeCancellationSnapshot):
                raise TypeError("native cancellation port returned an invalid snapshot")
        except Exception as exc:
            self._append_unknown(task_id, request_id, native_ref, at, self._reason(exc))
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.RECONCILIATION_REQUIRED,
                ExecutionState.OUTCOME_UNKNOWN,
                "native_owner_status_unknown",
            )
        if snapshot.status == "terminal":
            terminal = {
                "cancelled": ExecutionState.CANCELLED,
                "interrupted": ExecutionState.CANCELLED,
                "completed": ExecutionState.EXECUTION_SUCCEEDED,
                "failed": ExecutionState.FAILED,
                "rejected": ExecutionState.REJECTED,
            }.get(snapshot.outcome)
            if terminal is None:
                self._append_unknown(
                    task_id, request_id, native_ref, at, "unrecognized_terminal_outcome"
                )
                return CancellationResult(
                    task_id,
                    request_id,
                    CancellationState.RECONCILIATION_REQUIRED,
                    ExecutionState.OUTCOME_UNKNOWN,
                    "unrecognized_terminal_outcome",
                )
            self._append_state(
                task_id,
                request_id,
                "terminal",
                terminal,
                NativeOwnerType.ADMISSION,
                at,
                native_ref=native_ref,
                outcome=snapshot.outcome,
            )
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.CONFIRMED
                if terminal is ExecutionState.CANCELLED
                else CancellationState.ALREADY_TERMINAL,
                terminal,
                "native_terminal_" + str(snapshot.outcome),
            )
        if snapshot.status == "started":
            self._append_state(
                task_id,
                request_id,
                "pending",
                ExecutionState.CANCEL_REQUESTED,
                NativeOwnerType.ADMISSION,
                at,
                native_ref=native_ref,
                reason="native_cancellation_pending",
            )
            return CancellationResult(
                task_id,
                request_id,
                CancellationState.PENDING,
                ExecutionState.CANCEL_REQUESTED,
                "native_cancellation_pending",
            )
        reason = (
            "native_admission_still_queued_after_cancel_request"
            if snapshot.status == "queued"
            else "native_owner_status_unknown"
        )
        self._append_unknown(task_id, request_id, native_ref, at, reason)
        return CancellationResult(
            task_id,
            request_id,
            CancellationState.RECONCILIATION_REQUIRED,
            ExecutionState.OUTCOME_UNKNOWN,
            reason,
        )

    def _append_state(
        self,
        task_id,
        request_id,
        suffix,
        state,
        source,
        at,
        *,
        native_ref,
        reason=None,
        outcome=None,
    ):
        digest_source = task_id if suffix == "requested" else task_id + ":" + request_id
        digest = hashlib.sha256(digest_source.encode()).hexdigest()[:24]
        metadata = {"state": state.value, "request_id": request_id}
        if reason:
            metadata["reason_code"] = reason[:96]
        if outcome:
            metadata["native_outcome"] = outcome[:64]
        event = TaskEvent(
            event_id=f"m2e-cancel-{suffix}-{digest}",
            task_id=task_id,
            event_type=EventType.EXECUTION_STATE_CHANGED,
            source_owner=source,
            occurred_at=at,
            recorded_at=at,
            native_ref=native_ref,
            metadata=metadata,
        )
        return self._add_event_once(event)

    def _append_unknown(self, task_id, request_id, native_ref, at, reason):
        self._append_state(
            task_id,
            request_id,
            "unknown-" + hashlib.sha256(reason.encode()).hexdigest()[:8],
            ExecutionState.OUTCOME_UNKNOWN,
            NativeOwnerType.ORCHESTRATOR,
            at,
            native_ref=native_ref,
            reason=reason,
        )
        digest = hashlib.sha256((task_id + ":" + request_id).encode()).hexdigest()[:24]
        self._add_event_once(
            TaskEvent(
                event_id=f"m2e-cancel-recovery-{digest}-{hashlib.sha256(reason.encode()).hexdigest()[:8]}",
                task_id=task_id,
                event_type=EventType.RECOVERY_REQUIRED,
                source_owner=NativeOwnerType.ORCHESTRATOR,
                occurred_at=at,
                recorded_at=at,
                native_ref=native_ref,
                metadata={"reason_code": reason[:96], "request_id": request_id},
            )
        )

    @staticmethod
    def _reason(exc):
        reason = getattr(exc, "reason", None)
        if isinstance(reason, str) and reason:
            return "".join(
                c if c.isalnum() or c in "_-" else "_" for c in reason.lower()
            )[:96]
        return type(exc).__name__.lower()[:96]

    def _add_event_once(self, event):
        for existing in self.repository.events(event.task_id, limit=1000):
            if existing.event_id != event.event_id:
                continue
            if (
                existing.event_type != event.event_type
                or existing.source_owner != event.source_owner
                or existing.native_ref != event.native_ref
                or dict(existing.metadata) != dict(event.metadata)
            ):
                raise ValueError(
                    "cancellation event identity conflicts with prior evidence"
                )
            return False
        try:
            return self.repository.add_event(event)
        except Exception:
            for existing in self.repository.events(event.task_id, limit=1000):
                if existing.event_id == event.event_id:
                    if (
                        existing.event_type == event.event_type
                        and existing.source_owner == event.source_owner
                        and existing.native_ref == event.native_ref
                        and dict(existing.metadata) == dict(event.metadata)
                    ):
                        return False
                    break
            raise
