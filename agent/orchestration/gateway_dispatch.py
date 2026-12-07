"""Trusted, one-claim Gateway dispatch for M2-D Phase 2B.

This module is an in-process coordinator only.  It reuses an already authenticated
``AuthorityConnection`` and the existing ``SessionAuthority`` admission path; it
never creates an actor, session, worker, or scheduler claim.
"""

from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Literal, Protocol

from gateway.session_authority import admission_row
from gateway.session_contract import SessionRef, Submission
from persistence.authority.vocabulary import admission_fingerprint
from persistence.core.errors import AuthorityRefusal

from .contracts import (
    NativeOwnerType,
    NativeTaskRef,
    SchedulerClaim,
    TaskContract,
    WorkerProfileState,
)


class ReconciliationRequired(RuntimeError):
    """The native request outcome is not known and must not be replayed."""


class DispatchConflict(RuntimeError):
    """The stable request identity was reused with a different canonical payload."""


class DispatchDisabled(PermissionError):
    """The M2-D emergency dispatch gate is closed."""


class WorkerProfileDisabled(PermissionError):
    """The latest immutable worker-profile version is disabled."""


class DispatchGate:
    """Serialize the final submit boundary with emergency disable operations."""

    def __init__(self, *, enabled: bool) -> None:
        if type(enabled) is not bool:
            raise ValueError("dispatch gate enabled state must be a boolean")
        self._startup_enabled = enabled
        self._enabled = enabled
        self._lock = asyncio.Lock()

    async def ensure_enabled(self) -> None:
        async with self._lock:
            if not self._enabled:
                raise DispatchDisabled("M2-D dispatch emergency stop is active")

    async def submit(self, submitter):
        """Hold the gate through Gateway submit so disable fences later submissions."""
        async with self._lock:
            if not self._enabled:
                raise DispatchDisabled("M2-D dispatch emergency stop is active")
            return await submitter()

    async def disable(self) -> None:
        """Close immediately, then wait for any already-entered submit to settle."""
        self._enabled = False
        async with self._lock:
            pass

    async def enable(self) -> None:
        """Re-open only when the process was explicitly enabled at startup."""
        async with self._lock:
            if not self._startup_enabled:
                raise DispatchDisabled(
                    "M2-D dispatch was not enabled by HERMES_M2D_DISPATCH_ENABLED at startup"
                )
            self._enabled = True


@dataclass(frozen=True, slots=True)
class ResolvedExecutionInput:
    """Transient execution input proved by a trusted source; never persisted here."""

    principal_id: str
    profile_id: str
    session_id: str
    source_ref: str
    text: str
    payload_fingerprint: str


# The name is intentionally explicit: callers resolve from an existing native
# admission/session reference, not from TaskContract.objective.
ExistingAdmissionInput = ResolvedExecutionInput


@dataclass(frozen=True, slots=True)
class GatewayWorkerBinding:
    orchestration_profile_id: str
    gateway_profile_id: str
    adapter: Literal["gateway_managed_worker"]
    enabled: bool = True

    def __post_init__(self) -> None:
        if self.adapter != "gateway_managed_worker":
            raise ValueError("unsupported Gateway adapter")
        if not self.orchestration_profile_id or not self.gateway_profile_id:
            raise ValueError("Gateway binding profile IDs are required")


@dataclass(frozen=True, slots=True)
class GatewayAdmissionReceipt:
    admission_id: str
    gateway_profile_id: str
    session_id: str
    sequence: int
    status: Literal["queued", "started", "unknown", "terminal"]
    outcome: str | None
    authority_epoch: int
    execution_generation: int | None
    payload_fingerprint: str


@dataclass(frozen=True, slots=True)
class DispatchReceipt:
    claim_id: str
    task_id: str
    dispatch_request_id: str
    admission: GatewayAdmissionReceipt
    disposition: Literal["accepted", "already_accepted"]


class ExecutionInputResolver(Protocol):
    async def resolve(
        self, *, task: TaskContract, claim: SchedulerClaim
    ) -> ResolvedExecutionInput: ...


class NativeAdmissionInputResolver:
    """Resolve transient text only from one explicitly linked native admission.

    The orchestration task stores only the native reference and payload digest.
    The admission ledger remains the sole source of the actual text. Ambiguous
    references, non-queue admissions, mismatched principal/session, extra payload
    fields, and digest mismatches all fail closed.
    """

    def __init__(self, repository, authority, *, admission_lookup=None):
        self.repository = repository
        self.authority = authority
        self.admission_lookup = admission_lookup

    async def resolve(
        self, *, task: TaskContract, claim: SchedulerClaim
    ) -> ResolvedExecutionInput:
        del claim  # The adapter validates the live claim independently.
        refs = self.repository.native_refs(task.task_id)
        sources = [
            item
            for item in refs
            if item.owner_type is NativeOwnerType.ADMISSION
            and item.role == "input_source"
        ]
        if len(sources) != 1:
            raise PermissionError(
                "exactly one native admission input_source is required"
            )
        source = sources[0]
        if self.admission_lookup is None:
            from gateway.session_persistence import authority_persistence

            record = authority_persistence(self.authority).admissions.get(
                admission_id=source.native_id
            )
        else:
            record = self.admission_lookup(source.native_id)
        if record is None:
            raise PermissionError("native admission input source is unavailable")
        if (
            record.principal_id != task.principal_id
            or record.target_session_id != task.session_ref
            or str(record.intent) != "queue"
        ):
            raise PermissionError("native admission input binding refused")
        payload = dict(record.payload)
        text = payload.get("text")
        if set(payload) != {"text"} or not isinstance(text, str) or not text.strip():
            raise PermissionError(
                "native admission input payload is not a supported text input"
            )
        fingerprint = admission_fingerprint(
            canonical_target=task.session_ref, payload=payload
        )
        if fingerprint != task.payload_fingerprint:
            raise PermissionError("native admission input fingerprint mismatch")
        return ResolvedExecutionInput(
            principal_id=record.principal_id,
            profile_id=self.authority.profile_id,
            session_id=record.target_session_id,
            source_ref="admission:" + record.admission_id,
            text=text,
            payload_fingerprint=fingerprint,
        )


class _DispatchTransport:
    """No-viewer transport for one in-process, one-shot Gateway admission."""

    async def send_json(self, _payload):
        return None


class TrustedPrincipalResolver:
    """Mint and redeem a fresh owner-scoped, submit-only grant for one dispatch.

    The existing TicketStore remains the trust root: only the current host owner
    may dispatch, grants are one-time, profile-bound, 30-second, and restart-wait
    is refused. The grant has exactly ``session:submit``; exact session access is
    then checked by the existing SessionAuthority.authorize boundary.
    """

    def resolve(
        self, authority: Any, *, principal_id: str, profile_id: str, session_id: str
    ):
        from gateway.drain_control import restart_wait_open
        from gateway.owner_identity import host_owner_subject, same_owner
        from gateway.runtime_bootstrap import TicketStore
        from gateway.session_authorities import authority_for_profile_id
        from gateway.session_controls import AuthorityConnection

        runner = getattr(authority, "runner", None)
        ticket_store = getattr(runner, "session_ticket_store", None)
        if (
            authority is None
            or runner is None
            or not isinstance(ticket_store, TicketStore)
            or getattr(authority, "retired", False)
        ):
            raise PermissionError("trusted Gateway runtime unavailable")
        if getattr(runner, "_draining", False) or restart_wait_open(runner):
            raise AuthorityRefusal("runtime_draining")
        if authority.profile_id != profile_id:
            raise PermissionError("Gateway profile binding refused")
        if authority_for_profile_id(runner, profile_id) is not authority:
            raise PermissionError("Gateway authority is not the served profile")
        owner_subject = host_owner_subject()
        if not same_owner(principal_id, owner_subject):
            raise PermissionError("original principal is not the host owner")
        if ticket_store.instance_id != authority.instance_id:
            raise PermissionError("Gateway instance binding refused")

        ticket = ticket_store.mint(
            profile_id=profile_id,
            subject=owner_subject,
            purpose="orchestration-dispatch",
            scope="profile",
            refuse_restart_wait=True,
        )
        grant = ticket_store.redeem(
            ticket, profile_id=profile_id, purpose="orchestration-dispatch"
        )
        if (
            grant.get("subject") != owner_subject
            or grant.get("instance_id") != authority.instance_id
            or grant.get("profile_id") != profile_id
            or grant.get("scope") != "profile"
            or grant.get("capabilities") != frozenset({"session:submit"})
        ):
            raise PermissionError("fresh Gateway grant binding refused")
        identity = {
            "user_id": grant["subject"],
            "provider": "local",
            "profile_id": grant["profile_id"],
            "instance_id": grant["instance_id"],
            "capabilities": grant["capabilities"],
            "native_bootstrap": True,
            "profile_scope": grant.get("scope", "profile"),
        }
        connection = AuthorityConnection(authority, _DispatchTransport(), identity)
        actor = connection.actor
        ref = SessionRef(profile_id, session_id)
        try:
            authority.authorize(actor, ref, "session:submit")
        except BaseException:
            from gateway.session_local_migration import unbind_native_transport

            unbind_native_transport(authority, actor)
            authority.events.pop(actor.transport_id, None)
            raise
        return authority, actor, ref, connection

    async def release(self, connection) -> None:
        await connection.close()


LookupResult = GatewayAdmissionReceipt | Literal["not_found_final", "unknown"]
Lookup = Callable[..., Awaitable[LookupResult] | LookupResult]


class GatewayManagedWorkerAdapter:
    """One-shot coordinator over a Gateway's existing authorized admission path."""

    def __init__(
        self,
        *,
        repository,
        authority,
        binding: GatewayWorkerBinding,
        input_resolver: ExecutionInputResolver,
        lookup: Lookup | None = None,
        principal_resolver: TrustedPrincipalResolver | None = None,
        dispatch_gate: DispatchGate | None = None,
    ):
        self.repository = repository
        self.authority = authority
        self.binding = binding
        self.input_resolver = input_resolver
        self.lookup = lookup
        self.principal_resolver = principal_resolver or TrustedPrincipalResolver()
        self.dispatch_gate = dispatch_gate or DispatchGate(enabled=True)

    async def dispatch_claim(
        self, *, claim_id: str, scheduler_epoch: str, at: float
    ) -> DispatchReceipt:
        await self.dispatch_gate.ensure_enabled()
        claim = self.repository.get_claim(claim_id)
        if claim is None:
            raise ValueError("scheduler claim not found")
        if (
            claim.scheduler_epoch != scheduler_epoch
            or claim.state != "active"
            or claim.lease_expires_at <= at
        ):
            raise ValueError("claim is not owned by the live scheduler lease")
        task = self.repository.get_task(claim.task_id)
        if task is None or not task.session_ref:
            raise ValueError("dispatch requires an existing session reference")
        if (
            not self.binding.enabled
            or self.binding.orchestration_profile_id != claim.worker_profile_id
        ):
            raise PermissionError("Gateway worker binding refused")
        if (
            self.repository.get_worker_profile_version(
                claim.worker_profile_id, claim.profile_version
            )
            is None
        ):
            raise PermissionError("worker profile version unavailable")

        resolved = await self.input_resolver.resolve(task=task, claim=claim)
        self._validate_input(task, resolved)
        authority, actor, ref, connection = self.principal_resolver.resolve(
            self.authority,
            principal_id=task.principal_id,
            profile_id=resolved.profile_id,
            session_id=resolved.session_id,
        )
        try:
            return await self._dispatch_authorized(
                claim=claim,
                task=task,
                resolved=resolved,
                authority=authority,
                actor=actor,
                ref=ref,
                claim_id=claim_id,
                scheduler_epoch=scheduler_epoch,
                at=at,
            )
        finally:
            await self.principal_resolver.release(connection)

    async def _dispatch_authorized(
        self,
        *,
        claim,
        task,
        resolved,
        authority,
        actor,
        ref,
        claim_id,
        scheduler_epoch,
        at,
    ) -> DispatchReceipt:
        if resolved.profile_id != self.binding.gateway_profile_id:
            raise PermissionError("Gateway profile binding refused")

        request_id = "m2d-" + claim.idempotency_token
        # Persist the deterministic identity before any Gateway lookup or submit.
        # An inconclusive lookup must leave enough durable information to reconcile
        # without guessing or creating a second request.
        self.repository.record_dispatch_intent(
            claim_id, scheduler_epoch, request_id, at=at
        )
        existing = await self._lookup(authority, task, resolved, request_id)
        if existing == "unknown":
            self._reconcile(claim, scheduler_epoch, "gateway_lookup_unknown", at=at)
            raise ReconciliationRequired("Gateway lookup is inconclusive")
        if existing != "not_found_final":
            self._check_receipt(existing, resolved)
            self._attach_native_ref(task, existing, claim, authority, at)
            return self._receipt(claim, request_id, existing, "already_accepted")

        async def submit_if_current_profile_enabled():
            # This read is deliberately inside the serialized submit gate: if an earlier
            # submit is still settling, profile disablement is observed after that wait.
            if not self._latest_worker_profile_enabled(claim.worker_profile_id):
                raise WorkerProfileDisabled(
                    "worker profile is disabled at the current version"
                )
            return await authority.submit(
                actor,
                Submission(request_id, ref, {"text": resolved.text}, "queue"),
            )

        try:
            native = await self.dispatch_gate.submit(submit_if_current_profile_enabled)
            receipt = self._from_native(native, resolved, authority)
        except WorkerProfileDisabled as exc:
            self._reconcile(
                claim, scheduler_epoch, "worker_profile_disabled_before_submit", at=at
            )
            raise ReconciliationRequired(
                "worker profile is disabled at the current version; dispatch requires reconciliation"
            ) from exc
        except DispatchDisabled as exc:
            self._reconcile(
                claim, scheduler_epoch, "m2d_dispatch_disabled_before_submit", at=at
            )
            raise ReconciliationRequired(
                "M2-D dispatch was emergency-disabled before Gateway submit"
            ) from exc
        except DispatchConflict:
            raise
        except AuthorityRefusal:
            raise
        except Exception as exc:
            recovered = await self._lookup(authority, task, resolved, request_id)
            if recovered not in ("not_found_final", "unknown"):
                self._check_receipt(recovered, resolved)
                self._attach_native_ref(task, recovered, claim, authority, at)
                return self._receipt(claim, request_id, recovered, "already_accepted")
            self._reconcile(claim, scheduler_epoch, "gateway_submit_unknown", at=at)
            raise ReconciliationRequired("Gateway submit outcome is unknown") from exc

        self._attach_native_ref(task, receipt, claim, authority, at)
        return self._receipt(claim, request_id, receipt, "accepted")

    def _latest_worker_profile_enabled(self, profile_id: str) -> bool:
        versions = self.repository.worker_profile_versions(profile_id)
        return bool(
            versions and versions[-1].profile.state is WorkerProfileState.ENABLED
        )

    async def _lookup(self, authority, task, resolved, request_id):
        if self.lookup is not None:
            result = self.lookup(
                principal_id=task.principal_id,
                profile_id=resolved.profile_id,
                session_id=resolved.session_id,
                request_id=request_id,
                payload_fingerprint=resolved.payload_fingerprint,
            )
            return await result if inspect.isawaitable(result) else result
        try:
            from gateway.session_persistence import authority_persistence

            row = authority_persistence(authority).admissions.find(
                principal_id=task.principal_id,
                session_id=resolved.session_id,
                request_id=request_id,
            )
        except Exception:
            return "unknown"
        if row is None:
            return "not_found_final"
        payload = admission_row(row)
        digest = admission_fingerprint(
            canonical_target=resolved.session_id, payload=payload["payload"]
        )
        return GatewayAdmissionReceipt(
            payload["admission_id"],
            resolved.profile_id,
            payload["target_session_id"],
            payload["seq"],
            payload["status"],
            payload["outcome"],
            payload["owner_epoch"] or authority.epoch,
            payload["generation"],
            digest,
        )

    @staticmethod
    def _validate_input(task, resolved) -> None:
        if not isinstance(resolved, ResolvedExecutionInput):
            raise ValueError("input resolver returned an invalid execution input")
        if (
            resolved.principal_id != task.principal_id
            or resolved.session_id != task.session_ref
            or not resolved.profile_id
            or not resolved.source_ref
            or not resolved.text
            or resolved.payload_fingerprint != task.payload_fingerprint
        ):
            raise PermissionError("trusted execution input binding refused")

    @staticmethod
    def _check_receipt(receipt, resolved) -> None:
        if (
            receipt.gateway_profile_id != resolved.profile_id
            or receipt.session_id != resolved.session_id
            or receipt.payload_fingerprint != resolved.payload_fingerprint
        ):
            raise DispatchConflict("request identity has a different payload or target")

    @staticmethod
    def _from_native(native: Any, resolved: ResolvedExecutionInput, authority: Any):
        if isinstance(native, GatewayAdmissionReceipt):
            if native.payload_fingerprint != resolved.payload_fingerprint:
                raise DispatchConflict("request identity has a different payload")
            return native
        if isinstance(native, dict):
            return GatewayAdmissionReceipt(
                native["admission_id"],
                resolved.profile_id,
                native["target_session_id"],
                native["seq"],
                native["status"],
                native.get("outcome"),
                native["owner_epoch"] or authority.epoch,
                native.get("generation"),
                resolved.payload_fingerprint,
            )
        return GatewayAdmissionReceipt(
            native.admission_id,
            native.ref.profile_id,
            native.ref.session_id,
            native.sequence,
            native.status,
            native.outcome,
            native.authority_epoch,
            native.execution_generation,
            resolved.payload_fingerprint,
        )

    def _attach_native_ref(self, task, receipt, claim, authority, at):
        self.repository.attach_native_ref(
            task.task_id,
            NativeTaskRef(
                NativeOwnerType.ADMISSION,
                receipt.admission_id,
                "dispatch_target",
                at,
                parent_native_id=claim.claim_id,
            ),
            ref_id="m2d-admission-" + receipt.admission_id,
        )
        # Close the fast-completion race: the terminal observer may have run before
        # this correlation ref was committed. Re-read the authoritative admission.
        from gateway.session_persistence import authority_persistence

        record = authority_persistence(authority).admissions.get(
            admission_id=receipt.admission_id
        )
        outcome = (
            getattr(record, "outcome", None) if record is not None else receipt.outcome
        )
        status = (
            getattr(record, "status", None) if record is not None else receipt.status
        )
        if status == "terminal" and outcome in {
            "completed",
            "failed",
            "interrupted",
            "cancelled",
            "rejected",
        }:
            self.repository.settle_claim(
                claim.claim_id, claim.scheduler_epoch, outcome, at=max(at, time.time())
            )

    @staticmethod
    def _receipt(claim, request_id, admission, disposition):
        return DispatchReceipt(
            claim.claim_id, claim.task_id, request_id, admission, disposition
        )

    def _reconcile(self, claim, scheduler_epoch, reason, *, at):
        self.repository.require_claim_reconciliation(
            claim.claim_id, scheduler_epoch, reason, at=at
        )
