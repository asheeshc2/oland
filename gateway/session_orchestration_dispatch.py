"""Profile-scoped scheduler-to-Gateway dispatch wiring.

The scheduler owns claiming and lease epochs. This adapter accepts only an already
claimed claim and routes it through the profile's existing SessionAuthority.
Constructing the dispatcher never starts a scheduler, claims work, or dispatches.
"""

from __future__ import annotations

import time
from typing import Any

from agent.orchestration.gateway_dispatch import (
    GatewayManagedWorkerAdapter,
    GatewayWorkerBinding,
    NativeAdmissionInputResolver,
    DispatchGate,
)
from gateway.session_authorities import authority_for_profile_id
from gateway.session_persistence import authority_persistence


class GatewayOrchestrationScheduler:
    """Dispatch one scheduler-owned claim through one exact Gateway profile."""

    def __init__(
        self,
        authority: Any,
        *,
        worker_profile_id: str,
        enabled: bool = False,
        input_resolver=None,
        lookup=None,
        dispatch_enabled: bool = False,
    ) -> None:
        if enabled is not True:
            raise PermissionError("Gateway orchestration dispatch is not enabled")
        if authority is None or getattr(authority, "retired", False):
            raise PermissionError("Gateway authority is unavailable")
        runner = getattr(authority, "runner", None)
        if (
            runner is None
            or authority_for_profile_id(runner, authority.profile_id) is not authority
        ):
            raise PermissionError("Gateway authority is not the served profile")
        store = authority_persistence(authority)
        if store is None or getattr(store, "read_only", True):
            raise PermissionError("Gateway profile store is not writable")
        repository = getattr(store, "orchestration", None)
        if repository is None:
            raise PermissionError("profile orchestration repository is unavailable")
        if not isinstance(worker_profile_id, str) or not worker_profile_id.strip():
            raise ValueError("worker_profile_id is required")

        self.authority = authority
        self.repository = repository
        self.worker_profile_id = worker_profile_id
        if type(dispatch_enabled) is not bool:
            raise ValueError("dispatch_enabled must be a boolean")
        self.dispatch_gate = DispatchGate(enabled=dispatch_enabled)
        self.adapter = GatewayManagedWorkerAdapter(
            repository=repository,
            authority=authority,
            binding=GatewayWorkerBinding(
                orchestration_profile_id=worker_profile_id,
                gateway_profile_id=authority.profile_id,
                adapter="gateway_managed_worker",
                enabled=True,
            ),
            input_resolver=input_resolver
            or NativeAdmissionInputResolver(repository, authority),
            lookup=lookup,
            dispatch_gate=self.dispatch_gate,
        )

    async def disable_dispatch(self) -> None:
        """Emergency-stop dispatch and fence all not-yet-submitted claims."""
        await self.dispatch_gate.disable()

    async def enable_dispatch(self) -> None:
        """Re-enable only if the process was explicitly enabled at startup."""
        await self.dispatch_gate.enable()

    async def dispatch_claim(
        self, *, claim_id: str, scheduler_epoch: str, at: float | None = None
    ):
        """Deliver an existing scheduler claim; never claims or replays work itself."""
        return await self.adapter.dispatch_claim(
            claim_id=claim_id,
            scheduler_epoch=scheduler_epoch,
            at=time.time() if at is None else at,
        )

    async def dispatch_next(
        self,
        *,
        scheduler_epoch: str,
        lease_seconds: float = 60.0,
        at: float | None = None,
    ):
        """Claim and dispatch one eligible task with exactly one native input source.

        A failure before the durable dispatch intent is released with proof that no
        Gateway request was attempted. After an intent exists, the claim is fenced
        for reconciliation and is never automatically replayed.
        """
        await self.dispatch_gate.ensure_enabled()
        now = time.time() if at is None else at
        claim = self.repository.claim_next(
            self.worker_profile_id,
            scheduler_epoch,
            lease_seconds=lease_seconds,
            at=now,
            require_native_input_source=True,
        )
        if claim is None:
            return None
        try:
            return await self.dispatch_claim(
                claim_id=claim.claim_id,
                scheduler_epoch=scheduler_epoch,
                at=now,
            )
        except Exception:
            current = self.repository.get_claim(claim.claim_id)
            if current is not None and current.state == "active":
                intent = self.repository.get_dispatch_intent(claim.claim_id)
                if intent is None:
                    self.repository.release_claim_before_dispatch(
                        claim.claim_id,
                        scheduler_epoch,
                        proven_not_started=True,
                        at=now,
                    )
                else:
                    self.repository.require_claim_reconciliation(
                        claim.claim_id,
                        scheduler_epoch,
                        "gateway_dispatch_exception",
                        at=now,
                    )
            raise
