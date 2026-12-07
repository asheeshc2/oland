"""Explicit, profile-scoped M2-E cancellation service; no background loop."""

from __future__ import annotations

import time

from agent.orchestration.cancellation import (
    CancellationCoordinator,
    GatewayCancellationPort,
)


class GatewayOrchestrationCancellation:
    """Expose one-shot cancellation and read-only reconciliation for one profile."""

    def __init__(self, authority, repository):
        self.authority = authority
        self.repository = repository
        self.coordinator = CancellationCoordinator(
            repository=repository,
            native_port=GatewayCancellationPort(authority),
        )

    async def request_cancel(
        self, task_id: str, *, request_id: str, at: float | None = None
    ):
        return await self.coordinator.request_cancel(
            task_id, request_id=request_id, at=time.time() if at is None else at
        )

    async def reconcile_cancel(
        self, task_id: str, *, request_id: str, at: float | None = None
    ):
        """Read native status only; never reissues an interrupt."""
        return await self.coordinator.reconcile_cancel(
            task_id, request_id=request_id, at=time.time() if at is None else at
        )
