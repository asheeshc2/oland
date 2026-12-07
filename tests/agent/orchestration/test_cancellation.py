"""M2-E native cancellation handshake tests."""

from __future__ import annotations

import asyncio

from agent.orchestration.cancellation import (
    CancellationCoordinator,
    CancellationState,
    NativeCancellationSnapshot,
)
from agent.orchestration.contracts import (
    EventType,
    ExecutionState,
    NativeOwnerType,
    NativeTaskRef,
    TaskContract,
    TaskStatusProjection,
)

NOW = 1_800_000_100.0


def _task():
    return TaskContract(
        task_id="task-1",
        principal_id="owner-1",
        idempotency_scope="test",
        idempotency_key="key-1",
        objective="cancel test",
        payload_fingerprint="a" * 64,
        created_at=NOW,
        session_ref="session-1",
    )


class _Repository:
    def __init__(self, *, state=ExecutionState.RUNNING, with_ref=True):
        self.task = _task()
        self.projection = TaskStatusProjection(execution=state)
        self._events = []
        self._refs = (
            [
                NativeTaskRef(
                    NativeOwnerType.ADMISSION, "admission-1", "dispatch_target", NOW
                )
            ]
            if with_ref
            else []
        )

    def get_task(self, task_id):
        return self.task if task_id == self.task.task_id else None

    def status_projection(self, task_id):
        return self.projection if task_id == self.task.task_id else None

    def native_refs(self, task_id):
        return tuple(self._refs)

    def events(self, task_id, *, limit=1000):
        return tuple(self._events[:limit])

    def add_event(self, event):
        existing = next((e for e in self._events if e.event_id == event.event_id), None)
        if existing:
            if existing != event:
                raise ValueError("event conflict")
            return False
        self._events.append(event)
        if event.event_type is EventType.EXECUTION_STATE_CHANGED:
            self.projection = TaskStatusProjection(
                execution=ExecutionState(event.metadata["state"])
            )
        return True


class _Port:
    def __init__(self, snapshot=None, error=None, inspect_snapshot=None):
        self.snapshot = snapshot or NativeCancellationSnapshot(
            "terminal", "cancelled", 4
        )
        self.inspect_snapshot = inspect_snapshot or self.snapshot
        self.error = error
        self.calls = []
        self.inspect_calls = []

    async def request_cancel(self, *, task, admission_id):
        self.calls.append((task.task_id, admission_id))
        if self.error:
            raise self.error
        return self.snapshot

    async def inspect(self, *, task, admission_id):
        self.inspect_calls.append((task.task_id, admission_id))
        if self.error:
            raise self.error
        return self.inspect_snapshot


def test_native_terminal_cancellation_is_the_only_cancelled_confirmation():
    repo = _Repository()
    port = _Port(NativeCancellationSnapshot("terminal", "cancelled", 4))
    result = asyncio.run(
        CancellationCoordinator(repository=repo, native_port=port).request_cancel(
            "task-1", request_id="cancel-1", at=NOW
        )
    )
    assert result.state is CancellationState.CONFIRMED
    assert result.execution_state is ExecutionState.CANCELLED
    assert repo.projection.execution is ExecutionState.CANCELLED
    assert [e.metadata.get("state") for e in repo.events("task-1")] == [
        "cancel_requested",
        "cancelled",
    ]


def test_running_native_turn_remains_cancel_requested_until_terminal_receipt():
    repo = _Repository()
    port = _Port(NativeCancellationSnapshot("started", None, 4))
    result = asyncio.run(
        CancellationCoordinator(repository=repo, native_port=port).request_cancel(
            "task-1", request_id="cancel-2", at=NOW
        )
    )
    assert result.state is CancellationState.PENDING
    assert result.execution_state is ExecutionState.CANCEL_REQUESTED
    assert repo.projection.execution is ExecutionState.CANCEL_REQUESTED


def test_unknown_native_status_becomes_reconciliation_required_not_cancelled():
    repo = _Repository()
    port = _Port(NativeCancellationSnapshot("unknown", None, None))
    result = asyncio.run(
        CancellationCoordinator(repository=repo, native_port=port).request_cancel(
            "task-1", request_id="cancel-3", at=NOW
        )
    )
    assert result.state is CancellationState.RECONCILIATION_REQUIRED
    assert result.execution_state is ExecutionState.OUTCOME_UNKNOWN
    assert repo.projection.execution is ExecutionState.OUTCOME_UNKNOWN
    assert any(
        e.event_type is EventType.RECOVERY_REQUIRED for e in repo.events("task-1")
    )


def test_completion_racing_cancellation_is_not_misreported_as_cancelled():
    repo = _Repository()
    port = _Port(NativeCancellationSnapshot("terminal", "completed", 4))
    result = asyncio.run(
        CancellationCoordinator(repository=repo, native_port=port).request_cancel(
            "task-1", request_id="cancel-4", at=NOW
        )
    )
    assert result.state is CancellationState.ALREADY_TERMINAL
    assert result.execution_state is ExecutionState.EXECUTION_SUCCEEDED
    assert repo.projection.execution is ExecutionState.EXECUTION_SUCCEEDED


def test_native_authorization_refusal_restores_prior_projection():
    repo = _Repository(state=ExecutionState.RUNNING)
    port = _Port(error=PermissionError("denied"))
    result = asyncio.run(
        CancellationCoordinator(repository=repo, native_port=port).request_cancel(
            "task-1", request_id="cancel-5", at=NOW
        )
    )
    assert result.state is CancellationState.REFUSED
    assert result.execution_state is ExecutionState.RUNNING
    assert repo.projection.execution is ExecutionState.RUNNING


def test_missing_unique_dispatch_admission_fails_closed_without_native_call():
    repo = _Repository(with_ref=False)
    port = _Port()
    result = asyncio.run(
        CancellationCoordinator(repository=repo, native_port=port).request_cancel(
            "task-1", request_id="cancel-6", at=NOW
        )
    )
    assert result.state is CancellationState.REFUSED
    assert result.reason_code == "unique_dispatch_admission_required"
    assert not port.calls
    assert not repo.events("task-1")


def test_terminal_task_is_not_sent_to_native_owner_again():
    repo = _Repository(state=ExecutionState.CANCELLED)
    port = _Port()
    result = asyncio.run(
        CancellationCoordinator(repository=repo, native_port=port).request_cancel(
            "task-1", request_id="cancel-7", at=NOW
        )
    )
    assert result.state is CancellationState.ALREADY_TERMINAL
    assert not port.calls


def test_same_request_id_reuses_request_event_across_pending_then_confirmation():
    repo = _Repository()
    pending = _Port(NativeCancellationSnapshot("started", None, 4))
    coordinator = CancellationCoordinator(repository=repo, native_port=pending)
    first = asyncio.run(
        coordinator.request_cancel("task-1", request_id="cancel-8", at=NOW)
    )
    assert first.state is CancellationState.PENDING
    coordinator.native_port = _Port(
        NativeCancellationSnapshot("started", None, 4),
        inspect_snapshot=NativeCancellationSnapshot("terminal", "interrupted", 4),
    )
    second = asyncio.run(
        coordinator.reconcile_cancel("task-1", request_id="cancel-8", at=NOW + 10)
    )
    assert second.state is CancellationState.CONFIRMED
    assert not coordinator.native_port.calls
    assert len(coordinator.native_port.inspect_calls) == 1
    request_events = [
        e
        for e in repo.events("task-1")
        if e.event_id.startswith("m2e-cancel-requested-")
    ]
    assert len(request_events) == 1


def test_duplicate_request_id_reconciles_without_second_native_interrupt():
    repo = _Repository()
    port = _Port(NativeCancellationSnapshot("started", None, 4))
    coordinator = CancellationCoordinator(repository=repo, native_port=port)
    first = asyncio.run(
        coordinator.request_cancel("task-1", request_id="cancel-repeat", at=NOW)
    )
    second = asyncio.run(
        coordinator.request_cancel("task-1", request_id="cancel-repeat", at=NOW + 1)
    )
    assert first.state is CancellationState.PENDING
    assert second.state is CancellationState.PENDING
    assert len(port.calls) == 1
    assert len(port.inspect_calls) == 1


def test_second_request_id_cannot_issue_a_second_native_interrupt():
    repo = _Repository()
    port = _Port(NativeCancellationSnapshot("started", None, 4))
    coordinator = CancellationCoordinator(repository=repo, native_port=port)
    first = asyncio.run(
        coordinator.request_cancel("task-1", request_id="cancel-first", at=NOW)
    )
    second = asyncio.run(
        coordinator.request_cancel("task-1", request_id="cancel-second", at=NOW + 1)
    )
    assert first.state is CancellationState.PENDING
    assert second.state is CancellationState.REFUSED
    assert second.reason_code == "cancellation_already_bound_to_another_request"
    assert len(port.calls) == 1


def test_refused_request_id_remains_refused_without_reinspection_or_resend():
    repo = _Repository()
    port = _Port(error=PermissionError("denied"))
    coordinator = CancellationCoordinator(repository=repo, native_port=port)
    first = asyncio.run(
        coordinator.request_cancel("task-1", request_id="cancel-denied", at=NOW)
    )
    second = asyncio.run(
        coordinator.request_cancel("task-1", request_id="cancel-denied", at=NOW + 1)
    )
    assert first.state is CancellationState.REFUSED
    assert second.state is CancellationState.REFUSED
    assert len(port.calls) == 1
    assert not port.inspect_calls


def _gateway_port_fixture(monkeypatch, *, receipts, claimed=None):
    from types import SimpleNamespace

    from gateway.runtime_bootstrap import TicketStore

    authority = SimpleNamespace(
        profile_id="profile-a",
        instance_id="instance-a",
        retired=False,
        runner=SimpleNamespace(
            _draining=False,
            session_ticket_store=TicketStore("instance-a", frozenset({"profile-a"})),
        ),
        events={},
    )

    def authorize(actor, ref, capability):
        calls["capabilities"].append(actor.capabilities)
        if not (
            actor.profile_id == ref.profile_id == authority.profile_id
            and capability in actor.capabilities
        ):
            raise PermissionError("authorization denied")

    authority.authorize = authorize
    calls = {"receipts": 0, "claimed": 0, "interrupts": [], "capabilities": []}

    async def receipt(actor, ref, admission_id):
        assert actor.profile_id == "profile-a"
        assert ref.session_id == "session-1"
        assert admission_id == "admission-1"
        calls["receipts"] += 1
        return receipts.pop(0)

    async def cancel_or_claimed(actor, ref, admission_id):
        calls["claimed"] += 1
        return claimed

    async def interrupt(actor, ref, generation):
        calls["interrupts"].append(generation)

    authority.receipt = receipt
    authority.cancel_or_claimed = cancel_or_claimed
    authority.interrupt = interrupt
    monkeypatch.setattr("gateway.drain_control.restart_wait_open", lambda runner: False)
    monkeypatch.setattr("gateway.owner_identity.host_owner_subject", lambda: "owner-1")
    monkeypatch.setattr(
        "gateway.owner_identity.same_owner", lambda left, right: left == right
    )
    monkeypatch.setattr(
        "gateway.session_authorities.authority_for_profile_id",
        lambda runner, profile_id: authority,
    )

    class _Connection:
        def __init__(self, authority_arg, transport, identity):
            self.actor = SimpleNamespace(
                subject=identity["user_id"],
                profile_id=identity["profile_id"],
                capabilities=identity["capabilities"],
            )

        async def close(self):
            return None

    monkeypatch.setattr("gateway.session_controls.AuthorityConnection", _Connection)
    return authority, calls


def test_gateway_port_interrupts_only_the_exact_started_generation(monkeypatch):
    from agent.orchestration.cancellation import GatewayCancellationPort
    from types import SimpleNamespace

    authority, calls = _gateway_port_fixture(
        monkeypatch,
        receipts=[
            SimpleNamespace(status="started", outcome=None, execution_generation=7),
            SimpleNamespace(
                status="terminal", outcome="interrupted", execution_generation=7
            ),
        ],
    )
    snapshot = asyncio.run(
        GatewayCancellationPort(authority).request_cancel(
            task=_task(), admission_id="admission-1"
        )
    )
    assert snapshot == NativeCancellationSnapshot("terminal", "interrupted", 7)
    assert calls["interrupts"] == [7]
    assert calls["claimed"] == 0


def test_gateway_port_handles_queued_to_started_race_with_exact_generation(monkeypatch):
    from agent.orchestration.cancellation import GatewayCancellationPort
    from types import SimpleNamespace

    authority, calls = _gateway_port_fixture(
        monkeypatch,
        receipts=[
            SimpleNamespace(status="queued", outcome=None, execution_generation=None),
            SimpleNamespace(
                status="terminal", outcome="cancelled", execution_generation=8
            ),
        ],
        claimed={"generation": 8},
    )
    snapshot = asyncio.run(
        GatewayCancellationPort(authority).request_cancel(
            task=_task(), admission_id="admission-1"
        )
    )
    assert snapshot == NativeCancellationSnapshot("terminal", "cancelled", 8)
    assert calls["claimed"] == 1
    assert calls["interrupts"] == [8]


def test_gateway_port_cancels_queued_admission_through_native_authority(monkeypatch):
    from agent.orchestration.cancellation import GatewayCancellationPort
    from types import SimpleNamespace

    authority, calls = _gateway_port_fixture(
        monkeypatch,
        receipts=[
            SimpleNamespace(status="queued", outcome=None, execution_generation=None),
            SimpleNamespace(
                status="terminal", outcome="cancelled", execution_generation=None
            ),
        ],
        claimed=None,
    )
    snapshot = asyncio.run(
        GatewayCancellationPort(authority).request_cancel(
            task=_task(), admission_id="admission-1"
        )
    )
    assert snapshot == NativeCancellationSnapshot("terminal", "cancelled", None)
    assert calls["claimed"] == 1
    assert not calls["interrupts"]
    assert calls["capabilities"]
    assert all(
        capabilities == frozenset({"session:submit", "session:control"})
        for capabilities in calls["capabilities"]
    )


def test_queued_receipt_after_cancel_intent_is_unknown_not_pending():
    repo = _Repository()
    port = _Port(NativeCancellationSnapshot("queued", None, None))
    result = asyncio.run(
        CancellationCoordinator(repository=repo, native_port=port).request_cancel(
            "task-1", request_id="cancel-queued-uncertain", at=NOW
        )
    )
    assert result.state is CancellationState.RECONCILIATION_REQUIRED
    assert result.execution_state is ExecutionState.OUTCOME_UNKNOWN
    assert result.reason_code == "native_admission_still_queued_after_cancel_request"


def test_cancellation_reconciles_after_sqlite_reopen_without_resending(tmp_path):
    from agent.orchestration.contracts import TaskEvent
    from persistence import ProfileScope
    from persistence.sqlite import SQLiteBackend

    scope = ProfileScope(profile_dir=tmp_path, name="m2e-cancellation")
    db_path = tmp_path / "state.db"
    backend = SQLiteBackend({scope.hermes_home_key: db_path})
    store = backend.open(scope)
    store.ready()
    repository = store.orchestration
    task = _task()
    repository.create_task(task)
    native_ref = NativeTaskRef(
        NativeOwnerType.ADMISSION, "admission-1", "dispatch_target", NOW
    )
    repository.attach_native_ref(task.task_id, native_ref, ref_id="cancel-ref-1")
    repository.add_event(
        TaskEvent(
            event_id="m2e-cancel-test-running",
            task_id=task.task_id,
            event_type=EventType.EXECUTION_STATE_CHANGED,
            source_owner=NativeOwnerType.WORKER_EXECUTION,
            occurred_at=NOW,
            recorded_at=NOW,
            metadata={"state": ExecutionState.RUNNING.value},
        )
    )

    first_port = _Port(NativeCancellationSnapshot("started", None, 4))
    first = asyncio.run(
        CancellationCoordinator(
            repository=repository, native_port=first_port
        ).request_cancel(task.task_id, request_id="cancel-restart", at=NOW + 1)
    )
    assert first.state is CancellationState.PENDING
    assert len(first_port.calls) == 1
    backend.close()

    recovered_backend = SQLiteBackend({scope.hermes_home_key: db_path})
    try:
        recovered_store = recovered_backend.open(scope)
        recovered_store.ready()
        recovered_repository = recovered_store.orchestration
        recovered_port = _Port(
            NativeCancellationSnapshot("started", None, 4),
            inspect_snapshot=NativeCancellationSnapshot("terminal", "interrupted", 4),
        )
        reconciled = asyncio.run(
            CancellationCoordinator(
                repository=recovered_repository, native_port=recovered_port
            ).reconcile_cancel(task.task_id, request_id="cancel-restart", at=NOW + 2)
        )
        assert reconciled.state is CancellationState.CONFIRMED
        assert reconciled.execution_state is ExecutionState.CANCELLED
        assert not recovered_port.calls
        assert len(recovered_port.inspect_calls) == 1
        assert (
            recovered_repository.status_projection(task.task_id).execution
            is ExecutionState.CANCELLED
        )
        recovered_events = recovered_repository.events(task.task_id)
        assert len(recovered_events) == 6
        assert [event.metadata.get("state") for event in recovered_events[2:]] == [
            "running",
            "cancel_requested",
            "cancel_requested",
            "cancelled",
        ]
    finally:
        recovered_backend.close()
