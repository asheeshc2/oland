"""Authenticated API boundary for profile-scoped orchestration cancellation."""

from contextvars import ContextVar
from types import SimpleNamespace

import pytest

from agent.orchestration.cancellation import CancellationState
from agent.orchestration.contracts import ExecutionState
from gateway.platforms import api_server_orchestration as orchestration_api


class _Response:
    def __init__(self, body, status):
        self.body = body
        self.status = status


class _Web:
    @staticmethod
    def json_response(body, *, status=200):
        return _Response(body, status)


class _Request:
    def __init__(self, body=None, *, json_error=None, task_id="task-1"):
        self._body = body
        self._json_error = json_error
        self.match_info = {"task_id": task_id}

    async def json(self):
        if self._json_error:
            raise self._json_error
        return self._body


class _Cancellation:
    def __init__(self, result=None):
        self.result = result or SimpleNamespace(
            task_id="task-1",
            request_id="cancel-1",
            state=CancellationState.CONFIRMED,
            execution_state=ExecutionState.CANCELLED,
            reason_code="native_cancel_confirmed",
        )
        self.calls = []

    async def request_cancel(self, task_id, *, request_id):
        self.calls.append(("request", task_id, request_id))
        return self.result

    async def reconcile_cancel(self, task_id, *, request_id):
        self.calls.append(("reconcile", task_id, request_id))
        return self.result


def _setup(monkeypatch, *, profile="frontendbackend", service=None):
    authority = SimpleNamespace(orchestration_cancellation=service or _Cancellation())
    monkeypatch.setattr(
        orchestration_api,
        "_active_authority",
        lambda _runner: authority,
        raising=False,
    )
    api_server = SimpleNamespace(
        web=_Web(),
        _api_request_profile=ContextVar("api_request_profile", default=profile),
    )
    runner = SimpleNamespace(_primary_profile_name=profile)
    adapter = SimpleNamespace(gateway_runner=runner)
    return adapter, api_server, authority


@pytest.mark.asyncio
async def test_cancel_endpoint_calls_profile_service_and_returns_native_confirmation(
    monkeypatch,
):
    service = _Cancellation()
    adapter, api_server, _ = _setup(monkeypatch, service=service)

    response = await orchestration_api.handle_cancel(
        adapter, _Request({"request_id": "cancel-1"}), _api_server=api_server
    )

    assert response.status == 200
    assert response.body == {
        "object": "hermes.orchestration.cancellation",
        "task_id": "task-1",
        "request_id": "cancel-1",
        "state": "confirmed",
        "execution_state": "cancelled",
        "reason_code": "native_cancel_confirmed",
    }
    assert service.calls == [("request", "task-1", "cancel-1")]


@pytest.mark.asyncio
async def test_pending_and_reconciliation_required_are_accepted_not_reported_cancelled(
    monkeypatch,
):
    service = _Cancellation(
        SimpleNamespace(
            task_id="task-1",
            request_id="cancel-1",
            state=CancellationState.RECONCILIATION_REQUIRED,
            execution_state=ExecutionState.OUTCOME_UNKNOWN,
            reason_code="native_cancel_outcome_unknown",
        )
    )
    adapter, api_server, _ = _setup(monkeypatch, service=service)

    response = await orchestration_api.handle_cancel(
        adapter, _Request({"request_id": "cancel-1"}), _api_server=api_server
    )

    assert response.status == 202
    assert response.body["state"] == "reconciliation_required"
    assert response.body["execution_state"] == "outcome_unknown"


@pytest.mark.asyncio
async def test_reconcile_endpoint_only_calls_read_only_reconciliation(monkeypatch):
    service = _Cancellation(
        SimpleNamespace(
            task_id="task-1",
            request_id="cancel-1",
            state=CancellationState.PENDING,
            execution_state=ExecutionState.CANCEL_REQUESTED,
            reason_code="native_execution_still_running",
        )
    )
    adapter, api_server, _ = _setup(monkeypatch, service=service)

    response = await orchestration_api.handle_reconcile(
        adapter, _Request({"request_id": "cancel-1"}), _api_server=api_server
    )

    assert response.status == 202
    assert service.calls == [("reconcile", "task-1", "cancel-1")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad_request",
    [
        _Request({"request_id": "cancel-1", "session_id": "attacker-session"}),
        _Request({"request_id": ""}),
        _Request([]),
        _Request(json_error=ValueError("bad json")),
        _Request({"request_id": "x" * 129}),
        _Request({"request_id": "cancel-1"}, task_id="../other"),
    ],
)
async def test_invalid_cancel_requests_are_rejected_before_service_call(
    monkeypatch, bad_request
):
    service = _Cancellation()
    adapter, api_server, _ = _setup(monkeypatch, service=service)

    response = await orchestration_api.handle_cancel(
        adapter, bad_request, _api_server=api_server
    )

    assert response.status == 400
    assert not service.calls


@pytest.mark.asyncio
async def test_endpoint_is_unavailable_outside_frontendbackend_profile(monkeypatch):
    service = _Cancellation()
    adapter, api_server, _ = _setup(monkeypatch, profile="default", service=service)

    response = await orchestration_api.handle_cancel(
        adapter, _Request({"request_id": "cancel-1"}), _api_server=api_server
    )

    assert response.status == 404
    assert not service.calls


@pytest.mark.asyncio
async def test_missing_profile_authority_fails_closed(monkeypatch):
    monkeypatch.setattr(
        orchestration_api, "_active_authority", lambda _runner: None, raising=False
    )
    api_server = SimpleNamespace(
        web=_Web(),
        _api_request_profile=ContextVar(
            "api_request_profile", default="frontendbackend"
        ),
    )
    runner = SimpleNamespace(_primary_profile_name="frontendbackend")
    adapter = SimpleNamespace(gateway_runner=runner)

    response = await orchestration_api.handle_cancel(
        adapter, _Request({"request_id": "cancel-1"}), _api_server=api_server
    )

    assert response.status == 404


def test_cancel_and_reconcile_routes_are_registered_on_the_api_server():
    from gateway.platforms.api_server import APIServerAdapter

    adapter = APIServerAdapter.__new__(APIServerAdapter)
    routes = adapter._http_route_table()

    assert (
        "POST",
        "/api/orchestration/tasks/{task_id}/cancel",
        adapter._handle_orchestration_cancel,
    ) in routes
    assert (
        "POST",
        "/api/orchestration/tasks/{task_id}/cancel/reconcile",
        adapter._handle_orchestration_reconcile,
    ) in routes


@pytest.mark.asyncio
async def test_cancel_route_rejects_request_before_handler_when_api_auth_fails():
    from gateway.platforms.api_server import APIServerAdapter

    auth_response = _Response({"error": "unauthorized"}, 401)

    class _UnauthenticatedAdapter:
        def _check_auth(self, _request):
            return auth_response

    response = await APIServerAdapter._handle_orchestration_cancel(
        _UnauthenticatedAdapter(), _Request({"request_id": "cancel-1"})
    )

    assert response is auth_response


@pytest.mark.asyncio
async def test_unprefixed_primary_frontendbackend_profile_is_supported(monkeypatch):
    service = _Cancellation()
    authority = SimpleNamespace(orchestration_cancellation=service)
    monkeypatch.setattr(
        orchestration_api, "_active_authority", lambda _runner: authority
    )
    api_server = SimpleNamespace(
        web=_Web(),
        _api_request_profile=ContextVar("api_request_profile", default=None),
    )
    adapter = SimpleNamespace(
        gateway_runner=SimpleNamespace(_primary_profile_name="frontendbackend")
    )

    response = await orchestration_api.handle_cancel(
        adapter, _Request({"request_id": "cancel-1"}), _api_server=api_server
    )

    assert response.status == 200
    assert service.calls == [("request", "task-1", "cancel-1")]


@pytest.mark.asyncio
async def test_isolated_http_cancel_and_restart_reconcile_with_sqlite(
    tmp_path, monkeypatch
):
    """Exercise authenticated HTTP, the real coordinator, SQLite, and restart recovery."""
    import time
    from types import SimpleNamespace

    from aiohttp import web
    from aiohttp.test_utils import TestClient, TestServer

    import gateway.session_authorities
    from agent.orchestration.contracts import (
        EventType,
        ExecutionState,
        NativeOwnerType,
        NativeTaskRef,
        PrivacyClass,
        RiskClass,
        TaskContract,
        TaskEvent,
    )
    from gateway.owner_identity import host_owner_subject
    from gateway.platforms.api_server import APIServerAdapter
    from gateway.session_orchestration_cancellation import (
        GatewayOrchestrationCancellation,
    )
    from gateway.runtime_bootstrap import TicketStore
    from persistence import ProfileScope
    from persistence.authority.vocabulary import admission_fingerprint
    from persistence.sqlite import SQLiteBackend

    profile_id = "m2e-isolated-api-profile"
    session_id = "m2e-isolated-api-session"
    admission_id = "m2e-isolated-api-admission"
    request_id = "m2e-isolated-api-cancel-001"
    now = time.time()
    db_path = tmp_path / "isolated-state.db"
    scope = ProfileScope(profile_dir=tmp_path, name="m2e-api-acceptance")

    class _NativeAuthority:
        def __init__(self):
            self.profile_id = profile_id
            self.instance_id = "m2e-isolated-api-instance"
            self.epoch = 11
            self.retired = False
            self.events = {}
            self.interrupts = []
            self.admission = SimpleNamespace(
                admission_id=admission_id,
                principal_id=host_owner_subject(),
                target_session_id=session_id,
                request_id="m2e-dispatch-001",
                intent="queue",
                payload={"text": "isolated cancellation acceptance"},
                generation=3,
                owner_epoch=11,
                status="started",
                outcome=None,
            )
            self.persistence = SimpleNamespace(
                scope=SimpleNamespace(profile_dir=tmp_path.resolve()),
                read_only=False,
                admissions=SimpleNamespace(
                    get=lambda *, admission_id: (
                        self.admission
                        if admission_id == self.admission.admission_id
                        else None
                    )
                ),
            )
            self.runner = SimpleNamespace(
                session_authority=self,
                session_ticket_store=TicketStore(
                    self.instance_id, frozenset({self.profile_id})
                ),
                _draining=False,
            )

        def authorize(self, actor, ref, capability):
            if (
                actor.profile_id != self.profile_id
                or ref.profile_id != self.profile_id
                or ref.session_id != session_id
                or capability not in actor.capabilities
            ):
                raise PermissionError("isolated Gateway authority refused")

        async def receipt(self, actor, ref, requested_admission_id):
            self.authorize(actor, ref, "session:control")
            if requested_admission_id != admission_id:
                raise ValueError("unknown isolated admission")
            return SimpleNamespace(
                status=self.admission.status,
                outcome=self.admission.outcome,
                execution_generation=self.admission.generation,
            )

        async def interrupt(self, actor, ref, generation):
            self.authorize(actor, ref, "session:control")
            self.interrupts.append((ref.session_id, generation))
            return {"status": "stopping"}

    authority = _NativeAuthority()
    monkeypatch.setattr(
        gateway.session_authorities,
        "authority_for_profile_id",
        lambda _runner, requested_profile: (
            authority if requested_profile == profile_id else None
        ),
    )

    backend = SQLiteBackend({scope.hermes_home_key: db_path})
    store = backend.open(scope)
    store.ready()
    repository = store.orchestration
    authority.persistence.orchestration = repository

    payload = {"text": "isolated cancellation acceptance"}
    task = TaskContract(
        task_id="m2e-isolated-api-task",
        principal_id=host_owner_subject(),
        idempotency_scope="m2e-isolated-api-scope",
        idempotency_key="m2e-isolated-api-key",
        objective="Verify authenticated M2-E cancellation and restart reconciliation",
        payload_fingerprint=admission_fingerprint(
            canonical_target=session_id, payload=payload
        ),
        created_at=now - 10,
        included_scope=("authenticated API", "native cancellation", "SQLite recovery"),
        exclusions=("production Gateway", "automatic retry/replay", "scheduler"),
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.LOW,
        required_capabilities=("hermes_session_runtime",),
        acceptance_criteria=(
            "native cancellation is confirmed after receipt reconciliation",
        ),
        requires_approval=False,
        session_ref=session_id,
    )
    repository.create_task(task)
    repository.add_event(
        TaskEvent(
            event_id="m2e-isolated-api-running",
            task_id=task.task_id,
            event_type=EventType.EXECUTION_STATE_CHANGED,
            source_owner=NativeOwnerType.WORKER_EXECUTION,
            occurred_at=now - 1,
            recorded_at=now - 1,
            metadata={"state": ExecutionState.RUNNING.value},
        )
    )
    repository.attach_native_ref(
        task.task_id,
        NativeTaskRef(
            NativeOwnerType.ADMISSION, admission_id, "dispatch_target", now - 1
        ),
        ref_id="m2e-isolated-api-dispatch-ref",
    )
    authority.orchestration_cancellation = GatewayOrchestrationCancellation(
        authority, repository
    )

    api_adapter = APIServerAdapter.__new__(APIServerAdapter)
    api_adapter._api_key = "isolated-test-api-key"
    api_adapter.gateway_runner = authority.runner
    app = web.Application()
    app.router.add_post(
        "/api/orchestration/tasks/{task_id}/cancel",
        api_adapter._handle_orchestration_cancel,
    )
    app.router.add_post(
        "/api/orchestration/tasks/{task_id}/cancel/reconcile",
        api_adapter._handle_orchestration_reconcile,
    )
    client = TestClient(TestServer(app))
    await client.start_server()
    auth = {"Authorization": "Bearer isolated-test-api-key"}

    recovered_backend = None
    try:
        unauthorized = await client.post(
            f"/api/orchestration/tasks/{task.task_id}/cancel",
            json={"request_id": request_id},
        )
        assert unauthorized.status == 401
        assert authority.interrupts == []

        response = await client.post(
            f"/api/orchestration/tasks/{task.task_id}/cancel",
            json={"request_id": request_id},
            headers=auth,
        )
        first = await response.json()
        assert response.status == 202
        assert first["state"] == "pending"
        assert first["execution_state"] == "cancel_requested"
        assert authority.interrupts == [(session_id, 3)]
        assert repository.status_projection(task.task_id).execution is (
            ExecutionState.CANCEL_REQUESTED
        )

        duplicate = await client.post(
            f"/api/orchestration/tasks/{task.task_id}/cancel",
            json={"request_id": request_id},
            headers=auth,
        )
        duplicate_body = await duplicate.json()
        assert duplicate.status == 202
        assert duplicate_body["state"] == "pending"
        assert authority.interrupts == [(session_id, 3)]

        authority.admission.status = "terminal"
        authority.admission.outcome = "cancelled"
        backend.close()

        recovered_backend = SQLiteBackend({scope.hermes_home_key: db_path})
        recovered_store = recovered_backend.open(scope)
        recovered_store.ready()
        recovered_repository = recovered_store.orchestration
        authority.persistence.orchestration = recovered_repository
        authority.orchestration_cancellation = GatewayOrchestrationCancellation(
            authority, recovered_repository
        )

        reconcile = await client.post(
            f"/api/orchestration/tasks/{task.task_id}/cancel/reconcile",
            json={"request_id": request_id},
            headers=auth,
        )
        final = await reconcile.json()
        assert reconcile.status == 200
        assert final["state"] == "confirmed"
        assert final["execution_state"] == "cancelled"
        assert final["reason_code"] == "native_terminal_cancelled"
        assert authority.interrupts == [(session_id, 3)]
        assert recovered_repository.status_projection(task.task_id).execution is (
            ExecutionState.CANCELLED
        )
        assert any(
            event.metadata.get("native_outcome") == "cancelled"
            for event in recovered_repository.events(task.task_id)
        )
        assert (
            recovered_store.holder()._conn.execute("PRAGMA quick_check").fetchone()[0]
            == "ok"
        )
    finally:
        await client.close()
        if recovered_backend is not None:
            recovered_backend.close()
        else:
            backend.close()
