"""Authenticated HTTP controls for profile-scoped orchestration tasks."""

from __future__ import annotations

import logging
import re
from typing import Any

from agent.orchestration.cancellation import CancellationState

logger = logging.getLogger("gateway.platforms.api_server")

_TASK_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_REQUEST_ID_MAX = 128


def _active_authority(runner):
    """Resolve only the authority selected by the API request's already-bound profile scope."""
    from gateway.session_authorities import active_authority

    return active_authority(runner)


def _error(api_server, message: str, status: int, code: str):
    return api_server.web.json_response(
        {"error": {"message": message, "type": "orchestration_error", "code": code}},
        status=status,
    )


async def _handle(adapter, request, *, _api_server, operation: str):
    profile = _api_server._api_request_profile.get()
    if profile is not None and profile != "frontendbackend":
        return _error(
            _api_server,
            "Orchestration cancellation is unavailable for this profile",
            404,
            "orchestration_unavailable",
        )

    try:
        authority = _active_authority(adapter.gateway_runner)
    except Exception:
        logger.exception(
            "Could not resolve the active profile authority for orchestration control"
        )
        return _error(
            _api_server,
            "Orchestration cancellation is temporarily unavailable",
            503,
            "orchestration_unavailable",
        )
    service = getattr(authority, "orchestration_cancellation", None)
    if service is None:
        return _error(
            _api_server,
            "Orchestration cancellation is unavailable for this profile",
            404,
            "orchestration_unavailable",
        )

    task_id = request.match_info.get("task_id", "")
    if not isinstance(task_id, str) or not _TASK_ID.fullmatch(task_id):
        return _error(_api_server, "Invalid task ID", 400, "invalid_task_id")
    try:
        body = await request.json()
    except Exception:
        return _error(_api_server, "Invalid JSON body", 400, "invalid_json")
    if not isinstance(body, dict) or set(body) != {"request_id"}:
        return _error(
            _api_server, "Body must contain only request_id", 400, "invalid_request"
        )
    request_id = body.get("request_id")
    if (
        not isinstance(request_id, str)
        or not request_id.strip()
        or len(request_id) > _REQUEST_ID_MAX
        or request_id != request_id.strip()
        or any(ord(char) < 32 for char in request_id)
    ):
        return _error(_api_server, "Invalid request_id", 400, "invalid_request_id")

    try:
        method = (
            service.request_cancel
            if operation == "cancel"
            else service.reconcile_cancel
        )
        result = await method(task_id, request_id=request_id)
    except ValueError as exc:
        reason = getattr(exc, "reason", str(exc))
        if reason in {"task not found", "not_found"}:
            return _error(_api_server, "Task not found", 404, "task_not_found")
        if reason == "task status projection not found":
            return _error(
                _api_server,
                "Task status is unavailable",
                409,
                "task_status_unavailable",
            )
        if reason in {"invalid_params", "invalid_request_id"}:
            return _error(
                _api_server, "Cancellation request was rejected", 400, "invalid_request"
            )
        if reason in {"storage_unavailable", "runtime_draining"}:
            return _error(
                _api_server,
                "Orchestration cancellation is temporarily unavailable",
                503,
                str(reason),
            )
        return _error(
            _api_server, "Cancellation request was refused", 409, "cancellation_refused"
        )
    except Exception:
        logger.exception("Orchestration cancellation %s failed", operation)
        return _error(
            _api_server,
            "Orchestration cancellation is temporarily unavailable",
            503,
            "orchestration_unavailable",
        )

    state = CancellationState(result.state)
    status = {
        CancellationState.CONFIRMED: 200,
        CancellationState.ALREADY_TERMINAL: 200,
        CancellationState.PENDING: 202,
        CancellationState.RECONCILIATION_REQUIRED: 202,
        CancellationState.REFUSED: 409,
    }[state]
    return _api_server.web.json_response(
        {
            "object": "hermes.orchestration.cancellation",
            "task_id": result.task_id,
            "request_id": result.request_id,
            "state": state.value,
            "execution_state": result.execution_state.value,
            "reason_code": result.reason_code,
        },
        status=status,
    )


async def handle_cancel(adapter, request, *, _api_server):
    """Request one native cancellation; duplicate requests reconcile and never re-interrupt."""
    return await _handle(adapter, request, _api_server=_api_server, operation="cancel")


async def handle_reconcile(adapter, request, *, _api_server):
    """Read the native receipt for an existing cancellation request; never send an interrupt."""
    return await _handle(
        adapter, request, _api_server=_api_server, operation="reconcile"
    )


def _http_routes(_adapter) -> list[tuple[str, str, Any]]:
    return [
        (
            "POST",
            "/api/orchestration/tasks/{task_id}/cancel",
            _adapter._handle_orchestration_cancel,
        ),
        (
            "POST",
            "/api/orchestration/tasks/{task_id}/cancel/reconcile",
            _adapter._handle_orchestration_reconcile,
        ),
    ]
