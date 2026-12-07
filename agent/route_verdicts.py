"""What a route taught this session about itself, and the reset when the session changes route.

A route verdict is set after one endpoint/model rejected something: a reasoning disable, a
reasoning effort, the ``stream_options`` usage extension, a stream (``_disable_streaming``), or its
own Codex encrypted-reasoning replay (``_codex_reasoning_replay_enabled`` and
``_codex_reasoning_replay_rejected``, #61552). It is a fact about that route, not about the
session. These start the new route without the old route's verdicts: a ``/model`` switch, a
fallback activation, a credential rotation that moves the endpoint, a credential refresh that
returns another base URL, transport recovery back to the primary's URL, and a primary restore.
The primary's own verdicts come back with it. ``_disable_streaming`` resets to the configured
``model.streaming`` seed, not ``False``.
"""
from __future__ import annotations

import asyncio
import copy
import threading
import uuid
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import wraps
from typing import Any, Literal
from urllib.parse import urlsplit

import httpx
from openai import OpenAI

from hermes_constants import hermes_home_key
# Compatibility import: existing callers construct the same immutable projection type.
from agent.transports.rejection import RejectionRequestProjection


@dataclass(frozen=True, slots=True)
class RuntimeRejectionEvidence:
    """One explicit rejection, not a declaration of permanent capability support."""

    provider: str
    requested_provider: str | None
    submitted_model: str
    endpoint_reference: str
    api_mode: str
    profile_key: str
    owner_id: str
    session_id: str
    session_reset_epoch: int
    credential_pool_entry_id: str | None
    route_visit: int
    scope_generation: int
    api_request_id: str | None
    stream_attempt_id: int
    rejected_control: Literal["stream_options", "stream_options.include_usage"]
    stream: bool
    stream_options_present: bool
    include_usage: Literal["absent", "false", "true"]
    http_status: int
    rejection_kind: Literal["unsupported_parameter", "unknown_parameter", "extra_forbidden"]
    source: Literal["runtime_observed"]
    verification_status: Literal["observed_rejection"]
    origin: str
    attempt_started_at: str
    observed_at: str


@dataclass(frozen=True, slots=True)
class _Binding:
    identity: tuple
    profile_key: str
    endpoint_reference: str
    credential_pool_entry_id: str | None


@dataclass(eq=False, slots=True)
class _TransitionRoot:
    execution: tuple[int, int | None]
    depth: int = 0
    failed: bool = False
    conflicted: bool = False


@dataclass(eq=False, slots=True)
class _ObservationState:
    owner: Any
    profile_key: str | None
    owner_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    lock: Any = field(default_factory=threading.RLock)
    generation: int = 0
    blocked: bool = False
    roots: set = field(default_factory=set)
    records: tuple[RuntimeRejectionEvidence, ...] = ()
    scope: Any = None
    # Outer retries reopen request scopes without changing the logical request ID.
    # Keep captured submission IDs unique for this owner, including after invalidation.
    physical_attempt: int = 0


@dataclass(eq=False, slots=True)
class _RequestScope:
    state: _ObservationState
    binding: _Binding
    generation: int
    request_id: str | None
    closed: bool = False
    active_stream: Any = None


@dataclass(frozen=True, slots=True)
class RuntimeRejectionAttempt:
    scope: _RequestScope
    projection: RejectionRequestProjection
    binding: _Binding
    number: int
    physical_id: int
    stream_token: Any
    started_at: str


_REQUEST_SCOPE: ContextVar[Any] = ContextVar("hermes_runtime_rejection_request", default=None)
_TRANSITION_STACK: ContextVar[tuple] = ContextVar("hermes_runtime_rejection_transitions", default=())


def initialize_runtime_rejection_evidence(agent: Any) -> None:
    # Called before construction can publish the agent; forks receive their own owner and lock.
    try:
        profile_key = hermes_home_key()
    except Exception:
        profile_key = None  # Missing ownership disables observation, never agent construction.
    agent._runtime_rejection_state = _ObservationState(owner=agent, profile_key=profile_key)


def _observation_state(agent: Any) -> _ObservationState | None:
    state = getattr(agent, "__dict__", {}).get("_runtime_rejection_state")
    return state if type(state) is _ObservationState and state.owner is agent else None


def _invalidate_locked(state: _ObservationState) -> None:
    state.generation += 1
    state.records = ()
    if state.scope is not None:
        state.scope.closed = True
        state.scope = None


def invalidate_runtime_rejection_evidence(agent: Any) -> None:
    state = _observation_state(agent)
    if state is not None:
        with state.lock:
            _invalidate_locked(state)


@contextmanager
def runtime_interrupt_mutation(agent: Any):
    """Revoke old observations atomically with accepted interrupt state writes.

    Lock order: lease -> redirect -> liveness activity -> observation (outer
    locks are optional; the lease fallback goes straight to observation).
    Publication uses stream-attempt -> observation; never acquire those outer
    locks, perform I/O, or invoke callbacks inside this mutation-only guard.
    Revocation preserves any existing blocked state; it is not establishment.
    """
    state = _observation_state(agent)
    if state is None:
        yield
        return
    with state.lock:
        _invalidate_locked(state)
        yield


def _identity(agent: Any) -> tuple:
    values = vars(agent)
    # No secrets, endpoint paths, client objects or credential fingerprints enter a scope.
    return (
        values.get("provider"), values.get("requested_provider"), values.get("model"),
        values.get("api_mode"), values.get("session_id"), values.get("_session_reset_epoch", 0),
        route_visit(agent), id(values.get("client")), values.get("_credential_pool_entry_id"),
    )


def _known_http_transport(transport: Any) -> bool:
    if type(transport) is httpx.HTTPTransport:
        return True
    cls = type(transport)
    # Hermes' view only stamps socket ownership; it does not transform the request.
    return (cls.__module__ == "agent.process_bootstrap" and cls.__name__ == "_SharedTransport"
            and type(getattr(transport, "_inner", None)) is httpx.HTTPTransport)


def _static_http_client(transport_client: Any) -> bool:
    cls = type(transport_client)
    if cls is not httpx.Client and (cls.__module__, cls.__name__) != ("openai._base_client", "SyncHttpxClientWrapper"):
        return False
    if vars(transport_client).get("_auth") is not None:
        return False
    if transport_client.params or transport_client.cookies:
        return False
    if any(name in vars(transport_client) for name in ("build_request", "send", "_send_single_request")):
        return False
    hooks = transport_client.event_hooks
    if hooks.get("request") or any(not getattr(h, "_hermes_served_model_hook", False) for h in hooks.get("response", ())):
        return False
    transports = [vars(transport_client).get("_transport"), *vars(transport_client).get("_mounts", {}).values()]
    if any(t is not None and not _known_http_transport(t) for t in transports):
        return False
    return True


def _static_openai_client(client: Any) -> bool:
    """Fail closed for SDK providers, rotating auth and unaccounted request transforms."""
    if type(client) is not OpenAI or client.max_retries != 0:
        return False
    if any(vars(client).get(name) is not None for name in (
        "_provider_runtime", "_api_key_provider", "workload_identity", "_workload_identity_auth",
    )):
        return False
    # An SDK instance can still carry a monkey-patched resource or transport method.
    completions = client.chat.completions
    if (type(completions).__module__, type(completions).__name__) != ("openai.resources.chat.completions.completions", "Completions"):
        return False
    if any(name in vars(client) for name in ("_prepare_options", "_prepare_request", "_build_request", "request", "post")):
        return False
    if "create" in vars(completions):
        return False
    if getattr(completions._post, "__func__", None) is not OpenAI.post:
        return False
    if not _static_http_client(vars(client).get("_client")):
        return False
    headers = vars(client).get("_custom_headers") or {}
    if any(str(k).lower() in ("authorization", "api-key", "x-api-key") for k in headers):
        return False
    return not vars(client).get("_custom_query")


def _coherent_endpoint_reference(agent: Any, client: Any, kwargs: dict) -> str | None:
    endpoint = str(client.base_url)
    if endpoint.rstrip("/") != str(agent.base_url).rstrip("/"):
        return None
    if endpoint.rstrip("/") != str(kwargs.get("base_url", "")).rstrip("/"):
        return None
    parsed = urlsplit(endpoint)
    if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        return None
    host = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
    return f"{parsed.scheme}://{host}" + (f":{parsed.port}" if parsed.port is not None else "")


def _reliable_pool_entry(values: dict, key: str) -> str | None:
    entry_id = None
    pool = values.get("_credential_pool")
    if type(pool).__module__ == "agent.credential_pool":
        matched = pool.entry_id_for_api_key(key)
        if type(matched) is str and matched == values.get("_credential_pool_entry_id"):
            entry_id = matched
    return entry_id


def _complete_route_identity(agent: Any) -> tuple | None:
    identity = _identity(agent)
    if not all(type(identity[i]) is str and identity[i] for i in (0, 2, 3, 4)) or type(identity[5]) is not int:
        return None
    return identity


def _coherent_binding(agent: Any, request_client: Any = None) -> _Binding | None:
    """Inspect already-bound local state only. Never refresh credentials or resolve a route."""
    try:
        values = vars(agent)
        state = _observation_state(agent)
        profile_key = hermes_home_key()
        if state is None or state.profile_key != profile_key:
            return None
        client = values.get("client") if request_client is None else request_client
        if values.get("api_mode") != "chat_completions" or not _static_openai_client(client) or client.is_closed():
            return None
        key, kwargs = values.get("api_key"), values.get("_client_kwargs")
        if type(key) is not str or type(kwargs) is not dict or kwargs.get("api_key") != key or client.api_key != key:
            return None
        primary = values.get("client")
        if request_client is not None and (not _static_openai_client(primary) or primary.is_closed()):
            return None
        if any(getattr(client, name, None) != getattr(primary, name, None) for name in (
            "organization", "project", "_custom_headers", "_custom_query",
        )):
            return None
        reference = _coherent_endpoint_reference(agent, client, kwargs)
        if reference is None:
            return None
        identity = _complete_route_identity(agent)
        if identity is None:
            return None
        entry_id = _reliable_pool_entry(values, key)
        return _Binding(identity, profile_key, reference, entry_id)
    except Exception:
        # Observer failure is never a reason to alter a request or expose a credential in a log.
        return None


class _TransitionHandle:
    def __init__(self, state: _ObservationState | None, root: _TransitionRoot | None):
        self.state, self.root, self.completed = state, root, False
        self.reestablished = False

    def complete(self, success: bool = True, *, reestablished: bool = True) -> None:
        self.completed = success
        self.reestablished = reestablished

    def result(self, value):
        self.complete(value is not False)
        return value


@contextmanager
def runtime_evidence_transition(agent: Any):
    """Observation-only transaction. Independent overlaps are not mistaken for nesting."""
    state = _observation_state(agent)
    if state is None:
        yield _TransitionHandle(None, None)
        return
    stack = _TRANSITION_STACK.get()
    try:
        task = asyncio.current_task()
    except RuntimeError:
        task = None
    execution = (threading.get_ident(), id(task) if task is not None else None)
    with state.lock:
        root = next((r for s, r in reversed(stack) if s is state and r.execution == execution and r in state.roots), None)
        if root is None:
            root = _TransitionRoot(execution)
            if state.roots:
                root.conflicted = True
                for other in state.roots:
                    other.conflicted = True
            state.roots.add(root)
        root.depth += 1
        _invalidate_locked(state)
    handle = _TransitionHandle(state, root)
    token = _TRANSITION_STACK.set((*stack, (state, root)))
    try:
        yield handle
    except BaseException:
        handle.completed = False
        raise
    finally:
        _TRANSITION_STACK.reset(token)
        # Metadata inspection may take other locks. It must stay outside the observation lock.
        binding = _coherent_binding(agent) if handle.completed else None
        with state.lock:
            root.failed |= not handle.completed
            root.depth -= 1
            if root.depth == 0:
                state.roots.remove(root)
                state.blocked = (root.failed or root.conflicted or binding is None
                                 or binding.identity != _identity(agent)
                                 or (state.blocked and not handle.reestablished))
                # A nested transition legitimately advances generation; overlap is tracked by roots.
                if not state.roots and not state.blocked:
                    state.records = ()


def observe_runtime_transition(function):
    """For complete establishment operations, preserving their signature and return value."""
    @wraps(function)
    def observed(agent, *args, **kwargs):
        with runtime_evidence_transition(agent) as transition:
            result = function(agent, *args, **kwargs)
            transition.complete(result is not False)
            return result
    return observed


def fail_runtime_evidence_transition(agent: Any) -> None:
    """Keep an establishment failed when existing code deliberately swallows its error."""
    state = _observation_state(agent)
    if state is not None:
        with state.lock:
            for owner, root in _TRANSITION_STACK.get():
                if owner is state and root in state.roots:
                    root.failed = True


@contextmanager
def runtime_evidence_failure_guard(agent: Any):
    """Observe a swallowed lifecycle failure without changing the existing error handling."""
    try:
        yield
    except BaseException:
        fail_runtime_evidence_transition(agent)
        raise


@contextmanager
def runtime_session_mutation(agent: Any):
    """Serialize the actual session-ID/epoch writes with evidence publication (no I/O here)."""
    state = _observation_state(agent)
    if state is None:
        yield
        return
    with state.lock:
        _invalidate_locked(state)
        yield


def _eligible_owner(agent: Any) -> bool:
    values = vars(agent)
    return not any(values.get(name) for name in (
        "is_subagent", "_delegate_depth", "_turn_origin", "_loop_aux_task", "side_agent",
    )) and values.get("_turn_route_task") != "voice_chat"


@contextmanager
def runtime_rejection_request(agent: Any, request_id: Any):
    state = _observation_state(agent)
    scope = None
    if state is not None and _eligible_owner(agent):
        with state.lock:
            generation = state.generation
            available = not state.blocked and not state.roots
        binding = _coherent_binding(agent) if available else None
        with state.lock:
            if binding is not None and generation == state.generation and not state.blocked and not state.roots:
                if state.scope is not None and not state.scope.closed:
                    # Neither overlapping execution may borrow the other's authority.
                    _invalidate_locked(state)
                    state.blocked = True
                elif binding.identity == _identity(agent):
                    scope = _RequestScope(state, binding, generation, request_id if type(request_id) is str else None)
                    state.scope = scope
    token = _REQUEST_SCOPE.set(scope)
    try:
        yield
    finally:
        _REQUEST_SCOPE.reset(token)
        if scope is not None:
            with state.lock:
                scope.closed = True
                if state.scope is scope:
                    state.scope = None


def _scope_valid(scope: _RequestScope, agent: Any) -> bool:
    state = scope.state
    return (state.owner is agent and not scope.closed and state.scope is scope
            and not state.blocked and not state.roots and state.generation == scope.generation
            and scope.binding.identity == _identity(agent) and _eligible_owner(agent))


def runtime_rejection_scope(agent: Any) -> _RequestScope | None:
    scope = _REQUEST_SCOPE.get()
    if type(scope) is not _RequestScope:
        return None
    with scope.state.lock:
        return scope if _scope_valid(scope, agent) else None


@contextmanager
def runtime_rejection_stream(agent: Any):
    """A middleware callback may invoke more than one stream; each needs its own lifetime."""
    scope, token = runtime_rejection_scope(agent), object()
    if scope is not None:
        with scope.state.lock:
            if not _scope_valid(scope, agent):
                scope = None
            elif scope.active_stream is not None:
                _invalidate_locked(scope.state)
                scope.state.blocked = True
                scope = None
            else:
                scope.active_stream = token
    try:
        yield scope, token
    finally:
        if scope is not None:
            with scope.state.lock:
                if scope.active_stream is token:
                    scope.active_stream = None


def capture_runtime_rejection_attempt(agent: Any, scope: Any, client: Any,
                                      projection: RejectionRequestProjection, number: int,
                                      stream_token: Any) -> RuntimeRejectionAttempt | None:
    if scope is None:
        return None
    binding = _coherent_binding(agent, client)
    if binding is None or binding != scope.binding:
        return None
    with scope.state.lock:
        if not _scope_valid(scope, agent) or scope.active_stream is not stream_token:
            return None
        scope.state.physical_attempt += 1
        return RuntimeRejectionAttempt(scope, projection, binding, number, scope.state.physical_attempt,
                                       stream_token, datetime.now(UTC).isoformat())


def publish_runtime_rejection(agent: Any, attempt: RuntimeRejectionAttempt, control: str,
                              status: int, kind: str) -> None:
    """Caller holds its physical-attempt lock; this lock also fences all identity writers."""
    scope, projection = attempt.scope, attempt.projection
    state = scope.state
    with state.lock:
        if not _scope_valid(scope, agent) or scope.active_stream is not attempt.stream_token:
            return
        conditions = (control, projection.stream, projection.stream_options_present, projection.include_usage)
        if any((r.rejected_control, r.stream, r.stream_options_present, r.include_usage) == conditions for r in state.records):
            return
        provider, requested, _, mode, session, epoch, visit, _, _ = attempt.binding.identity
        record = RuntimeRejectionEvidence(
            provider, requested if type(requested) is str else None, projection.model,
            attempt.binding.endpoint_reference, mode, attempt.binding.profile_key, state.owner_id,
            session, epoch, attempt.binding.credential_pool_entry_id, visit, scope.generation,
            scope.request_id, attempt.physical_id, control, projection.stream, projection.stream_options_present,
            projection.include_usage, status, kind, "runtime_observed", "observed_rejection",
            "chat_completions.create", attempt.started_at, datetime.now(UTC).isoformat(),
        )
        # Two controls and three presence-aware Boolean states give at most five eligible combinations.
        state.records = (*state.records, record)


def get_runtime_rejection_evidence(agent: Any) -> tuple[RuntimeRejectionEvidence, ...]:
    """Detached immutable observations for the live scope; no filtering repairs stale state."""
    state = _observation_state(agent)
    if state is None:
        return ()
    with state.lock:
        return state.records if not state.blocked and not state.roots else ()


ROUTE_REJECTION_FIELDS = (
    "_reasoning_disable_rejected", "_reasoning_floor_required", "_reasoning_effort_rejected",
    "_stream_options_unsupported",
)
# Everything ``reset_route_verdicts`` touches, for code that saves and restores a route's verdicts.
ROUTE_VERDICT_FIELDS = (
    *ROUTE_REJECTION_FIELDS, "_disable_streaming", "_codex_reasoning_replay_enabled", "_codex_reasoning_replay_rejected",
)


def reset_route_verdicts(agent: Any) -> None:
    """Clear every per-route rejection verdict on ``agent`` (called whenever the route changes)."""
    invalidate_runtime_rejection_evidence(agent)
    agent._route_visit = route_visit(agent) + 1  # re-arms the one-shot repairs (TurnRetryState)
    for name in ROUTE_REJECTION_FIELDS:
        setattr(agent, name, False)
    if hasattr(agent, "_disable_streaming"):  # back to the configured ``model.streaming`` seed (agent_init)
        agent._disable_streaming = bool(getattr(agent, "_disable_streaming_seed", False))
    from agent.turn_recovery_codex import reset_codex_reasoning_replay
    reset_codex_reasoning_replay(agent)


def reset_route_verdicts_if_moved(agent: Any, prior_base_url: Any) -> None:
    """``reset_route_verdicts`` when ``agent.base_url`` now names another endpoint than
    ``prior_base_url``: for code that assigns a refreshed ``base_url`` directly. A refresh that
    keeps the endpoint keeps its verdicts."""
    from hermes_cli.route_identity import normalize_route_base_url
    if normalize_route_base_url(prior_base_url or "") != route_endpoint(agent):
        reset_route_verdicts(agent)


# The primary's verdicts ride in its ``_primary_runtime`` snapshot, so a ``/model`` switch (which
# rebuilds that snapshot) can never hand one primary's verdicts to the next. They are stamped with
# the endpoint that earned them: a pool rotation can move the primary to another base URL.
PRIMARY_VERDICTS_KEY = "route_verdicts"


def snapshot_route_verdicts(agent: Any) -> dict[str, Any]:
    """The current route's verdict values, for ``apply_route_verdicts`` to put back."""
    return {name: getattr(agent, name) for name in ROUTE_VERDICT_FIELDS if hasattr(agent, name)}


def apply_route_verdicts(agent: Any, values: dict[str, Any]) -> None:
    invalidate_runtime_rejection_evidence(agent)
    for name, value in values.items():
        setattr(agent, name, value)


def route_endpoint(agent: Any) -> str:
    """``agent.base_url`` normalized: the key a route verdict and a one-shot repair are bound to."""
    from hermes_cli.route_identity import normalize_route_base_url
    return normalize_route_base_url(getattr(agent, "base_url", "") or "")


def route_visit(agent: Any) -> int:
    """Counts ``reset_route_verdicts`` calls: a one-shot repair is spent for one route visit."""
    visit = getattr(agent, "_route_visit", 0)
    return visit if isinstance(visit, int) else 0  # test doubles with a catch-all __getattr__


def _stamp_primary_verdicts(agent: Any, rt: Any) -> Any:
    """Record the live verdicts in ``rt`` when the agent is on its primary right now."""
    if isinstance(rt, dict) and not getattr(agent, "_fallback_activated", False):
        rt[PRIMARY_VERDICTS_KEY] = {"base_url": route_endpoint(agent), "values": snapshot_route_verdicts(agent)}
    return rt


def save_primary_route_verdicts(agent: Any) -> None:
    """Keep the primary route's verdicts while a fallback runs, so restoring the primary does not
    re-learn each one with a failed request. Only the hop that leaves the primary saves."""
    _stamp_primary_verdicts(agent, getattr(agent, "_primary_runtime", None))


def restore_primary_route_verdicts(agent: Any, rt: dict[str, Any]) -> None:
    """Put back what ``save_primary_route_verdicts`` kept in ``rt``, once the primary (and its
    credential pool entry) is reinstalled, and only on the endpoint that earned them."""
    saved = rt.get(PRIMARY_VERDICTS_KEY)
    if saved and saved.get("base_url") == route_endpoint(agent):
        apply_route_verdicts(agent, saved.get("values") or {})
    rt.pop(PRIMARY_VERDICTS_KEY, None)


def primary_runtime_for_restore(agent: Any) -> Any:
    """A copy of ``agent._primary_runtime`` for a ``/model ... --once`` restore, carrying the
    primary's current verdicts (the live ones when the agent is on its primary right now)."""
    return _stamp_primary_verdicts(agent, copy.deepcopy(getattr(agent, "_primary_runtime", None)))
