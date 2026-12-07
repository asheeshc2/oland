"""Phase 2B-1 evidence contracts; SDK traffic terminates in an in-process stub.

The transport method is stubbed instead of the coherence predicate: an arbitrary
MockTransport is deliberately ineligible in production. No model API is contacted.
"""

from contextlib import ExitStack, contextmanager
from copy import deepcopy
from dataclasses import FrozenInstanceError, asdict, dataclass
import json
import sys
from types import MethodType, SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from openai import APIConnectionError, APIStatusError, APITimeoutError, NOT_GIVEN, OpenAI, omit

from agent import route_verdicts as evidence
from agent.chat_completion_helpers import (
    _StreamingCall,
    _rejection_request_projection,
    _structured_stream_control_rejection,
)


@pytest.fixture(autouse=True)
def assert_no_swallowed_observer_errors(monkeypatch):
    """An empty result must mean rejection, not the observer's fail-open handler.

    Trace only exceptions reaching the real observer frame, including failures in
    its collaborators. The thread-local tracer is restored after each invocation;
    checking at teardown also reports failures from production worker threads.
    """
    observe_error = _StreamingCall._observe_stream_control_rejection
    failures = []

    def checked_observer(call, error):
        previous = sys.gettrace()

        def trace(frame, event, arg):
            if frame.f_code is observe_error.__code__:
                if event == "exception" and isinstance(arg[1], Exception):
                    failures.append(arg[1])
                return trace
            return previous(frame, event, arg) if previous else None

        sys.settrace(trace)
        try:
            return observe_error(call, error)
        finally:
            sys.settrace(previous)

    monkeypatch.setattr(_StreamingCall, "_observe_stream_control_rejection", checked_observer)
    yield
    assert not failures, f"Observer swallowed internal exceptions: {failures!r}"


def _status_error(body=None, status=400):
    if body is None:
        body = {"code": "unsupported_parameter", "param": "stream_options"}
    request = httpx.Request("POST", "https://route.invalid/v1/chat/completions")
    response = httpx.Response(status, request=request)
    return APIStatusError("synthetic rejection", response=response, body=body)


@pytest.fixture
def agent_factory(monkeypatch, tmp_path):
    """Real SDK identity without agent initialization or configuration lookups."""
    def no_network(_transport, _request):
        raise AssertionError("Unexpected SDK submission: install an explicit response stub")

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", no_network)
    monkeypatch.setattr(evidence, "hermes_home_key", lambda: str(tmp_path))
    with ExitStack() as clients:
        def make_agent(*, key="test-key-a", endpoint="https://route.invalid/v1"):
            http_client = httpx.Client(transport=httpx.HTTPTransport(retries=0), trust_env=False)
            client = clients.enter_context(OpenAI(
                api_key=key, base_url=endpoint, max_retries=0,
                organization="test-org", project="test-project", http_client=http_client,
            ))
            agent = SimpleNamespace(
                provider="custom", requested_provider="operator-alias", model="arbitrary/model-v2",
                api_mode="chat_completions", api_key=key, base_url=endpoint, client=client,
                session_id="session-a", _session_reset_epoch=3, _route_visit=7,
                _client_kwargs={"api_key": key, "base_url": endpoint},
                _credential_pool_entry_id=None, _credential_pool=None,
            )
            evidence.initialize_runtime_rejection_evidence(agent)
            return agent
        yield make_agent


def capture_call(agent, scope, token, *, options=None, client=None):
    """Capture a physical attempt using the real client-coherence checks."""
    kwargs = {"model": agent.model, "stream": True,
              "stream_options": {"include_usage": True} if options is None else options}
    call = _StreamingCall(agent, kwargs, None)
    call._rejection_scope, call._rejection_token = scope, token
    number = call._start_stream_attempt()
    projection = _rejection_request_projection(kwargs)
    assert projection is not None
    call._rejection_attempt = evidence.capture_runtime_rejection_attempt(
        agent, scope, agent.client if client is None else client, projection, number, token)
    return call


@contextmanager
def active_call(agent, *, options=None, request_id="request-a", client=None):
    """Drive the existing capture/publication seams without starting the full turn loop."""
    with evidence.runtime_rejection_request(agent, request_id):
        with evidence.runtime_rejection_stream(agent) as (scope, token):
            yield capture_call(agent, scope, token, options=options, client=client)


def observe(agent, **kwargs):
    with active_call(agent, **kwargs) as call:
        call._observe_stream_control_rejection(_status_error())
    return evidence.get_runtime_rejection_evidence(agent)


def test_record_is_frozen_slotted_detached_and_accessor_is_immutable(agent_factory):
    agent = agent_factory()
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    assert evidence.get_runtime_rejection_evidence(SimpleNamespace()) == ()
    with active_call(agent) as call:
        assert call._rejection_attempt is not None
        call._observe_stream_control_rejection(_status_error())
        snapshot = evidence.get_runtime_rejection_evidence(agent)
        record, = snapshot
        with pytest.raises(FrozenInstanceError):
            record.submitted_model = "changed"
        with pytest.raises(TypeError):
            snapshot[0] = record
        assert not hasattr(record, "__dict__")
        assert all(type(value) in (str, int, bool, type(None)) for value in asdict(record).values())
        serialized = json.dumps(asdict(record))
        assert agent.api_key not in serialized
        assert "synthetic rejection" not in serialized
        assert record.source == "runtime_observed"
        assert record.verification_status == "observed_rejection"
        assert record.origin == "chat_completions.create"
    with evidence.runtime_evidence_transition(agent) as transition:
        agent.model = "another/model"
        transition.complete()
    assert evidence.get_runtime_rejection_evidence(agent) == ()
    assert snapshot == (record,)
    assert record.submitted_model == "arbitrary/model-v2"


def test_record_identifies_the_exact_request_route_and_session(agent_factory):
    agent = agent_factory(endpoint="https://route.invalid:8443/private/v1")
    with active_call(agent, request_id="request-42") as call:
        call._observe_stream_control_rejection(_status_error())
    record, = evidence.get_runtime_rejection_evidence(agent)
    assert (record.provider, record.requested_provider, record.submitted_model) == (
        "custom", "operator-alias", "arbitrary/model-v2")
    assert record.endpoint_reference == "https://route.invalid:8443"
    assert record.api_mode == "chat_completions"
    assert record.profile_key == evidence.hermes_home_key()
    assert (record.session_id, record.session_reset_epoch, record.route_visit) == ("session-a", 3, 7)
    assert (record.api_request_id, record.stream_attempt_id) == ("request-42", 1)
    assert record.owner_id and record.attempt_started_at and record.observed_at
    assert record.credential_pool_entry_id is None


@pytest.mark.parametrize("control", ["stream_options", "stream_options.include_usage"])
@pytest.mark.parametrize("kind", ["unsupported_parameter", "unknown_parameter", "extra_forbidden"])
@pytest.mark.parametrize("status", [400, 422])
def test_exact_structured_codes_identify_only_the_submitted_control(control, kind, status):
    projection = _rejection_request_projection({
        "model": "m", "stream": True, "stream_options": {"include_usage": False}})
    error = _status_error({"error": {"code": kind, "param": control}}, status)
    assert _structured_stream_control_rejection(error, projection) == (control, status, kind)


@pytest.mark.parametrize("control,loc", [
    ("stream_options", ["body", "stream_options"]),
    ("stream_options.include_usage", ["body", "stream_options", "include_usage"]),
])
def test_pydantic_locations_and_matching_param_are_precise(control, loc):
    projection = _rejection_request_projection({
        "model": "m", "stream": True, "stream_options": {"include_usage": True}})
    entry = {"type": "extra_forbidden", "loc": loc, "param": control}
    error = _status_error({"detail": [entry]}, 422)
    assert _structured_stream_control_rejection(error, projection) == (control, 422, "extra_forbidden")


@pytest.mark.parametrize("body", [
    "unknown parameter stream_options", {}, [],
    {"message": "unsupported stream_options"},
    {"code": "validation_error", "param": "stream_options"},
    {"code": "unsupported_parameter", "param": "temperature"},
    {"code": "unsupported_parameter", "param": "stream_options.*"},
    {"code": "unsupported_parameter", "param": "STREAM_OPTIONS"},
    {"code": "unsupported_parameter", "param": ["stream_options"]},
    {"code": "unsupported_parameter"},
    {"error": "stream_options unsupported"},
    {"detail": []}, {"detail": "stream_options"}, {"detail": [None]},
    {"detail": [{"type": "extra_forbidden", "loc": ["query", "stream_options"]}]},
    {"detail": [{"type": "extra_forbidden", "loc": ["body", "stream_options", 0]}]},
    {"code": "unsupported_parameter", "param": "stream_options",
     "loc": ["body", "stream_options", "include_usage"]},
    {"error": {"code": "unsupported_parameter", "param": "stream_options"}, "code": "another"},
    {"detail": [
        {"type": "extra_forbidden", "loc": ["body", "stream_options"]},
        {"type": "extra_forbidden", "loc": ["body", "temperature"]},
    ]},
    {"detail": [
        {"type": "extra_forbidden", "loc": ["body", "stream_options"]},
        {"type": "extra_forbidden", "loc": ["body", "stream_options", "include_usage"]},
    ]},
])
def test_ambiguous_malformed_unrelated_or_unstructured_bodies_are_not_evidence(body):
    projection = _rejection_request_projection({
        "model": "m", "stream": True, "stream_options": {"include_usage": True}})
    assert _structured_stream_control_rejection(_status_error(body), projection) is None


@pytest.mark.parametrize("envelope", ["error", "detail"])
@pytest.mark.parametrize("outer", [
    {"param": "temperature"}, {"param": "stream_options"}, {"param": None},
    {"loc": ["body", "temperature"]}, {"loc": ["body", "stream_options"]}, {"loc": None},
    {"code": "unknown_parameter"}, {"code": None},
    {"type": "extra_forbidden"}, {"type": "authentication_error"}, {"type": []},
])
def test_wrapped_errors_reject_outer_attribution(agent_factory, envelope, outer):
    entry = {"code": "unknown_parameter", "param": "stream_options",
             "loc": ["body", "stream_options"]}
    body = {envelope: [entry] if envelope == "detail" else entry, **outer}
    agent = agent_factory()
    with active_call(agent) as call:
        assert call._rejection_attempt is not None
        error = _status_error(body, 422)
        assert _structured_stream_control_rejection(error, call._rejection_attempt.projection) is None
        call._observe_stream_control_rejection(error)
    assert evidence.get_runtime_rejection_evidence(agent) == ()


@pytest.mark.parametrize("envelope", ["flat", "error", "detail"])
@pytest.mark.parametrize("control,loc", [
    ("stream_options", ["body", "stream_options"]),
    ("stream_options.include_usage", ["body", "stream_options", "include_usage"]),
])
def test_location_only_rejections_allow_benign_metadata(agent_factory, envelope, control, loc):
    entry = {"type": "extra_forbidden", "loc": loc, "message": "Field rejected",
             "ctx": {"param": "metadata is not attribution"}, "request_id": "entry-id"}
    if envelope == "flat":
        body = entry
    else:
        body = {envelope: [entry] if envelope == "detail" else entry,
                "type": "validation_error", "message": "Validation failed", "request_id": "outer-id"}
    agent = agent_factory()
    with active_call(agent) as call:
        call._observe_stream_control_rejection(_status_error(body, 422))
    record, = evidence.get_runtime_rejection_evidence(agent)
    assert (record.rejected_control, record.http_status, record.rejection_kind) == (
        control, 422, "extra_forbidden")


@pytest.mark.parametrize("fields,kind", [
    ({"code": "unknown_parameter"}, "unknown_parameter"),
    ({"type": "extra_forbidden"}, "extra_forbidden"),
    ({"code": "unknown_parameter", "type": "unknown_parameter"}, "unknown_parameter"),
    ({"code": "unknown_parameter", "type": "invalid_request_error"}, "unknown_parameter"),
    ({"code": "unknown_parameter", "type": "validation_error"}, "unknown_parameter"),
    ({"code": "unknown_parameter", "type": "unsupported_parameter"}, None),
    ({"code": "unknown_parameter", "type": "authentication_error"}, None),
    ({"code": "unknown_parameter", "type": None}, None),
    ({"code": "unknown_parameter", "type": []}, None),
    ({"code": "unknown_parameter", "type": "provider_specific_unknown_type"}, None),
    ({"code": "validation_error", "type": "extra_forbidden"}, None),
    ({"code": None, "type": "extra_forbidden"}, None),
    ({"code": [], "type": "extra_forbidden"}, None),
    ({"type": "invalid_request_error"}, None),
])
def test_code_and_type_have_explicit_precedence(agent_factory, fields, kind):
    agent = agent_factory()
    with active_call(agent) as call:
        error = _status_error({**fields, "param": "stream_options"}, 422)
        expected = ("stream_options", 422, kind) if kind else None
        assert _structured_stream_control_rejection(error, call._rejection_attempt.projection) == expected
        call._observe_stream_control_rejection(error)
    records = evidence.get_runtime_rejection_evidence(agent)
    assert len(records) == (1 if kind else 0)
    if kind:
        assert records[0].rejection_kind == kind


@pytest.mark.parametrize("second_kind", ["extra_forbidden", "unknown_parameter"])
@pytest.mark.parametrize("reverse", [False, True])
def test_duplicate_entries_collapse_but_mixed_kinds_do_not(agent_factory, second_kind, reverse):
    entries = [
        {"type": "extra_forbidden", "loc": ["body", "stream_options"]},
        {"code": second_kind, "param": "stream_options", "request_id": "benign"},
    ]
    if reverse:
        entries.reverse()
    agent = agent_factory()
    with active_call(agent) as call:
        error = _status_error({"detail": entries}, 422)
        expected = ("stream_options", 422, "extra_forbidden") if second_kind == "extra_forbidden" else None
        assert _structured_stream_control_rejection(error, call._rejection_attempt.projection) == expected
        call._observe_stream_control_rejection(error)
    records = evidence.get_runtime_rejection_evidence(agent)
    assert len(records) == (1 if expected else 0)


@pytest.mark.parametrize("body", [
    {"error": {"code": "unknown_parameter", "param": "stream_options"}, "detail": []},
    {"error": {"code": "unknown_parameter", "param": "stream_options", "detail": []}},
    {"detail": [{"type": "extra_forbidden", "loc": ["body", "stream_options"], "error": {}}]},
    {"code": "unknown_parameter", "param": None, "loc": ["body", "stream_options"]},
])
def test_malformed_or_nested_attribution_cannot_publish(agent_factory, body):
    agent = agent_factory()
    with active_call(agent) as call:
        error = _status_error(body)
        assert _structured_stream_control_rejection(error, call._rejection_attempt.projection) is None
        call._observe_stream_control_rejection(error)
    assert evidence.get_runtime_rejection_evidence(agent) == ()


def test_ambiguous_evidence_does_not_change_text_based_compatibility_recovery():
    from agent.chat_completion_helpers import _rejects_stream_options

    error = _status_error({
        "param": "temperature",
        "detail": [{"type": "extra_forbidden", "loc": ["body", "stream_options"]}],
    }, 422)
    projection = _rejection_request_projection({
        "model": "m", "stream": True, "stream_options": {"include_usage": True}})
    assert _structured_stream_control_rejection(error, projection) is None
    assert _rejects_stream_options(error) is True


@pytest.mark.parametrize("status", [401, 403, 408, 429, 500, 502, 503])
def test_nonqualifying_http_status_does_not_publish(agent_factory, status):
    agent = agent_factory()
    with active_call(agent) as call:
        assert call._rejection_attempt is not None
        call._observe_stream_control_rejection(_status_error(status=status))
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        call._observe_stream_control_rejection(_status_error())
        assert len(evidence.get_runtime_rejection_evidence(agent)) == 1


@pytest.mark.parametrize("failure", [
    "prose", "timeout", "read_timeout", "connect_error", "sdk_timeout", "sdk_connection",
])
def test_timeout_transport_and_prose_errors_do_not_publish(agent_factory, failure):
    request = httpx.Request("POST", "https://route.invalid/v1/chat/completions")
    errors = {
        "prose": RuntimeError("HTTP 400 unsupported_parameter stream_options"),
        "timeout": TimeoutError("stream_options"),
        "read_timeout": httpx.ReadTimeout("stream_options", request=request),
        "connect_error": httpx.ConnectError("stream_options", request=request),
        "sdk_timeout": APITimeoutError(request=request),
        "sdk_connection": APIConnectionError(request=request),
    }
    agent = agent_factory()
    with active_call(agent) as call:
        assert call._rejection_attempt is not None
        call._observe_stream_control_rejection(errors[failure])
        assert evidence.get_runtime_rejection_evidence(agent) == ()
        call._observe_stream_control_rejection(_status_error())
        assert len(evidence.get_runtime_rejection_evidence(agent)) == 1


def test_null_body_and_redirected_response_do_not_attest_the_bound_route():
    projection = _rejection_request_projection({
        "model": "m", "stream": True, "stream_options": {"include_usage": True}})
    no_body = _status_error()
    no_body.body = None
    assert _structured_stream_control_rejection(no_body, projection) is None
    redirected = _status_error()
    redirected.response.history = [httpx.Response(307, headers={"location": "https://other.invalid/v1"})]
    assert _structured_stream_control_rejection(redirected, projection) is None


@pytest.mark.parametrize("options,present,usage", [
    (NOT_GIVEN, False, "absent"), ({}, True, "absent"),
    ({"include_usage": False}, True, "false"), ({"include_usage": True}, True, "true"),
])
def test_projection_preserves_presence_and_all_three_usage_states(options, present, usage):
    projection = _rejection_request_projection({"model": "m", "stream": True, "stream_options": options})
    assert projection == evidence.RejectionRequestProjection("m", True, present, usage)


def test_missing_control_is_not_inferred_from_the_error_message():
    missing = _rejection_request_projection({"model": "m", "stream": True})
    empty = _rejection_request_projection({"model": "m", "stream": True, "stream_options": {}})
    nested = _status_error({"code": "unknown_parameter", "param": "stream_options.include_usage"})
    assert _structured_stream_control_rejection(_status_error(), missing) is None
    assert _structured_stream_control_rejection(nested, empty) is None
    assert _structured_stream_control_rejection(_status_error(), empty) == (
        "stream_options", 400, "unsupported_parameter")


def test_extra_body_shallow_precedence_and_projection_detachment():
    kwargs = {"model": "typed", "stream": False, "stream_options": {"include_usage": True},
              "messages": [{"role": "user", "content": "private payload"}],
              "extra_body": {"model": "wire", "stream": True, "stream_options": {"include_usage": False}}}
    before = deepcopy(kwargs)
    projection = _rejection_request_projection(kwargs)
    assert kwargs == before
    assert projection == evidence.RejectionRequestProjection("wire", True, True, "false")
    kwargs["extra_body"]["stream_options"]["include_usage"] = True
    assert projection.include_usage == "false"
    assert "private payload" not in repr(projection)
    kwargs["extra_body"]["stream_options"] = {}
    assert _rejection_request_projection(kwargs).include_usage == "absent"
    kwargs["extra_body"]["stream_options"] = omit
    assert _rejection_request_projection(kwargs).stream_options_present is False


@pytest.mark.parametrize("overrides", [
    {"model": ""}, {"model": None}, {"model": 123},
    {"stream": False}, {"stream": 1}, {"stream": "true"},
    {"stream_options": None}, {"stream_options": []}, {"stream_options": True},
    {"stream_options": {"include_usage": None}}, {"stream_options": {"include_usage": 0}},
    {"stream_options": {"include_usage": "false"}}, {"stream_options": {"unknown": True}},
    {"extra_body": []}, {"extra_body": {"stream_options": None}},
    {"extra_body": {"stream": False}}, {"extra_body": {"model": None}},
    {"extra_headers": {"Authorization": "another identity"}},
    {"extra_query": {"api_key": "another identity"}},
])
def test_invalid_or_nonstreaming_effective_requests_are_ineligible(overrides):
    kwargs = {"model": "m", "stream": True, "stream_options": {"include_usage": True}, **overrides}
    assert _rejection_request_projection(kwargs) is None


@pytest.mark.parametrize("options,usage", [({}, "absent"), ({"include_usage": False}, "false"),
                                         ({"include_usage": True}, "true")])
def test_sdk_submission_and_observation_agree_after_extra_body_override(agent_factory, monkeypatch, options, usage):
    agent = agent_factory()
    sent = []

    def reject(_transport, request):
        sent.append(json.loads(request.content))
        return httpx.Response(400, json={"error": {
            "code": "unsupported_parameter", "param": "stream_options"}}, request=request)

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", reject)
    agent._create_request_openai_client = lambda **_kwargs: agent.client
    agent._touch_activity = lambda *_args: None
    kwargs = {"model": agent.model, "stream": True, "messages": [{"role": "user", "content": "hello"}],
              "extra_body": {"model": "wire-model", "stream_options": options}}
    with evidence.runtime_rejection_request(agent, "request-a"):
        with evidence.runtime_rejection_stream(agent) as (scope, token):
            call = _StreamingCall(agent, kwargs, None)
            call._rejection_scope, call._rejection_token = scope, token
            call._start_stream_attempt()
            assert call._rejection_attempt is None
            with pytest.raises(APIStatusError) as rejected:
                call._open_chat_stream(kwargs)
            call._observe_stream_control_rejection(rejected.value)
    record, = evidence.get_runtime_rejection_evidence(agent)
    assert len(sent) == 1
    assert sent[0]["model"] == record.submitted_model == "wire-model"
    assert sent[0]["stream_options"] == options
    assert record.include_usage == usage
    assert record.stream_attempt_id == 1


def test_first_observation_per_control_and_condition_is_bounded(agent_factory):
    agent = agent_factory()
    for options in ({}, {"include_usage": False}, {"include_usage": True}):
        with active_call(agent, options=options) as call:
            call._observe_stream_control_rejection(_status_error())
            call._observe_stream_control_rejection(_status_error({
                "code": "unknown_parameter", "param": "stream_options.include_usage"}))
    first = evidence.get_runtime_rejection_evidence(agent)
    expected = {("stream_options", usage) for usage in ("absent", "false", "true")}
    expected |= {("stream_options.include_usage", usage) for usage in ("false", "true")}
    assert len(first) == len(expected)
    assert {(r.rejected_control, r.include_usage) for r in first} == expected
    for _ in range(10):
        observe(agent)
    assert evidence.get_runtime_rejection_evidence(agent) == first


@pytest.mark.parametrize("options,usage", [
    ({}, "absent"), ({"include_usage": False}, "false"), ({"include_usage": True}, "true"),
])
@pytest.mark.parametrize("outer_attempts", [1, 2])
def test_main_request_publishes_sdk_rejection_after_execution_middleware(
    agent_factory, monkeypatch, options, usage, outer_attempts,
):
    """Keep the real scope, middleware dispatcher, worker, SDK and error handler.

    Request assembly and terminal error policy are outside this test's boundary.
    The watchdog is replaced by a bounded join; HTTP is an in-process transport.
    No scope, token, captured attempt, or observer invocation is supplied by the test.
    """
    from agent import conversation_loop as loop
    from agent import chat_completion_helpers as chat
    from agent.chat_completion_helpers import interruptible_streaming_api_call
    from hermes_cli import plugins
    from hermes_cli.middleware import LLM_EXECUTION_MIDDLEWARE

    agent = agent_factory()
    agent.platform = "cli"
    agent.thinking_callback = None
    agent._interrupt_requested = False
    agent._has_stream_consumers = lambda: False
    agent._has_pending_redirect = lambda: False
    agent._is_provider_stream_parse_error = lambda _error: False
    agent._create_request_openai_client = lambda **_kwargs: agent.client
    agent._close_request_openai_client = Mock()
    agent._touch_activity = Mock()
    agent._stream_diag_init = dict
    agent._interruptible_streaming_api_call = MethodType(interruptible_streaming_api_call, agent)
    original = {"model": agent.model, "messages": [{"role": "user", "content": "original"}]}
    original_snapshot = deepcopy(original)
    sent, middleware_calls, propagated = [], [], []
    captured, submitted = [], []
    capture = chat.capture_runtime_rejection_attempt

    def track_capture(*args, **kwargs):
        attempt = capture(*args, **kwargs)
        assert attempt is not None
        captured.append(attempt)
        return attempt

    monkeypatch.setattr(chat, "capture_runtime_rejection_attempt", track_capture)

    def replace_request(request, next_call):
        middleware_calls.append(deepcopy(request))
        return next_call({
            "model": "middleware-model",
            "messages": [{"role": "user", "content": "replacement"}],
            "extra_body": {"model": "wire-model", "stream_options": deepcopy(options)},
        })

    manager = SimpleNamespace(
        _middleware={LLM_EXECUTION_MIDDLEWARE: [replace_request]},
        _report_hook_failure=Mock(side_effect=AssertionError("Middleware unexpectedly failed")),
    )
    monkeypatch.setattr(plugins, "_delivery_manager", lambda: manager)

    def reject(_transport, request):
        # The real capture must precede each physical SDK send, with no phantom captures.
        assert len(captured) == len(sent) + 1
        submitted.append(captured[-1])
        sent.append(json.loads(request.content))
        return httpx.Response(400, json={"error": {
            "code": "unknown_parameter", "param": "stream_options"}}, request=request)

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", reject)

    def wait_for_worker(call):
        assert call.worker is not None
        assert call._call_done.wait(10), "Streaming worker did not finish"
        call.worker.join(timeout=10)
        assert not call.worker.is_alive()

    monkeypatch.setattr(_StreamingCall, "_monitor_loop", wait_for_worker)

    @dataclass
    class BuiltRequest:
        api_kwargs: dict
        _original_api_kwargs: dict
        _llm_middleware_trace: list

    @dataclass
    class Verdict:
        action: str
        result: object = None

    def build_request(agent):
        return BuiltRequest(deepcopy(original), deepcopy(original), [])

    def finish_error(agent, api_error):
        propagated.append(api_error)
        state.retry_count += 1
        if state.retry_count < outer_attempts:
            return Verdict("fallthrough")
        return Verdict("return", "rejection-propagated")

    monkeypatch.setattr(loop, "build_api_request", build_request)
    monkeypatch.setattr(loop, "nous_rate_limit_guard", lambda agent: Verdict("fallthrough"))
    monkeypatch.setattr(loop, "handle_api_error", finish_error)
    state = SimpleNamespace(
        retry_count=0, max_retries=outer_attempts, api_request_id="turn-a:api:1",
        _moa_prepared_request=None, _retry=SimpleNamespace(), thinking_spinner=None,
        api_call_count=1, effective_task_id="task-a", turn_id="turn-a", interrupted=False,
    )
    assert loop._run_api_retry_loop(agent, state) == "rejection-propagated"
    assert len(propagated) == outer_attempts
    assert all(isinstance(error, APIStatusError) and error.status_code == 400 for error in propagated)
    assert middleware_calls == [original_snapshot] * outer_attempts
    assert original == original_snapshot
    manager._report_hook_failure.assert_not_called()
    # Compatibility recovery retries once, then the legacy flag survives the outer retry.
    assert len(sent) == outer_attempts + 1
    assert len(captured) == len(submitted) == len(sent)
    assert [attempt.physical_id for attempt in submitted] == list(range(1, len(sent) + 1))
    assert [attempt.number for attempt in submitted] == ([1, 2] if outer_attempts == 1 else [1, 2, 1])
    assert {attempt.scope.request_id for attempt in submitted} == {state.api_request_id}
    assert len({attempt.scope.generation for attempt in submitted}) == 1
    assert len({id(attempt.scope) for attempt in submitted}) == outer_attempts
    assert agent._stream_options_unsupported is True
    record, = evidence.get_runtime_rejection_evidence(agent)
    for body, attempt in zip(sent, submitted):
        assert body["model"] == record.submitted_model == "wire-model"
        assert attempt.projection.model == body["model"]
        assert attempt.projection.include_usage == usage
        assert body["messages"] == [{"role": "user", "content": "replacement"}]
        assert body["stream"] is True
        assert body["stream_options"] == options
    assert record.include_usage == usage
    assert record.stream_options_present is True
    assert record.rejected_control == "stream_options"
    assert record.rejection_kind == "unknown_parameter"
    assert (record.api_request_id, record.stream_attempt_id) == (state.api_request_id, 1)
    assert evidence.runtime_rejection_scope(agent) is None
