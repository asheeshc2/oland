"""Pure rejection primitives: no agent, lifecycle state or provider calls required."""

from copy import deepcopy
from dataclasses import FrozenInstanceError, asdict

import httpx
import pytest
from openai import APIConnectionError, APIStatusError, APITimeoutError, NOT_GIVEN, omit

from agent.transports.rejection import (
    RejectionRequestProjection,
    classify_stream_control_rejection,
    project_rejection_request,
)


def status_error(body, status=400):
    request = httpx.Request("POST", "https://provider.invalid/v1/chat/completions")
    return APIStatusError("untrusted prose", response=httpx.Response(status, request=request), body=body)


@pytest.mark.parametrize("controls,present,usage", [
    ({}, False, "absent"),
    ({"stream_options": NOT_GIVEN}, False, "absent"),
    ({"stream_options": {}}, True, "absent"),
    ({"stream_options": {"include_usage": False}}, True, "false"),
    ({"stream_options": {"include_usage": True}}, True, "true"),
])
def test_projection_preserves_presence_without_retaining_content(controls, present, usage):
    request = {"model": "unlisted/model", "stream": True, "messages": [{"content": "private"}], **controls}
    projection = project_rejection_request(request)
    assert asdict(projection) == {
        "model": "unlisted/model", "stream": True, "stream_options_present": present, "include_usage": usage,
    }
    with pytest.raises(FrozenInstanceError):
        projection.include_usage = "true"
    request["messages"][0]["content"] = "changed"
    assert projection == RejectionRequestProjection("unlisted/model", True, present, usage)


@pytest.mark.parametrize("options,present,usage", [
    ({}, True, "absent"), ({"include_usage": False}, True, "false"),
    ({"include_usage": True}, True, "true"), (omit, False, "absent"),
])
def test_extra_body_overrides_shallowly_without_mutating_request(options, present, usage):
    request = {
        "model": "typed", "stream": False, "stream_options": {"include_usage": True},
        "messages": [{"role": "user", "content": "private prompt"}],
        "extra_body": {"model": "effective", "stream": True, "stream_options": options},
    }
    before = deepcopy(request)
    # SDK sentinels have identity equality; preserve the sentinel in the comparison copy.
    if options is omit:
        before["extra_body"]["stream_options"] = omit
    projection = project_rejection_request(request)
    assert request == before
    assert projection == RejectionRequestProjection("effective", True, present, usage)
    request["extra_body"]["stream_options"] = {"include_usage": not (usage == "true")}
    assert projection.include_usage == usage


@pytest.mark.parametrize("override", [
    {"model": None}, {"model": ""}, {"stream": 1}, {"stream": False},
    {"stream_options": None}, {"stream_options": []}, {"stream_options": omit},
    {"stream_options": {"include_usage": None}}, {"stream_options": {"include_usage": 1}},
    {"stream_options": {"include_usage": "false"}}, {"stream_options": {"unexpected": True}},
    {"extra_body": []}, {"extra_body": {"stream_options": {"include_usage": []}}},
    {"extra_headers": {"Authorization": "private"}}, {"extra_query": {"api_key": "private"}},
])
def test_malformed_or_identity_changing_request_is_ineligible(override):
    assert project_rejection_request({"model": "m", "stream": True, **override}) is None


@pytest.mark.parametrize("status", [400, 422])
@pytest.mark.parametrize("kind", ["unsupported_parameter", "unknown_parameter", "extra_forbidden"])
@pytest.mark.parametrize("control", ["stream_options", "stream_options.include_usage"])
@pytest.mark.parametrize("envelope", ["flat", "error", "detail"])
def test_exact_structured_attribution_without_an_agent(status, kind, control, envelope):
    entry = {"code": kind, "param": control}
    bodies = {"flat": entry, "error": {"error": entry}, "detail": {"detail": [entry]}}
    projection = project_rejection_request({"model": "m", "stream": True, "stream_options": {"include_usage": False}})
    result = classify_stream_control_rejection(status_error(bodies[envelope], status), projection)
    assert result == (control, status, kind)
    bodies[envelope].clear()
    assert result == (control, status, kind)  # The result retains no error payload.


@pytest.mark.parametrize("body", [
    {"message": "unsupported_parameter stream_options"},
    {"code": "unsupported_parameter", "param": "temperature"},
    {"code": "unsupported_parameter", "param": None},
    {"code": "unsupported_parameter", "param": "stream_options", "loc": ["body", "temperature"]},
    {"code": "unsupported_parameter", "param": "stream_options",
     "error": {"code": "unsupported_parameter", "param": "stream_options"}},
    {"code": None, "type": "unsupported_parameter", "param": "stream_options"},
    {"detail": [{"code": "unknown_parameter", "param": "stream_options"},
                {"code": "unsupported_parameter", "param": "stream_options"}]},
])
def test_ambiguous_or_unstructured_attribution_is_not_evidence(body):
    projection = RejectionRequestProjection("m", True, True, "true")
    assert classify_stream_control_rejection(status_error(body), projection) is None


def test_location_only_duplicates_are_accepted_but_absent_controls_are_not():
    entry = {"type": "extra_forbidden", "loc": ["body", "stream_options", "include_usage"]}
    error = status_error({"request_id": "benign", "detail": [entry, dict(entry)]}, 422)
    assert classify_stream_control_rejection(error, RejectionRequestProjection("m", True, True, "false")) == (
        "stream_options.include_usage", 422, "extra_forbidden")
    assert classify_stream_control_rejection(error, RejectionRequestProjection("m", True, True, "absent")) is None
    assert classify_stream_control_rejection(error, RejectionRequestProjection("m", True, False, "absent")) is None


@pytest.mark.parametrize("status", [200, 401, 403, 408, 429, 500, 503])
def test_ineligible_http_statuses_are_not_evidence(status):
    error = status_error({"code": "unsupported_parameter", "param": "stream_options"}, status)
    assert classify_stream_control_rejection(error, RejectionRequestProjection("m", True, True, "absent")) is None


def test_transport_exceptions_prose_and_redirects_are_not_evidence():
    request = httpx.Request("POST", "https://provider.invalid/v1/chat/completions")
    errors = [
        RuntimeError("HTTP 400 unsupported_parameter stream_options"), TimeoutError("stream_options"),
        httpx.ReadTimeout("stream_options", request=request), httpx.ConnectError("stream_options", request=request),
        APITimeoutError(request=request), APIConnectionError(request=request),
    ]
    redirected = status_error({"code": "unsupported_parameter", "param": "stream_options"})
    redirected.response.history = [httpx.Response(307, request=request)]
    for error in [*errors, redirected]:
        assert classify_stream_control_rejection(error, RejectionRequestProjection("m", True, True, "true")) is None


def test_existing_import_paths_share_the_same_type_and_semantics():
    from agent.chat_completion_helpers import _rejection_request_projection, _structured_stream_control_rejection
    from agent.route_verdicts import RejectionRequestProjection as LegacyProjection

    request = {"model": "custom/model", "stream": True, "stream_options": {"include_usage": False}}
    shared = project_rejection_request(request)
    legacy = _rejection_request_projection(request)
    assert type(shared) is type(legacy) is LegacyProjection
    assert legacy == LegacyProjection("custom/model", True, True, "false")
    assert asdict(shared) == asdict(legacy)
    error = status_error({"code": "unknown_parameter", "param": "stream_options.include_usage"})
    assert _structured_stream_control_rejection(error, legacy) == classify_stream_control_rejection(error, shared) == (
        "stream_options.include_usage", 400, "unknown_parameter")
