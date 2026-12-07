"""Isolated auxiliary evidence contracts, without physical provider-call integration."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError, asdict, fields, replace
import json
import threading
from uuid import UUID

import httpx
import pytest
from openai import APIConnectionError, APIStatusError, APITimeoutError

from agent import route_verdicts as main_evidence
from agent.transports import auxiliary_evidence as auxiliary
from agent.transports.rejection import RejectionRequestProjection, project_rejection_request
from tests.agent.test_route_rejection_evidence import (
    agent_factory,
    assert_no_swallowed_observer_errors,
    observe,
)


@pytest.fixture
def identity():
    return auxiliary.AuxiliaryIdentity(
        auxiliary_task="compression", provider="custom", model="custom/model",
        api_mode="chat_completions",
        endpoint_reference=auxiliary.endpoint_reference("https://provider.invalid/private-tenant/v1"),
        credential_scope="profile-a/pool-a", credential_identity="a1b2c3",
    )


def status_error(body=None, status=400):
    request = httpx.Request("POST", "https://provider.invalid/private-tenant/v1/chat/completions",
                            headers={"Authorization": "Bearer secret-header-canary"})
    response = httpx.Response(status, request=request)
    return APIStatusError("private-exception-canary", response=response, body=(
        {"code": "unsupported_parameter", "param": "stream_options"} if body is None else body))


def record(identity, attempt=1, *, error=None, projection=None):
    if projection is None:
        projection = project_rejection_request({
            "model": identity.model, "stream": True, "stream_options": {"include_usage": True}})
    return auxiliary.auxiliary_rejection(
        identity, projection, status_error() if error is None else error,
        physical_attempt_id=str(UUID(int=attempt)), request_id="logical-request-a")


def test_immutable_records_and_snapshots_retain_no_payloads(identity):
    body = {"code": "unknown_parameter", "param": "stream_options", "message": "private-body-canary"}
    request = {"model": identity.model, "stream": True, "stream_options": {"include_usage": False},
               "messages": [{"role": "user", "content": "private-prompt-canary"}]}
    result = record(identity, error=status_error(body), projection=project_rejection_request(request))
    assert result is not None
    store = auxiliary.AuxiliaryEvidenceStore()
    assert store.publish(result)
    snapshot = store.snapshot()
    serialized = json.dumps(asdict(result))
    for value in ("private-body-canary", "private-prompt-canary", "private-exception-canary",
                  "secret-header-canary", "private-tenant", "https://", "Authorization"):
        assert value not in serialized
    body.clear()
    request["messages"][0]["content"] = "changed"
    request["stream_options"]["include_usage"] = True
    assert json.dumps(asdict(result)) == serialized
    assert result.include_usage == "false"
    with pytest.raises(FrozenInstanceError):
        result.verification_status = "verified"
    with pytest.raises(FrozenInstanceError):
        result.identity.model = "changed"
    with pytest.raises(TypeError):
        snapshot[0] = result
    assert not hasattr(result, "__dict__")
    assert not hasattr(result.identity, "__dict__")
    assert store.publish(record(identity, 2))
    assert snapshot == (result,)


def test_only_shared_classifier_can_create_records(identity, monkeypatch):
    real_classifier = auxiliary.classify_stream_control_rejection
    calls = []

    def classify(error, projection):
        calls.append((error, projection))
        return real_classifier(error, projection)

    monkeypatch.setattr(auxiliary, "classify_stream_control_rejection", classify)
    result = record(identity)
    assert result is not None and len(calls) == 1
    assert result.verification_status == "observed_rejection"
    assert record(identity, error=("stream_options", 400, "unsupported_parameter")) is None
    with pytest.raises(TypeError):
        auxiliary.AuxiliaryRejectionEvidence()
    with pytest.raises(TypeError):
        replace(result, verification_status="verified")
    monkeypatch.setattr(auxiliary, "classify_stream_control_rejection", lambda *_: None)
    assert record(identity) is None


@pytest.mark.parametrize("name,value", [
    ("auxiliary_task", "title"), ("provider", "another-provider"), ("model", "another/model"),
    ("endpoint_reference", auxiliary.endpoint_reference("https://provider.invalid/other-tenant/v1")),
    ("credential_scope", "profile-b/pool-a"), ("credential_identity", "d4e5f6"),
])
def test_full_identity_isolation_without_inference(identity, name, value):
    other = replace(identity, **{name: value})
    first, second = record(identity, 1), record(other, 2)
    assert first is not None and second is not None
    store = auxiliary.AuxiliaryEvidenceStore()
    assert store.publish(first) and store.publish(second)
    assert store.snapshot(identity) == (first,)
    assert store.snapshot(other) == (second,)
    assert first.request_id == second.request_id
    assert first.physical_attempt_id != second.physical_attempt_id


@pytest.mark.parametrize("mode", ["responses", "codex_responses", "anthropic", "unknown", ""])
def test_other_protocols_cannot_inherit_chat_evidence(identity, mode):
    store = auxiliary.AuxiliaryEvidenceStore()
    assert store.publish(record(identity))
    other = replace(identity, api_mode=mode)
    assert record(other) is None
    assert store.snapshot(other) == ()


@pytest.mark.parametrize("name", [field.name for field in fields(auxiliary.AuxiliaryIdentity)])
@pytest.mark.parametrize("value", [None, "", "unknown", "auto", [], {}])
def test_missing_malformed_or_ambiguous_identity_fails_closed(identity, name, value):
    invalid = replace(identity, **{name: value})
    projection = project_rejection_request({"model": identity.model, "stream": True, "stream_options": {}})
    assert record(invalid, projection=projection) is None
    assert auxiliary.AuxiliaryEvidenceStore().snapshot(invalid) == ()


@pytest.mark.parametrize("invalid", [None, {}, object.__new__(auxiliary.AuxiliaryIdentity)])
def test_wrong_or_incomplete_identity_type_fails_closed(invalid):
    assert auxiliary.auxiliary_rejection(
        invalid, RejectionRequestProjection("model", True, True, "true"), status_error(),
        physical_attempt_id=str(UUID(int=1))) is None


@pytest.mark.parametrize("attempt", [None, "", "request-1", "1", str(UUID(int=0)), [], {}])
def test_physical_identity_is_not_a_logical_request_number(identity, attempt):
    assert auxiliary.auxiliary_rejection(
        identity, RejectionRequestProjection(identity.model, True, True, "true"), status_error(),
        physical_attempt_id=attempt) is None


def test_optional_logical_request_id_is_separate_from_required_attempt_id(identity):
    projection = RejectionRequestProjection(identity.model, True, True, "false")
    result = auxiliary.auxiliary_rejection(
        identity, projection, status_error(), physical_attempt_id=str(UUID(int=1)))
    assert result is not None and result.request_id is None
    for invalid in ([], {}, "", "private prompt with spaces"):
        assert auxiliary.auxiliary_rejection(
            identity, projection, status_error(), physical_attempt_id=str(UUID(int=2)),
            request_id=invalid) is None


@pytest.mark.parametrize("override", [
    {"extra_headers": {"Authorization": "Bearer secret-header-canary"}},
    {"extra_query": {"api_key": "secret-query-canary"}},
])
def test_request_local_credentials_cannot_inherit_declared_identity(identity, override):
    projection = project_rejection_request({
        "model": identity.model, "stream": True, "stream_options": {"include_usage": True}, **override})
    assert projection is None
    assert auxiliary.auxiliary_rejection(
        identity, projection, status_error(), physical_attempt_id=str(UUID(int=1))) is None


@pytest.mark.parametrize("projection", [
    None, {}, object.__new__(RejectionRequestProjection),
    RejectionRequestProjection("wrong-model", True, True, "true"),
    RejectionRequestProjection("custom/model", False, True, "true"),
    RejectionRequestProjection("custom/model", 1, True, "true"),
    RejectionRequestProjection("custom/model", True, 1, "true"),
    RejectionRequestProjection("custom/model", True, False, "true"),
    RejectionRequestProjection("custom/model", True, True, True),
    RejectionRequestProjection("custom/model", True, True, "unknown"),
])
def test_malformed_or_mismatched_projection_fails_closed(identity, projection):
    assert auxiliary.auxiliary_rejection(
        identity, projection, status_error(), physical_attempt_id=str(UUID(int=1))) is None


@pytest.mark.parametrize("options,usage", [({}, "absent"), ({"include_usage": False}, "false"),
                                          ({"include_usage": True}, "true")])
@pytest.mark.parametrize("control", ["stream_options", "stream_options.include_usage"])
@pytest.mark.parametrize("kind", ["unsupported_parameter", "unknown_parameter", "extra_forbidden"])
@pytest.mark.parametrize("status", [400, 422])
def test_exact_classifier_result_and_presence_states(identity, options, usage, control, kind, status):
    projection = project_rejection_request({
        "model": "configured-model", "stream": False,
        "extra_body": {"model": identity.model, "stream": True, "stream_options": options}})
    result = record(identity, projection=projection, error=status_error({"code": kind, "param": control}, status))
    if control.endswith(".include_usage") and usage == "absent":
        assert result is None
    else:
        assert result is not None
        assert (result.rejected_control, result.http_status, result.rejection_kind) == (control, status, kind)
        assert result.stream_options_present is True
        assert result.include_usage == usage


@pytest.mark.parametrize("body", [
    {}, [], "unsupported_parameter stream_options", {"message": "unsupported stream_options"},
    {"code": "unknown_parameter", "param": "temperature"},
    {"code": "unknown_parameter", "param": None},
    {"code": "unknown_parameter", "param": "stream_options", "loc": ["body", "temperature"]},
    {"code": "unknown_parameter", "error": {"code": "unknown_parameter", "param": "stream_options"}},
    {"detail": [{"code": "unknown_parameter", "param": "stream_options"},
                {"code": "unsupported_parameter", "param": "stream_options"}]},
])
def test_malformed_ambiguous_and_unstructured_rejections_create_no_record(identity, body):
    assert record(identity, error=status_error(body)) is None


@pytest.mark.parametrize("status", [200, 301, 307, 401, 403, 408, 429, 500, 503])
def test_unrelated_statuses_and_success_create_no_record(identity, status):
    assert record(identity, error=status_error(status=status)) is None


def test_transport_errors_redirects_and_absent_controls_create_no_record(identity):
    request = httpx.Request("POST", "https://provider.invalid/v1/chat/completions")
    errors = [RuntimeError("unsupported_parameter stream_options"), TimeoutError("timeout"),
              APIConnectionError(request=request), APITimeoutError(request=request),
              httpx.ConnectError("connection", request=request), httpx.ReadTimeout("timeout", request=request)]
    redirected = status_error()
    redirected.response.history = [httpx.Response(307, request=request)]
    for error in [*errors, redirected]:
        assert record(identity, error=error) is None
    assert record(identity, projection=RejectionRequestProjection(identity.model, True, False, "absent")) is None


@pytest.mark.parametrize("url", [None, "", "relative/path", "ftp://provider.invalid/v1",
    "https://user:secret@provider.invalid/v1", "https://user@provider.invalid/v1",
    "https://provider.invalid/v1?token=secret", "https://provider.invalid/v1?",
    "https://provider.invalid/v1#secret", "https://provider.invalid/v1#",
    " https://provider.invalid/v1", "https://provider.invalid/\npath", "https://provider.invalid/\\path",
    "https://provider.invalid:bad/v1", "https://[bad/v1", "https:///v1"])
def test_endpoint_reference_rejects_secrets_and_ambiguous_urls(url):
    assert auxiliary.endpoint_reference(url) is None


def test_endpoint_digest_distinguishes_deployments_without_raw_paths():
    first = auxiliary.endpoint_reference("https://PROVIDER.invalid:443/private-tenant/v1")
    assert first == auxiliary.endpoint_reference("https://provider.invalid/private-tenant/v1")
    assert first is not None and "private-tenant" not in first
    for url in ("http://provider.invalid/private-tenant/v1", "https://provider.invalid:8443/private-tenant/v1",
                "https://another.invalid/private-tenant/v1", "https://provider.invalid/other-tenant/v1",
                "https://provider.invalid/private-tenant/v1/"):
        assert auxiliary.endpoint_reference(url) != first


def test_bounded_drop_new_retention_and_lifetime_duplicate_rejection(identity):
    store = auxiliary.AuxiliaryEvidenceStore()
    retained = tuple(record(identity, n + 1) for n in range(auxiliary.AUXILIARY_EVIDENCE_CAPACITY))
    for entry in retained:
        assert store.publish(entry)
    assert store.snapshot() == retained
    assert not store.publish(record(identity, auxiliary.AUXILIARY_EVIDENCE_CAPACITY + 1))
    assert not store.publish(retained[0])
    assert store.snapshot() == retained


def test_first_physical_publication_wins_across_identity_conflicts(identity):
    store = auxiliary.AuxiliaryEvidenceStore()
    original = record(identity)
    assert store.publish(original)
    assert not store.publish(record(identity))
    other = replace(identity, provider="fallback-provider")
    assert not store.publish(record(other))  # Reused physical UUID is a conflict, not replacement.
    assert store.snapshot() == (original,)
    assert store.snapshot(other) == ()
    assert store.publish(record(other, 2))
    assert len(store.snapshot()) == 2


@pytest.mark.parametrize("invalid", [None, {}, (), "record", object.__new__(auxiliary.AuxiliaryRejectionEvidence)])
def test_store_rejects_wrong_or_incomplete_records(invalid):
    store = auxiliary.AuxiliaryEvidenceStore()
    assert store.publish(invalid) is False
    assert store.snapshot() == ()


@pytest.mark.parametrize("name,value", [
    ("identity", None), ("physical_attempt_id", "logical-id"), ("request_id", []),
    ("verification_status", "verified"), ("rejected_control", "temperature"),
    ("rejection_kind", "success"), ("http_status", 200), ("stream_options_present", False),
    ("include_usage", []), ("observed_at", "not-a-time"), ("observed_at", "2026-01-01T00:00:00"),
])
def test_store_rejects_invalid_record_values(identity, name, value):
    # Simulate malformed/deserialized input; normal constructors cannot produce it.
    invalid = record(identity)
    object.__setattr__(invalid, name, value)
    assert auxiliary.AuxiliaryEvidenceStore().publish(invalid) is False


def test_concurrent_readers_and_duplicate_writers_have_atomic_snapshots(identity):
    store = auxiliary.AuxiliaryEvidenceStore()
    workers = 8
    start = threading.Barrier(workers)

    def publish_and_read(worker):
        start.wait(timeout=10)
        accepted = 0
        for attempt in range(1, 33):
            accepted += store.publish(record(identity, attempt))
            snapshot = store.snapshot()
            ids = [entry.physical_attempt_id for entry in snapshot]
            assert len(ids) == len(set(ids))
            assert len(ids) <= auxiliary.AUXILIARY_EVIDENCE_CAPACITY
            assert all(entry.identity == identity for entry in snapshot)
        return accepted

    with ThreadPoolExecutor(max_workers=workers) as executor:
        accepted = list(executor.map(publish_and_read, range(workers)))
    assert sum(accepted) == 32
    assert {entry.physical_attempt_id for entry in store.snapshot()} == {str(UUID(int=n)) for n in range(1, 33)}


def test_main_and_auxiliary_channels_cannot_publish_into_each_other(identity, agent_factory):
    agent = agent_factory()
    agent._stream_options_unsupported = False
    main_before = observe(agent)
    assert len(main_before) == 1
    store = auxiliary.AuxiliaryEvidenceStore()
    auxiliary_record = record(identity)
    assert store.publish(auxiliary_record)
    assert main_evidence.get_runtime_rejection_evidence(agent) == main_before
    assert agent._stream_options_unsupported is False
    assert not store.publish(main_before[0])
    snapshot = store.snapshot()
    main_after = observe(agent, request_id="another-logical-request", options={"include_usage": False})
    assert len(main_after) == 2
    assert store.snapshot() == snapshot
    assert all(type(entry) is main_evidence.RuntimeRejectionEvidence for entry in main_after)
    assert all(type(entry) is auxiliary.AuxiliaryRejectionEvidence for entry in snapshot)
