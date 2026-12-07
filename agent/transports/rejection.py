"""Pure rejection observation for OpenAI-compatible chat-completion transports.

Provider-independent within this wire protocol: no agent, route state, publication,
configuration or I/O. SDK error types and omission semantics remain deliberately
strict; other protocols require their own explicit adapters, not duck-typed errors.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from openai import APIStatusError, NotGiven, Omit

__all__ = ["RejectionRequestProjection", "classify_stream_control_rejection", "project_rejection_request"]


@dataclass(frozen=True, slots=True)
class RejectionRequestProjection:
    model: str
    stream: bool
    stream_options_present: bool
    include_usage: Literal["absent", "false", "true"]


def _static_request_options(kwargs: dict) -> bool:
    if type(kwargs) is not dict:
        return False
    headers = kwargs.get("extra_headers")
    if not isinstance(headers, NotGiven) and headers is not None:
        if type(headers) is not dict or any(str(k).lower() in ("authorization", "api-key", "x-api-key") for k in headers):
            return False
    query = kwargs.get("extra_query")
    if query is not None and not isinstance(query, NotGiven) and query != {}:
        return False
    return True


def _effective_rejection_fields(kwargs: dict) -> dict | None:
    """Allowlisted SDK fields after its shallow extra_body merge and root omission."""
    extra = kwargs.get("extra_body")
    if extra is None or isinstance(extra, NotGiven):
        extra = {}
    if type(extra) is not dict:
        return None
    fields = {}
    for name in ("model", "stream", "stream_options"):
        if name in extra:
            value = extra[name]
            if isinstance(value, Omit):
                continue  # SDK _merge_mappings removes root Omit entries after overriding.
        else:
            if name not in kwargs or isinstance(kwargs[name], NotGiven):
                continue
            value = kwargs[name]
            if isinstance(value, Omit):
                return None  # Do not guess omission on a typed SDK argument.
        fields[name] = value
    return fields


def project_rejection_request(kwargs: dict) -> RejectionRequestProjection | None:
    """Return a detached control projection after the SDK shallow extra_body merge.

    Only model, streaming and presence-aware usage controls are retained. Invalid
    values or request-local credential overrides are ineligible; input is unchanged.
    """
    if not _static_request_options(kwargs):
        return None
    fields = _effective_rejection_fields(kwargs)
    if fields is None:
        return None
    model, stream = fields.get("model"), fields.get("stream")
    if type(model) is not str or not model or type(stream) is not bool or not stream:
        return None
    present = "stream_options" in fields
    options = fields.get("stream_options", {})
    if type(options) is not dict or any(k != "include_usage" for k in options):
        return None
    usage = "absent"
    if "include_usage" in options:
        value = options["include_usage"]
        if type(value) is not bool:
            return None
        usage = "true" if value else "false"
    return RejectionRequestProjection(model, stream, present, usage)


_STREAM_CONTROL_REJECTION_KINDS = ("unsupported_parameter", "unknown_parameter", "extra_forbidden")
_GENERIC_REJECTION_ERROR_TYPES = ("invalid_request_error", "validation_error")


def _structured_rejection_entries(body: dict) -> list | None:
    """Select one attribution envelope; never merge outer and inner claims.

    Wrapped errors may carry ordinary metadata and a generic error category,
    but code/param/loc belong only to their entries, even when repeated exactly.
    """
    if "detail" not in body and "error" not in body:
        return [body]
    if any(name in body for name in ("code", "param", "loc")):
        return None
    if "type" in body and body["type"] not in _GENERIC_REJECTION_ERROR_TYPES:
        return None
    if "detail" in body:
        if "error" in body or type(body["detail"]) is not list or not body["detail"]:
            return None
        return body["detail"]
    return [body["error"]]


def _structured_rejection_kind(entry: dict) -> str | None:
    """A present code is authoritative, including an invalid/null code.

    Type supplies the kind only without code. Alongside code, type must either
    agree or be a known generic category; other types are not assumed benign.
    """
    kind = entry.get("code", entry.get("type"))
    if type(kind) is not str or kind not in _STREAM_CONTROL_REJECTION_KINDS:
        return None
    if "type" in entry and entry["type"] != kind and entry["type"] not in _GENERIC_REJECTION_ERROR_TYPES:
        return None
    return kind


def _exact_rejected_control(entry: dict) -> str | None:
    locations = {
        ("body", "stream_options"): "stream_options",
        ("body", "stream_options", "include_usage"): "stream_options.include_usage",
    }
    control = entry.get("param")
    if "param" in entry and type(control) is not str:
        return None  # A malformed/null param is not a location-only error.
    if "loc" in entry:
        loc = entry["loc"]
        if type(loc) not in (list, tuple) or not all(type(part) is str for part in loc):
            return None
        located = locations.get(tuple(loc))
        if located is None or (control is not None and control != located):
            return None
        control = located
    if control not in ("stream_options", "stream_options.include_usage"):
        return None
    return control


def classify_stream_control_rejection(exc: Exception, projection: RejectionRequestProjection) -> tuple | None:
    """Deliberately stricter than recovery: only exact structured attribution is evidence."""
    if not isinstance(exc, APIStatusError) or exc.status_code not in (400, 422) or type(exc.body) is not dict:
        return None
    if exc.response.history:
        return None  # A redirected request no longer attests the bound endpoint/credential route.
    entries = _structured_rejection_entries(exc.body)
    if entries is None:
        return None
    matches = set()
    for entry in entries:
        if type(entry) is not dict or "error" in entry or "detail" in entry:
            return None
        kind = _structured_rejection_kind(entry)
        if kind is None:
            return None
        control = _exact_rejected_control(entry)
        if control is None:
            return None
        if not projection.stream_options_present or (control.endswith(".include_usage") and projection.include_usage == "absent"):
            return None
        matches.add((control, exc.status_code, kind))
    return next(iter(matches)) if len(matches) == 1 else None
