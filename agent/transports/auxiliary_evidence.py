"""Isolated, opt-in auxiliary rejection records; no provider-call integration.

Callers must supply authoritative attempt metadata. The auxiliary relay's task,
provider/model labels and logical request counter alone are NOT sufficient identity.
Credential IDs must be non-secret pool-entry IDs (or equally authoritative IDs),
qualified by their profile/pool namespace. Never pass ServingCredential, a key,
declared_custom_credential_identity(), or a guessed label as credential identity.
Dynamic/keyless credentials without a proven non-secret identity are ineligible.
An ID reused after its credential changes is insufficient: the caller must supply
a revision-qualified scope/identity or decline observation. Syntax validation here
cannot establish secrecy or transport binding; those remain caller obligations.

Physical IDs are externally supplied, globally unique UUIDs for actual submissions;
this module neither captures attempts nor mints IDs. Only chat_completions is
supported by the current shared classifier. Other modes fail closed.

Each store belongs to its caller, with no global instance or main-agent reference.
Capacity policy is drop-new: once full, reject incoming records, never evict retained
ones. This preserves lifetime attempt deduplication without unbounded tombstones.
There is no reset, expiry, persistence, or background activity. Replacing the store
starts a new retention lifetime and must not be used to replay old attempts.
"""
from __future__ import annotations

from dataclasses import dataclass, fields
from datetime import UTC, datetime
import hashlib
import re
import threading
from typing import Literal
from urllib.parse import urlsplit
from uuid import UUID

from agent.transports.rejection import (
    RejectionRequestProjection, classify_stream_control_rejection, project_rejection_request,
)

AUXILIARY_EVIDENCE_CAPACITY = 128


def endpoint_reference(base_url: str) -> str | None:
    """Opaque endpoint digest, retaining path distinctions without retaining paths.

    Reject URL credentials, queries, fragments and parser-normalized whitespace;
    stripping them could collapse distinct authenticated deployments. Hash the exact
    path (including trailing slash), canonical origin and effective port. This is
    endpoint identification only, never credential identification or verification.
    """
    if type(base_url) is not str or not base_url or len(base_url) > 8192:
        return None
    if any(ord(c) <= 32 or ord(c) == 127 for c in base_url) or "\\" in base_url:
        return None
    try:
        url = urlsplit(base_url)
        if (url.scheme not in ("http", "https") or not url.hostname
                or url.username is not None or url.password is not None or "?" in base_url or "#" in base_url):
            return None
        port = url.port if url.port is not None else (443 if url.scheme == "https" else 80)
        canonical = repr((url.scheme, url.hostname.lower(), port, url.path))
        return "endpoint-sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    except (ValueError, UnicodeError):
        return None


def _label(value: object) -> bool:
    return type(value) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_./:@+-]{0,255}", value) is not None


def _known_label(value: object) -> bool:
    return _label(value) and value not in ("auto", "unknown", "default")


@dataclass(frozen=True, slots=True)
class AuxiliaryIdentity:
    """Complete caller-attested metadata; no inference from main or auxiliary state.

    credential_scope names the non-secret profile/pool namespace, since an entry ID
    alone is not globally unique. Metadata must describe the actual attempt, not a
    configured preference or a prior fallback. Unknown/ambiguous metadata stays None
    at the caller and is rejected, rather than replaced with placeholders.
    """

    auxiliary_task: str
    provider: str
    model: str
    api_mode: str
    endpoint_reference: str
    credential_scope: str
    credential_identity: str


def _valid_identity(identity: object) -> bool:
    return (type(identity) is AuxiliaryIdentity
            and all(_known_label(getattr(identity, name, None)) for name in (
                "auxiliary_task", "provider", "model", "api_mode", "credential_scope", "credential_identity"))
            and identity.provider not in ("main", "auxiliary")
            and type(getattr(identity, "endpoint_reference", None)) is str
            and re.fullmatch(r"endpoint-sha256:[0-9a-f]{64}", identity.endpoint_reference) is not None)


def _attempt_id(value: object) -> bool:
    if type(value) is not str:
        return False
    try:
        parsed = UUID(value)
        return str(parsed) == value and parsed.int != 0
    except ValueError:
        return False


def _valid_projection(projection: object) -> bool:
    if not all(hasattr(projection, field.name) for field in fields(RejectionRequestProjection)):
        return False
    if (type(projection) is not RejectionRequestProjection or type(projection.model) is not str
            or type(projection.stream) is not bool or type(projection.stream_options_present) is not bool
            or type(projection.include_usage) is not str or projection.include_usage not in ("absent", "false", "true")):
        return False
    request = {"model": projection.model, "stream": projection.stream}
    if projection.stream_options_present:
        request["stream_options"] = ({} if projection.include_usage == "absent"
                                     else {"include_usage": projection.include_usage == "true"})
    return project_rejection_request(request) == projection


@dataclass(frozen=True, slots=True, init=False)
class AuxiliaryRejectionEvidence:
    """Construct only through auxiliary_rejection(); no positive evidence variant."""

    identity: AuxiliaryIdentity
    request_id: str | None
    physical_attempt_id: str
    rejected_control: Literal["stream_options", "stream_options.include_usage"]
    http_status: int
    rejection_kind: str
    stream_options_present: bool
    include_usage: Literal["absent", "false", "true"]
    observed_at: str
    verification_status: Literal["observed_rejection"]

    def __init__(self):
        raise TypeError("Use auxiliary_rejection() with a structured error and complete identity")


def auxiliary_rejection(
    identity: AuxiliaryIdentity, projection: RejectionRequestProjection, error: Exception,
    *, physical_attempt_id: str, request_id: str | None = None,
) -> AuxiliaryRejectionEvidence | None:
    """Classify an explicit rejection, retaining only detached, non-secret metadata.

    No preclassified tuple is accepted: every record passes the shared classifier.
    Caller-attested identity is not proof of transport binding; capture/validation at
    the real physical boundary is deliberately deferred to the next checkpoint.
    """
    if (not _valid_identity(identity) or identity.api_mode != "chat_completions"
            or not _valid_projection(projection) or projection.model != identity.model
            or not _attempt_id(physical_attempt_id) or (request_id is not None and not _label(request_id))):
        return None
    classified = classify_stream_control_rejection(error, projection)
    if classified is None:
        return None
    control, status, kind = classified
    record = object.__new__(AuxiliaryRejectionEvidence)
    values = (identity, request_id, physical_attempt_id, control, status, kind,
              projection.stream_options_present, projection.include_usage,
              datetime.now(UTC).isoformat(), "observed_rejection")
    for field, value in zip(fields(AuxiliaryRejectionEvidence), values):
        object.__setattr__(record, field.name, value)
    return record


def _valid_outcome(record: AuxiliaryRejectionEvidence) -> bool:
    if not all(type(getattr(record, name)) is str for name in (
        "verification_status", "rejection_kind", "include_usage", "rejected_control", "observed_at",
    )):
        return False
    if (record.verification_status != "observed_rejection"
            or type(record.http_status) is not int or record.http_status not in (400, 422)
            or record.rejection_kind not in ("unsupported_parameter", "unknown_parameter", "extra_forbidden")
            or record.stream_options_present is not True
            or record.include_usage not in ("absent", "false", "true")
            or record.rejected_control not in ("stream_options", "stream_options.include_usage")
            or (record.rejected_control == "stream_options.include_usage" and record.include_usage == "absent")):
        return False
    try:
        return datetime.fromisoformat(record.observed_at).utcoffset() is not None
    except ValueError:
        return False


def _valid_record(record: object) -> bool:
    if type(record) is not AuxiliaryRejectionEvidence:
        return False
    if not all(hasattr(record, field.name) for field in fields(AuxiliaryRejectionEvidence)):
        return False
    return (_valid_identity(record.identity) and record.identity.api_mode == "chat_completions"
            and _attempt_id(record.physical_attempt_id)
            and (record.request_id is None or _label(record.request_id)) and _valid_outcome(record))


class AuxiliaryEvidenceStore:
    """Bounded immutable snapshots; publication order is lock-acquisition order.

    First publication of a physical UUID wins. Reuse under another identity is a
    conflict and is rejected, never overwritten. Full stores drop incoming records
    without refreshing old records or allocating an additional deduplication cache.
    Frozen records contain only validated scalars and a frozen scalar identity.
    Python's deliberate object.__setattr__ bypass is not a supported mutation API.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._records: tuple[AuxiliaryRejectionEvidence, ...] = ()

    def publish(self, record: AuxiliaryRejectionEvidence) -> bool:
        if not _valid_record(record):
            return False
        with self._lock:
            if len(self._records) >= AUXILIARY_EVIDENCE_CAPACITY:
                return False
            if any(r.physical_attempt_id == record.physical_attempt_id for r in self._records):
                return False
            self._records = (*self._records, record)
            return True

    def snapshot(self, identity: AuxiliaryIdentity | None = None) -> tuple[AuxiliaryRejectionEvidence, ...]:
        """All retained metadata, or exact full-identity matches; no inference or aggregation."""
        if identity is not None and not _valid_identity(identity):
            return ()
        with self._lock:
            return self._records if identity is None else tuple(r for r in self._records if r.identity == identity)
