"""Phase 2B trusted Gateway dispatch adapter contracts."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from gateway.owner_identity import host_owner_subject
from gateway.session_orchestration_dispatch import GatewayOrchestrationScheduler

from agent.orchestration.gateway_dispatch import (
    DispatchConflict,
    ExistingAdmissionInput,
    GatewayAdmissionReceipt,
    GatewayManagedWorkerAdapter,
    GatewayWorkerBinding,
    NativeAdmissionInputResolver,
    ReconciliationRequired,
    ResolvedExecutionInput,
    TrustedPrincipalResolver,
)
from agent.orchestration.contracts import (
    NativeOwnerType,
    NativeTaskRef,
    SchedulerClaim,
    TaskContract,
)
from persistence.authority.vocabulary import admission_fingerprint


NOW = 1_800_000_100.0


def _task(**overrides):
    values = dict(
        task_id="task-1",
        principal_id=host_owner_subject(),
        idempotency_scope="m2d",
        idempotency_key="key-1",
        objective="opaque intent",
        payload_fingerprint="a" * 64,
        created_at=NOW,
        session_ref="session-1",
    )
    values.update(overrides)
    return TaskContract(**values)


def _claim(**overrides):
    values = dict(
        claim_id="claim-1",
        task_id="task-1",
        scheduler_epoch="epoch-1",
        worker_profile_id="worker-1",
        claimed_at=NOW,
        lease_expires_at=NOW + 100,
        attempt_number=1,
        idempotency_token="token-1",
    )
    values.update(overrides)
    return SchedulerClaim(**values)


class _Authority:
    profile_id = "profile-1"
    instance_id = "instance-1"
    retired = False

    def __init__(self):
        from gateway.runtime_bootstrap import TicketStore

        self.events = {}
        self.authorized = []
        self.submissions = []
        self.persistence = SimpleNamespace(
            scope=SimpleNamespace(profile_dir=Path(self.profile_id).resolve()),
            read_only=False,
            orchestration=None,
            admissions=SimpleNamespace(get=lambda **_kwargs: None),
        )
        self.runner = SimpleNamespace(
            session_authority=self,
            session_ticket_store=TicketStore(
                self.instance_id, frozenset({self.profile_id})
            ),
            _draining=False,
        )

    def authorize(self, actor, ref, capability):
        self.authorized.append((actor, ref, capability))
        if actor.profile_id != self.profile_id or ref.profile_id != self.profile_id:
            raise PermissionError("profile_mismatch")
        if capability not in actor.capabilities:
            raise PermissionError("permission_denied")
        if ref.session_id != "session-1":
            raise PermissionError("not_found")

    async def submit(self, actor, request):
        self.submissions.append((actor, request))
        return GatewayAdmissionReceipt(
            admission_id="admission-1",
            gateway_profile_id="profile-1",
            session_id="session-1",
            sequence=1,
            status="queued",
            outcome=None,
            authority_epoch=7,
            execution_generation=None,
            payload_fingerprint="a" * 64,
        )


class _Repo:
    def __init__(self, task, claim):
        self.task = task
        self.claim = claim
        self.intent = None
        self.reconciled = []
        self.refs = []

    def get_claim(self, claim_id):
        return self.claim if claim_id == self.claim.claim_id else None

    def claim_next(
        self,
        worker_profile_id,
        scheduler_epoch,
        *,
        lease_seconds,
        at,
        require_native_input_source=False,
    ):
        self.claim_filter = require_native_input_source
        return self.claim

    def get_dispatch_intent(self, claim_id):
        return self.intent

    def get_task(self, task_id):
        return self.task if task_id == self.task.task_id else None

    def get_worker_profile_version(self, profile_id, version):
        return object() if (profile_id, version) == ("worker-1", 1) else None

    def record_dispatch_intent(self, claim_id, scheduler_epoch, request_id, *, at):
        self.intent = (claim_id, scheduler_epoch, request_id, at)
        return object()

    def attach_native_ref(self, task_id, ref, *, ref_id):
        self.refs.append((task_id, ref, ref_id))
        return True

    def require_claim_reconciliation(self, claim_id, scheduler_epoch, reason, *, at):
        self.reconciled.append((claim_id, scheduler_epoch, reason, at))
        return True


class _InputResolver:
    async def resolve(self, *, task, claim):
        return ExistingAdmissionInput(
            principal_id=task.principal_id,
            profile_id="profile-1",
            session_id=task.session_ref,
            source_ref="native-admission-source",
            text="transient text",
            payload_fingerprint=task.payload_fingerprint,
        )


class _NativeRefRepo:
    def __init__(self, refs):
        self.refs = refs

    def native_refs(self, task_id):
        return self.refs


@pytest.mark.asyncio
async def test_native_admission_input_resolver_reads_exact_linked_text_only():
    payload = {"text": "trusted transient input"}
    task = _task(
        payload_fingerprint=admission_fingerprint(
            canonical_target="session-1", payload=payload
        )
    )
    record = type(
        "Admission",
        (),
        {
            "admission_id": "source-admission-1",
            "principal_id": host_owner_subject(),
            "target_session_id": "session-1",
            "intent": "queue",
            "payload": payload,
        },
    )()
    repo = _NativeRefRepo(
        [
            NativeTaskRef(
                NativeOwnerType.ADMISSION,
                "source-admission-1",
                "input_source",
                NOW,
            )
        ]
    )
    resolver = NativeAdmissionInputResolver(
        repo, _Authority(), admission_lookup=lambda admission_id: record
    )

    resolved = await resolver.resolve(task=task, claim=_claim())

    assert resolved.text == "trusted transient input"
    assert resolved.source_ref == "admission:source-admission-1"
    assert resolved.payload_fingerprint == task.payload_fingerprint


@pytest.mark.asyncio
async def test_native_admission_input_resolver_refuses_ambiguous_or_mismatched_source():
    payload = {"text": "trusted transient input"}
    task = _task(
        payload_fingerprint=admission_fingerprint(
            canonical_target="session-1", payload=payload
        )
    )
    record = type(
        "Admission",
        (),
        {
            "admission_id": "source-admission-1",
            "principal_id": "other-principal",
            "target_session_id": "session-1",
            "intent": "queue",
            "payload": payload,
        },
    )()
    repo = _NativeRefRepo(
        [
            NativeTaskRef(
                NativeOwnerType.ADMISSION,
                "source-admission-1",
                "input_source",
                NOW,
            ),
            NativeTaskRef(
                NativeOwnerType.ADMISSION,
                "second-source",
                "input_source",
                NOW + 1,
            ),
        ]
    )
    resolver = NativeAdmissionInputResolver(
        repo, _Authority(), admission_lookup=lambda admission_id: record
    )

    with pytest.raises(PermissionError, match="exactly one"):
        await resolver.resolve(task=task, claim=_claim())

    repo.refs = repo.refs[:1]
    with pytest.raises(PermissionError, match="binding refused"):
        await resolver.resolve(task=task, claim=_claim())


def _adapter(repo, authority, lookup):
    return GatewayManagedWorkerAdapter(
        repository=repo,
        authority=authority,
        binding=GatewayWorkerBinding(
            "worker-1", "profile-1", "gateway_managed_worker", True
        ),
        input_resolver=_InputResolver(),
        lookup=lookup,
    )


@pytest.mark.asyncio
async def test_gateway_runtime_dispatcher_uses_profile_repository_and_existing_claim():
    authority = _Authority()
    repo = _Repo(_task(), _claim())
    authority.persistence.orchestration = repo

    async def lookup(**_kwargs):
        return "not_found_final"

    scheduler = GatewayOrchestrationScheduler(
        authority,
        worker_profile_id="worker-1",
        enabled=True,
        input_resolver=_InputResolver(),
        lookup=lookup,
    )
    receipt = await scheduler.dispatch_claim(
        claim_id="claim-1", scheduler_epoch="epoch-1", at=NOW + 1
    )

    assert receipt.disposition == "accepted"
    assert receipt.task_id == "task-1"
    assert repo.intent == ("claim-1", "epoch-1", "m2d-token-1", NOW + 1)
    assert len(authority.submissions) == 1


@pytest.mark.asyncio
async def test_gateway_runtime_dispatch_next_claims_only_native_input_tasks():
    authority = _Authority()
    repo = _Repo(_task(), _claim())
    authority.persistence.orchestration = repo

    async def lookup(**_kwargs):
        return "not_found_final"

    scheduler = GatewayOrchestrationScheduler(
        authority,
        worker_profile_id="worker-1",
        enabled=True,
        input_resolver=_InputResolver(),
        lookup=lookup,
    )
    receipt = await scheduler.dispatch_next(
        scheduler_epoch="epoch-1", lease_seconds=30, at=NOW + 1
    )

    assert receipt.disposition == "accepted"
    assert repo.claim_filter is True


def test_gateway_runtime_dispatcher_requires_explicit_enablement():
    with pytest.raises(PermissionError, match="not enabled"):
        GatewayOrchestrationScheduler(_Authority(), worker_profile_id="worker-1")


@pytest.mark.asyncio
async def test_dispatch_mints_fresh_owner_grant_and_submits_once():
    authority = _Authority()
    repo = _Repo(_task(), _claim())

    async def lookup(**_kwargs):
        return "not_found_final"

    receipt = await _adapter(repo, authority, lookup).dispatch_claim(
        claim_id="claim-1", scheduler_epoch="epoch-1", at=NOW + 1
    )

    assert receipt.disposition == "accepted"
    assert receipt.dispatch_request_id == "m2d-token-1"
    assert len(authority.submissions) == 1
    actor, submission = authority.submissions[0]
    assert actor.subject == host_owner_subject()
    assert actor.capabilities == frozenset({"session:submit"})
    assert submission.request_id == "m2d-token-1"
    assert submission.payload == {"text": "transient text"}
    assert repo.reconciled == []
    assert repo.refs
    assert authority.events == {}
    assert not authority.runner.session_ticket_store.outstanding()


@pytest.mark.asyncio
async def test_missing_gateway_runtime_fails_closed_without_submit():
    repo = _Repo(_task(), _claim())
    with pytest.raises(PermissionError, match="runtime unavailable"):
        await _adapter(repo, object(), lambda **_: None).dispatch_claim(
            claim_id="claim-1", scheduler_epoch="epoch-1", at=NOW + 1
        )


@pytest.mark.asyncio
async def test_non_owner_principal_cannot_mint_dispatch_grant():
    authority = _Authority()
    repo = _Repo(_task(principal_id="other-user"), _claim())

    with pytest.raises(PermissionError, match="not the host owner"):
        await _adapter(repo, authority, lambda **_: "not_found_final").dispatch_claim(
            claim_id="claim-1", scheduler_epoch="epoch-1", at=NOW + 1
        )

    assert authority.submissions == []
    assert repo.intent is None
    assert authority.events == {}


@pytest.mark.asyncio
async def test_existing_admission_replays_without_submit():
    authority = _Authority()
    repo = _Repo(_task(), _claim())
    existing = GatewayAdmissionReceipt(
        "admission-1", "profile-1", "session-1", 4, "started", None, 7, 2, "a" * 64
    )

    async def lookup(**_kwargs):
        return existing

    receipt = await _adapter(repo, authority, lookup).dispatch_claim(
        claim_id="claim-1", scheduler_epoch="epoch-1", at=NOW + 1
    )
    assert receipt.disposition == "already_accepted"
    assert authority.submissions == []
    assert repo.intent == ("claim-1", "epoch-1", "m2d-token-1", NOW + 1)
    assert len(repo.refs) == 1


@pytest.mark.asyncio
async def test_mismatched_existing_admission_is_hard_conflict():
    authority = _Authority()
    repo = _Repo(_task(), _claim())

    async def lookup(**_kwargs):
        return GatewayAdmissionReceipt(
            "admission-1",
            "profile-1",
            "session-1",
            4,
            "queued",
            None,
            7,
            None,
            "b" * 64,
        )

    with pytest.raises(DispatchConflict):
        await _adapter(repo, authority, lookup).dispatch_claim(
            claim_id="claim-1", scheduler_epoch="epoch-1", at=NOW + 1
        )
    assert authority.submissions == []


@pytest.mark.asyncio
async def test_unknown_lookup_reconciles_and_never_submits():
    authority = _Authority()
    repo = _Repo(_task(), _claim())

    async def lookup(**_kwargs):
        assert repo.intent == ("claim-1", "epoch-1", "m2d-token-1", NOW + 1)
        return "unknown"

    with pytest.raises(ReconciliationRequired):
        await _adapter(repo, authority, lookup).dispatch_claim(
            claim_id="claim-1", scheduler_epoch="epoch-1", at=NOW + 1
        )
    assert authority.submissions == []
    assert repo.reconciled


@pytest.mark.asyncio
async def test_submit_timeout_recovers_existing_admission_without_second_submit():
    authority = _Authority()
    repo = _Repo(_task(), _claim())
    attempts = 0
    existing = GatewayAdmissionReceipt(
        "admission-after-timeout",
        "profile-1",
        "session-1",
        8,
        "queued",
        None,
        7,
        None,
        "a" * 64,
    )

    async def timeout_submit(actor, request):
        raise TimeoutError("response lost after native commit")

    authority.submit = timeout_submit

    async def lookup(**_kwargs):
        nonlocal attempts
        attempts += 1
        assert repo.intent == ("claim-1", "epoch-1", "m2d-token-1", NOW + 1)
        return "not_found_final" if attempts == 1 else existing

    receipt = await _adapter(repo, authority, lookup).dispatch_claim(
        claim_id="claim-1", scheduler_epoch="epoch-1", at=NOW + 1
    )

    assert receipt.disposition == "already_accepted"
    assert attempts == 2
    assert len(repo.refs) == 1
    assert repo.reconciled == []


@pytest.mark.asyncio
async def test_submit_timeout_with_inconclusive_relookup_requires_reconciliation():
    authority = _Authority()
    repo = _Repo(_task(), _claim())
    submit_calls = 0
    lookup_calls = 0

    async def timeout_submit(actor, request):
        nonlocal submit_calls
        submit_calls += 1
        raise TimeoutError("native result unknown")

    authority.submit = timeout_submit

    async def lookup(**_kwargs):
        nonlocal lookup_calls
        lookup_calls += 1
        return "not_found_final" if lookup_calls == 1 else "unknown"

    with pytest.raises(ReconciliationRequired, match="outcome is unknown"):
        await _adapter(repo, authority, lookup).dispatch_claim(
            claim_id="claim-1", scheduler_epoch="epoch-1", at=NOW + 1
        )

    assert submit_calls == 1
    assert lookup_calls == 2
    assert repo.intent == ("claim-1", "epoch-1", "m2d-token-1", NOW + 1)
    assert repo.reconciled == [
        ("claim-1", "epoch-1", "gateway_submit_unknown", NOW + 1)
    ]
