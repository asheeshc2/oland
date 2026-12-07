"""Isolated M2-D Phase 2B end-to-end acceptance over a temporary SQLite profile.

This fixture deliberately does not open the live frontendbackend profile, start a
Gateway process, or submit to a production session. A narrow in-process Gateway
authority double exercises the trusted grant/adapter boundary while the real
SQLite orchestration repository persists claim, dispatch identity, correlation,
and terminal settlement across a backend reopen.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from agent.orchestration.contracts import (
    NativeOwnerType,
    NativeTaskRef,
    PrivacyClass,
    RiskClass,
    TaskContract,
    WorkerProfile,
    WorkerProfileState,
)
from agent.orchestration.gateway_dispatch import (
    GatewayAdmissionReceipt,
    GatewayManagedWorkerAdapter,
    GatewayWorkerBinding,
    NativeAdmissionInputResolver,
    ReconciliationRequired,
)
from gateway.owner_identity import host_owner_subject
from gateway.session_contract import SessionRef
from persistence import ProfileScope
from persistence.authority.vocabulary import admission_fingerprint
from persistence.sqlite import SQLiteBackend
from persistence.sqlite._orchestration_bridge import observe_terminal


PROFILE_ID = "m2d-isolated-gateway-profile"
SESSION_ID = "m2d-isolated-existing-session"
WORKER_PROFILE_ID = "m2d-gateway-managed"
NOW = 1_800_100_000.0


class _AdmissionLedger:
    def __init__(self):
        self.records = {}

    def get(self, *, admission_id):
        return self.records.get(admission_id)

    def find(self, *, principal_id, session_id, request_id):
        return next(
            (
                item
                for item in self.records.values()
                if item.principal_id == principal_id
                and item.target_session_id == session_id
                and getattr(item, "request_id", None) == request_id
            ),
            None,
        )


class _GatewayAuthority:
    profile_id = PROFILE_ID
    instance_id = "m2d-isolated-instance"
    epoch = 7
    retired = False

    def __init__(self):
        from gateway.runtime_bootstrap import TicketStore

        self.events = {}
        self.submissions = []
        self.persistence = SimpleNamespace(
            scope=SimpleNamespace(profile_dir=Path(PROFILE_ID).resolve()),
            read_only=False,
            admissions=_AdmissionLedger(),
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
            or ref.session_id != SESSION_ID
            or capability not in actor.capabilities
        ):
            raise PermissionError("isolated fixture authorization refused")

    async def submit(self, actor, request):
        self.submissions.append((actor, request))
        payload = dict(request.payload)
        digest = admission_fingerprint(
            canonical_target=request.ref.session_id, payload=payload
        )
        admission_id = "isolated-dispatch-admission-1"
        record = SimpleNamespace(
            admission_id=admission_id,
            principal_id=actor.subject,
            target_session_id=request.ref.session_id,
            request_id=request.request_id,
            intent="queue",
            payload=payload,
            generation=None,
            owner_epoch=self.epoch,
            status="queued",
            outcome=None,
        )
        self.persistence.admissions.records[admission_id] = record
        return GatewayAdmissionReceipt(
            admission_id,
            self.profile_id,
            request.ref.session_id,
            1,
            "queued",
            None,
            self.epoch,
            None,
            digest,
        )


class _GatewayOwnerRegistry:
    def __init__(self, authority):
        self.authority = authority

    def for_home(self, _home):
        return self.authority


def _open_isolated_store(tmp_path):
    scope = ProfileScope(profile_dir=tmp_path, name="m2d-phase2b-isolated")
    backend = SQLiteBackend({scope.hermes_home_key: tmp_path / "state.db"})
    store = backend.open(scope)
    store.ready()
    return backend, store


def _create_claim(repo):
    owner = host_owner_subject()
    payload = {"text": "Isolated M2-D Phase 2B acceptance input"}
    fingerprint = admission_fingerprint(canonical_target=SESSION_ID, payload=payload)
    task = TaskContract(
        task_id="m2d-phase2b-isolated-task",
        principal_id=owner,
        idempotency_scope="m2d-phase2b-isolated",
        idempotency_key="isolated-acceptance-1",
        objective="Verify isolated Gateway managed-worker dispatch lifecycle",
        payload_fingerprint=fingerprint,
        created_at=NOW - 20,
        included_scope=("trusted dispatch", "native receipt", "terminal settlement"),
        exclusions=("production dispatch", "automatic retry/replay"),
        privacy_class=PrivacyClass.INTERNAL,
        risk_class=RiskClass.LOW,
        required_capabilities=("hermes_session_runtime",),
        acceptance_criteria=("dispatch identity and terminal outcome survive reopen",),
        requires_approval=False,
        session_ref=SESSION_ID,
    )
    repo.register_worker_profile(
        WorkerProfile(
            profile_id=WORKER_PROFILE_ID,
            capabilities=("hermes_session_runtime",),
            max_risk=RiskClass.MEDIUM,
            max_privacy=PrivacyClass.INTERNAL,
            max_concurrency=1,
            per_principal_concurrency=1,
            per_project_concurrency=1,
            state=WorkerProfileState.ENABLED,
            endpoint_trust="local",
        )
    )
    repo.create_task(task)
    repo.attach_native_ref(
        task.task_id,
        NativeTaskRef(
            NativeOwnerType.ADMISSION,
            "isolated-input-source",
            "input_source",
            NOW - 10,
        ),
        ref_id="m2d-isolated-input-source-ref",
    )
    repo.enqueue(task.task_id, enqueued_at=NOW - 5)
    claim = repo.claim_next(
        WORKER_PROFILE_ID,
        "isolated-scheduler-epoch",
        lease_seconds=120,
        at=NOW,
        require_native_input_source=True,
    )
    assert claim is not None
    return task, claim, payload


@pytest.mark.asyncio
async def test_phase2b_isolated_dispatch_terminal_settlement_survives_reopen(
    tmp_path, monkeypatch
):
    import gateway.session_authorities
    import persistence.sqlite._orchestration_bridge

    monkeypatch.setattr(
        persistence.sqlite._orchestration_bridge.time, "time", lambda: NOW + 4
    )
    backend, store = _open_isolated_store(tmp_path)
    authority = _GatewayAuthority()
    monkeypatch.setattr(
        gateway.session_authorities,
        "authority_for_home",
        lambda _runner, _home: authority,
    )
    try:
        repo = store.orchestration
        task, claim, source_payload = _create_claim(repo)
        source_record = SimpleNamespace(
            admission_id="isolated-input-source",
            principal_id=task.principal_id,
            target_session_id=SESSION_ID,
            intent="queue",
            payload=source_payload,
        )
        authority.persistence.admissions.records[source_record.admission_id] = (
            source_record
        )
        adapter = GatewayManagedWorkerAdapter(
            repository=repo,
            authority=authority,
            binding=GatewayWorkerBinding(
                WORKER_PROFILE_ID,
                PROFILE_ID,
                "gateway_managed_worker",
                True,
            ),
            input_resolver=NativeAdmissionInputResolver(repo, authority),
        )

        receipt = await adapter.dispatch_claim(
            claim_id=claim.claim_id,
            scheduler_epoch=claim.scheduler_epoch,
            at=NOW + 1,
        )

        assert receipt.disposition == "accepted"
        assert receipt.dispatch_request_id == "m2d-" + claim.idempotency_token
        assert receipt.admission.status == "queued"
        assert len(authority.submissions) == 1
        actor, submission = authority.submissions[0]
        assert actor.capabilities == frozenset({"session:submit"})
        assert submission.ref == SessionRef(PROFILE_ID, SESSION_ID)
        assert submission.payload == source_payload
        assert repo.get_dispatch_intent(claim.claim_id).dispatch_request_id == (
            receipt.dispatch_request_id
        )

        # Simulate native Gateway FIFO start and managed-worker reservation evidence.
        admission = authority.persistence.admissions.get(
            admission_id=receipt.admission.admission_id
        )
        admission.status = "started"
        admission.generation = 3
        repo.attach_native_ref(
            task.task_id,
            NativeTaskRef(
                NativeOwnerType.TURN,
                f"{SESSION_ID}:3",
                "session_execution",
                NOW + 2,
            ),
            ref_id="m2d-isolated-turn-ref",
        )
        repo.attach_native_ref(
            task.task_id,
            NativeTaskRef(
                NativeOwnerType.WORKER_EXECUTION,
                "isolated-worker-execution-1",
                "managed_worker",
                NOW + 3,
                parent_native_id=receipt.admission.admission_id,
            ),
            ref_id="m2d-isolated-worker-ref",
        )

        admission.status = "terminal"
        admission.outcome = "completed"
        assert observe_terminal(repo, admission, outcome="completed") is True
        assert repo.get_claim(claim.claim_id).state == "settled"

        # Simulate a process restart by closing and reopening the isolated SQLite backend.
        backend.close()
        backend, recovered_store = _open_isolated_store(tmp_path)
        recovered = recovered_store.orchestration
        assert recovered.get_task(task.task_id) == task
        assert recovered.get_claim(claim.claim_id).state == "settled"
        assert recovered.get_dispatch_intent(claim.claim_id).dispatch_request_id == (
            receipt.dispatch_request_id
        )
        assert recovered.status_projection(task.task_id).execution.value == (
            "execution_succeeded"
        )
        native_refs = recovered.native_refs(task.task_id)
        assert {(ref.owner_type, ref.role) for ref in native_refs} >= {
            (NativeOwnerType.ADMISSION, "input_source"),
            (NativeOwnerType.ADMISSION, "dispatch_target"),
            (NativeOwnerType.TURN, "session_execution"),
            (NativeOwnerType.WORKER_EXECUTION, "managed_worker"),
        }
        assert (
            recovered_store.holder()._conn.execute("PRAGMA quick_check").fetchone()[0]
            == "ok"
        )
        assert len(authority.submissions) == 1
        assert not authority.runner.session_ticket_store.outstanding()
    finally:
        backend.close()


@pytest.mark.asyncio
async def test_phase2b_isolated_unknown_submit_is_blocked_after_restart(
    tmp_path, monkeypatch
):
    import gateway.session_authorities

    backend, store = _open_isolated_store(tmp_path)
    authority = _GatewayAuthority()
    monkeypatch.setattr(
        gateway.session_authorities,
        "authority_for_home",
        lambda _runner, _home: authority,
    )
    try:
        repo = store.orchestration
        task, claim, source_payload = _create_claim(repo)
        source_record = SimpleNamespace(
            admission_id="isolated-input-source",
            principal_id=task.principal_id,
            target_session_id=SESSION_ID,
            intent="queue",
            payload=source_payload,
        )
        authority.persistence.admissions.records[source_record.admission_id] = (
            source_record
        )

        async def ambiguous_submit(_actor, _request):
            raise TimeoutError("isolated native submit response lost")

        authority.submit = ambiguous_submit

        async def inconclusive_lookup(**_kwargs):
            return "unknown"

        adapter = GatewayManagedWorkerAdapter(
            repository=repo,
            authority=authority,
            binding=GatewayWorkerBinding(
                WORKER_PROFILE_ID,
                PROFILE_ID,
                "gateway_managed_worker",
                True,
            ),
            input_resolver=NativeAdmissionInputResolver(repo, authority),
            lookup=inconclusive_lookup,
        )

        with pytest.raises(ReconciliationRequired):
            await adapter.dispatch_claim(
                claim_id=claim.claim_id,
                scheduler_epoch=claim.scheduler_epoch,
                at=NOW + 1,
            )

        assert len(authority.submissions) == 0
        assert repo.get_dispatch_intent(claim.claim_id) is not None
        assert repo.get_claim(claim.claim_id).state == "reconciliation_required"
        backend.close()
        backend, recovered_store = _open_isolated_store(tmp_path)
        recovered = recovered_store.orchestration
        assert recovered.get_claim(claim.claim_id).state == "reconciliation_required"
        assert recovered.get_dispatch_intent(claim.claim_id).dispatch_request_id == (
            "m2d-" + claim.idempotency_token
        )
        assert (
            recovered.claim_next(
                WORKER_PROFILE_ID,
                "new-epoch-must-not-replay",
                lease_seconds=120,
                at=NOW + 10,
            )
            is None
        )
        assert len(authority.submissions) == 0
    finally:
        backend.close()
