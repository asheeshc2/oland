"""Managed worker reservation is correlated to the same admission task."""

from __future__ import annotations

import os
import subprocess
import sys
from types import SimpleNamespace

import psutil

from tests.fixtures.storage_seed import seed_session
from tests.gateway.fixtures.storage_handles import storage_handle


def test_managed_worker_execution_reference_attaches_to_admission_task(tmp_path):
    from gateway.session_worker_reservation import reserve_admission_worker
    from hermes_cli.process_identity import worker_birth
    from agent.orchestration.contracts import NativeOwnerType

    store = storage_handle(tmp_path)
    process = subprocess.Popen(
        [sys.executable, "-c", "import sys; sys.stdin.read()"],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        seed_session(store, "module1-worker", "cli")
        epoch = store.runtime.begin_epoch(instance_id="module1-worker-owner")
        authority = SimpleNamespace(
            epoch=epoch,
            profile_id=str(tmp_path),
            _require_admission_open=lambda: None,
            persistence=store,
        )
        admitted, _ = store.admissions.admit(
            epoch=epoch,
            principal_id="module1-worker-principal",
            session_id="module1-worker",
            request_id="module1-worker-request",
            payload={"text": "do not persist prompt"},
        )
        claimed = store.admissions.claim(epoch=epoch, session_id="module1-worker")
        # These are the same gateway observers invoked after admission commit and FIFO claim.
        from persistence.sqlite._orchestration_bridge import (
            ensure_admission_task,
            observe_claim,
        )

        ensure_admission_task(store.orchestration, admitted)
        observe_claim(store.orchestration, claimed)
        hello = {
            "type": "hello",
            "pid": process.pid,
            "birth": worker_birth(psutil.Process(process.pid)),
            "ancestors": [os.getpid()],
        }
        scope = reserve_admission_worker(
            authority,
            admission_id=admitted.admission_id,
            process=process,
            principal_id="module1-worker-principal",
            hello=hello,
        )

        task_id = "admission-" + admitted.admission_id
        refs = store.orchestration.native_refs(task_id)
        worker_ref = next(
            ref for ref in refs if ref.owner_type is NativeOwnerType.WORKER_EXECUTION
        )
        assert worker_ref.native_id == scope["execution_id"]
        assert worker_ref.parent_native_id == admitted.admission_id
        assert (
            store.orchestration.status_projection(task_id).execution.value == "running"
        )
        assert scope["generation"] == claimed.generation
        assert "do not persist prompt" not in repr(
            store.orchestration.get_task(task_id)
        )
    finally:
        process.stdin.close()
        process.wait(timeout=5)
        store.close()
