"""Real process-crash acceptance test for Module 1 startup reconciliation."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[2]
_CHILD = r"""
import json, sys, time
sys.path.insert(0, '/home/itman/hermis_agent')
from persistence_assembly import open_persistence, profile_scope
from tests.fixtures.storage_seed import seed_session
from gateway.session_orchestration_recovery import reconcile_unknown_admissions
store = open_persistence(profile_scope(home=sys.argv[1]))
if sys.argv[2] == 'seed':
    seed_session(store, 'crash-acceptance-session', 'telegram')
    epoch = store.runtime.begin_epoch(instance_id='crash-acceptance-before')
    admission, _ = store.admissions.admit(
        epoch=epoch, principal_id='crash-test-principal',
        session_id='crash-acceptance-session', request_id='crash-acceptance-request',
        payload={'text': 'sensitive prompt must not enter orchestration ledger'},
    )
    claimed = store.admissions.claim(epoch=epoch, session_id='crash-acceptance-session')
    assert claimed and claimed.admission_id == admission.admission_id
    print(json.dumps({'admission_id': admission.admission_id}), flush=True)
    while True:
        time.sleep(1)
else:
    epoch = store.runtime.begin_epoch(instance_id='crash-acceptance-after-sigkill')
    recovered = store.admissions.recover(epoch=epoch)
    correlated = reconcile_unknown_admissions(store)
    task_id = 'admission-' + sys.argv[3]
    task = store.orchestration.get_task(task_id)
    projection = store.orchestration.status_projection(task_id)
    events = store.orchestration.events(task_id)
    refs = store.orchestration.native_refs(task_id)
    assert recovered == 1, recovered
    assert correlated == 1, correlated
    assert task is not None
    assert projection.execution.value == 'outcome_unknown', projection
    assert any(event.event_type.value == 'recovery_required' for event in events)
    assert any(ref.native_id == sys.argv[3] and ref.owner_type.value == 'admission' for ref in refs)
    assert 'sensitive prompt' not in repr(task)
    prior_event_count = len(events)
    assert reconcile_unknown_admissions(store) == 1
    assert len(store.orchestration.events(task_id)) == prior_event_count
    print(json.dumps({
        'recovered_admissions': recovered, 'correlated_tasks': correlated,
        'execution_state': projection.execution.value, 'events': len(events),
        'native_refs': len(refs), 'idempotent_second_reconcile': True,
        'prompt_redacted': True,
    }), flush=True)
store.close()
"""


@pytest.mark.skipif(
    os.name != "posix", reason="SIGKILL acceptance requires POSIX process semantics"
)
def test_sigkill_then_fresh_process_recovers_unknown_admission(tmp_path):
    profile_home = tmp_path / "isolated-profile"
    profile_home.mkdir()
    process = subprocess.Popen(
        [sys.executable, "-c", _CHILD, str(profile_home), "seed"],
        cwd=_REPO_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout is not None
        seed_line = process.stdout.readline().strip()
        if not seed_line:
            stderr = process.stderr.read() if process.stderr else ""
            pytest.fail(f"crash seed process did not emit admission identity: {stderr}")
        admission_id = json.loads(seed_line)["admission_id"]
        os.kill(process.pid, signal.SIGKILL)
        assert process.wait(timeout=10) == -signal.SIGKILL

        recovered = subprocess.run(
            [sys.executable, "-c", _CHILD, str(profile_home), "recover", admission_id],
            cwd=_REPO_ROOT,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        result = json.loads(recovered.stdout.strip().splitlines()[-1])
        assert result == {
            "recovered_admissions": 1,
            "correlated_tasks": 1,
            "execution_state": "outcome_unknown",
            "events": 4,
            "native_refs": 1,
            "idempotent_second_reconcile": True,
            "prompt_redacted": True,
        }
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
