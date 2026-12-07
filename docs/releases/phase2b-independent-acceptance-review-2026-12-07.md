# M2-D Phase 2B — Independent Acceptance Review

**Review date:** 2026-12-07
**Repository:** `/home/itman/hermis_agent`
**Branch:** `ashu/hermes-v0.23.3-backup-20261123`
**Reviewed source baseline:** `868b6171e8277f247c5f8843a82bfb1b9a649589`
**Evidence checkpoint:** `9889ef377d79ce5a8d1c51700f78c6b6ee6b22cc`

## Decision

**Independent Phase 2B semantic/security review: PASS.**
**Focused Phase 2B restart/reconciliation tests: PASS (2/2).**
**M2-D selected Python 3.14.9 regression: PASS (124/124).**

This is an independent review of the implementation and evidence available in the repository. It is not a worker-authored implementation report, production deployment authorization, or approval to enable live dispatch.

## Scope and method

Reviewed the Phase 2B architecture contract, trusted principal resolver, execution-input resolver, Gateway dispatch adapter, runtime binding, receipt/idempotency path, failure/reconciliation behavior, emergency-stop boundary, and corresponding focused tests. The review cross-checked the implementation against the frozen M2-D scheduler/Gateway authority separation and the no-replay failure model.

Key inspected implementation/test paths include:

- `agent/orchestration/gateway_dispatch.py`
- `gateway/session_orchestration_dispatch.py`
- `gateway/run_runtime.py`
- `tests/agent/orchestration/test_gateway_dispatch.py`
- `tests/gateway/test_orchestration_runtime_binding.py`
- `tests/persistence_sqlite/test_orchestration_dispatch_persistence.py`
- `tests/agent/orchestration/test_phase2b_isolated_acceptance.py`

## Security and correctness findings

1. **Single claim authority — PASS.** Scheduler claim acquisition remains authoritative. The adapter consumes an existing claim and does not introduce a second queue, scheduler, or execution engine.
2. **Trusted identity and authorization — PASS.** The resolver uses the existing Gateway TicketStore trust boundary, a fresh owner-scoped one-time short-lived profile/instance-bound grant with exactly `session:submit`, and the native `SessionAuthority.authorize` check for the exact target session. No actor or capability set is fabricated from task metadata.
3. **Execution-input provenance — PASS.** Executable text is resolved only from exactly one linked native admission and checked against principal, profile/session, queue intent, payload shape, lineage, and canonical fingerprint. `TaskContract.objective` is not treated as executable input.
4. **Stable identity and idempotency — PASS.** The deterministic request identity is derived from the persisted claim idempotency token. Durable dispatch intent is recorded before Gateway lookup/submit. Existing receipts are checked against the expected identity/fingerprint; changed payloads conflict.
5. **Ambiguous outcomes — PASS.** Unknown lookup/submit outcomes enter reconciliation. The adapter does not mint a second request ID or replay an uncertain submission.
6. **Worker/profile fencing — PASS.** Latest worker-profile enablement is re-read inside the serialized submit boundary. Emergency disable prevents not-yet-submitted work and waits for a submit already across the boundary.
7. **Runtime activation safety — PASS.** Gateway binding is inert by default; it does not start a scheduler loop or automatically dispatch. Dispatch opt-in remains disabled in the reviewed runtime evidence.
8. **Failure settlement — PASS.** Pre-intent release requires proof that execution did not start; post-intent uncertainty requires reconciliation. Automatic retry/replay remains disabled.

## Test and static evidence

- Focused M2-D regression under CPython **3.14.9**: **122 passed**.
- Isolated Phase 2B SQLite-reopen and ambiguous-submit-reconciliation acceptance tests: **2 passed**.
- Combined selected evidence: **124 passed, 0 failed, 0 skipped**.
- Ruff lint passed for the 17 selected test files.
- Python 3.14.9 AST parsing passed for all 17 selected files.
- `uv lock --check --offline` and `git diff --check` passed.
- Ruff format was checked for the preserved Phase 2B acceptance test. Seven unchanged pre-existing Gateway test files would be reformatted by the installed formatter; no unrelated formatting churn was introduced.
- Test runner dependencies were borrowed from the repository development venv in a disposable environment; pytest is not claimed to be installed in the active Hermes PM runtime.

## Limitations and outstanding task administration

- The task-owner worker's final report was not produced: runs #10 and #13 crashed while Hermes could not save the owner conversation. These are recorded as interrupted worker runs, not test assertion failures.
- This independent review closes the **reviewer semantic/security gate** based on source inspection and the reproducible test evidence above. It does not retroactively create a worker-authored report or erase the two interrupted runs.
- The Kanban implementation task must remain visibly blocked/review-pending until its owner-report deliverable is either supplied or explicitly waived by the task owner. No further automatic worker retry is authorized.
- This report does not authorize production dispatch, production database migration, service restart, configuration change, or deployment.

## Final acceptance interpretation

**Phase 2B implementation semantics and the isolated restart/reconciliation acceptance scope: PASS.**
**Task administrative closure: PENDING owner-report disposition.**
**Production readiness: BLOCKED pending separate rollout review and explicit approval.**

Automatic retry/replay remains disabled.
