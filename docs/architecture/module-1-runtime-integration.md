# Hermes Module 1 — Runtime Integration

**Status:** Implemented; focused integration tests and module lint/format checks pass. Broad repository regression verification remains environment-limited.\\
**Contract version:** 1\\
**Persistence owner:** Profile-local SQLite (`state.db`)\\
**Runtime authority:** Existing Hermes admission, turn, and managed-worker ledgers remain authoritative.

## Purpose

Module 1 adds a durable, backend-neutral task correlation ledger to the existing Hermes runtime. It makes native session work observable across Gateway submissions, FIFO claims, managed-worker reservations, terminal outcomes, and startup recovery without replacing native identifiers or changing the underlying execution owner.

The task ledger is an observer and correlation layer. It must not become a second execution engine or a source of authority for whether a native turn actually ran.

## Main components

- `agent/orchestration/contracts.py` — immutable, versioned task, native-reference, evidence-reference, event, idempotency, and lifecycle contracts.
- `persistence/orchestration/tasks.py` — backend-neutral repository protocol.
- `persistence/sqlite/orchestration.py` — SQLite repository implementation.
- `persistence/sqlite/_schema_ddl.py` — schema for tasks, native references, evidence references, and append-only events.
- `persistence/sqlite/_orchestration_bridge.py` — best-effort observers that correlate native admissions, FIFO claims, worker reservations, steering, terminal outcomes, and recovery.
- `gateway/session_orchestration_recovery.py` — startup reconciliation for native admissions whose outcome is unknown.
- `gateway/session_authority.py` and adjacent Gateway lifecycle modules — integration points for submission, claim, reservation, settlement, and recovery observation.

## Data model and lifecycle

A `TaskContract` records immutable intent: principal, idempotency scope/key, objective, canonical payload fingerprint, included scope, exclusions, project/session/parent references, privacy/risk classes, required capabilities, acceptance criteria, and contract version.

Native execution IDs are attached separately as `NativeTaskRef` values. The task ID does not replace an admission ID, turn/generation ID, worker execution ID, or other native owner ID.

Each task has four independent state axes:

- **Execution:** created, planned, ready, dispatched, running, execution_succeeded, blocked, failed, cancel_requested, cancelled, outcome_unknown, rejected.
- **Approval:** not_required, pending, approved, denied, expired.
- **Verification:** not_started, pending, partial, passed, failed, unavailable.
- **Acceptance:** not_ready, pending, accepted, rejected.

The aggregate user-facing status is derived from these axes; it is not stored as an independent authority.

## Idempotency and persistence guarantees

- Task creation and its initial `TASK_CREATED` event are committed atomically.
- The idempotency identity is scoped by principal, scope, and key.
- Repeating the same identity with the same payload fingerprint returns the existing task; reusing it for different intent raises `OrchestrationIdempotencyConflict`.
- Native-reference attachment is idempotent for the same task/owner/native ID/role.
- Event IDs are idempotent. Reusing an event ID for different event content is rejected as a conflict.
- Evidence rows store pointers, digests, size, privacy, and retention metadata only; evidence bytes remain outside `state.db`.
- Events contain bounded scalar metadata. Prompt text, transcripts, credentials, secrets, and raw outputs are prohibited by contract validation.

## Runtime integration and failure isolation

The Gateway bridge observes native lifecycle transitions and appends normalized events. Correlation is best-effort: observer failures are logged and must not fail or block the authoritative Hermes admission/worker path.

The bridge correlates the admission, FIFO claim/turn generation, and managed-worker reservation. It records terminal outcomes only when the native owner reports them. A pre-execution claim returned to the FIFO is represented as ready, not running.

## Recovery semantics

At startup, `reconcile_unknown_admissions()` enumerates native admissions already classified as unknown by the authoritative admission store. For each, the bridge ensures a correlated task exists and records `RECOVERY_REQUIRED` plus `OUTCOME_UNKNOWN` for the owner epoch/generation.

**Recovery does not replay work.** The ledger makes ambiguous execution visible for operator resolution; it does not infer that the native work did or did not happen. An operator must inspect native receipts/evidence and choose a supported resolution. Existing sessions, receipts, and project artifacts are retained.

## Operational invariants

1. Native admission/turn/worker stores remain authoritative for execution.
2. The task ledger is profile-local and is not a cross-profile/global queue.
3. Correlation observers cannot break the native execution path.
4. Unknown outcomes are surfaced, not automatically replayed.
5. Task intent is immutable; lifecycle changes are append-only events projected onto independent state axes.
6. Sensitive prompt/content data and credentials do not enter task metadata.
7. Evidence payloads remain outside the orchestration database.

## Verification

The following focused command exercises the Module 1 Gateway submission/recovery/worker-correlation tests, SQLite orchestration tests, and contract tests:

```bash
.venv/bin/pytest \
  tests/gateway/test_module1_gateway_submission.py \
  tests/gateway/test_module1_recovery.py \
  tests/gateway/test_module1_worker_correlation.py \
  tests/gateway/test_module1_process_crash_acceptance.py \
  tests/persistence_sqlite/test_orchestration.py \
  tests/persistence_sqlite/test_orchestration_e2e.py \
  tests/agent/orchestration -q
```

The end-to-end persistence test covers create, idempotent retry/conflict, native-reference/event recording, lifecycle projection, close/reopen, and recovery observation. The controlled process-crash acceptance test in `tests/gateway/test_module1_process_crash_acceptance.py` creates an isolated profile, commits and claims an admission, terminates the writer process with `SIGKILL`, opens a fresh process, and verifies startup recovery, unknown-outcome classification, native correlation, prompt redaction, and idempotent reconciliation. It does not kill the production Gateway or touch the live profile. Focused tests should be rerun after changes to these contracts or integration points.

## Current verification notes

- Dedicated Module 1 test selection including the real `SIGKILL` process-crash acceptance test: **34 passed in 3.68s**.
- `ruff check` on Module 1 source and tests: **passed**.
- `ruff format --check` on the new Module 1 source and test files: **15 files already formatted**.
- Python `compileall` on Module 1 implementation and crash-acceptance test files: **passed**.
- Controlled crash result: writer process exited by `SIGKILL`; fresh process recovered 1 admission, correlated 1 task, projected `outcome_unknown`, retained the native admission reference, kept prompt text out of the task ledger, and a second reconciliation added no duplicate events.
- Live SQLite read-only integrity check: `PRAGMA quick_check` returned `ok`; the current ledger contained 5 tasks, 8 native references, 27 events, and 0 evidence references. The orchestration schema was present.
- Live `hermes-gateway.service` and `hermes-webui.service` were observed active. No service restart was performed.
- Broader `tests/gateway tests/persistence_sqlite` collection could not collect the full Gateway suite in the current `.venv`: `aiohttp` is absent, and three Feishu tests hit a `lark_oapi.__spec__` mock issue. The separate broad SQLite suite was stopped after the test runner stalled in an uninterruptible wait at approximately 15%; no broad-suite pass is claimed. These are environment/test-runner limitations, not failures in the 34 focused Module 1 tests.
- Existing modified integration files were not mass-formatted: the repository already contains unrelated working-tree changes, and formatting those files would create broad, noisy diffs.

## Finalization boundary

Module 1 implementation and focused regression coverage are in place. This does not claim a full host/CT power-loss crash drill or a clean repository release. Do not mark the wider repository as clean, commit unrelated working-tree changes, or auto-replay unknown native work as part of Module 1 finalization.
