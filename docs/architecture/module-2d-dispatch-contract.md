# M2-D — Gateway Managed-Worker Dispatch Contract

**Status:** Phase 2A repository contracts and Phase 2B trusted Gateway adapter implemented; Phase 2C-B isolated focused acceptance passed with a documented Python-environment caveat; Phase 2C emergency-stop remediation implemented with targeted tests; broader regression and production readiness remain pending.
**Contract revision:** 1\\
**Scope:** Dispatch one M2-C-approved scheduler claim to an existing Gateway-managed session worker.\\
**Execution authority:** Existing Hermes Gateway admission, FIFO, managed-worker, and worker-execution ledgers.\\
**Persistence scope:** Existing profile-local SQLite orchestration ledger.\\
**Safety defaults:** No automatic retry/replay; unknown outcomes remain blocked for reconciliation.

## 1. Frozen architecture decisions

1. M2-D is an adapter/coordinator, not a worker runtime, queue service, model router, or second execution engine.
2. `OrchestrationTaskRepository.claim_next()` remains the only scheduler claim authority. M2-D never selects or claims a task by bypassing M2-C policy.
3. The first and only v1 native adapter is **Gateway managed worker**. Other owner types (delegation, API run, remote worker, human) are deferred.
4. M2-D never calls `subprocess.Popen`, `reserve_admission_worker`, `worker.register`, or `worker.adopt` directly. The Gateway's existing admission drain owns spawn, process identity verification, reservation, authenticated adoption, heartbeat/frames, stop, and settlement.
5. The native Gateway admission/turn/worker records decide whether execution started or finished. Scheduler state is correlation/control evidence only.
6. No new global queue, Redis/Celery service, cross-profile dispatch, or second worker process manager is introduced.
7. No production schema/config/service change is part of this design phase.

## 2. Dispatch eligibility and immutable input

A task is dispatchable only when all of these are true:
- A live `SchedulerClaim` exists in state `active`, owned by the current scheduler epoch, and its lease has not expired.
- The claim's task still exists and its immutable intent fingerprint matches the input source.
- The exact immutable worker-profile version pinned by the claim is available and enabled.
- M2-C policy evidence for the task/profile/version allows dispatch; approval is current and not revoked; required dependencies remain satisfied.
- The task has a concrete `session_ref` resolving to a session in the same Gateway profile. v1 does not create sessions.
- A registered Gateway binding maps the orchestration worker profile to that Gateway profile and the `gateway_managed_worker` adapter. No inference from model names, endpoint URLs, or credentials.
- A trusted input resolver returns the execution input whose canonical fingerprint matches `TaskContract.payload_fingerprint`.
- The Gateway confirms that the original principal is authorized to submit to the target session.

`TaskContract.objective` is descriptive intent, not an executable prompt. The orchestration ledger deliberately does not store prompt text, attachments, credentials, transcripts, or raw outputs. The adapter must not dispatch `objective` as a substitute for the real execution input.

v1 execution input is text-only. Attachments, arbitrary tool payloads, and cross-profile session creation require a separately versioned contract and are deferred.

## 3. Exact service interfaces

The following are Phase 1 contracts (new Protocol/dataclass definitions to be implemented in Phase 2). They are not claims that these methods already exist.

```python
@dataclass(frozen=True)
class ResolvedExecutionInput:
    text: str
    payload_fingerprint: str  # must equal TaskContract.payload_fingerprint
    source_ref: str            # opaque trusted source identifier; no content

@dataclass(frozen=True)
class GatewayWorkerBinding:
    orchestration_profile_id: str
    gateway_profile_id: str
    adapter: Literal["gateway_managed_worker"]
    enabled: bool

@dataclass(frozen=True)
class GatewayAdmissionReceipt:
    admission_id: str
    gateway_profile_id: str
    session_id: str
    sequence: int
    status: Literal["queued", "started", "unknown", "terminal"]
    outcome: str | None
    authority_epoch: int
    execution_generation: int | None

@dataclass(frozen=True)
class DispatchReceipt:
    claim_id: str
    task_id: str
    dispatch_request_id: str
    admission: GatewayAdmissionReceipt
    disposition: Literal["accepted", "already_accepted"]

class ExecutionInputResolver(Protocol):
    async def resolve(
        self, *, task: TaskContract, claim: SchedulerClaim
    ) -> ResolvedExecutionInput: ...

class GatewayManagedWorkerPort(Protocol):
    async def submit_orchestration(
        self, *, principal_id: str, binding: GatewayWorkerBinding,
        session_id: str, request_id: str, text: str,
        payload_fingerprint: str,
    ) -> GatewayAdmissionReceipt: ...

    async def lookup_orchestration_request(
        self, *, principal_id: str, binding: GatewayWorkerBinding,
        session_id: str, request_id: str,
    ) -> Literal["not_found_final"] | GatewayAdmissionReceipt | Literal["unknown"]: ...

class DispatchCoordinator(Protocol):
    async def dispatch_claim(
        self, *, claim_id: str, scheduler_epoch: str, at: float
    ) -> DispatchReceipt | None: ...

    async def reconcile_claim(
        self, *, claim_id: str, scheduler_epoch: str, at: float
    ) -> Literal["running", "settled", "not_started_proven", "unknown"]: ...
```

### Interface semantics

- `ExecutionInputResolver` is trusted server-side code. It must verify principal/scope and the exact immutable fingerprint before returning text. It must not write the text into orchestration events or native-reference metadata.
- `GatewayWorkerBinding` is a server-controlled registry entry. It is not accepted from a task payload or client. The binding must be checked against the profile version pinned by the claim.
- `submit_orchestration` is an in-process/internal Gateway service boundary, not a new public WebSocket method. It authenticates the orchestration service, preserves the original `principal_id`, enforces `session:submit` and profile/session ownership rules, then delegates to the existing admission path. It must not fabricate an ordinary client actor or weaken `SessionAuthority.authorize`.
- The Gateway request uses the existing queue admission intent and text payload. Gateway owns admission identity, FIFO claim, worker spawn/reservation/adoption and terminal result.
- `lookup_orchestration_request` must query the authoritative admission store using the exact `(principal_id, session_id, request_id)` identity. `not_found_final` is permitted only when the Gateway can prove no matching admission is committed or still in flight. An inconclusive read returns `unknown`.
- `DispatchCoordinator` is a one-claim operation; it does not start a scheduler loop in Phase 2.

## 4. Stable idempotency contract

The scheduler claim already contains a unique `idempotency_token`. M2-D derives exactly one stable Gateway request ID:

```text
dispatch_request_id = "m2d-" + claim.idempotency_token
```

The request identity is scoped by the original principal and target session in the Gateway admission store. The exact same request ID must always be paired with the exact same canonical payload and fingerprint.

Rules:
1. One claim maps to one dispatch request ID and at most one Gateway admission.
2. A transport retry must never mint a new request ID, admission ID, claim, or attempt.
3. If the Gateway returns an admission receipt, persist/correlate that receipt before treating dispatch as accepted.
4. If the response is lost, query `lookup_orchestration_request` first. If found, adopt the existing receipt. If conclusively absent, the adapter may release only through the proof-gated pre-dispatch path. If inconclusive, mark/retain reconciliation-required.
5. Reusing the request ID with a different fingerprint is a hard conflict; fail closed and do not submit again.
6. Never turn `unknown`, timeout-after-submit, process crash, or lease expiry into a fresh dispatch.
7. Idempotent receipt lookup is allowed; it is not permission to replay execution.

## 5. State transitions

Two state machines remain separate.

### Scheduler claim state (existing persisted vocabulary)

| From | To | Allowed condition |
|---|---|---|
| `active` | `settled` | Native admission/worker reached a known terminal outcome and settlement was durably correlated |
| `active` | `released` | Gateway proves no admission started/was committed; current epoch and live lease; proof-gated release |
| `active` | `reconciliation_required` | Lease expires, owner response is ambiguous, or scheduler restarts before outcome is known |
| `reconciliation_required` | `settled` | Native owner lookup proves a terminal result; reconciliation evidence is persisted |
| `reconciliation_required` | `released` | Only an explicit operator/reconciler proof that no native admission exists and no submit is in flight; never inferred from timeout |
| `released` / `settled` | — | Terminal claim state; no further transition |

`expired` remains a representational claim state only if already produced by the repository; M2-D must not interpret it as permission to dispatch. The existing `reconcile_expired_claims()` path moves active expired claims to `reconciliation_required`.

### Task execution projection (existing `ExecutionState` vocabulary)

| Event/evidence | Projected state |
|---|---|
| Claim acquired, before Gateway call | `ready` |
| Dispatch intent committed / Gateway call in flight | `dispatched` |
| Gateway admission is `queued` or `started` | `dispatched` until native execution is observed |
| Native FIFO claim / turn generation observed | `running` |
| Native terminal outcome `completed` | `execution_succeeded` |
| Native terminal outcome `failed` | `failed` |
| Native terminal outcome `interrupted` / `cancelled` | `cancelled` |
| Native terminal outcome `rejected` | `rejected` |
| Native owner is unknown or cannot be queried authoritatively | `outcome_unknown` plus `recovery_required` |

`approval_state`, `verification_state`, and `acceptance_state` remain independent axes. M2-D does not mark a task verified or accepted merely because the worker finished.

### Required ordering

1. Read and validate claim/task/profile/policy/input; do not hold a SQLite write transaction across resolver or Gateway calls.
2. Append deterministic dispatch-intent evidence for this claim.
3. Call the Gateway internal submit boundary with the stable request ID.
4. Persist admission native reference and dispatch-accepted evidence idempotently.
5. Observe Gateway FIFO claim/turn and worker reservation through existing Module 1 bridge evidence.
6. Reconcile only from authoritative native receipts/events; settle claim after known terminal evidence.
7. On ambiguity, preserve the claim and mark reconciliation required. Never release or requeue based on elapsed time alone.

## 6. Correlation and event contract

The orchestration task keeps its existing task ID. The Gateway admission ID, turn/generation identity, and worker execution ID remain distinct native IDs.

Required native references:
- `NativeOwnerType.ADMISSION`, role `primary`, native ID = Gateway `admission_id`.
- `NativeOwnerType.TURN`, role `session_execution`, native ID = the existing `<session_id>:<generation>` correlation form.
- `NativeOwnerType.WORKER_EXECUTION`, role `managed_worker`, native ID = Gateway worker `execution_id`, parent native ID = `admission_id`.

Required metadata-only events (use existing `EXECUTION_STATE_CHANGED` / `RECOVERY_REQUIRED` event types; do not add prompt-bearing event types):
- `dispatch_intent`: claim ID, attempt number, worker profile ID/version, scheduler epoch.
- `dispatch_accepted`: claim ID, admission ID, Gateway sequence and authority epoch.
- `native_running`: admission ID, generation; worker execution reference is attached independently.
- `native_terminal`: admission ID, generation, bounded outcome.
- `dispatch_reconciliation_required`: claim ID and bounded reason code.

Event IDs must be deterministic from `(claim_id, event_kind)` using a fixed namespace. Exact repeats are no-ops; conflicting content for the same event ID is a hard consistency error. Metadata must exclude text, prompt, transcript, attachments, credentials, API keys, adoption secrets, PIDs, process birth values, and raw worker frames.

## 7. Repository changes required by this contract

The current `OrchestrationTaskRepository` exposes `claim_next`, `get_claim`, `renew_claim`, `release_claim_before_dispatch`, `reconcile_expired_claims`, `attach_native_ref`, and `add_event`. It does not yet expose a dispatch receipt/settlement operation or an immutable worker-profile-version read.

Phase 2 implementation must add backend-neutral operations equivalent to:
- `get_worker_profile_version(profile_id, version)` — return the exact immutable version pinned by the claim.
- `record_dispatch_intent(claim_id, scheduler_epoch, dispatch_request_id, at)` — idempotently bind the stable request ID to the active claim.
- `settle_claim(claim_id, scheduler_epoch, native_outcome, at)` — move claim and queue to settled only after terminal native evidence.
- `require_claim_reconciliation(claim_id, scheduler_epoch, reason_code, at)` — preserve the active claim and move it to reconciliation-required.

The implementation must decide whether dispatch request identity is stored additively on the claim row or in a dedicated immutable dispatch-attempt table. No schema change is authorized by this design document. The choice must preserve one-claim/one-dispatch uniqueness, event auditability, crash recovery, and profile-local isolation.

## 8. Gateway integration boundary

M2-D may call only the internal Gateway orchestration port. It must not:
- call `SessionAuthority.submit` with a fabricated or client-derived `SessionActor`;
- bypass `SessionAuthority.authorize`, Gateway admission gates, FIFO, or session ownership checks;
- write directly to `session_admissions`, `worker_executions`, runtime generation, or transcript tables;
- spawn or adopt a worker itself;
- expose internal adoption claims, secrets, process identity, or worker frames;
- treat a correlation observer failure as failure of native execution;
- infer a terminal result from a missing process, timeout, closed socket, or absent event.

The Gateway owns admission and execution. M2-D owns scheduler claim correlation and reconciliation. The orchestration ledger observes; it never overrides native truth.

## 9. Failure and recovery rules

| Failure point | Required behavior |
|---|---|
| Before dispatch-intent evidence | Claim remains active; no Gateway call made |
| After intent, before Gateway call | Reconcile by stable request ID; do not mint another |
| Gateway accepted, response lost | Query exact request identity; attach found receipt or remain unknown |
| Gateway says queued | Keep claim active and renew while owner remains valid |
| Gateway says started / native turn observed | Mark task running; retain claim until native terminal |
| Worker reservation/adoption fails before binding | Gateway admission/worker lifecycle determines refused/unknown; adapter reconciles native receipt |
| Worker lost after reservation | Native owner records unknown; task becomes `outcome_unknown`; no re-dispatch |
| Correlation observer write fails | Log/repair correlation from native ledger; never fail the native execution |
| Scheduler lease expires | `reconciliation_required`; query Gateway before any release/settlement |
| Gateway unavailable during reconciliation | Remain blocked; no automatic retry/replay |

No M2-D v1 automatic retry, backoff loop, or replacement claim is enabled. An operator-approved resolution is a separate audited action, not an adapter side effect.

## 10. Acceptance gates for Phase 2 implementation

- Exact profile-version pinning and binding validation; disabled/missing/mismatched bindings fail closed.
- Input resolver enforces principal/scope and fingerprint equality; sensitive input never enters orchestration persistence or logs.
- One claim produces one deterministic request ID and at most one native admission.
- Duplicate invocation returns/reconciles the same admission; changed payload under the same identity conflicts.
- Crash tests at each boundary: before intent, after intent, during Gateway submit, after admission commit/before receipt persistence, after native start, after worker reservation, and after native terminal/before claim settlement.
- Concurrent coordinators cannot dispatch the same claim twice.
- Claim renewal is fenced by scheduler epoch; expiry always enters reconciliation.
- Native `unknown` remains blocked and is never replayed.
- Gateway auth, ownership, FIFO, worker process identity and adoption controls remain intact.
- Focused Module 1/M2-A/M2-B/M2-C regression tests pass; existing unrelated working-tree changes remain untouched.

## 11. Deferred decisions / explicit non-goals

- Additional native adapters (delegation, API run, remote worker, human).
- Session creation or cross-profile dispatch.
- Attachments and arbitrary structured execution payloads in v1.
- Automatic retry/replay, including retry of unknown outcomes.
- Scheduler daemon/periodic loop and UI/observability dashboard.
- Production schema migration, service restart, configuration change, or production smoke fixture.

**Phase 1 exit:** Interface, state-transition, idempotency, and Gateway-boundary contracts are frozen in this document. Phase 2 may implement these contracts in isolated code/tests after its own implementation plan and acceptance checklist are reviewed.

## Phase 2B implementation record — trusted Gateway dispatch adapter

**Status:** Implemented in isolated source/tests; no production rollout.

- `agent/orchestration/gateway_dispatch.py` is a one-claim, in-process coordinator. It never claims tasks, creates sessions, spawns/reserves/adopts workers, writes native Gateway tables, or uses the public WebSocket protocol.
- Authorization provenance is the existing Gateway `TicketStore` trust root. `TrustedPrincipalResolver` mints and immediately redeems a one-time, 30-second, profile-bound `orchestration-dispatch` grant for the current host owner. That purpose carries exactly `session:submit` (not the broader interactive capability set); the resulting native `AuthorityConnection` is checked by `SessionAuthority.authorize(actor, exact SessionRef, 'session:submit')`. Missing/non-native runtime, principal mismatch, profile/session mismatch, retired authorities, restart-wait, and missing submit capability fail closed. No actor or capability set is fabricated from task metadata.
- The execution-input resolver returns text only in transient memory and must prove the original principal, exact Gateway profile/session, source lineage, and the task's immutable payload fingerprint. `TaskContract.objective` is never used as executable text.
- The stable request identity is exactly `m2d-<claim.idempotency_token>`. The coordinator performs exact pre-submit lookup, returns a matching native receipt as `already_accepted`, raises a hard `DispatchConflict` for a different payload/target, and marks `reconciliation_required` for unknown lookup or lost submit outcomes. It never retries or mints a second request ID.
- A conclusively absent request is submitted once through `SessionAuthority.submit` with the trusted actor and existing queue admission intent. Gateway admission/FIFO/managed-worker ledgers remain authoritative; the adapter only attaches the admission native reference after receipt.
- The focused Phase 2B tests cover trusted actor reuse/refusal, cross-principal refusal, existing-admission replay, payload conflict, unknown lookup, stable request ID, no-submit-on-uncertainty, and native receipt correlation. Phase 2A tests continue to cover claim epoch/live-lease fences, immutable dispatch intent, race convergence, settlement, and reconciliation transitions.
- Remaining limitation: the repository does not expose a standalone public digest read on `AdmissionRecord`; the default authoritative lookup computes the existing admission fingerprint from the native stored payload. A caller-provided lookup may be used only when it preserves the same exact identity and digest semantics.

## Phase 2A implementation decision — durable intent storage

The repository implementation uses a dedicated immutable, profile-local `orchestration_dispatch_intents` table rather than mutable additive columns on the scheduler-claim row. `claim_id` is the primary key and `dispatch_request_id` is unique; the row also pins scheduler epoch, task ID, payload fingerprint, and creation time. Update/delete triggers make the binding append-only. The canonical schema declaration creates this table additively; production migration remains a separate, explicitly authorized operation.


## Phase 2B reliability recovery audit — 2026-12-07

- The trusted dispatch grant is now a dedicated `orchestration-dispatch` TicketStore purpose with exact `session:submit` capability, profile binding, one-time redemption, and restart-wait refusal. The exact target session is still authorized through the existing native `SessionAuthority` boundary.
- Gateway receipt-path SQLite reads that can wait on storage I/O were moved off the owner event loop: admission receipt lookup, optional terminal-result projection, and the post-receipt cancel status recheck. Regression tests use deliberately slow reads and verify that unrelated event-loop work continues.
- The prior Run #10 watchdog evidence and the Run #13 test-runner interruption are recorded in the Hermes Module 2 orchestration record. Phase 2B source/tests are implemented, but a worker-produced final report and independent semantic PASS are still required before task acceptance.
- No automatic retry/replay, production dispatch, production migration, or service restart is authorized by this recovery record.


## Phase 2C-B — isolated runtime and lineage acceptance evidence (2026-12-07)

- The isolated lineage module was rerun independently: **10 passed**. The worker-reservation module passed **5**, with **4 platform skips**. The combined dispatch, runtime-binding, reservation, and lineage subset passed **32**, with **4 skips**. The earlier ambiguous combined-output fragment was not evidence of a lineage failure; all lineage cases, including normal rewind, passed.
- The expanded managed-worker runtime suite exposed a test-fixture defect in `tests/gateway/test_managed_worker_finished_exit.py`: the test called async `SessionAuthority._stamp_claim(...)` without awaiting it. That left the fixture's execution-generation stamp unset and caused the downstream worker invocation to be rejected as stale. The product implementation was not changed for this defect. The repository test now contains the one-line correction: `await authority._stamp_claim(ref, authority.sessions['s'], row)`.
- The corrected finished-exit test module passed **3/3** in the isolated Python 3.14.9 test environment. The complete focused M2-D/runtime/persistence set passed **65 tests, 4 skipped, 0 failed** in **127.33 seconds**. Coverage includes dispatch, runtime binding, worker reservation, lineage, fencing, launch, environment boundary, finished-worker exit, unknown status, dispatch persistence, and orchestration E2E/restart recovery. The four skips are platform-specific clock-step/fingerprint cases not applicable to Linux.
- Runtime provenance: the Hermes PM-selected runtime is Python **3.14.9**; the repository developer `.venv` is Python **3.14.7**. The focused suite was executed using a disposable Python 3.14.9 interpreter environment with the developer environment's installed test packages exposed via a `.pth` file. This matches the selected runtime's interpreter version, but is **not** a byte-for-byte reproduction of the PM venv; the PM venv itself does not contain pytest. An offline attempt to resolve a complete isolated dependency environment was blocked because the cached `opentelemetry-api==1.45.2` wheel was unavailable; no network or PM environment changes were made.
- `uv lock --check --offline` passed. The raw package checker reports the intentional `browser-harness` Pillow pin difference, but the repository's lock-aware `unexpected_incompatibilities(..., uv.lock)` check returned an empty list: **no unexpected dependency incompatibilities**. Pillow 13.0.0 is an explicit lock override and is not treated as a product incompatibility.
- Repository safety: only the single missing `await` was added to the test file. No implementation/runtime source, production Gateway, production database, scheduler, service, or configuration was changed. No commit or push was made. Existing unrelated working-tree items and the stale, non-held update-lock file were left untouched. `git diff --check` passed.
- Acceptance interpretation: isolated Phase 2C-B focused regression is **PASS** (65 passed, 4 platform skips), with the Python-environment reproduction caveat above. This is not production acceptance or rollout approval. Production dispatch, live DB access/migration, scheduler operation, and service restart remain outside this evidence and require separate authorization.


## Phase 2C — emergency-stop remediation (2026-12-07)

- Runtime binding now resolves the latest immutable worker-profile version through `worker_profile_versions()`; it no longer assumes version 1 is current. A disabled latest version prevents binding even when an older version remains enabled.
- Added an independent dispatch gate. The Gateway runtime reads `HERMES_M2D_DISPATCH_ENABLED` at startup; the default is **disabled**. Explicit opt-in is required to enable dispatch for a process. The setting was not changed in any live service environment during this work.
- `GatewayOrchestrationScheduler` now exposes `disable_dispatch()` and `enable_dispatch()`. Emergency disable closes the in-memory gate immediately, then waits for a Gateway submit that had already crossed the submit boundary to settle. Waiting and future submissions are denied. Re-enable is refused unless the process was explicitly enabled at startup.
- `dispatch_next()` checks the gate before reserving a new claim. `dispatch_claim()` checks it before processing. The final Gateway submit is serialized through the gate and re-reads the latest worker-profile state immediately before crossing the submit boundary.
- If disablement or a disabled latest profile is observed after a durable dispatch intent but before submit, the claim is moved to reconciliation. It is not automatically retried or replayed. An admission already accepted by Gateway can still be correlated as accepted; an ambiguous outcome remains reconciliation-only.
- Added tests for latest-version binding, restart with old-enabled/new-disabled profile versions, startup opt-in default-off behavior, inability to re-enable without startup opt-in, disablement during lookup, disablement while submit is in flight, and disabled-profile fencing.
- Targeted runtime-binding and Gateway-dispatch tests: **23 passed**. Ruff lint and format checks passed. These tests ran in the repository `.venv` (Python 3.14.7), not the PM-selected Python 3.14.9 environment.
- Broader post-remediation regression attempts did not complete: the first included the pre-existing untracked `test_phase2b_isolated_acceptance.py`, which launched a test-owned `gateway.run` child and stalled; the test runner and that child were terminated. Two further extended regression attempts (one persistence-inclusive, one managed-worker focused) stalled without completing and were stopped. None of these interrupted runs is counted as a pass or failure. The pre-existing 65-pass/4-skip Phase 2C-B evidence remains valid for the earlier code state, but has not been rerun against this remediation.
- No schema or production database changes, live Gateway/scheduler actions, service restarts, or runtime environment changes were made. Automatic retry/replay remains disabled. This remediation is not production acceptance; the copy-based DB rehearsal, full regression, rollback rehearsal, and separate production approval remain outstanding.

## Post-remediation controlled regression acceptance (2026-12-07)

- Executed against detached worktree commit `868b6171e8277f247c5f8843a82bfb1b9a649589`, not the active checkout. Isolated `HOME`, `HERMES_HOME`, XDG directories, and temporary directory were used. No production DB, Gateway, scheduler, service, or active Hermes profile was opened or changed.
- **122/122 selected M2-D regression tests passed** across agent contracts/dispatch, runtime binding, SQLite orchestration/policy/queue/dependencies/dispatch persistence/restart, managed-worker reservation, lineage, fencing, launch, environment boundary, finished-exit, and unknown-status modules.
- The pre-existing untracked Phase 2B isolated acceptance file was excluded from the normal regression selection, copied byte-for-byte into the detached worktree, and executed separately: **2/2 passed**. These cover successful dispatch/terminal settlement across SQLite reopen and ambiguous submit reconciliation blocking replay after restart. The temporary copy was removed; the original untracked file was left untouched.
- Combined test batches stalled during long-running managed-worker subprocess scenarios, so modules were executed individually with bounded timeouts. The 10 lineage cases were completed as six cases in the first run and four individually isolated cases; all 10 passed. No test assertion failures were observed. All test-owned subprocesses were gone at final process check.
- Combined M2-D evidence: **124 tests passed** (122 regression + 2 separately isolated Phase 2B acceptance tests).
- Environment caveat: tests used the repository development virtual environment, Python 3.14.7, not the PM-selected Python 3.14.9 runtime. This is strong isolated regression evidence, not runtime-parity or production acceptance.
- Ruff lint, Ruff format check, Python compilation, and `git diff --check` passed in the detached worktree. Worktree was clean after removing the temporary test copy.
- Production readiness remains **BLOCKED** pending exact runtime parity verification, production database backup-copy rehearsal, explicit rollback rehearsal, and separate production approval. Automatic retry/replay remains disabled.


## 33. Post-remediation Python 3.14.9 runtime-parity regression (2026-12-07)

- Re-ran the post-remediation M2-D acceptance selection with the active Hermes runtime's exact CPython **3.14.9** interpreter. Runtime package imports resolve from the PM-managed Hermes environment; pytest/pytest-asyncio tooling was exposed from the separate repository development environment through a disposable test venv. The active Hermes runtime and PM environment were not modified.
- Test execution used isolated HOME, HERMES_HOME, XDG, and TMP directories under `/dev/shm`; the live profile, production database, Gateway, and scheduler were not used by the tests.
- The two real-Gateway subprocess test modules (managed-worker launch and lineage) received the test-only `HERMES_DISABLE_LAZY_INSTALLS=1` environment flag to prevent unrelated source-update dependency provisioning during test startup. This flag is explicitly supported by the launch path; test source files were restored byte-for-byte after the runs. No product source was patched.
- The 122-test M2-D regression selection passed module-by-module with bounded timeouts:
  - orchestration contracts/dispatch: 40 passed;
  - SQLite orchestration, dependencies, dispatch persistence, E2E, policy, and queue: 41 passed;
  - runtime binding, reservation, fencing, launch, environment boundary, finished exit, unknown status, and lineage: 41 passed.
- The isolated Phase 2B restart/reconciliation acceptance file was run separately: **2/2 passed**.
- Combined post-remediation M2-D evidence under Python 3.14.9: **124 passed, 0 failed, 0 skipped**. No assertion failures or remaining test-owned Gateway processes were observed at completion.
- Static verification: Ruff lint passed for all 17 selected test files; Ruff format check passed for the newly preserved Phase 2B acceptance test; Python 3.14.9 AST parsing passed for all 17 files; `uv lock --check --offline` and `git diff --check` passed.
- A broader Ruff format check reported seven unchanged pre-existing Gateway test files that would be reformatted. Those files have no diff from the previously tested M2-D commit; no formatting-only changes were introduced during acceptance.
- Runtime-parity interpretation: the test interpreter and Hermes runtime dependency set match Python 3.14.9/PM. Test-runner tools were borrowed from the development venv; this is not a claim that pytest is installed in the production runtime.
- This closes the Python interpreter/runtime-package parity regression gate for the selected M2-D scope. It does not replace formal task-owner reporting, production approval, or deployment acceptance. Automatic retry/replay remains disabled.
