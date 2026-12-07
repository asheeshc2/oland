# Hermes Module 2 — Task Orchestration & Execution Control

**Status:** M2-A through M2-D development scope closed; M2-E retry recommendation policy and native cancellation handshake implemented in isolated source/tests; focused acceptance passes. Production rollout remains NO-GO.
**Depends on:** Module 1 Runtime Integration (contract v1, profile-local SQLite ledger).\\
**Scope:** Plan, order, authorize, dispatch, observe, and safely settle task work.\\
**Non-goal:** Replacing Hermes Gateway admissions, turns, managed workers, delegation, provider routing, or their native execution ledgers.

## 1. Architecture decision

Module 2 is a control plane over the Module 1 task ledger and existing Hermes execution owners. It introduces explicit task graphs, a durable ready queue, policy-based scheduling, bounded retry decisions, and capability-aware dispatch plans. It does not execute model calls itself. Dispatch is handed to an existing native owner (Gateway admission, managed worker, or delegation) and correlated back through Module 1 native references/events.

The orchestration ledger remains profile-local. There is no cross-profile/global queue in this module.

## 2. Design principles and invariants

1. **Native execution authority:** Native admission/turn/worker/delegation state is authoritative for whether work ran. The scheduler records decisions and observations, not a competing execution truth.
2. **At-most-one active claim per task:** A task may have one live scheduler claim/dispatch lease. Expired leases are reconciled against the native owner before another dispatch is considered.
3. **Unknown means stop:** `outcome_unknown` is never automatically retried. It requires native receipt/evidence inspection and an explicit operator resolution.
4. **Retry only with proof:** Retry is permitted only for a classified transient failure before execution began, or when the operation has an explicit idempotent/re-entrant contract. A timeout after dispatch is not proof that nothing ran.
5. **Dependency safety:** A task is eligible only when every required predecessor has reached the dependency's configured success condition. Failed, cancelled, rejected, or unknown predecessors block dependants unless an explicit, audited override is approved.
6. **Immutable intent:** Module 1 TaskContract intent remains immutable. Scheduling policy, attempt number, lease, and dependency changes are separate records/events.
7. **Policy before dispatch:** Approval, risk, privacy, capability, budget, concurrency, and dependency checks must pass before dispatch.
8. **Fairness and boundedness:** Per-principal concurrency, queue limits, deadlines, retry budgets, and aging prevent starvation and runaway retries.
9. **No secret/content leakage:** Queue, claim, event, and scheduler records contain identifiers and bounded metadata only; prompts, transcripts, credentials, and raw outputs remain outside the orchestration ledger.
10. **Fail closed:** If capability, approval, dependency, or native-owner state cannot be verified, do not dispatch.

## 3. Logical components

- **Task Graph Manager:** validates parent-child relationships and explicit dependency edges; rejects cycles and invalid cross-profile references.
- **Eligibility Evaluator:** computes blocked/ready reasons from dependencies, approval, verification/acceptance gates, deadlines, and policy.
- **Scheduler:** selects eligible work by priority, age, deadline, principal fairness, and available capacity.
- **Capability Matcher:** matches required task capabilities to registered worker/agent execution profiles; it does not infer capability from a model name or endpoint credential.
- **Dispatch Adapter:** hands an approved claim to the existing Gateway admission, managed-worker, or delegation API and attaches the returned native reference.
- **Attempt & Retry Policy:** records attempts and decides whether a new attempt is safe; it never replays an unknown outcome.
- **Lease Reconciler:** recovers expired scheduler claims by inspecting the native owner before returning work to READY.
- **Audit/Event Projector:** appends decisions and projects scheduler state without rewriting immutable task intent or prior events.

## 4. Task graph and dependencies

Module 1's `parent_task_id` expresses lineage only. Module 2 adds explicit dependency edges with:

- `task_id`, `depends_on_task_id`;
- dependency condition: `execution_succeeded`, `verified`, or `accepted`;
- edge policy: `required` or `optional`;
- creation actor/time and optional approved override reference.

The default condition is `execution_succeeded`; higher assurance workflows may require `verified` or `accepted`. Optional edges are informational and do not block scheduling. Required edges block until their condition is met.

Graph rules:

- A task cannot depend on itself; insertion must be cycle-checked transactionally.
- Dependencies must refer to tasks in the same profile and authorized principal/project scope.
- Parent-child lineage does not implicitly create a dependency.
- A child may start independently unless an explicit required edge says otherwise.
- Deleting tasks/edges is not a recovery mechanism; preserve audit history and use compensating events.
- Graph depth, fan-out, and total task count are bounded by policy.

## 5. Queue and scheduling model

Recommended priority bands: `critical`, `high`, `normal`, `low`. The user/API may request a band, but policy can cap or downgrade it. Critical priority requires an authorized principal and reason.

Scheduling order is deterministic:

1. eligibility and safety gates;
2. priority band;
3. deadline urgency within a band;
4. age-based aging to prevent starvation;
5. principal/project fairness and concurrency quota;
6. stable enqueue sequence as tie-breaker.

Use weighted fair queuing or deficit round-robin across principals/projects rather than a single global FIFO. Apply per-principal and per-capability concurrency limits. The scheduler must not hold a SQLite write transaction while invoking a model, worker, or network API.

Initial implementation should use a periodic/in-process scheduler tick with durable claims; do not add Redis or a new queue service in the first release. A future multi-process scheduler may use SQLite atomic claim/lease transactions, but requires a separate concurrency/load acceptance test.

## 6. Claim and dispatch lifecycle

Proposed scheduler lifecycle (separate from Module 1 execution state):

`waiting_dependencies -> eligible -> claimed -> dispatching -> dispatched -> observed_running -> settled`

Side exits: `blocked`, `approval_required`, `capability_unavailable`, `deadline_expired`, `cancel_requested`, `cancelled`, `claim_expired`, `dispatch_failed`, `reconciliation_required`.

A claim includes `claim_id`, task ID, scheduler instance/epoch, worker profile, claimed time, lease expiry, attempt number, and idempotency token. The claim transaction must atomically verify eligibility and that no live claim exists. Dispatch occurs after commit. On response, attach the native owner reference and append dispatch event. A crash between claim and dispatch is reconciled; it is not blindly reissued.

## 7. Capability and worker matching

A worker profile is a registered, versioned descriptor containing:

- stable worker/profile ID and owner type;
- declared capability set and supported task classes;
- permitted privacy/risk ceiling;
- execution mode (local, remote, human approval, or delegated);
- provider/model constraints where explicitly configured;
- concurrency capacity and health/availability observation;
- policy and profile version.

Match by explicit capability intersection and policy constraints. Do not infer that a model supports a capability merely because of its name. Existing endpoint trust/capability maps remain security boundaries; task capability matching must not mint or widen provider credentials. If no compatible worker is available, leave the task queued with a reason rather than falling back to an arbitrary model.

## 8. Retry, timeout, and unknown outcome policy

Retry classes:

- **Pre-dispatch refusal:** no native owner started; safe to release claim and requeue, subject to bounded retry budget.
- **Transient native failure with proof of no side effect:** retry only when the native owner provides a durable not-started/refused receipt.
- **Execution failure:** retry only if the task contract declares a safe retry class and the operation is idempotent or compensatable; otherwise terminal failure/operator review.
- **Timeout after dispatch / process crash / missing receipt:** set or retain `outcome_unknown`; never auto-retry.
- **Permanent policy/capability/input failure:** do not retry without a changed, newly approved task intent.

Retry policy fields: max attempts, retryable classifications, exponential backoff with jitter, max delay, absolute deadline, and per-principal retry budget. Count an attempt durably before dispatch so a crash cannot create unlimited attempts. A pre-dispatch refusal may refund an attempt only when the native adapter proves execution never began.

No automatic retry is enabled by default in the first Module 2 release. Start with operator-visible retry recommendations and explicit approval; enable bounded automatic retry later for proven safe classes.

## 9. Approval, cancellation, and risk gates

- High/critical risk, restricted privacy, external side effects, destructive operations, or spend above policy require approval before dispatch.
- Approval is bound to task intent fingerprint, scope, risk, expiry, and approver identity. Any intent change requires new approval/new task.
- Cancellation is a request to the native owner, not proof of cancellation. Record `cancel_requested`, call the native cancel API, then wait for its durable terminal result.
- If native cancellation cannot be confirmed, retain `outcome_unknown` or `cancel_requested` and require reconciliation.
- A parent cancellation may request cancellation of descendants, but each native child must be independently settled; no cascade may silently delete work/evidence.

## 10. Persistence design (proposed; no schema changes in this architecture phase)

Additive tables are recommended:

- `orchestration_dependencies` — explicit DAG edges and dependency condition/policy.
- `orchestration_scheduler_claims` — durable claims/leases and scheduler epoch.
- `orchestration_attempts` — numbered dispatch attempts, classification, native ref, start/settle timestamps, and safe-retry decision.
- `orchestration_worker_profiles` — versioned capability/constraint descriptors (or a configuration-backed registry initially).
- `orchestration_policy_decisions` — approval/eligibility/dispatch decisions with policy version and reason codes.

Add indexes for eligible queue scans, active leases, dependency lookups, attempt history, and capability profile lookup. Use foreign keys and immutable/audited history. Keep task event vocabulary bounded and versioned; schema/event migration must be additive and tested on a copied profile before deployment.

## 11. API boundary (proposed)

Backend-neutral service operations:

- `add_dependency(...)`, `validate_graph(...)`;
- `evaluate_eligibility(task_id, at=...)`;
- `enqueue(task_id, priority, deadline, policy_context)`;
- `claim_next(worker_profile_id, scheduler_epoch, lease_seconds)`;
- `record_dispatch(claim_id, native_ref)`;
- `settle_attempt(attempt_id, native_observation)`;
- `request_cancel(task_id, actor, reason)`;
- `reconcile_expired_claims(at=...)`;
- `recommend_retry(task_id)` (decision only; no implicit dispatch).

Keep repository methods transactional and backend-neutral. Keep native dispatch adapters outside the repository. Do not put model/network calls inside database transactions.

## 12. Failure handling and recovery matrix

| Failure point | Durable interpretation | Next action |
|---|---|---|
| Before claim commit | No claim exists | Scheduler may select normally |
| After claim, before dispatch | Claim may be orphaned | Reconcile claim/native owner; requeue only with proof no dispatch occurred |
| Dispatch request sent, response lost | Outcome unknown | Query native owner; never blindly resend |
| Native worker running | Running | Observe heartbeat/owner state; renew claim only while ownership is valid |
| Worker finished, event write failed | Native owner authoritative | Reconcile native terminal receipt and append missing event idempotently |
| Lease expired, native state unavailable | Unknown | Block and request operator review |
| Dependency failed/cancelled/unknown | Dependant blocked | Explicit override or new plan required |
| Scheduler process crash | Claims persist | New scheduler epoch reconciles claims before dispatching more work |

## 13. Delivery phases

**M2-A — Contracts and graph:** dependency contract, cycle detection, graph queries, reason codes, tests.\\
**M2-B — Durable queue and claims:** queue records, atomic claims/leases, scheduler epoch, crash recovery tests.\\
**M2-C — Policy and capability matching:** worker profile registry, approval/risk gates, fairness/quotas.\\
**M2-D — Native dispatch adapters:** one adapter at a time (start with Gateway managed worker), native correlation and reconciliation.\\
**M2-E — Retry/cancel controls:** recommendation-only retries first, explicit cancellation handshake, then narrowly enabled safe retry classes.\\
**M2-F — Operational visibility:** queue depth, blocked reasons, lease expiry, attempts, per-principal fairness, audit timeline.

Each phase requires focused unit/integration tests, SQLite reopen tests, process-crash tests at each transaction boundary, and proof that unknown outcomes are not replayed. No phase should change the live profile until its migration and rollback plan pass against a copied database.

## 14. Acceptance criteria for Module 2

- DAG cycle and cross-scope references are rejected; required/optional dependency conditions behave deterministically.
- Scheduler selects eligible tasks in priority/deadline/aging order while respecting fairness and quotas.
- Two competing scheduler processes cannot claim the same task concurrently.
- A scheduler crash after claim or dispatch cannot produce duplicate native work.
- Expired claims are reconciled against native owners; unknown claims remain blocked.
- Capability mismatch and missing approval fail closed.
- Cancellation is not treated as complete until native confirmation.
- Retry limits/backoff/deadlines are durable; unknown outcomes never auto-retry.
- All decisions are auditable, idempotent, privacy-safe, and profile-scoped.
- Existing Module 1 focused tests and crash acceptance test remain green.

## 15. Explicitly deferred

- Redis, Celery, external message broker, or global distributed scheduler.
- Cross-profile task orchestration.
- Autonomous retry of unknown outcomes.
- Automatic model selection based only on model names.
- Arbitrary task replay or hidden background execution.
- UI implementation before service contracts and operational metrics stabilize.

## 16. Approved policy defaults

Approved before M2-A implementation:

- User-created task priority defaults to `normal`.
- Parent cancellation requests cancellation of descendants, but never force-deletes tasks or evidence; every native child must settle independently.
- Automatic retry remains disabled initially. M2-E starts with retry recommendations and explicit operator approval; safe retry classes require separate evidence and approval.

## 17. M2-A implementation record

M2-A adds immutable `TaskDependency` contracts, `DependencyCondition` (`execution_succeeded`, `verified`, `accepted`), and `DependencyPolicy` (`required`, `optional`). The SQLite repository supports idempotent edge creation, dependency/dependant reads, connected graph reads, transactional transitive cycle detection, and scope validation requiring matching principal and project references. Dependency edges are immutable and protected against update/delete at the database layer. The schema addition is additive; existing Module 1 task/event rows are not rewritten.

Parent-child `parent_task_id` remains lineage only and does not create an implicit dependency. Dependency graph operations do not schedule, dispatch, retry, cancel, or execute tasks.

Focused M2-A tests cover idempotency, conflicting edge attributes, self/transitive cycles, principal/project isolation, condition/policy persistence, and graph queries. M2-B durable queue/claims is the next implementation phase.

**Implementation boundary:** M2-A source and schema additions are implemented and tested. No scheduler, dispatch adapter, retry loop, worker profile, live service activation, or live-profile data migration was performed.


## 18. M2-B implementation record

M2-B adds a durable profile-local queue and scheduler claim ledger. Queue insertion is idempotent and defaults to `normal`; the initial claim order is deterministic by priority band, deadline (earliest first, no deadline last), enqueue timestamp, and stable sequence. Claims are committed atomically through the existing SQLite `BEGIN IMMEDIATE` writer transaction and carry a unique claim ID, scheduler epoch, worker profile ID, lease expiry, attempt number, and idempotency token.

Only unstarted tasks with satisfied approval gates and required dependencies are claimable. `verified` and `accepted` dependency conditions check the corresponding Module 1 lifecycle axes. Claims can be renewed only by their owning scheduler epoch while active and unexpired. A claim may be released for another attempt only when the caller supplies explicit proof that native execution never started. Expired claims move to `reconciliation_required`; the queue is not automatically reopened and no native work is replayed.

The queue/claim schema is additive. M2-B does not dispatch to a worker, run a scheduler loop, or mutate native Gateway admission/worker state. Fairness, aging, capability matching, approval policy decisions, and operational scheduler service remain M2-C and later work.

Focused tests cover priority/deadline order, dependency gates, claim renewal, proof-gated release, attempt numbering, expired-lease reconciliation, concurrent claimers, and backend reopen durability. Existing Module 1 crash acceptance tests remain part of the regression set.


## 19. M2-C implementation record

M2-C introduces explicitly registered worker profiles with declared capability sets, maximum risk and privacy classes, endpoint trust classification, and worker/principal/project concurrency ceilings. Capability eligibility is exact set inclusion; no capabilities are inferred from model names. Restricted/confidential tasks cannot be assigned to an untrusted endpoint. Disabled profiles, missing capabilities, exceeded risk/privacy ceilings, insufficient endpoint trust, and exhausted quotas fail closed.

Policy evaluation is persisted as immutable, append-only decision evidence with reason codes. The queue claim path now requires a registered worker profile and evaluates each candidate in deterministic queue order before creating a claim. A denied candidate remains queued and the scheduler may consider the next eligible candidate. Dispatch remains out of scope.

M2-C acceptance requires focused tests for allowed/denied capability and trust decisions, disabled profiles, quota enforcement, policy evidence persistence, and the M2-A/M2-B regression suite. This phase remains code-only until validation and controlled schema migration are complete.

## 20. M2-C architecture start — audit baseline (2026-12-04)

**Phase:** M2-C — Policy & Capability Matching.\\
**Current work mode:** Architecture/design and read-only audit only. No source code, SQLite schema, live profile database, service, or runtime configuration was changed during this phase start. Existing working-tree changes and generated files are preserved.

### 20.1 Scope

M2-C owns the policy decision between a queued task and an eligible registered worker profile. It must provide:

1. Explicit worker-profile registration and lifecycle.
2. Exact capability-set matching; no capability inference from model names, provider labels, or credentials.
3. Risk and privacy ceilings plus endpoint-trust enforcement.
4. Approval gates bound to the task intent and authorization scope.
5. Worker-wide, per-principal, and per-project concurrency quotas.
6. Fair scheduling and aging so a continuous stream of high-priority work cannot starve lower-priority eligible work.
7. Append-only, privacy-safe policy decision evidence.
8. Fail-closed behavior when any required policy input is absent, stale, or unverifiable.

M2-C may decide whether a claim is permitted and which queued candidate is eligible. It must not dispatch work, call a model, start a worker, or change native Gateway/delegation state; those belong to M2-D.

### 20.2 Read-only implementation audit

The current working tree already contains an initial M2-C implementation:

- WorkerProfile contracts include capabilities, risk/privacy ceilings, concurrency limits, enabled/disabled state, and endpoint trust.
- SQLite has worker-profile and policy-decision tables.
- Capability matching uses exact required-capability subset checks.
- Risk/privacy ceilings and the untrusted-endpoint restriction are evaluated fail-closed.
- Worker, principal, and project active-claim quotas are checked.
- Policy decisions are persisted with reason codes; database triggers reject update/delete.
- claim_next evaluates candidates and records allow/deny evidence inside the claim transaction. Approval states pending, denied, and expired are excluded from enqueue/claim eligibility.

These are existing uncommitted working-tree artifacts, not changes made in this M2-C start. Preserve them; do not reset, clean, or overwrite unrelated changes.

### 20.3 M2-C gaps to resolve before implementation acceptance

**C1 — Worker-profile versioning:** register_worker_profile currently updates an existing profile_id in place. The design calls for versioned descriptors, but policy decisions retain only the profile ID. Define immutable profile versions and ensure every decision records the exact profile version and policy version used. Historical decisions must remain interpretable after a profile changes.

**C2 — Approval evidence:** queue eligibility currently checks the task approval-state value, but the M2-C acceptance suite does not yet prove approval binding to the immutable task-intent fingerprint, principal/project scope, risk, expiry, and approver identity. Define and test this binding. Any intent/scope/risk change must require fresh approval.

**C3 — Fairness and aging:** current candidate order is priority, deadline, enqueue time, and sequence. No persisted principal/project fair-share cursor, weighted fair queue/deficit round-robin, or age-based priority promotion is present. Specify a deterministic starvation-resistant algorithm and its persisted state before changing the queue schema or claim path.

**C4 — Policy audit completeness:** decision evidence is immutable, but currently lacks profile-version and policy-version identifiers. Add these to the design; retain bounded reason codes and never store prompts, credentials, transcripts, or raw task content.

**C5 — Acceptance coverage:** add tests for profile-version immutability/history, approval expiry and intent binding, fair-share behavior under competing principals/projects, aging/starvation bounds, and simultaneous quota contention. Keep all M2-A/M2-B tests in the regression set.

### 20.4 Verification snapshot

Command: uv run --no-sync pytest -q tests/persistence_sqlite/test_orchestration.py tests/persistence_sqlite/test_orchestration_dependencies.py tests/persistence_sqlite/test_orchestration_queue.py tests/persistence_sqlite/test_orchestration_policy.py tests/persistence_sqlite/test_orchestration_e2e.py

Result: **21 passed, 2 failed**.

- M2-C policy tests passed in this run.
- Two failures are in existing M2-B queue tests:
  - test_claim_renewal_and_proven_pre_dispatch_release: release_claim_before_dispatch raises NameError because local variable row is referenced before being defined.
  - test_queue_and_claim_survive_backend_reopen: the test asks unregistered profile worker-2 to claim; the repository correctly rejects an unregistered worker profile. Align the test setup with the registration contract or revise the expected assertion without weakening profile registration.
- These failures are recorded only; no source/test changes were made.

### 20.5 M2-C exit criteria

M2-C is not accepted until C1–C5 are designed, implemented in a separately authorized implementation step, and verified by focused tests plus M2-A/M2-B regression tests. The policy/capability checks already present are a useful baseline, not proof that the full M2-C scope is complete.

**Safety boundary remains unchanged:** no automatic retry, no automatic replay, one active claim per task, and no dispatch before policy/approval/capability checks pass.

## 21. M2-C detailed design proposal (not yet approved for implementation)

The following closes the architecture gaps identified in section 20. It is a design proposal only; it does not authorize source/schema changes.

### 21.1 Immutable worker-profile versions

- Keep worker_profile_id as the stable logical identity and add a monotonically increasing profile_version.
- Registration creates a new immutable version; it never edits a historical version in place.
- A separate current-version pointer (or equivalent active marker) identifies which version new claims may use. Disabling a profile prevents new claims but does not rewrite prior decisions.
- A policy decision stores worker_profile_id, profile_version, policy_version, and a deterministic policy-ruleset fingerprint.
- Existing claims remain pinned to the profile version used when claimed. A profile update cannot silently alter the authorization of an in-flight claim.
- Re-enabling or changing capabilities, trust, risk/privacy ceilings, or quotas creates a new version.

### 21.2 Approval grant contract

An approval grant must be bound to all of:
- task_id and immutable task payload/intent fingerprint;
- principal_id and project_ref (including explicit null project scope);
- risk_class, privacy_class, and the approved operation/scope fingerprint;
- approver identity and approval authority;
- approved_at, expires_at, and an immutable approval reference.

A claim is permitted only when the task is not in a pending/denied/expired approval state and a matching, unexpired approval grant exists whenever policy requires approval. A grant for a different intent fingerprint, principal, project, risk, privacy class, or scope is not reusable. Approval revocation/expiry blocks future claims; it does not silently rewrite historical decision evidence. Any intent change is a new immutable task and requires a new approval.

Policy must require explicit approval for high/critical risk, restricted privacy, destructive operations, external side effects, or spend above a configured threshold. If spend/side-effect classification is unavailable, the policy must fail closed rather than assume low risk.

### 21.3 Fair scheduling and aging

Use deterministic weighted deficit round-robin across principal/project scheduling lanes, after eligibility and policy checks:

1. Build eligible candidates; denied or blocked candidates remain queued and do not consume a fairness turn.
2. Group candidates by principal and project lane (a documented null-project lane for tasks without project_ref).
3. Persist each lane's weight, deficit, and last-served sequence plus a scheduler cursor. Initial weight is 1 for every lane; no hidden priority for a particular principal.
4. Visit lanes in deterministic cyclic order. On a lane visit, add its configured quantum (weight 1–16); serve one task per unit of deficit, and retain the cursor while both deficit and eligible work remain. A task consumes one unit; variable-cost scheduling is deferred until a trustworthy bounded cost estimate exists.
5. Within a lane, order by effective priority, deadline urgency, enqueue time, and stable enqueue sequence.
6. Apply aging by promoting a waiting task by one band after each configured aging interval, capped at high. Aging never grants critical priority; critical remains reserved for explicitly authorized requests with a reason.
7. Inactive lanes shed stale deficit credit. Persist fairness cursor, deficits, turn sequence, and claim in the same SQLite write transaction so a crash cannot duplicate or skip a turn.

Initial proposal: aging interval 15 minutes, capped at high; lane weight 1; task cost 1. These are tunable policy defaults and require explicit approval before implementation. Deadline urgency may order tasks within a lane but must not bypass risk, approval, quotas, or fair-share selection.

### 21.4 Quota semantics

- Count claims in active or reconciliation_required state against worker, principal, and project limits. Unknown/reconciliation-required work continues consuming capacity until positively reconciled.
- Check all three quota levels and create the claim atomically in one SQLite write transaction.
- A denied quota decision records stable reason codes and leaves the task queued.
- Quota increases or profile changes apply only to new claims under the new profile version; they do not alter the recorded basis of existing claims.
- No automatic lease expiry release: reconciliation remains mandatory.

### 21.5 Policy decision record

Each immutable decision records:
- decision_id, task_id, worker_profile_id, worker profile version;
- policy version and policy-ruleset fingerprint;
- allowed/denied and bounded reason codes;
- decided_at and scheduler epoch;
- approval reference/version when applicable;
- fairness lane/turn reference and quota snapshot identifiers (counts only, no sensitive task content).

Do not store prompts, transcripts, credentials, raw outputs, or full task payloads in policy evidence. Historical records are append-only; corrections are new decisions, never updates/deletes.

### 21.6 Required acceptance tests

- Profile registration creates immutable versions; an update leaves the old version and decisions readable.
- A claim pins the exact profile and policy version even if a newer version is registered.
- Approval grants fail on expired, revoked, mismatched-intent, mismatched-principal/project, or mismatched-risk/privacy/scope cases.
- Missing approval evidence fails closed when the policy requires approval.
- Fair-share tests with at least three principals/projects demonstrate bounded service for low-priority work under a sustained high-priority stream.
- Aging promotion is deterministic, time-bound, and never promotes to critical.
- Quotas remain enforced under competing claimers and reconciliation_required claims continue consuming capacity.
- Decision records are immutable, profile/policy-versioned, idempotently queryable, and contain no sensitive content.
- Existing M2-A/M2-B and Module 1 crash-recovery acceptance tests remain green.

**Decision status:** proposal recorded for architecture review. Do not implement these proposed defaults or schema changes until explicitly approved.

## 22. M2-C implementation record — approved design applied (2026-12-04)

**Approval:** user approved the M2-C detailed design proposal in section 21.\\
**Implementation status:** C1–C4 implemented in the SQLite orchestration layer; C5 focused acceptance tests added and passing.\\
**Deployment status:** no live Hermes service was restarted and no production state.db was opened or migrated. All verification used isolated test databases.

### 22.1 C1 — Immutable worker profile versions

- Added `orchestration_worker_profile_versions` with composite key (profile_id, profile_version), canonical SHA-256 descriptor fingerprint, and creation timestamp.
- Added database triggers that reject update/delete of historical profile versions.
- `register_worker_profile` creates a new version only when the descriptor changes; identical registration is idempotent.
- Legacy profiles are lazily captured as version 1 on first policy evaluation/registration. If a pre-versioned profile changes, the previous descriptor is preserved as version 1 before the new version is created.
- Added `worker_profile_versions(profile_id)` read API.
- Scheduler claims now pin `profile_version`; policy decisions pin profile version, policy version, and policy fingerprint.

### 22.2 C2 — Intent-bound approval grants

- Added immutable `orchestration_approval_grants` and append-only `orchestration_approval_revocations`.
- Grant binding includes task identity/fingerprint, principal, project (including null scope), risk, privacy, operation/scope fingerprint, approver, authority, approval time, and expiry.
- Approval grant creation is idempotent by approval_ref and appends an approval-state event.
- Revocation is append-only and idempotent; conflicting revocation evidence raises an idempotency conflict.
- High/critical-risk tasks, restricted-privacy tasks, and tasks explicitly marked `requires_approval=True` fail closed without a matching, unexpired, non-revoked grant.
- `requires_approval` is tri-state: `True` requires approval, `False` explicitly declares no additional approval gate, and `None` (the new-contract default / unclassified side-effect status) fails closed. Task producers must set True for destructive operations, external side effects, spend above policy threshold, or unknown side-effect classification.
- Existing pre-versioning task rows receive the compatibility default False when the additive column is introduced; new task contracts default to None unless the producer explicitly classifies them.
- Approval matching includes immutable objective/scope/capabilities/acceptance criteria/session/parent/contract version and the tri-state approval requirement. Grant reuse across task IDs is rejected.
- Approval state remains an independent lifecycle projection; expiry/revocation blocks new claims through policy evaluation even if the historical projection still says approved.

### 22.3 C3 — Fair scheduling and aging

- Added persisted `orchestration_fairness_lanes`, keyed by a stable digest of principal + project lane.
- Implemented cursor-based weighted deficit round-robin: each lane receives its configured quantum (default weight 1); a lane is served until its deficit is exhausted or its eligible queue is empty.
- Lane visits are deterministic by sorted lane key with a persisted cyclic cursor. Inactive lanes shed stale deficit credit; deficits are capped at 1024.
- Within a selected lane, ordering is effective priority, deadline, enqueue timestamp, and stable queue sequence.
- Aging promotes one band per 900 seconds and is capped at high; critical is never granted by aging.
- Fairness state and the claim are written in the same SQLite transaction. The selected policy decision records its fairness lane and turn.

### 22.4 C4 — Policy audit completeness

Policy decisions now retain profile_version, policy_version, policy fingerprint, scheduler epoch, approval reference, fairness lane/turn, and a bounded quota-count snapshot. The quota snapshot is exposed through the immutable PolicyDecision read contract as well as persisted in SQLite. Existing update/delete triggers continue to make decision evidence immutable. No prompt, transcript, credential, or raw task payload is copied into these records.

### 22.5 C5 — Acceptance coverage added

New tests cover:
- Profile version creation, historical descriptor preservation, version pinning in decisions, and immutable-history triggers.
- Approval-required denial, live grant acceptance, revocation, expiry, and cross-task grant non-reuse.
- Principal-lane round-robin fairness, weighted 2:1 service, and fairness-turn audit evidence.
- Low-priority aging promotion to high.
- Existing quota, capability, endpoint trust, dependency, lease, reopen, and Module 1 crash-recovery regressions.

### 22.6 Schema

Schema version advanced from 34 to 35. Changes are additive: new tables and reconciled columns for profile version, policy version/fingerprint, scheduler epoch, approval/fairness references, quota snapshot, claim profile version, and the tri-state task approval requirement. No existing task, admission, claim, or profile data was rewritten in the test suite.

### 22.7 Current verification

Focused command covering orchestration contracts, persistence, queue, policy, E2E, and Module 1 Gateway submission/crash-recovery/correlation tests:

**58 passed.**

Additional focused policy/queue rerun after the initial inactive-lane deficit reset:

**16 passed.**

Ruff check and format checks passed for all changed Python implementation/test files. Python compileall passed.

### 22.8 Remaining release gate

M2-C implementation is ready for broader repository regression and review, but is not yet marked release-accepted. Run the full persistence and repository test suites, inspect the final diff, and obtain a separate deployment decision before opening the live state.db or restarting Hermes.


## 23. Final M2-C verification and release status

### 23.1 Final focused regression

After the final tri-state approval change, the combined orchestration + Module 1 regression command completed:

**58 passed in 3.65s** after the final tri-state approval and quota-snapshot read-contract changes.

The command covered orchestration contracts, SQLite task/dependency/queue/policy/E2E tests, plus Module 1 Gateway submission, crash-recovery acceptance, recovery, and worker-correlation tests.

Ruff check: passed. Ruff format check: passed. Python compileall: passed. Git diff whitespace check: passed.

### 23.2 Broad persistence regression

A broad `tests/persistence_sqlite` run (before the final tri-state approval hardening, using an isolated tmpfs pytest base directory) completed with:

- **2,820 passed**
- **10 failed**
- **32 skipped**
- **1 teardown error**

The failures were in unrelated persistence areas: shared assembly test-global leakage (the failing assembly test passes when run alone), concurrent WAL/file-descriptor lifecycle tests, a time.monotonic test fixture exhausting its iterator, and a pre-existing logger-name assertion for `persistence.sqlite._orchestration_bridge`. No failure was reported in the focused orchestration or Module 1 regression set. The broad suite is not green and remains a release gate; do not hide or rewrite these failures as M2-C successes.

### 23.3 Final status

- C1–C5 implementation and focused acceptance: **complete**.
- Broad repository persistence regression: **not fully green; unrelated failures recorded above**.
- Production migration/service restart: **not performed**.
- Live `state.db`: **not opened or modified**.
- Deployment/rollout: **pending separate approval**.

The implementation remains fail-closed for unknown new-task side-effect classification, preserves legacy task compatibility, and keeps automatic retry/replay disabled.


## 24. M2-C broad release acceptance — completed (2026-12-04)

### 24.1 Correct test-runner diagnosis

The initial direct `pytest tests/persistence_sqlite` invocation ran all files in one Python process. That is not the repository's canonical isolation model: `tests/conftest.py` and `scripts/run_tests.sh` specify one fresh Python process per test file to prevent module-global state, registry handles, and monkeypatched clocks from leaking between files. In the single-process run, 2,821 tests passed while assembly registry assertions and WAL lifecycle checks observed cross-file state; the snapshot test's patched `time.monotonic` also exhausted during teardown. The affected assembly, WAL lifecycle, snapshot, and logger tests were then run individually; all except the logger namespace assertion passed in isolation.

The orchestration bridge logger was a genuine M2-C integration issue: `_orchestration_bridge.py` used a module-derived logger name not in the backend's established logger namespace. It now uses `logging.getLogger("hermes_state")`; `tests/persistence_sqlite/test_logger_names.py` passes.

A first isolated-runner attempt placed test files under `/dev/shm`. The WAL descriptor test checks whether a path contains the substring `shm`, so `/dev/shm` itself caused an unrelated false positive for anonymous tmpfs file descriptors. The canonical per-file runner was therefore rerun on `/run` (tmpfs), whose path does not contain `shm`; this preserves process isolation and avoids ZFS-backed `/var/tmp` I/O stalls.

### 24.2 Final canonical broad persistence acceptance

Executed the repository's `scripts/run_tests_parallel.py` per-file runner over `tests/persistence_sqlite`, with 2 workers and a `/run` tmpfs scratch root:

- **368 test files**
- **2,831 tests passed**
- **0 failed**
- **32 skipped** (macOS/Windows platform-specific tests, expected on Linux)
- **No retry/flaky files**
- **Runner exit code 0; 282.1 seconds**

The previously failing assembly, WAL concurrency, snapshot interruption, WAL lock-guard lifecycle, and logger-name tests all passed in this final run. The earlier `time.monotonic` teardown error did not recur under per-file isolation.

### 24.3 Final M2-C focused regression and static checks

Executed the per-file focused regression set across orchestration contracts, SQLite orchestration persistence/dependencies/E2E/policy/queue, and Module 1 Gateway submission/crash-recovery/recovery/worker-correlation:

- **10 test files; 58 passed; 0 failed**.

Additional checks after the logger namespace correction:
- Ruff lint: passed.
- Python compileall for orchestration implementation: passed.
- `git diff --check`: passed.
- Ruff formatting had passed in the earlier focused verification; the final post-fix source change was a single logger-name string replacement.

### 24.4 Release decision and production boundary

- M2-C C1–C5 implementation: **complete**.
- Focused acceptance: **58/58 passed**.
- Broad canonical persistence acceptance: **2,831 passed, 0 failed, 32 platform skips**.
- M2-C code release acceptance: **accepted for the next controlled deployment-approval step**.
- Live database remains at schema v34; the separately verified backup and v35 dry-run copy remain as recorded in the deployment-preparation report.
- Hermes WebUI remains active; no service restart or production schema migration was performed.
- Production rollout remains **pending separate explicit user approval**.
- No automatic retry/replay was enabled; no Git commit was created.

The earlier non-canonical single-process test results are superseded by this final canonical per-file acceptance run and are retained above as diagnostic history, not as the release result.

## 25. Production rollout — schema v35 (2026-12-04)

- Production rollout explicitly approved by the user.
- Proxmox host reported `zpool status -xv`: all pools healthy; SSD1T read/write activity present and no pool errors reported.
- During the first controlled stop, Hermes gateway shutdown waited on a PM worker blocked in ZFS I/O. No live DB migration was attempted during that wait. Once the worker and service cleanup completed, a fresh process/FD/mmap scan confirmed no remaining handles to `/root/.hermes/state.db`.
- Created a fresh SQLite online backup before migration:
  `/root/.hermes/backups/m2c-production-rollout-20261204-1635/state.db.pre-v35.bak`
  Size: 940,822,528 bytes; schema v34; `quick_check=ok`; `integrity_check=ok`; SHA-256 `ae1af9eefb7b5283e7b15bf99573914d87e547a1f0e76c2f49de6d0e059f74b8`.
- Verified backup hash again immediately before migration; hash unchanged.
- Stopped DB users before migration. WebUI stopped cleanly; gateway required systemd timeout/cleanup while a worker was blocked in storage I/O. Migration proceeded only after the gateway and worker were gone and DB FD/mmap scan was empty.
- Applied schema v35 through canonical `persistence.sqlite._holder.StoreHolder` initialization using the repository `.venv` Python runtime.
- Migration verification: schema v35; all five M2-C required tables present; 17 orchestration triggers; `quick_check=ok`; `integrity_check=ok`; `foreign_key_check` returned 0 violations.
- Controlled service startup at 2026-12-04 16:45 IST: `hermes-webui`, `hermes-gateway`, and existing `hermes-dashboard` all active/running. Gateway WhatsApp bridge logged `Bridge ready (status: connected)` and `Bridge started on port 3000`.
- Local HTTP probes: ports 8787 and 9191 returned HTTP 302 (application responded; redirect expected for unauthenticated root); port 3000 initially probed before bridge startup and returned unavailable, then gateway logs confirmed bridge ready and `ss` showed listener on 127.0.0.1:3000.
- Post-start DB verification: schema v35, `quick_check=ok`, `integrity_check=ok`, 0 FK violations; pre-migration backup SHA-256 unchanged.
- Known startup warnings remain: Netlify/Magnific MCP OAuth credentials unavailable in non-interactive service context; Superpowers plugin metadata schema warnings; auxiliary OpenRouter fallback warning about possible paid usage. These did not prevent gateway startup or WhatsApp bridge connectivity and were not modified as part of this rollout.
- No Git commit made. Existing unrelated working-tree changes preserved. No rollback required.


## 26. Live Gateway M2-C functional smoke — 2026-12-04

- Ran against the already-running production Gateway without restarting services or changing runtime configuration.
- Service checks: `hermes-webui`, `hermes-gateway`, and `hermes-dashboard` all reported active. Dashboard `/api/status` returned HTTP 200 with `gateway_running=true`, `gateway_state=running`, and `overall=ok` (Gateway's unauthenticated `/api/status` probe returned 401; the authenticated/dashboard status surface was healthy).
- Live database inspected strictly read-only (`mode=ro`): schema version 35; SQLite `quick_check=ok`.
- Existing Gateway correlation evidence: 5 `orchestration_tasks`, 27 immutable orchestration events, and 8 native references. The tasks are admission-correlated (`admission-<id>`); recent records include running and terminal execution-state events. Sanitized latest task states showed 3 completed and 2 cancelled. No prompt text, credentials, or raw payloads were read or emitted.
- No synthetic production task, worker profile, approval grant, queue entry, or scheduler claim was created. Current live M2-C scheduler state is empty: 0 worker profiles/profile versions, 0 queue entries, 0 scheduler claims, 0 policy decisions, 0 fairness lanes, and 0 fairness scheduler-state rows. Therefore the live Gateway smoke confirms its admission/task/native-reference/event correlation path, but does **not** exercise live C1–C5 worker-policy scheduling because no production worker profile or queued orchestration task is registered yet.
- Isolated M2-C + Module 1 regression rerun with the canonical per-file runner and `--file-retries 0`: 10 files, 58 passed, 0 failed. This covered orchestration contracts, persistence, dependencies, queue, policy, end-to-end reopen, and Module 1 Gateway submission/crash-recovery/recovery/correlation.
- Automatic retry/replay remained disabled; no service restart, live DB write, configuration change, Git commit, or production test fixture was introduced by this smoke test.
- Result: live Gateway admission correlation **PASS**; schema/integrity **PASS**; focused M2-C/Module 1 regression **PASS**; live C1–C5 scheduler exercise **NOT RUN** (no registered production worker/queue, intentionally left untouched).


## 27. M2-D Phase 1 — dispatch contract frozen (2026-12-04)

- Phase 1 completed as a design-only change; no M2-D implementation or runtime wiring was performed.
- Frozen v1 adapter: Gateway managed worker only. Existing Gateway admission/FIFO/managed-worker lifecycle remains the sole execution authority; M2-D does not spawn, register, or adopt workers directly.
- Frozen interfaces: trusted execution-input resolver, server-controlled Gateway worker binding, internal Gateway orchestration port, admission lookup/reconciliation, and one-claim dispatch coordinator.
- Frozen idempotency: one scheduler claim maps to one deterministic Gateway request ID derived from its persisted idempotency token; ambiguous outcomes are looked up/reconciled and never blindly resubmitted.
- Frozen state model: scheduler claim states remain separate from task execution projection; native Gateway evidence alone determines running and terminal outcomes.
- Important contract gap recorded: TaskContract stores a payload fingerprint, not executable prompt/content. A trusted resolver must provide text and prove fingerprint equality; v1 is text-only and requires an existing same-profile session reference.
- Phase 2 repository work was expected to add immutable worker-profile-version reads, durable dispatch-intent binding, claim settlement, and reconciliation transitions. Phase 2A selected a dedicated immutable dispatch-intent table (see Section 28); production migration remains a separate, explicitly authorized operation.
- Detailed interfaces, state tables, idempotency rules, security boundary, failure matrix, and acceptance gates: `docs/architecture/module-2d-dispatch-contract.md`.
- Automatic retry/replay remains disabled. Production DB, service state, configuration, and unrelated working-tree changes were not modified.

## 28. M2-D Phase 2A — repository contracts and durable dispatch identity (2026-12-04)

- Phase 2A implementation started in isolated repository/persistence scope. Gateway adapter, worker spawn/adoption, scheduler loop, production migration, and runtime dispatch are not part of this increment.
- Added backend-neutral repository contracts for exact immutable worker-profile-version lookup, durable dispatch-intent recording/lookup, claim settlement, and reconciliation-required transitions.
- Added immutable `DispatchIntent` value contract and a dedicated profile-local `orchestration_dispatch_intents` table. The table binds one scheduler claim to one deterministic `m2d-<idempotency_token>` request ID and the task's existing payload fingerprint; claim ID and request ID are both unique. Update/delete triggers enforce immutability.
- `record_dispatch_intent` is epoch- and live-lease-fenced for first insert, checks the deterministic request ID, and atomically persists the intent, deterministic dispatch-intent event, and `dispatched` execution projection. Exact repeats verify and return the same record/event; the method does not call Gateway or authorize execution.
- `settle_claim` requires a persisted dispatch intent and a known terminal outcome supplied by the caller after authoritative native evidence; claim, queue, execution projection, and deterministic event are updated atomically. Reconciliation-required claims can settle from later terminal evidence.
- `require_claim_reconciliation` fences active claims from new claims/re-dispatch and writes deterministic metadata-only recovery evidence. When a dispatch intent exists, it also records `outcome_unknown` as a separate execution-state event/projection. Reason codes are bounded lowercase identifiers; conflicting reason reuse is a hard consistency error.
- Schema DDL is additive and is included in the canonical schema declaration; no production `state.db` was opened or migrated. No Gateway authorization/lifecycle code, services, or configuration were changed.
- Focused M2-C repository/persistence + Module 1 regression: 11 test files, 65 passed, 0 failed. This includes concurrent duplicate-intent writers, immutable profile-version reads, epoch/lease fencing, claim settlement, reconciliation, and Module 1 Gateway crash/recovery/correlation tests. The full `tests/persistence_sqlite` directory suite was not completed; an initial broad run stalled in host ZFS `fsync`, so the focused acceptance set was rerun with test scratch on `/dev/shm`.
- Static verification: Ruff checks passed; Ruff formatting check passed; Python compilation passed; `git diff --check` passed. No commit or staging performed.


## 29. M2-D Phase 2B reliability recovery audit — 2026-12-07

- Existing Phase 2B adapter, trusted execution-input resolver, stable request identity, exact pre-submit lookup, native receipt correlation, and reconciliation transitions were verified in source and focused tests. This was recovery of existing implementation, not a second adapter implementation.
- Tightened the Gateway TicketStore purpose to `orchestration-dispatch`, a one-time, 30-second, profile-bound grant carrying exactly `session:submit`. The native `SessionAuthority.authorize` check against the exact `SessionRef` remains mandatory; the broader interactive grant is not reused.
- A December 4 Gateway watchdog dump showed the owner event loop blocked while `SessionAuthority.receipt` read the SQLite admission ledger. The receipt lookup, optional terminal-result projection, and cancel status recheck now run through `asyncio.to_thread`; slow-read regression tests assert that the owner event loop remains responsive.
- The semantic task validator was corrected so a preservation instruction such as “do not create a clean clone/worktree” does not misclassify an implementation task as read-only. The previous validator was preserved as a timestamped backup outside the repository source tree.
- Focused M2-D/M2-A/Module 1/receipt regression: **133 passed, 6 skipped**; Gateway event-loop guard: **9 passed**; prompt queued-transfer: **20 passed**; hosted RPC: **24 passed** (existing async teardown warnings noted). Ruff lint passed for all 84 changed Python files after narrow lint cleanups; Python AST parsing and `git diff --check` passed.
- A broader one-process run over all changed test files stalled in uninterruptible ZFS read I/O before reporting results. A separate Hermes-managed Run #13 also ended without a final report after its canonical test runner launched parallel pytest processes blocked in ZFS I/O. Those blocked test attempts are **not** counted as test failures or passes. The equivalent focused suite had passed using the existing `.venv` directly; do not run environment provisioning or automatic retries to recover this result.
- M2-D Run #13 is recorded as unsuccessful; the Kanban task remains blocked pending a fresh controlled manual run and independent semantic acceptance. Automatic retry/replay remains disabled.
- No production dispatch, live DB migration, service restart, configuration change, or ComfyUI integration was performed in this recovery audit.


## 30. M2-D Phase 2C-B — isolated lineage, runtime provenance, and acceptance correction (2026-12-07)

- Scope was limited to repository tests and isolated acceptance evidence. The live Gateway, production database, scheduler, production configuration, and services were not accessed or changed.
- Lineage diagnosis: the lineage module passed **10/10** independently; the reservation module passed **5** with **4 skips**; combined dispatch/runtime-binding/reservation/lineage tests passed **32** with **4 skips**. The earlier ambiguous failure marker did not represent a lineage regression.
- Root cause of the expanded runtime-suite failures: `tests/gateway/test_managed_worker_finished_exit.py` omitted `await` when calling async `SessionAuthority._stamp_claim(...)`. Without the awaited claim stamp, the test fixture did not populate the expected execution-generation authority and the child worker was rejected as stale. This was a test defect, not evidence of a managed-worker implementation defect.
- Applied exactly one source-tree change: added `await` to that test call. No product implementation file was changed. The corrected module passed **3/3**.
- Full focused regression after the correction: **65 passed, 4 skipped, 0 failed** in **127.33s**, on a disposable Python **3.14.9** interpreter environment. The set covered dispatch, runtime binding, reservation, lineage, fencing, managed-worker launch, environment boundary, finished exit, unknown status, dispatch persistence, and orchestration E2E/restart recovery. Four skips are Linux-inapplicable platform-specific clock-step/fingerprint tests.
- Runtime provenance caveat: the PM-selected Hermes runtime uses Python 3.14.9; the repository developer `.venv` uses Python 3.14.7. Tests used a disposable Python 3.14.9 interpreter with developer test packages exposed through a `.pth` file, not the exact PM venv. The PM venv does not include pytest. An offline complete-environment resolution could not finish because `opentelemetry-api==1.45.2` was not cached; no network or official PM environment modification was attempted.
- Dependency evidence: `uv lock --check --offline` passed. The lock-aware incompatibility check returned no unexpected incompatibilities; the apparent Pillow 13.0.0 vs browser-harness 12.3.0 mismatch is an intentional `uv.lock` override.
- Repository state: only the one-line test correction was applied; `git diff --check` passed. No commit/push. Existing unrelated untracked artifacts were preserved.
- Phase 2C-B isolated regression evidence: **PASS with the interpreter-environment caveat**. This does not authorize or imply production acceptance. Production dispatch, live database access/migration, scheduler activity, configuration change, and service restart remain separate approval gates. Automatic retry/replay remains disabled.


## 31. M2-D Phase 2C — emergency-stop remediation (2026-12-07)

- Added latest worker-profile version validation at runtime binding and immediately inside the serialized Gateway submit boundary. Historical version 1 no longer controls current enablement.
- Added independent fail-closed startup opt-in `HERMES_M2D_DISPATCH_ENABLED` (default false), plus an in-process async dispatch gate with emergency `disable_dispatch()` semantics. Disable closes the gate immediately and waits only for a submit already across the boundary; queued/future submits are refused.
- A claim with a durable dispatch intent that is stopped before Gateway submit is fenced for reconciliation, not released for retry. Existing accepted admissions may still be correlated; unknown outcomes remain reconciliation-only. Automatic retry/replay stays disabled.
- Targeted runtime-binding and dispatch tests: **23 passed**; Ruff lint and formatting passed. Runtime used for this targeted run was the repository `.venv` Python 3.14.7.
- Broader post-remediation regression attempts did not complete: the pre-existing untracked isolated acceptance test launched a test-owned `gateway.run` child and stalled; that test runner and child were stopped. Two further extended regression attempts (persistence-inclusive and managed-worker focused) also stalled and were stopped. Neither interrupted attempt is counted as a pass/failure. Full post-remediation M2-D regression remains pending.
- No production DB, Gateway, scheduler, service, schema, or live environment was modified. No commit/push of this remediation yet. Production readiness remains **BLOCKED** pending full regression, database-copy rehearsal, rollback rehearsal, and separate approval.


## 32. M2-D post-remediation controlled regression acceptance (2026-12-07)

- Tested the pushed emergency-stop commit `868b6171e8277f247c5f8843a82bfb1b9a649589` in a detached worktree with isolated HOME/HERMES/XDG/TMP state. No production DB, Gateway, scheduler, service, or live profile was used.
- **122/122 selected M2-D regression tests passed** across agent dispatch/contracts, Gateway binding and managed-worker lifecycle/fencing, and SQLite orchestration/persistence/policy/queue/restart. Four long-running lineage cases were isolated individually after a combined run reached its time bound; all four passed.
- The pre-existing untracked Phase 2B isolated acceptance test was excluded from the normal batch, copied byte-for-byte into the detached worktree, and run separately: **2/2 passed** (terminal settlement survives reopen; ambiguous submit remains reconciliation-only after restart). Temporary copy removed; original file untouched.
- Total controlled evidence: **124 tests passed**. No assertion failures; test-owned processes were absent at final process check. Combined runs were avoided after managed-worker subprocess batches stalled, so tests were run per module/case with bounded timeouts.
- Python 3.14.7 development venv was used, not the PM-selected Python 3.14.9 runtime. Ruff lint/format, Python compilation, and `git diff --check` passed.
- This does not authorize production deployment. Runtime parity, verified DB-copy rehearsal, rollback rehearsal, and separate production approval remain outstanding. Automatic retry/replay remains disabled.


## 34. M2-D final development closure disposition — 2026-12-07

**Supersedes earlier pending-acceptance statements for the M2-D scope covered by the final closure report.** Historical records above remain unchanged as evidence of the state at the time they were written.

- Project owner explicitly approved the independent Phase 2B acceptance review as the formal substitute for the unavailable worker-authored final report. This waives the missing deliverable administratively; it does not claim that a worker report exists or erase interrupted runs #10 and #13.
- Phase 2B semantic/security review: **PASS**. Focused restart/reconciliation acceptance: **2/2 passed**.
- Post-remediation CPython 3.14.9 M2-D regression evidence: **122 selected regression tests plus 2 separately isolated Phase 2B tests; 124 passed, 0 failed, 0 skipped**. Runtime/test-tooling qualifications remain as recorded in section 33 and the RC review.
- Database-copy/open and independent rollback-copy rehearsals: **PASS** on disposable copies only; live database unchanged.
- M2-D development acceptance for the documented scope is **CLOSED**. See `docs/releases/m2d-final-closure-2026-12-07.md`.
- No external Kanban/task-management system was updated by this repository documentation change; do not represent its card as closed unless separately verified.
- Production readiness remains **BLOCKED / NO-GO** pending a separate operational readiness review and explicit rollout approval. No production dispatch, live DB migration, service restart, or production configuration change is authorized here.
- Automatic retry/replay remains disabled; Gateway dispatch remains fail-closed by default.


## 35. M2-E Phase 1 — recommendation-only retry policy start (2026-12-07)

- M2-E begins with a side-effect-free retry assessment API in `agent/orchestration/retry_policy.py`. It accepts explicit failure classification, native-start evidence, retry-safety declaration, attempt bounds, and deadline. It does not infer native state or inspect provider/model names.
- `outcome_unknown` is always blocked before any other retry consideration. Missing native-start evidence and contradictory failure evidence require operator review. Permanent failures and cancellations are not retryable through this policy.
- A pre-dispatch refusal or transient-not-started failure can produce a recommendation only when native evidence explicitly proves execution did not start. An execution failure can be recommended only when the operation is explicitly declared retry-safe. Attempt limits and deadlines are enforced.
- Every positive result requires explicit operator approval and has `dispatch_authorized=false`. The policy has no persistence, queue mutation, Gateway call, scheduler loop, or automatic retry side effect.
- Focused retry-policy acceptance: **11 tests passed**. Ruff lint/format, Python compilation and diff checks passed. This is recommendation-only; automatic retry/replay remains disabled.
- Cancellation handshake remains the next M2-E increment. It must record a cancellation request, invoke only the existing native owner cancellation API, and mark cancelled only after authoritative native confirmation. Ambiguous cancellation remains reconciliation-required/unknown.
- No SQLite schema change, live database access, service restart, runtime configuration change, production dispatch, or automatic retry enablement is part of this phase start.


## 36. M2-E Phase 2 — native cancellation handshake (2026-12-07)

- Added agent/orchestration/cancellation.py with a side-effect-bounded CancellationCoordinator and GatewayCancellationPort.
- Cancellation requires exactly one native Gateway admission reference with role dispatch_target and the task's existing session reference. Missing or ambiguous ownership fails closed.
- The Gateway port obtains a fresh, one-time, 30-second, profile-bound orchestration-cancel grant carrying exactly session:submit and session:control. Both are required by the existing native receipt/queued-cancel and exact-generation interrupt APIs; no create/read/approval/response capability is granted. It verifies the current host owner, served Gateway authority, profile binding, restart/drain state, and exact target session through SessionAuthority.authorize.
- Queued cancellation uses the existing SessionAuthority.cancel_or_claimed path, including the race where FIFO claims between the initial receipt and cancellation commit. A claimed/running admission is interrupted only for its exact native execution generation.
- The coordinator persists a metadata-only cancel_requested event before invoking the native owner. It records cancelled only after an authoritative terminal admission receipt reports cancelled or interrupted. If completion/failure/rejection wins the race, that actual terminal result is projected instead; it is never overwritten as cancelled.
- A started receipt remains cancel_requested and returns pending. A queued receipt after the durable cancellation intent is not treated as proof of success; it becomes outcome_unknown plus RECOVERY_REQUIRED. reconcile_cancel() re-reads the native receipt without sending another interrupt. No retry, replay, requeue, or automatic cancellation loop is introduced.
- The durable cancellation-intent event ID is task-scoped, allowing only one native cancellation request per task. It binds the first request ID; duplicate same-ID calls reconcile read-only, while a different request ID is refused. Later state/recovery event IDs are deterministic per task/request ID. Conflicting event identity/content fails closed. Events contain only bounded reason codes, request identity and native admission reference; no prompt, transcript, credential or raw output.
- Added `orchestration-cancel` to the private Gateway TicketStore purpose map with exactly `session:submit` and `session:control`; these are the minimum existing capabilities required for receipt/queued cancellation and exact-generation interrupt. No public WebSocket method or broader interactive grant was added.
- Focused M2-E cancellation tests cover native terminal confirmation, running/pending state, unknown/reconciliation, completion race, authorization refusal, missing/ambiguous admission reference, already-terminal tasks, and read-only reconciliation after pending cancellation.
- Focused acceptance command: `.venv/bin/python -m pytest -q -c /dev/null --confcutdir=tests/agent/orchestration tests/agent/orchestration/test_cancellation.py tests/agent/orchestration/test_retry_policy.py tests/agent/orchestration/test_gateway_dispatch.py tests/agent/orchestration/test_contracts.py tests/gateway/test_orchestration_runtime_binding.py tests/gateway/test_orchestration_cancellation_bootstrap.py`.
- Latest focused result after idempotency, native-port, runtime-binding, ticket-scope and SQLite close/reopen reconciliation coverage: **75 passed, 0 failed, 0 skipped**. Additional Module 1/Gateway/bootstrap/persistence integration selection: **22 passed, 6 skipped**; skips are platform-gated runtime-bootstrap cases.
- Ruff lint passed for the changed/new orchestration and focused test files. Formatting passed for the new cancellation module, package exports and cancellation tests. gateway/runtime_bootstrap.py was not mass-formatted because the existing file has unrelated baseline formatting drift; its diff is limited to the new purpose mapping and comment. Python compilation and git diff --check passed.
- `GatewayOrchestrationCancellation` is bound as an inert profile-scoped control service independently of worker-profile enablement. It exposes explicit `request_cancel` and read-only `reconcile_cancel` methods; no public WebSocket/API endpoint or background loop is added.
- Verification used the repository developer virtualenv, CPython **3.14.7**, not the PM-selected Hermes runtime CPython 3.14.9. This is focused development acceptance, not runtime-parity or production acceptance.
- No production database, Gateway service, scheduler, runtime configuration, production dispatch or automatic retry/replay was changed or enabled. No schema migration is required for this increment. Broader integration acceptance and production authorization remain separate gates.
