# Hermes Release Candidate Review — 2026-12-07

## Candidate identity

- Repository: `/home/itman/hermis_agent`
- Branch: `ashu/hermes-v0.23.3-backup-20261123`
- Development checkpoint commit: `d1434af2e55b9a173dbe304919ac0d8393c79614`
- Existing checkpoint tag: `hermes-dev-checkpoint-2026-12-07`
- Product-source baseline for M2-D acceptance: `868b6171e8277f247c5f8843a82bfb1b9a649589`
- No product Python source changes were made after that M2-D baseline; this candidate adds acceptance evidence and documentation only.

## Acceptance results

### Python runtime and M2-D

- Active Hermes Gateway interpreter: Python **3.14.9**.
- PM-managed runtime package directory was included in the disposable test environment; pytest/pytest-asyncio tooling was borrowed from the repository development venv. The active Hermes runtime was not modified.
- M2-D controlled regression: **122 passed**.
- Isolated Phase 2B restart/reconciliation acceptance: **2 passed**.
- Total: **124 passed, 0 failed, 0 skipped** under the Python 3.14.9 interpreter.
- Test selection was run per module with bounded timeouts. Managed-worker launch (7 scenarios) and lineage (10 scenarios) passed.
- Isolated HOME/HERMES_HOME/XDG/TMP state was used. The two test modules that launch a real test-owned Gateway child received the supported test-only `HERMES_DISABLE_LAZY_INSTALLS=1` flag to avoid unrelated dependency provisioning. Their test sources were restored byte-for-byte after execution.
- Static checks: Ruff lint passed for all 17 selected files; Ruff format check passed for the preserved Phase 2B acceptance test; Python 3.14.9 AST parse passed for all 17 files; offline lock check and diff whitespace check passed.
- Seven unchanged Gateway test files are not Ruff-format-clean under the installed formatter. They have no delta from the previously tested M2-D commit and were not reformatted as unrelated cleanup.

### Other evidence carried forward

- Model-routing regression: **121 passed** in the repository Python 3.14.7 development environment. Active primary provider remains `openai-codex`; no fallback providers are configured.
- SQLite copy/open rehearsal and independent rollback-copy rehearsal: PASS. Source live database was opened read-only; disposable copies passed SQLite integrity checks and retained schema v35.
- Git checkpoint commit and annotated checkpoint tag were pushed to the personal remote and verified.
- Two historical `.before` snapshots remain untracked and preserved; they are not release source files.

## Independent semantic review

The M2-D implementation was reviewed against its architecture contract and failure model:

1. The scheduler remains the only claim authority. The Gateway dispatcher accepts an existing live claim and does not create a second queue or execution engine.
2. Execution text is resolved only from exactly one linked native admission. Principal, session, queue intent, payload shape, and canonical fingerprint are checked; task objective text is not used as a substitute input.
3. Dispatch uses a fresh owner-scoped, one-time, short-lived, profile/instance-bound grant with only `session:submit`, followed by the native `SessionAuthority.authorize` check.
4. A deterministic request ID and durable dispatch intent are recorded before lookup or submit. Existing receipts are fingerprint-checked; inconclusive lookup/submit outcomes move to reconciliation rather than replay.
5. Latest worker-profile enablement is re-read inside the serialized Gateway submit boundary. Emergency disable fences not-yet-submitted work and waits for a submit already across the boundary.
6. Gateway startup binding is inert. It does not start a scheduler loop or automatically dispatch tasks. The runtime log path explicitly records automatic dispatch as off.
7. Failure before durable dispatch intent may release a claim only with proof it did not start. Failure after intent requires reconciliation. Automatic retry/replay remains disabled.

Review result: **semantic safety review PASS** for the inspected implementation and tested scope. This review is not a production deployment authorization.

## Production readiness gate

| Gate | Result | Notes |
|---|---|---|
| Python 3.14.9 M2-D regression | PASS | 124 tests passed using PM runtime packages plus isolated test tooling |
| Phase 2B restart/reconciliation | PASS | 2 isolated acceptance tests passed |
| Static checks and lock consistency | PASS | Ruff lint, AST parse, lock check, diff check |
| Database copy/open rehearsal | PASS | Disposable copy only; schema v35 |
| Rollback-copy rehearsal | PASS | Independent restore copy passed integrity checks |
| Startup dispatch safety | PASS | Active Gateway has no `HERMES_M2D_DISPATCH_ENABLED`; fail-closed default is off |
| Automatic dispatch/retry/replay | PASS | No automatic scheduler loop; retry/replay disabled |
| Model fallback policy | PASS | Intentional single-provider Codex route; no automatic fallback or silent provider/model switch. Local Qwen/Ollama is a separately selected route only |
| Independent Phase 2B semantic/security review | PASS | Formal independent reviewer report recorded in `docs/releases/phase2b-independent-acceptance-review-2026-12-07.md`; worker-authored report remains absent and task administration remains pending |
| Production rollout approval | NOT GRANTED | No live dispatch, live DB migration, service restart, or production config change authorized |

## Release decision

**Development release candidate evidence is ready; production readiness remains BLOCKED.**

The intentional single-provider routing decision and independent Phase 2B semantic/security review are now recorded. The worker-authored task report remains absent after two interrupted runs; the Kanban task is not administratively closed. Production readiness still requires a separate rollout review and explicit production approval.

No production Gateway action, scheduler dispatch, live database migration, service restart, or production configuration change was performed in this review. Automatic retry/replay remains disabled.
