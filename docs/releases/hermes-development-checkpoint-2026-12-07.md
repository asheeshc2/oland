# Hermes Development Checkpoint — 2026-12-07

## Purpose

Record the controlled finalization audit for the current development branch. This is a development checkpoint, not production-release approval.

## Git baseline

- Repository: `/home/itman/hermis_agent`
- Branch: `ashu/hermes-v0.23.3-backup-20261123`
- HEAD before this checkpoint report: `ae3c70e7bfc805d801ce9ac67617118aaf8950b3`
- Personal remote branch was synchronized with HEAD (0 ahead / 0 behind).
- Tracked working tree was clean.
- HEAD differs from the M2-D controlled-regression commit `868b6171e8277f247c5f8843a82bfb1b9a649589` only by the two architecture-document updates; no source-code delta was present.

## Preserved untracked files

The following files were present and left untouched during the audit:

- `agent/runtime_session_store.py.before-3min-20261129-223914`
- `persistence/sqlite/_holder.py.before-transcript-180-20261129-224127`
- `tests/agent/orchestration/test_phase2b_isolated_acceptance.py`

The two `.before` files are historical source snapshots and are not release source files. The isolated acceptance test is preserved as a project test and is included in this checkpoint commit after review.

## Runtime provenance

- Hermes CLI reports `Hermes Agent v0.23.3+35.gae3c70e`.
- Hermes CLI and the active Gateway process use Python 3.14.9 from `/root/.hermes/tools/python-3.14.9+20261021-linux-x64`.
- The repository development virtual environment is Python 3.14.7.
- The Python 3.14.9 runtime does not have pytest or pytest-asyncio installed. No package installation or runtime modification was attempted. Therefore the test results below are not claimed as an exact 3.14.9 test-environment reproduction.
- The separate `hermes-webui.service` systemd bootstrap uses `/usr/bin/python3`; it is a distinct WebUI bootstrap process, not the active Hermes Gateway runtime.

## Model-routing audit

- Active primary provider: `openai-codex`.
- API mode: `codex_responses`.
- Configured base URL: ChatGPT Codex endpoint.
- `hermes fallback check` reports no fallback providers configured.
- This is a configuration limitation / explicit follow-up decision, not a test failure. No provider credentials or secrets were read or recorded.
- Focused model-routing/fallback regression: **121 passed, 0 failed** using the repository Python 3.14.7 development environment.

## Test and static-check evidence

- Existing M2-D post-remediation controlled regression evidence: **122/122 selected regression tests passed** in a detached worktree at commit `868b6171e8277f247c5f8843a82bfb1b9a649589`.
- The isolated Phase 2B acceptance file was run separately: **2/2 passed**. Combined M2-D evidence: **124 passed**. These results are documented in the Module 2 architecture records. The current HEAD contains no source changes after that tested commit.
- Re-ran the isolated Phase 2B acceptance test in the active checkout: **2 passed in 1.75s**.
- Ruff check on the isolated acceptance test: passed.
- Python compilation of the isolated acceptance test: passed.
- `git diff --check`: passed.
- The 124-test M2-D result is isolated regression evidence, not production acceptance.

## Database-copy and rollback rehearsal

- Source database: `/root/.hermes/state.db` (opened read-only).
- Created a transactionally consistent SQLite backup using the SQLite online backup API at `/tmp/hermes-release-rehearsal-20261207/profile-copy/state.db`.
- Source was not modified.
- Backup `PRAGMA quick_check`: **ok**.
- Backup schema version: **35**.
- Opened the disposable copy through the repository's writable `SQLiteBackend` initialization path.
- Post-open `PRAGMA quick_check`: **ok**.
- Dispatch-intent table present; both immutability triggers present.
- Schema remained version **35**; no schema upgrade was required on this already-current copy.
- Created a second independent rollback/restore copy at `/tmp/hermes-release-rehearsal-20261207/rollback-restore/state.db`.
- Snapshot and restored copy both passed `PRAGMA quick_check` and matched schema version **35** and table-count checks.
- Result: **copy/open rehearsal PASS; rollback-copy rehearsal PASS**.
- No live database migration, production Gateway action, scheduler activity, service restart or production configuration change was performed.

## Current acceptance status

### Verified
- Current branch and remote synchronization.
- Tracked working tree clean before checkpoint packaging.
- Model-routing regression: 121 passed.
- Isolated Phase 2B acceptance: 2 passed.
- M2-D isolated regression evidence: 124 passed on the documented detached-worktree commit.
- SQLite copy/open and rollback-copy rehearsals passed.
- Ruff, Python compilation and diff whitespace checks passed for the isolated test.

### Outstanding release gates
1. Run the relevant acceptance suite under the exact Python 3.14.9 runtime environment, once an approved test-dependency environment is available. Do not install packages into the active Hermes runtime.
2. Decide whether the primary OpenAI Codex route intentionally has no fallback providers, or approve a separate fallback-routing configuration change and tests.
3. Complete independent semantic review of M2-D Phase 2B worker-produced evidence.
4. Complete production-readiness review and explicit approval before any production rollout.
5. Preserve the two historical `.before` snapshots; do not silently delete them.

## Release interpretation

This checkpoint records substantial verified development progress and a successful database-copy/rollback rehearsal. It does **not** declare Hermes production-ready. Automatic retry/replay remains disabled. Production dispatch, live database migration and service restart remain separate approval gates.


## Addendum — Python 3.14.9 M2-D parity acceptance

The post-remediation M2-D regression was subsequently rerun under Python 3.14.9: **122 selected M2-D regression tests plus 2 isolated Phase 2B restart/reconciliation tests passed (124 total)**. The test interpreter and PM-managed runtime package set matched the active Hermes runtime; only pytest tooling was borrowed from the repository development environment. See `docs/architecture/module-2d-dispatch-contract.md`, section 33, and `docs/releases/hermes-release-candidate-review-2026-12-07.md` for the detailed environment controls, static checks, semantic review, and production-readiness gates.
