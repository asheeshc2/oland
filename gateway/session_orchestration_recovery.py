"""Boot-time reconciliation of native unknown admissions into the Module 1 task ledger."""

from __future__ import annotations


def reconcile_unknown_admissions(store) -> int:
    """Make every native unknown admission visible and recovery-required in the task ledger."""
    from persistence.sqlite._orchestration_bridge import best_effort, observe_recovery

    reconciled = 0
    for admission in store.admissions.list_unknown():
        best_effort(
            "startup recovery",
            observe_recovery,
            store.orchestration,
            admission,
            reason="owner_epoch_changed",
        )
        reconciled += 1
    return reconciled
