"""Session-switch plumbing shared by /resume, /sessions and /branch.

The switch itself lives in ``cli_commands_mixin``; the handoff it needs sits here: end the row
being left, then repoint an already-built agent.
"""
from __future__ import annotations

from contextlib import suppress
from agent.route_verdicts import (
    fail_runtime_evidence_transition,
    runtime_evidence_failure_guard, runtime_evidence_transition, runtime_session_mutation,
)


def _end_current_session(cli, reason: str) -> None:
    """Flush un-persisted messages, then end the current session row with ``reason``.
    Best-effort on both steps (the switch proceeds even if the DB write fails)."""
    if cli.agent:
        with suppress(Exception), runtime_evidence_failure_guard(cli.agent):
            if cli.agent._flush_messages_to_session_db(
                cli.conversation_history, conversation_history=cli.conversation_history) is False:
                fail_runtime_evidence_transition(cli.agent)
    with suppress(Exception), runtime_evidence_failure_guard(cli.agent):
        cli._session_db.end_session(cli.session_id, reason)


def _sync_agent_to_session(cli, session_id: str, *, parent_session_id: str, reason: str) -> None:
    """Point an already-built agent at ``session_id`` after a /resume or /branch switch: reset
    per-session state, re-anchor the DB flush index, and notify memory providers with
    reset=False (their state stays valid and just targets the new id; parent keeps lineage)."""
    session_agent = cli.agent
    if not session_agent:
        return
    with runtime_evidence_transition(session_agent) as transition:
        with runtime_session_mutation(session_agent):
            session_agent.session_id = session_id
        session_agent.reset_session_state()
        if hasattr(session_agent, "_last_flushed_db_idx"):
            session_agent._last_flushed_db_idx = len(cli.conversation_history)
        if hasattr(session_agent, "_todo_store"):
            with suppress(Exception), runtime_evidence_failure_guard(session_agent):
                from tools.todo_tool import TodoStore
                session_agent._todo_store = TodoStore()
        if hasattr(session_agent, "_invalidate_system_prompt"):
            session_agent._invalidate_system_prompt()
        with suppress(Exception), runtime_evidence_failure_guard(session_agent):
            _mm = getattr(session_agent, "_memory_manager", None)
            # reset=False: provider state follows the new id; parent_session_id keeps lineage (#6672).
            if _mm is not None:
                _mm.on_session_switch(
                    session_id, parent_session_id=parent_session_id or "", reset=False, reason=reason)
        transition.complete()
