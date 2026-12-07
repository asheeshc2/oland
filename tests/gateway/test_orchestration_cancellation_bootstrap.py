"""The private cancellation ticket grants only the native capabilities it needs."""

import pytest

from gateway.runtime_bootstrap import TicketStore


def test_orchestration_cancellation_ticket_is_profile_bound_and_minimal():
    store = TicketStore("instance-a", frozenset({"profile-a", "profile-b"}))
    ticket = store.mint(
        profile_id="profile-a",
        subject="uid:owner",
        purpose="orchestration-cancel",
        scope="profile",
        refuse_restart_wait=True,
    )
    grant = store.redeem(ticket, profile_id="profile-a", purpose="orchestration-cancel")
    assert grant["capabilities"] == frozenset({"session:submit", "session:control"})
    assert grant["scope"] == "profile"
    assert grant["refuse_restart_wait"] is True
    with pytest.raises(PermissionError):
        store.redeem(ticket, profile_id="profile-b", purpose="orchestration-cancel")


def test_cancellation_ticket_cannot_be_redeemed_for_another_purpose():
    store = TicketStore("instance-a", frozenset({"profile-a"}))
    ticket = store.mint(
        profile_id="profile-a", subject="uid:owner", purpose="orchestration-cancel"
    )
    with pytest.raises(PermissionError):
        store.redeem(ticket, profile_id="profile-a", purpose="interactive")
