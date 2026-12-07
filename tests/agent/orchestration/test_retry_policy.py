"""M2-E recommendation-only retry policy tests."""

from __future__ import annotations

import pytest

from agent.orchestration.retry_policy import (
    RetryAssessment,
    RetryFailureClass,
    RetryRecommendationState,
    recommend_retry,
)


def _assessment(**overrides):
    values = {
        "task_id": "task-1",
        "claim_id": "claim-1",
        "failure_class": RetryFailureClass.TRANSIENT_NOT_STARTED,
        "attempt_number": 1,
        "max_attempts": 3,
        "native_execution_started": False,
        "retry_safe": False,
        "evaluated_at": 1_800_000_000.0,
    }
    values.update(overrides)
    return RetryAssessment(**values)


def test_proven_pre_dispatch_transient_returns_recommendation_only():
    decision = recommend_retry(_assessment())
    assert decision.state is RetryRecommendationState.RECOMMENDED
    assert decision.reason_code == "proven_not_started_transient_failure"
    assert decision.next_attempt == 2
    assert decision.requires_operator_approval is True
    assert decision.dispatch_authorized is False


def test_unknown_outcome_is_blocked_even_when_retry_safe():
    decision = recommend_retry(
        _assessment(
            failure_class=RetryFailureClass.OUTCOME_UNKNOWN,
            native_execution_started=None,
            retry_safe=True,
        )
    )
    assert decision.state is RetryRecommendationState.BLOCKED
    assert decision.reason_code == "unknown_outcome_never_retried"
    assert decision.next_attempt is None
    assert decision.dispatch_authorized is False


def test_unverified_native_start_requires_operator_review():
    decision = recommend_retry(_assessment(native_execution_started=None))
    assert decision.state is RetryRecommendationState.OPERATOR_REVIEW
    assert decision.reason_code == "native_start_state_unverified"


def test_pre_dispatch_classification_conflicts_with_started_execution():
    decision = recommend_retry(_assessment(native_execution_started=True))
    assert decision.state is RetryRecommendationState.OPERATOR_REVIEW
    assert decision.reason_code == "failure_evidence_conflicts"


def test_execution_failure_requires_explicit_safe_contract():
    unsafe = recommend_retry(
        _assessment(
            failure_class=RetryFailureClass.EXECUTION_FAILURE,
            native_execution_started=True,
            retry_safe=False,
        )
    )
    safe = recommend_retry(
        _assessment(
            failure_class=RetryFailureClass.EXECUTION_FAILURE,
            native_execution_started=True,
            retry_safe=True,
        )
    )
    assert unsafe.state is RetryRecommendationState.BLOCKED
    assert unsafe.reason_code == "operation_not_declared_retry_safe"
    assert safe.state is RetryRecommendationState.RECOMMENDED
    assert safe.next_attempt == 2
    assert safe.requires_operator_approval is True
    assert safe.dispatch_authorized is False


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"attempt_number": 3}, "attempt_limit_reached"),
        ({"deadline": 1_799_999_999.0}, "deadline_expired"),
        (
            {"failure_class": RetryFailureClass.PERMANENT_FAILURE},
            "failure_class_not_retryable",
        ),
        (
            {"failure_class": RetryFailureClass.CANCELLED},
            "failure_class_not_retryable",
        ),
    ],
)
def test_retry_is_blocked_by_limits_deadline_or_terminal_class(overrides, reason):
    decision = recommend_retry(_assessment(**overrides))
    assert decision.state is RetryRecommendationState.BLOCKED
    assert decision.reason_code == reason
    assert decision.next_attempt is None


def test_policy_rejects_invalid_attempt_bounds_and_non_boolean_evidence():
    with pytest.raises(ValueError, match="cannot exceed"):
        _assessment(attempt_number=4)
    with pytest.raises(ValueError, match="true, false, or null"):
        _assessment(native_execution_started=1)


def test_recommendation_contract_cannot_authorize_dispatch():
    decision = recommend_retry(_assessment())
    assert decision.dispatch_authorized is False
