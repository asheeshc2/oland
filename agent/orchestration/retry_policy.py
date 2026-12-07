"""Side-effect-free retry recommendations for Module 2-E.

This policy never dispatches, requeues, or authorizes an automatic retry.
Native execution evidence remains authoritative.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from enum import StrEnum


class RetryFailureClass(StrEnum):
    PRE_DISPATCH_REFUSAL = "pre_dispatch_refusal"
    TRANSIENT_NOT_STARTED = "transient_not_started"
    EXECUTION_FAILURE = "execution_failure"
    OUTCOME_UNKNOWN = "outcome_unknown"
    PERMANENT_FAILURE = "permanent_failure"
    CANCELLED = "cancelled"


class RetryRecommendationState(StrEnum):
    RECOMMENDED = "recommended"
    BLOCKED = "blocked"
    OPERATOR_REVIEW = "operator_review"


@dataclass(frozen=True, slots=True)
class RetryAssessment:
    """Evidence supplied to the recommendation policy; no native state is inferred."""

    task_id: str
    claim_id: str
    failure_class: RetryFailureClass
    attempt_number: int
    max_attempts: int
    native_execution_started: bool | None
    retry_safe: bool
    evaluated_at: float
    deadline: float | None = None

    def __post_init__(self) -> None:
        for name in ("task_id", "claim_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip() or len(value) > 256:
                raise ValueError(
                    f"{name} must be non-empty text of at most 256 characters"
                )
        if not isinstance(self.failure_class, RetryFailureClass):
            raise ValueError("failure_class must be a RetryFailureClass")
        if type(self.attempt_number) is not int or self.attempt_number < 1:
            raise ValueError("attempt_number must be a positive integer")
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 100:
            raise ValueError("max_attempts must be an integer in [1, 100]")
        if self.attempt_number > self.max_attempts:
            raise ValueError("attempt_number cannot exceed max_attempts")
        if (
            self.native_execution_started is not None
            and type(self.native_execution_started) is not bool
        ):
            raise ValueError("native_execution_started must be true, false, or null")
        if type(self.retry_safe) is not bool:
            raise ValueError("retry_safe must be a boolean")
        if not math.isfinite(self.evaluated_at) or self.evaluated_at <= 0:
            raise ValueError("evaluated_at must be a finite positive timestamp")
        if self.deadline is not None and (
            not math.isfinite(self.deadline) or self.deadline <= 0
        ):
            raise ValueError("deadline must be a finite positive timestamp or null")


@dataclass(frozen=True, slots=True)
class RetryRecommendation:
    task_id: str
    claim_id: str
    state: RetryRecommendationState
    reason_code: str
    current_attempt: int
    next_attempt: int | None
    requires_operator_approval: bool
    dispatch_authorized: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.state, RetryRecommendationState):
            raise ValueError("state must be a RetryRecommendationState")
        if not self.reason_code or len(self.reason_code) > 96:
            raise ValueError("reason_code must be non-empty and bounded")
        if type(self.dispatch_authorized) is not bool or self.dispatch_authorized:
            raise ValueError("retry recommendations must never authorize dispatch")
        if type(self.requires_operator_approval) is not bool:
            raise ValueError("requires_operator_approval must be a boolean")
        if self.state is RetryRecommendationState.RECOMMENDED:
            if self.next_attempt != self.current_attempt + 1:
                raise ValueError("a recommendation must identify the next attempt")
            if not self.requires_operator_approval:
                raise ValueError("a retry recommendation requires operator approval")
        elif self.next_attempt is not None:
            raise ValueError("blocked/review decisions cannot assign a next attempt")


def recommend_retry(assessment: RetryAssessment) -> RetryRecommendation:
    """Return a recommendation only; never changes queue, claim, or native state."""
    if not isinstance(assessment, RetryAssessment):
        raise TypeError("assessment must be a RetryAssessment")

    def result(state: RetryRecommendationState, reason: str, *, next_attempt=None):
        return RetryRecommendation(
            task_id=assessment.task_id,
            claim_id=assessment.claim_id,
            state=state,
            reason_code=reason,
            current_attempt=assessment.attempt_number,
            next_attempt=next_attempt,
            requires_operator_approval=state is RetryRecommendationState.RECOMMENDED,
            dispatch_authorized=False,
        )

    if assessment.failure_class is RetryFailureClass.OUTCOME_UNKNOWN:
        return result(RetryRecommendationState.BLOCKED, "unknown_outcome_never_retried")
    if assessment.native_execution_started is None:
        return result(
            RetryRecommendationState.OPERATOR_REVIEW, "native_start_state_unverified"
        )
    if assessment.attempt_number >= assessment.max_attempts:
        return result(RetryRecommendationState.BLOCKED, "attempt_limit_reached")
    if (
        assessment.deadline is not None
        and assessment.evaluated_at >= assessment.deadline
    ):
        return result(RetryRecommendationState.BLOCKED, "deadline_expired")
    if assessment.failure_class in {
        RetryFailureClass.PERMANENT_FAILURE,
        RetryFailureClass.CANCELLED,
    }:
        return result(RetryRecommendationState.BLOCKED, "failure_class_not_retryable")
    if assessment.failure_class in {
        RetryFailureClass.PRE_DISPATCH_REFUSAL,
        RetryFailureClass.TRANSIENT_NOT_STARTED,
    }:
        if assessment.native_execution_started:
            return result(
                RetryRecommendationState.OPERATOR_REVIEW, "failure_evidence_conflicts"
            )
        return result(
            RetryRecommendationState.RECOMMENDED,
            "proven_not_started_transient_failure",
            next_attempt=assessment.attempt_number + 1,
        )
    if assessment.failure_class is RetryFailureClass.EXECUTION_FAILURE:
        if not assessment.native_execution_started:
            return result(
                RetryRecommendationState.OPERATOR_REVIEW, "failure_evidence_conflicts"
            )
        if not assessment.retry_safe:
            return result(
                RetryRecommendationState.BLOCKED, "operation_not_declared_retry_safe"
            )
        return result(
            RetryRecommendationState.RECOMMENDED,
            "explicitly_safe_execution_failure",
            next_attempt=assessment.attempt_number + 1,
        )
    return result(RetryRecommendationState.OPERATOR_REVIEW, "unhandled_failure_class")
