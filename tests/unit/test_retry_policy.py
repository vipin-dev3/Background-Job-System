"""Unit tests for retry classification and exponential backoff with jitter."""

import pytest
from celery.exceptions import SoftTimeLimitExceeded

from app.domain.exceptions import JobCancelledError, PermanentJobError, TransientJobError
from app.workers.retry_policies import compute_exponential_backoff, evaluate_retry_policy


@pytest.mark.unit
def test_exponential_backoff_without_and_with_jitter() -> None:
    d0 = compute_exponential_backoff(0, base_delay_seconds=2, max_delay_seconds=60, jitter=False)
    d1 = compute_exponential_backoff(1, base_delay_seconds=2, max_delay_seconds=60, jitter=False)
    d2 = compute_exponential_backoff(2, base_delay_seconds=2, max_delay_seconds=60, jitter=False)
    d10 = compute_exponential_backoff(10, base_delay_seconds=2, max_delay_seconds=60, jitter=False)
    assert (d0, d1, d2, d10) == (2, 4, 8, 60)

    for retry_num in range(4):
        delay = compute_exponential_backoff(
            retry_num, base_delay_seconds=2, max_delay_seconds=60, jitter=True
        )
        assert 1 <= delay <= 60


@pytest.mark.unit
def test_retry_policy_classification() -> None:
    # Transient error retries until retries_used == max_retries
    d1 = evaluate_retry_policy(
        TransientJobError("upstream 503"),
        retries_used=0,
        max_retries=3,
        jitter=False,
    )
    assert d1.should_retry is True
    assert d1.countdown_seconds == 2
    assert d1.is_dead_letter is False

    # Exhausted transient error -> dead-letter
    d_exhausted = evaluate_retry_policy(
        TransientJobError("upstream 503"),
        retries_used=3,
        max_retries=3,
        jitter=False,
    )
    assert d_exhausted.should_retry is False
    assert d_exhausted.is_dead_letter is True

    # Permanent error -> immediate failure, no retry
    d_perm = evaluate_retry_policy(
        PermanentJobError("bad csv", error_code="BAD_CSV"),
        retries_used=0,
        max_retries=3,
    )
    assert d_perm.should_retry is False
    assert d_perm.is_dead_letter is False
    assert d_perm.error_code == "BAD_CSV"

    # Soft time limit -> immediate TIME_LIMIT_EXCEEDED
    d_ttl = evaluate_retry_policy(SoftTimeLimitExceeded(), retries_used=0, max_retries=3)
    assert d_ttl.should_retry is False
    assert d_ttl.error_code == "TIME_LIMIT_EXCEEDED"

    # Cancelled -> JOB_CANCELLED
    d_cancel = evaluate_retry_policy(JobCancelledError(), retries_used=0, max_retries=3)
    assert d_cancel.should_retry is False
    assert d_cancel.error_code == "JOB_CANCELLED"
