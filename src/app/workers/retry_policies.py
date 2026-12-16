"""Retry classification and exponential backoff with full jitter."""

import random
from dataclasses import dataclass

from celery.exceptions import SoftTimeLimitExceeded

from app.domain.exceptions import JobCancelledError, PermanentJobError, TransientJobError


@dataclass(frozen=True)
class RetryDecision:
    """Decision returned by the retry policy for an execution failure."""

    should_retry: bool
    countdown_seconds: int
    is_dead_letter: bool
    error_code: str


def compute_exponential_backoff(
    retry_number: int,
    *,
    base_delay_seconds: int = 2,
    max_delay_seconds: int = 60,
    jitter: bool = True,
) -> int:
    """Compute exponential backoff delay (base * 2**retry_number) with optional full jitter."""
    exponent = max(0, retry_number)
    ceiling = min(max_delay_seconds, base_delay_seconds * (2**exponent))
    if not jitter:
        return int(max(1, ceiling))
    return int(max(1, round(random.uniform(max(1.0, ceiling * 0.5), float(ceiling)))))


def evaluate_retry_policy(
    exc: BaseException,
    *,
    retries_used: int,
    max_retries: int,
    base_delay_seconds: int = 2,
    max_delay_seconds: int = 60,
    jitter: bool = True,
) -> RetryDecision:
    """Decide whether a failed job should retry, fail permanently, or enter dead-letter."""
    if isinstance(exc, JobCancelledError):
        return RetryDecision(
            should_retry=False,
            countdown_seconds=0,
            is_dead_letter=False,
            error_code="JOB_CANCELLED",
        )

    if isinstance(exc, SoftTimeLimitExceeded):
        return RetryDecision(
            should_retry=False,
            countdown_seconds=0,
            is_dead_letter=False,
            error_code="TIME_LIMIT_EXCEEDED",
        )

    if isinstance(exc, PermanentJobError):
        return RetryDecision(
            should_retry=False,
            countdown_seconds=0,
            is_dead_letter=False,
            error_code=exc.error_code,
        )

    error_code = exc.error_code if isinstance(exc, TransientJobError) else "TRANSIENT_ERROR"
    if retries_used < max_retries:
        delay = compute_exponential_backoff(
            retries_used,
            base_delay_seconds=base_delay_seconds,
            max_delay_seconds=max_delay_seconds,
            jitter=jitter,
        )
        return RetryDecision(
            should_retry=True,
            countdown_seconds=delay,
            is_dead_letter=False,
            error_code=error_code,
        )

    return RetryDecision(
        should_retry=False,
        countdown_seconds=0,
        is_dead_letter=True,
        error_code=error_code,
    )
