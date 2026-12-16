"""Explicit job lifecycle states and priority levels."""

from enum import StrEnum


class JobStatus(StrEnum):
    """Lifecycle states for a background job."""

    PENDING = "PENDING"
    QUEUED = "QUEUED"
    STARTED = "STARTED"
    PROCESSING = "PROCESSING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    RETRYING = "RETRYING"
    CANCELLED = "CANCELLED"
    DEAD_LETTER = "DEAD_LETTER"


class JobPriority(StrEnum):
    """Queue routing priorities."""

    HIGH = "high"
    DEFAULT = "default"
    LOW = "low"


TERMINAL_STATES: frozenset[JobStatus] = frozenset(
    {
        JobStatus.SUCCESS,
        JobStatus.FAILED,
        JobStatus.CANCELLED,
        JobStatus.DEAD_LETTER,
    }
)

CANCELLABLE_STATES: frozenset[JobStatus] = frozenset(
    {
        JobStatus.PENDING,
        JobStatus.QUEUED,
        JobStatus.STARTED,
        JobStatus.PROCESSING,
        JobStatus.RETRYING,
    }
)

MANUALLY_RETRYABLE_STATES: frozenset[JobStatus] = frozenset(
    {
        JobStatus.FAILED,
        JobStatus.DEAD_LETTER,
    }
)
