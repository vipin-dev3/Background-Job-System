"""Domain and task execution exceptions."""

from app.domain.job_states import JobStatus


class DomainError(Exception):
    """Base exception for domain invariant violations."""


class InvalidStateTransitionError(DomainError):
    """Raised when an illegal job lifecycle transition is attempted."""

    def __init__(self, from_state: JobStatus, to_state: JobStatus) -> None:
        self.from_state = from_state
        self.to_state = to_state
        super().__init__(
            f"Illegal job state transition from {from_state.value} to {to_state.value}"
        )


class JobExecutionError(Exception):
    """Base exception for errors occurring during background job execution."""

    def __init__(self, message: str, *, error_code: str = "EXECUTION_ERROR") -> None:
        super().__init__(message)
        self.message = message
        self.error_code = error_code


class TransientJobError(JobExecutionError):
    """Retryable error caused by temporary conditions (I/O, rate limits, upstream 5xx)."""

    def __init__(self, message: str, *, error_code: str = "TRANSIENT_ERROR") -> None:
        super().__init__(message, error_code=error_code)


class PermanentJobError(JobExecutionError):
    """Non-retryable error caused by invalid input, schema violations, or unsupported formats."""

    def __init__(self, message: str, *, error_code: str = "PERMANENT_ERROR") -> None:
        super().__init__(message, error_code=error_code)


class JobCancelledError(JobExecutionError):
    """Raised when a running job detects it has been cancelled."""

    def __init__(self, message: str = "Job was cancelled during execution") -> None:
        super().__init__(message, error_code="JOB_CANCELLED")
