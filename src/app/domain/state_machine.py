"""Finite state machine enforcing valid job lifecycle transitions."""

from app.domain.exceptions import InvalidStateTransitionError
from app.domain.job_states import TERMINAL_STATES, JobStatus

ALLOWED_TRANSITIONS: dict[JobStatus, frozenset[JobStatus]] = {
    JobStatus.PENDING: frozenset(
        {
            JobStatus.QUEUED,
            JobStatus.CANCELLED,
            JobStatus.FAILED,
        }
    ),
    JobStatus.QUEUED: frozenset(
        {
            JobStatus.STARTED,
            JobStatus.CANCELLED,
            JobStatus.FAILED,
        }
    ),
    JobStatus.STARTED: frozenset(
        {
            JobStatus.PROCESSING,
            JobStatus.SUCCESS,
            JobStatus.RETRYING,
            JobStatus.FAILED,
            JobStatus.DEAD_LETTER,
            JobStatus.CANCELLED,
        }
    ),
    JobStatus.PROCESSING: frozenset(
        {
            JobStatus.PROCESSING,
            JobStatus.SUCCESS,
            JobStatus.RETRYING,
            JobStatus.FAILED,
            JobStatus.DEAD_LETTER,
            JobStatus.CANCELLED,
        }
    ),
    JobStatus.RETRYING: frozenset(
        {
            JobStatus.STARTED,
            JobStatus.QUEUED,
            JobStatus.CANCELLED,
            JobStatus.FAILED,
            JobStatus.DEAD_LETTER,
        }
    ),
    JobStatus.FAILED: frozenset(
        {
            JobStatus.PENDING,
            JobStatus.QUEUED,
        }
    ),
    JobStatus.DEAD_LETTER: frozenset(
        {
            JobStatus.PENDING,
            JobStatus.QUEUED,
        }
    ),
    JobStatus.SUCCESS: frozenset(),
    JobStatus.CANCELLED: frozenset(),
}


class JobStateMachine:
    """Validates and inspects job lifecycle state transitions."""

    @staticmethod
    def can_transition(from_state: JobStatus, to_state: JobStatus) -> bool:
        """Return True if transitioning from `from_state` to `to_state` is valid."""
        return to_state in ALLOWED_TRANSITIONS.get(from_state, frozenset())

    @staticmethod
    def validate_transition(from_state: JobStatus, to_state: JobStatus) -> JobStatus:
        """Validate a state transition or raise InvalidStateTransitionError."""
        if not JobStateMachine.can_transition(from_state, to_state):
            raise InvalidStateTransitionError(from_state, to_state)
        return to_state

    @staticmethod
    def is_terminal(state: JobStatus) -> bool:
        """Return True if the state is terminal (no automatic transitions out)."""
        return state in TERMINAL_STATES
