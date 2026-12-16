"""Unit tests for the JobStateMachine lifecycle rules."""

import pytest

from app.domain.exceptions import InvalidStateTransitionError
from app.domain.job_states import TERMINAL_STATES, JobStatus
from app.domain.state_machine import ALLOWED_TRANSITIONS, JobStateMachine


@pytest.mark.unit
@pytest.mark.parametrize(
    ("from_state", "to_state"),
    [
        (JobStatus.PENDING, JobStatus.QUEUED),
        (JobStatus.PENDING, JobStatus.CANCELLED),
        (JobStatus.QUEUED, JobStatus.STARTED),
        (JobStatus.QUEUED, JobStatus.CANCELLED),
        (JobStatus.STARTED, JobStatus.PROCESSING),
        (JobStatus.PROCESSING, JobStatus.PROCESSING),
        (JobStatus.PROCESSING, JobStatus.SUCCESS),
        (JobStatus.PROCESSING, JobStatus.RETRYING),
        (JobStatus.PROCESSING, JobStatus.FAILED),
        (JobStatus.PROCESSING, JobStatus.DEAD_LETTER),
        (JobStatus.RETRYING, JobStatus.STARTED),
        (JobStatus.RETRYING, JobStatus.DEAD_LETTER),
        (JobStatus.FAILED, JobStatus.QUEUED),
        (JobStatus.DEAD_LETTER, JobStatus.QUEUED),
    ],
)
def test_legal_transitions_succeed(from_state: JobStatus, to_state: JobStatus) -> None:
    assert JobStateMachine.can_transition(from_state, to_state) is True
    assert JobStateMachine.validate_transition(from_state, to_state) == to_state


@pytest.mark.unit
@pytest.mark.parametrize(
    ("from_state", "to_state"),
    [
        (JobStatus.PENDING, JobStatus.SUCCESS),
        (JobStatus.PENDING, JobStatus.PROCESSING),
        (JobStatus.QUEUED, JobStatus.SUCCESS),
        (JobStatus.SUCCESS, JobStatus.FAILED),
        (JobStatus.SUCCESS, JobStatus.CANCELLED),
        (JobStatus.SUCCESS, JobStatus.QUEUED),
        (JobStatus.CANCELLED, JobStatus.QUEUED),
        (JobStatus.CANCELLED, JobStatus.SUCCESS),
        (JobStatus.FAILED, JobStatus.SUCCESS),
        (JobStatus.DEAD_LETTER, JobStatus.SUCCESS),
    ],
)
def test_illegal_transitions_raise(from_state: JobStatus, to_state: JobStatus) -> None:
    assert JobStateMachine.can_transition(from_state, to_state) is False
    with pytest.raises(InvalidStateTransitionError) as exc_info:
        JobStateMachine.validate_transition(from_state, to_state)
    assert exc_info.value.from_state == from_state
    assert exc_info.value.to_state == to_state


@pytest.mark.unit
def test_every_status_has_defined_transition_entry() -> None:
    for status in JobStatus:
        assert status in ALLOWED_TRANSITIONS
        if status in {JobStatus.SUCCESS, JobStatus.CANCELLED}:
            assert ALLOWED_TRANSITIONS[status] == frozenset()
        assert JobStateMachine.is_terminal(status) == (status in TERMINAL_STATES)
