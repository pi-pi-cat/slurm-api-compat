import pytest

from domain.states import (
    CancelTransition,
    JobState,
    apply_cancel_transition,
)


@pytest.mark.parametrize(
    ("state", "cancel_requested", "expected"),
    [
        (JobState.SUBMIT_QUEUED, False, CancelTransition(JobState.CANCELLED, True, True)),
        (JobState.SUBMITTING, False, CancelTransition(JobState.SUBMITTING, True, True)),
        (JobState.SUBMITTING, True, CancelTransition(JobState.SUBMITTING, True, False)),
        (JobState.SUBMITTED, False, CancelTransition(JobState.CANCEL_REQUESTED, True, True)),
        (
            JobState.CANCEL_REQUESTED,
            False,
            CancelTransition(JobState.CANCEL_REQUESTED, True, True),
        ),
        (
            JobState.CANCEL_REQUESTED,
            True,
            CancelTransition(JobState.CANCEL_REQUESTED, True, False),
        ),
        (JobState.CANCELLED, True, CancelTransition(JobState.CANCELLED, True, False)),
        (
            JobState.FAILED_TO_SUBMIT,
            False,
            CancelTransition(JobState.FAILED_TO_SUBMIT, False, False),
        ),
        (JobState.SUBMIT_UNKNOWN, False, CancelTransition(JobState.SUBMIT_UNKNOWN, False, False)),
    ],
)
def test_apply_cancel_transition(
    state: JobState,
    cancel_requested: bool,
    expected: CancelTransition,
) -> None:
    assert apply_cancel_transition(state, cancel_requested) == expected
