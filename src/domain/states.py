from dataclasses import dataclass
from enum import StrEnum


class JobState(StrEnum):
    SUBMIT_QUEUED = "SUBMIT_QUEUED"
    SUBMITTING = "SUBMITTING"
    SUBMITTED = "SUBMITTED"
    CANCEL_REQUESTED = "CANCEL_REQUESTED"
    CANCELLED = "CANCELLED"
    FAILED_TO_SUBMIT = "FAILED_TO_SUBMIT"
    SUBMIT_UNKNOWN = "SUBMIT_UNKNOWN"

    @property
    def is_terminal(self) -> bool:
        return self in {
            self.CANCELLED,
            self.FAILED_TO_SUBMIT,
            self.SUBMIT_UNKNOWN,
        }


@dataclass(frozen=True, slots=True)
class CancelTransition:
    state: JobState
    cancel_requested: bool
    changed: bool


def apply_cancel_transition(state: JobState | str, cancel_requested: bool) -> CancelTransition:
    """根据当前状态计算取消请求的幂等状态迁移。"""
    current = JobState(state)
    match current:
        case JobState.SUBMIT_QUEUED:
            return CancelTransition(JobState.CANCELLED, True, True)
        case JobState.SUBMITTING:
            return CancelTransition(JobState.SUBMITTING, True, not cancel_requested)
        case JobState.SUBMITTED:
            return CancelTransition(JobState.CANCEL_REQUESTED, True, True)
        case _ if current.is_terminal:
            return CancelTransition(current, cancel_requested, False)
        case JobState.CANCEL_REQUESTED:
            return CancelTransition(current, True, not cancel_requested)
