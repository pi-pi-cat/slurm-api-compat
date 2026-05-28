from uuid import uuid4

from app.models.job import Job, utc_now
from app.repositories.job_records import JobCreate
from domain.states import CancelTransition, JobState


def new_job_row(job: JobCreate) -> Job:
    return Job(
        compat_job_id=f"cjob_{uuid4().hex}",
        jms_job_id=job.jms_job_id,
        idempotency_key=job.idempotency_key,
        state=JobState.SUBMIT_QUEUED,
        submit_payload=job.submit_payload,
    )


def mark_claimed(jobs: list[Job]) -> list[Job]:
    now = utc_now()
    for job in jobs:
        job.state = JobState.SUBMITTING
        job.submit_attempts += 1
        job.updated_at = now
    return jobs


def bind_slurm_id(job: Job, slurm_job_id: str) -> None:
    now = utc_now()
    job.slurm_job_id = slurm_job_id
    job.state = JobState.CANCEL_REQUESTED if job.cancel_requested else JobState.SUBMITTED
    job.bound_at = now
    job.submitted_at = now
    job.updated_at = now


def set_job_state(job: Job, state: JobState) -> None:
    job.state = state
    job.updated_at = utc_now()


def set_job_error(job: Job, state: JobState, error: str | None) -> None:
    set_job_state(job, state)
    job.last_error = error


def apply_cancel(job: Job, transition: CancelTransition) -> None:
    job.cancel_requested = transition.cancel_requested
    set_job_state(job, transition.state)
