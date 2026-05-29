from datetime import datetime

from sqlalchemy import func, select, update

from app.models.job import Job, utc_now
from domain.states import JobState


def job_by_slurm_id_query(slurm_job_id: str):
    return select(Job).where(Job.slurm_job_id == slurm_job_id)


def job_by_slurm_rest_id_query(slurm_rest_job_id: int):
    return select(Job).where(Job.slurm_rest_job_id == slurm_rest_job_id)


def job_by_idempotency_key_query(idempotency_key: str):
    return select(Job).where(Job.idempotency_key == idempotency_key)


def max_slurm_rest_job_id_query():
    return select(func.max(Job.slurm_rest_job_id))


def queued_jobs_query(limit: int):
    return (
        select(Job)
        .where(
            Job.state == JobState.SUBMIT_QUEUED,
            Job.cancel_requested.is_(False),
        )
        .order_by(Job.created_at)
        .limit(limit)
        .with_for_update(skip_locked=True)
    )


def cancel_requested_jobs_query(limit: int):
    return (
        select(Job)
        .where(
            Job.state == JobState.CANCEL_REQUESTED,
            Job.slurm_job_id.is_not(None),
        )
        .order_by(Job.updated_at)
        .limit(limit)
    )


def stale_submitting_update(older_than: datetime):
    return (
        update(Job)
        .where(
            Job.state == JobState.SUBMITTING,
            Job.updated_at < older_than,
        )
        .values(
            state=JobState.SUBMIT_UNKNOWN,
            last_error="submit state stale after worker interruption",
            updated_at=utc_now(),
        )
    )
