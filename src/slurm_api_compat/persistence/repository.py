import asyncio
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError

from slurm_api_compat.domain.states import JobState
from slurm_api_compat.persistence.database import create_engine, create_sessionmaker
from slurm_api_compat.persistence.models import Job, utc_now


@dataclass(frozen=True)
class JobCreate:
    idempotency_key: str
    submit_payload: dict[str, Any]
    jms_job_id: str | None = None


@dataclass(frozen=True)
class JobCreateResult:
    job: Job
    created: bool


class JobRepository:
    def __init__(self, database_url: str) -> None:
        self.engine = create_engine(database_url)
        self._sessionmaker = create_sessionmaker(self.engine)
        self._claim_lock = asyncio.Lock()

    async def create_job(self, job: JobCreate) -> JobCreateResult:
        row = Job(
            compat_job_id=f"cjob_{uuid4().hex}",
            jms_job_id=job.jms_job_id,
            idempotency_key=job.idempotency_key,
            state=JobState.SUBMIT_QUEUED,
            submit_payload=job.submit_payload,
        )
        async with self._sessionmaker() as session:
            session.add(row)
            try:
                await session.commit()
                return JobCreateResult(row, created=True)
            except IntegrityError:
                await session.rollback()
                result = await session.execute(
                    select(Job).where(Job.idempotency_key == job.idempotency_key)
                )
                return JobCreateResult(result.scalar_one(), created=False)

    async def get_by_compat_job_id(self, compat_job_id: str) -> Job | None:
        async with self._sessionmaker() as session:
            return await session.get(Job, compat_job_id)

    async def get_by_slurm_job_id(self, slurm_job_id: str) -> Job | None:
        async with self._sessionmaker() as session:
            result = await session.execute(select(Job).where(Job.slurm_job_id == slurm_job_id))
            return result.scalar_one_or_none()

    async def get_by_idempotency_key(self, idempotency_key: str) -> Job | None:
        async with self._sessionmaker() as session:
            result = await session.execute(select(Job).where(Job.idempotency_key == idempotency_key))
            return result.scalar_one_or_none()

    async def claim_queued_jobs(self, limit: int) -> list[Job]:
        async with self._claim_lock:
            async with self._sessionmaker() as session:
                async with session.begin():
                    result = await session.execute(
                        select(Job)
                        .where(
                            Job.state == JobState.SUBMIT_QUEUED,
                            Job.cancel_requested.is_(False),
                        )
                        .order_by(Job.created_at)
                        .limit(limit)
                        .with_for_update(skip_locked=True)
                    )
                    jobs = list(result.scalars().all())
                    now = utc_now()
                    for job in jobs:
                        job.state = JobState.SUBMITTING
                        job.submit_attempts += 1
                        job.updated_at = now
                    return jobs

    async def find_cancel_requested_jobs(self, limit: int) -> list[Job]:
        async with self._sessionmaker() as session:
            result = await session.execute(
                select(Job)
                .where(
                    Job.state == JobState.CANCEL_REQUESTED,
                    Job.slurm_job_id.is_not(None),
                )
                .order_by(Job.updated_at)
                .limit(limit)
            )
            return list(result.scalars().all())

    async def mark_stale_submitting_unknown(self, older_than: datetime) -> int:
        async with self._sessionmaker() as session:
            result = await session.execute(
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
            await session.commit()
            return result.rowcount or 0

    async def update_state(self, compat_job_id: str, state: JobState) -> Job | None:
        async with self._sessionmaker() as session:
            job = await session.get(Job, compat_job_id)
            if job is None:
                return None
            job.state = state
            job.updated_at = utc_now()
            await session.commit()
            return job

    async def update_state_with_error(
        self,
        compat_job_id: str,
        state: JobState,
        error: str | None,
    ) -> Job | None:
        async with self._sessionmaker() as session:
            job = await session.get(Job, compat_job_id)
            if job is None:
                return None
            job.state = state
            job.last_error = error
            job.updated_at = utc_now()
            await session.commit()
            return job

    async def bind_slurm_job(self, compat_job_id: str, slurm_job_id: str) -> Job | None:
        now = utc_now()
        async with self._sessionmaker() as session:
            job = await session.get(Job, compat_job_id)
            if job is None:
                return None
            job.slurm_job_id = slurm_job_id
            job.state = JobState.CANCEL_REQUESTED if job.cancel_requested else JobState.SUBMITTED
            job.bound_at = now
            job.submitted_at = now
            job.updated_at = now
            await session.commit()
            return job

    async def mark_cancelled(self, compat_job_id: str) -> Job | None:
        async with self._sessionmaker() as session:
            job = await session.get(Job, compat_job_id)
            if job is None:
                return None
            job.state = JobState.CANCELLED
            job.updated_at = utc_now()
            await session.commit()
            return job

    async def cancel_job(self, job_id: str) -> Job | None:
        async with self._sessionmaker() as session:
            job = await session.get(Job, job_id)
            if job is None:
                result = await session.execute(select(Job).where(Job.slurm_job_id == job_id))
                job = result.scalar_one_or_none()
            if job is None:
                return None

            if job.state == JobState.SUBMIT_QUEUED:
                job.state = JobState.CANCELLED
            elif job.state == JobState.SUBMITTED:
                job.state = JobState.CANCEL_REQUESTED
            elif job.cancel_requested:
                return job
            job.cancel_requested = True
            job.updated_at = utc_now()
            await session.commit()
            return job
