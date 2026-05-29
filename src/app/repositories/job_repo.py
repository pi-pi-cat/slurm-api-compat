import asyncio
from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.exc import IntegrityError

from app.models.job import Job
from app.repositories.job_mutations import (
    apply_cancel,
    bind_slurm_id,
    mark_claimed,
    new_job_row,
    set_job_error,
    set_job_state,
)
from app.repositories.job_queries import (
    cancel_requested_jobs_query,
    job_by_idempotency_key_query,
    job_by_slurm_rest_id_query,
    job_by_slurm_id_query,
    queued_jobs_query,
    stale_submitting_update,
)
from app.repositories.job_records import JobCreate
from app.repositories.job_rest_ids import SlurmRestJobIdMixin
from domain.states import JobState, apply_cancel_transition


class JobRepository(SlurmRestJobIdMixin):
    def __init__(
        self,
        engine: AsyncEngine,
        sessionmaker: async_sessionmaker[AsyncSession],
    ) -> None:
        self.engine = engine
        self._sessionmaker = sessionmaker
        self._claim_lock = asyncio.Lock()
        self._slurm_rest_id_lock = asyncio.Lock()

    async def create_job(self, job: JobCreate) -> Job | None:
        row = new_job_row(job)
        async with self._sessionmaker() as session:
            session.add(row)
            try:
                await session.commit()
                return row
            except IntegrityError:
                await session.rollback()
                return None

    async def get_by_compat_job_id(self, compat_job_id: str) -> Job | None:
        async with self._sessionmaker() as session:
            return await session.get(Job, compat_job_id)

    async def get_by_slurm_job_id(self, slurm_job_id: str) -> Job | None:
        async with self._sessionmaker() as session:
            result = await session.execute(job_by_slurm_id_query(slurm_job_id))
            return result.scalar_one_or_none()

    async def get_by_idempotency_key(self, idempotency_key: str) -> Job | None:
        async with self._sessionmaker() as session:
            result = await session.execute(job_by_idempotency_key_query(idempotency_key))
            return result.scalar_one_or_none()

    async def claim_queued_jobs(self, limit: int) -> list[Job]:
        """领取一批待提交作业，并在同一事务中改成 SUBMITTING。"""
        async with self._claim_lock:
            async with self._sessionmaker() as session:
                async with session.begin():
                    result = await session.execute(queued_jobs_query(limit))
                    jobs = list(result.scalars().all())
                    return mark_claimed(jobs)

    async def find_cancel_requested_jobs(self, limit: int) -> list[Job]:
        async with self._sessionmaker() as session:
            result = await session.execute(cancel_requested_jobs_query(limit))
            return list(result.scalars().all())

    async def mark_stale_submitting_unknown(self, older_than: datetime) -> int:
        async with self._sessionmaker() as session:
            result = await session.execute(stale_submitting_update(older_than))
            await session.commit()
            return result.rowcount or 0

    async def update_state(self, compat_job_id: str, state: JobState) -> Job | None:
        async with self._sessionmaker() as session:
            job = await session.get(Job, compat_job_id)
            if job is None:
                return None
            set_job_state(job, state)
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
            set_job_error(job, state, error)
            await session.commit()
            return job

    async def bind_slurm_job(self, compat_job_id: str, slurm_job_id: str) -> Job | None:
        async with self._sessionmaker() as session:
            job = await session.get(Job, compat_job_id)
            if job is None:
                return None
            bind_slurm_id(job, slurm_job_id)
            await session.commit()
            return job

    async def mark_cancelled(self, compat_job_id: str) -> Job | None:
        async with self._sessionmaker() as session:
            job = await session.get(Job, compat_job_id)
            if job is None:
                return None
            set_job_state(job, JobState.CANCELLED)
            await session.commit()
            return job

    async def cancel_job(self, job_id: str) -> Job | None:
        """按 compat ID 或 Slurm ID 执行幂等取消状态迁移。"""
        async with self._sessionmaker() as session:
            job = await session.get(Job, job_id)
            if job is None:
                result = await session.execute(job_by_slurm_id_query(job_id))
                job = result.scalar_one_or_none()
            if job is None and job_id.isdigit():
                result = await session.execute(job_by_slurm_rest_id_query(int(job_id)))
                job = result.scalar_one_or_none()
            if job is None:
                return None

            transition = apply_cancel_transition(job.state, job.cancel_requested)
            if not transition.changed:
                return job
            apply_cancel(job, transition)
            await session.commit()
            return job
