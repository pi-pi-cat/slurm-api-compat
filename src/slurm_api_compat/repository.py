import asyncio
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

from datetime import datetime

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from slurm_api_compat.models import Base, Job, JobState, utc_now


@dataclass(frozen=True)
class JobCreate:
    idempotency_key: str
    submit_payload: dict[str, Any]
    jms_job_id: str | None = None


class JobRepository:
    def __init__(self, database_url: str) -> None:
        engine_kwargs: dict[str, Any] = {}
        if database_url == "sqlite+aiosqlite:///:memory:":
            engine_kwargs = {
                "connect_args": {"check_same_thread": False},
                "poolclass": StaticPool,
            }
        self.engine = create_async_engine(database_url, **engine_kwargs)
        self._sessionmaker = async_sessionmaker(self.engine, expire_on_commit=False)
        self._claim_lock = asyncio.Lock()

    async def create_job(self, job: JobCreate) -> Job:
        compat_job_id = f"cjob_{uuid4().hex}"
        async with self._sessionmaker() as session:
            row = Job(
                compat_job_id=compat_job_id,
                jms_job_id=job.jms_job_id,
                idempotency_key=job.idempotency_key,
                state=JobState.SUBMIT_QUEUED,
                submit_payload=job.submit_payload,
            )
            session.add(row)
            try:
                await session.commit()
                return row
            except IntegrityError:
                await session.rollback()
                result = await session.execute(
                    select(Job).where(Job.idempotency_key == job.idempotency_key)
                )
                return result.scalar_one()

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
                    stmt = (
                        select(Job)
                        .where(
                            Job.state == JobState.SUBMIT_QUEUED,
                            Job.cancel_requested.is_(False),
                        )
                        .order_by(Job.created_at)
                        .limit(limit)
                        .with_for_update(skip_locked=True)
                    )
                    result = await session.execute(stmt)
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

    async def force_updated_at_for_test(self, compat_job_id: str, updated_at: datetime) -> None:
        async with self._sessionmaker() as session:
            await session.execute(
                update(Job)
                .where(Job.compat_job_id == compat_job_id)
                .values(updated_at=updated_at)
            )
            await session.commit()

    async def update_state(self, compat_job_id: str, state: JobState) -> Job | None:
        async with self._sessionmaker() as session:
            await session.execute(
                update(Job)
                .where(Job.compat_job_id == compat_job_id)
                .values(state=state, updated_at=utc_now())
            )
            await session.commit()
            return await session.get(Job, compat_job_id)

    async def update_state_with_error(
        self,
        compat_job_id: str,
        state: JobState,
        error: str | None,
    ) -> Job | None:
        async with self._sessionmaker() as session:
            await session.execute(
                update(Job)
                .where(Job.compat_job_id == compat_job_id)
                .values(state=state, last_error=error, updated_at=utc_now())
            )
            await session.commit()
            return await session.get(Job, compat_job_id)

    async def bind_slurm_job(self, compat_job_id: str, slurm_job_id: str) -> Job | None:
        now = utc_now()
        async with self._sessionmaker() as session:
            job = await session.get(Job, compat_job_id)
            if job is None:
                return None
            job.slurm_job_id = slurm_job_id
            job.state = (
                JobState.CANCEL_REQUESTED
                if job.cancel_requested
                else JobState.SUBMITTED
            )
            job.bound_at = now
            job.submitted_at = now
            job.updated_at = now
            await session.commit()
            return job

    async def mark_cancel_requested(self, compat_job_id: str) -> Job | None:
        async with self._sessionmaker() as session:
            await session.execute(
                update(Job)
                .where(Job.compat_job_id == compat_job_id)
                .values(cancel_requested=True, updated_at=utc_now())
            )
            await session.commit()
            return await session.get(Job, compat_job_id)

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
            elif job.state == JobState.SUBMITTING:
                job.cancel_requested = True
            elif job.state == JobState.SUBMITTED:
                job.state = JobState.CANCEL_REQUESTED
            job.cancel_requested = True
            job.updated_at = utc_now()
            await session.commit()
            return job

    async def cancel_queued_job(self, compat_job_id: str) -> Job | None:
        return await self.cancel_job(compat_job_id)


async def create_schema(engine: AsyncEngine) -> None:
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
