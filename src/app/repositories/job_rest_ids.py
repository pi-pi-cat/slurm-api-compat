from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.job import Job
from app.repositories.job_queries import (
    job_by_slurm_rest_id_query,
    max_slurm_rest_job_id_query,
)

FIRST_SLURM_REST_JOB_ID = 1_000_001


class SlurmRestJobIdMixin:
    _sessionmaker: async_sessionmaker[AsyncSession]

    async def get_by_slurm_rest_job_id(self, slurm_rest_job_id: int) -> Job | None:
        async with self._sessionmaker() as session:
            result = await session.execute(job_by_slurm_rest_id_query(slurm_rest_job_id))
            return result.scalar_one_or_none()

    async def next_slurm_rest_job_id(self) -> int:
        """Allocate a JMS-visible virtual Slurm job ID from the local database."""
        async with self._sessionmaker() as session:
            result = await session.execute(max_slurm_rest_job_id_query())
            current = result.scalar_one_or_none()
            if current is None:
                return FIRST_SLURM_REST_JOB_ID
            return int(current) + 1
