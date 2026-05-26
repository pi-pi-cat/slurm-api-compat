from typing import Protocol

from slurm_api_compat.domain.states import JobState
from slurm_api_compat.persistence.repository import JobRepository
from slurm_api_compat.slurm.scancel import ScancelResult, ScancelStatus


class ScancelAdapterProtocol(Protocol):
    async def cancel(self, slurm_job_id: str) -> ScancelResult:
        ...


class CancelWorker:
    def __init__(
        self,
        repository: JobRepository,
        scancel_adapter: ScancelAdapterProtocol,
    ) -> None:
        self._repository = repository
        self._scancel_adapter = scancel_adapter

    async def run_once(self, limit: int = 1) -> int:
        jobs = await self._repository.find_cancel_requested_jobs(limit=limit)
        for job in jobs:
            if job.slurm_job_id is None:
                continue
            result = await self._scancel_adapter.cancel(job.slurm_job_id)
            if result.status == ScancelStatus.SUCCESS:
                await self._repository.mark_cancelled(job.compat_job_id)
                continue
            await self._repository.update_state_with_error(
                job.compat_job_id,
                JobState.CANCEL_REQUESTED,
                result.error,
            )
        return len(jobs)
