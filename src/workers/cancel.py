from typing import Protocol

from app.services.job_service import JobService
from slurm.scancel import ScancelResult, ScancelStatus


class ScancelAdapterProtocol(Protocol):
    async def cancel(self, slurm_job_id: str) -> ScancelResult:
        ...


class CancelWorker:
    def __init__(
        self,
        job_service: JobService,
        scancel_adapter: ScancelAdapterProtocol,
    ) -> None:
        self._job_service = job_service
        self._scancel_adapter = scancel_adapter

    async def run_once(self, limit: int = 1) -> int:
        """处理一批待取消作业：调用 scancel，成功后标记本地 CANCELLED。"""
        jobs = await self._job_service.find_cancel_requested_jobs(limit=limit)
        for job in jobs:
            if job.slurm_job_id is None:
                continue
            result = await self._scancel_adapter.cancel(job.slurm_job_id)
            if result.status == ScancelStatus.SUCCESS:
                await self._job_service.mark_cancelled(job.compat_job_id)
                continue
            await self._job_service.mark_cancel_retry_error(
                job.compat_job_id,
                result.error,
            )
        return len(jobs)
