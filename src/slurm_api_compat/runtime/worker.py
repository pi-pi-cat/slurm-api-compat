import asyncio
from pathlib import Path

from slurm_api_compat.config import Settings
from slurm_api_compat.metrics import MetricsRegistry
from slurm_api_compat.persistence.database import create_schema
from slurm_api_compat.persistence.repository import JobRepository
from slurm_api_compat.slurm.command_runner import CommandRunner
from slurm_api_compat.slurm.sbatch import SbatchAdapter
from slurm_api_compat.slurm.scancel import ScancelAdapter
from slurm_api_compat.workers import CancelWorker, SubmitWorker


class WorkerRuntime:
    def __init__(
        self,
        repository: JobRepository,
        sbatch_adapter,
        scancel_adapter,
        settings: Settings,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        script_spool_dir = (
            Path(settings.script_spool_dir)
            if settings.script_spool_dir is not None
            else None
        )
        self._submit_worker = SubmitWorker(
            repository=repository,
            sbatch_adapter=sbatch_adapter,
            submit_qps=settings.submit_qps,
            metrics=metrics,
            script_spool_dir=script_spool_dir,
        )
        self._cancel_worker = CancelWorker(
            repository=repository,
            scancel_adapter=scancel_adapter,
        )
        self._poll_interval_seconds = settings.worker_poll_interval_seconds
        self._stop_requested = False

    async def run_once(self) -> int:
        submitted = await self._submit_worker.run_once(limit=1)
        cancelled = await self._cancel_worker.run_once(limit=10)
        return submitted + cancelled

    async def run_forever(self) -> None:
        while not self._stop_requested:
            await self.run_once()
            await asyncio.sleep(self._poll_interval_seconds)

    def stop(self) -> None:
        self._stop_requested = True


async def create_worker_runtime(settings: Settings) -> WorkerRuntime:
    if settings.database_url is None:
        raise RuntimeError("DATABASE_URL is required for worker role")
    repository = JobRepository(settings.database_url)
    if settings.auto_create_schema:
        await create_schema(repository.engine)
    runner = CommandRunner()
    return WorkerRuntime(
        repository=repository,
        sbatch_adapter=SbatchAdapter(
            runner=runner,
            timeout_seconds=settings.command_timeout_seconds,
        ),
        scancel_adapter=ScancelAdapter(
            runner=runner,
            timeout_seconds=settings.command_timeout_seconds,
        ),
        settings=settings,
        metrics=MetricsRegistry(),
    )
