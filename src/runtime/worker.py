import asyncio
from pathlib import Path

from app.core.config import Settings
from app.core.database import create_job_repository, create_schema
from app.services.job_service import JobService
from metrics import MetricsRegistry
from slurm.command_runner import CommandRunner
from slurm.sbatch import SbatchAdapter
from slurm.scancel import ScancelAdapter
from workers import CancelWorker, SubmitWorker


class WorkerRuntime:
    def __init__(
        self,
        job_service: JobService,
        engine,
        sbatch_adapter,
        scancel_adapter,
        settings: Settings,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self.engine = engine
        self._submit_worker = _create_submit_worker(
            job_service,
            sbatch_adapter,
            settings,
            metrics,
        )
        self._cancel_worker = CancelWorker(job_service, scancel_adapter)
        self._poll_interval_seconds = settings.worker_poll_interval_seconds
        self._stop_requested = False

    async def run_once(self) -> int:
        """执行一个 worker tick：先提交 queued 作业，再处理取消请求。"""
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
    """按运行配置组装真实 worker runtime，包括数据库和 Slurm 命令适配器。"""
    repository = create_job_repository(_required_database_url(settings))
    await _create_schema_if_enabled(repository.engine, settings)
    runner = CommandRunner()
    sbatch_adapter = SbatchAdapter(runner, settings.command_timeout_seconds)
    scancel_adapter = ScancelAdapter(runner, settings.command_timeout_seconds)
    return WorkerRuntime(
        job_service=JobService(repository),
        engine=repository.engine,
        sbatch_adapter=sbatch_adapter,
        scancel_adapter=scancel_adapter,
        settings=settings,
        metrics=MetricsRegistry(),
    )


def _create_submit_worker(
    job_service: JobService,
    sbatch_adapter,
    settings: Settings,
    metrics: MetricsRegistry | None,
) -> SubmitWorker:
    return SubmitWorker(
        job_service=job_service,
        sbatch_adapter=sbatch_adapter,
        submit_qps=settings.submit_qps,
        metrics=metrics,
        script_spool_dir=_script_spool_dir(settings),
    )


def _script_spool_dir(settings: Settings) -> Path | None:
    if settings.script_spool_dir is None:
        return None
    return Path(settings.script_spool_dir)


def _required_database_url(settings: Settings) -> str:
    if settings.database_url is None:
        raise RuntimeError("SLURM_COMPAT_DATABASE_URL is required for worker role")
    return settings.database_url


async def _create_schema_if_enabled(engine, settings: Settings) -> None:
    if settings.auto_create_schema:
        await create_schema(engine)
