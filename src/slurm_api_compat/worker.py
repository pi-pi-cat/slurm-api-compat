import asyncio
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
import tempfile
from typing import Protocol

from slurm_api_compat.metrics import MetricsRegistry
from slurm_api_compat.models import JobState
from slurm_api_compat.repository import JobRepository
from slurm_api_compat.sbatch import SbatchResult, SbatchStatus
from slurm_api_compat.scancel import ScancelResult, ScancelStatus


class SbatchAdapterProtocol(Protocol):
    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        ...


class ScancelAdapterProtocol(Protocol):
    async def cancel(self, slurm_job_id: str) -> ScancelResult:
        ...


class SubmitWorker:
    def __init__(
        self,
        repository: JobRepository,
        sbatch_adapter: SbatchAdapterProtocol,
        submit_qps: float | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        metrics: MetricsRegistry | None = None,
        script_spool_dir: Path | None = None,
    ) -> None:
        self._repository = repository
        self._sbatch_adapter = sbatch_adapter
        self._submit_interval_seconds = 1 / submit_qps if submit_qps else 0
        self._monotonic = monotonic
        self._sleep = sleep
        self._last_submit_started_at: float | None = None
        self._metrics = metrics
        self._script_spool_dir = script_spool_dir

    async def run_once(self, limit: int = 1) -> int:
        jobs = await self._repository.claim_queued_jobs(limit=limit)
        for job in jobs:
            await self._wait_for_submit_slot()
            script_path = self._write_script_file(job.compat_job_id, str(job.submit_payload.get("script", "")))
            try:
                sbatch_options = job.submit_payload.get("sbatch_options", {})
                result = await self._sbatch_adapter.submit(
                    compat_job_id=job.compat_job_id,
                    script_path=str(script_path),
                    sbatch_options=dict(sbatch_options),
                )
            finally:
                script_path.unlink(missing_ok=True)
            if self._metrics is not None:
                self._metrics.increment("sbatch_attempts_total")
            if result.status == SbatchStatus.SUCCESS and result.slurm_job_id is not None:
                if self._metrics is not None:
                    self._metrics.increment("sbatch_success_total")
                await self._repository.bind_slurm_job(job.compat_job_id, result.slurm_job_id)
            elif result.status == SbatchStatus.AMBIGUOUS_TIMEOUT:
                if self._metrics is not None:
                    self._metrics.increment("sbatch_timeout_total")
                await self._repository.update_state_with_error(
                    job.compat_job_id,
                    JobState.SUBMIT_UNKNOWN,
                    result.error,
                )
            else:
                if self._metrics is not None:
                    self._metrics.increment("sbatch_failure_total")
                await self._repository.update_state_with_error(
                    job.compat_job_id,
                    JobState.FAILED_TO_SUBMIT,
                    result.error,
                )
        return len(jobs)

    async def _wait_for_submit_slot(self) -> None:
        if self._submit_interval_seconds <= 0:
            return
        now = self._monotonic()
        if self._last_submit_started_at is not None:
            elapsed = now - self._last_submit_started_at
            remaining = self._submit_interval_seconds - elapsed
            if remaining > 0:
                await self._sleep(remaining)
                now = self._monotonic()
        self._last_submit_started_at = now

    def _write_script_file(self, compat_job_id: str, script: str) -> Path:
        spool_dir = self._script_spool_dir or Path(tempfile.gettempdir())
        spool_dir.mkdir(parents=True, exist_ok=True)
        script_path = spool_dir / f"{compat_job_id}.sh"
        script_path.write_text(script)
        script_path.chmod(0o700)
        return script_path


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
                continue
            await self._repository.update_state_with_error(
                job.compat_job_id,
                JobState.CANCEL_REQUESTED,
                result.error,
            )
        return len(jobs)
