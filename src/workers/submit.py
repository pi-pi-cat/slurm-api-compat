import asyncio
from contextlib import asynccontextmanager
import tempfile
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Protocol

from app.services.job_service import JobService
from metrics import MetricsRegistry
from slurm.sbatch import SbatchResult, SbatchStatus


class SbatchAdapterProtocol(Protocol):
    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        ...


class SubmitWorker:
    def __init__(
        self,
        job_service: JobService,
        sbatch_adapter: SbatchAdapterProtocol,
        submit_qps: float | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        metrics: MetricsRegistry | None = None,
        script_spool_dir: Path | None = None,
    ) -> None:
        self._job_service = job_service
        self._sbatch_adapter = sbatch_adapter
        self._submit_interval_seconds = 1 / submit_qps if submit_qps else 0
        self._monotonic = monotonic
        self._sleep = sleep
        self._last_submit_started_at: float | None = None
        self._metrics = metrics
        self._script_spool_dir = script_spool_dir

    # 处理一批已领取作业：写脚本、限速提交、再记录 sbatch 结果。
    async def run_once(self, limit: int = 1) -> int:
        jobs = await self._job_service.claim_queued_jobs(limit=limit)
        for job in jobs:
            try:
                await self._wait_for_submit_slot()
                async with script_spool(
                    job.compat_job_id,
                    str(job.submit_payload.get("script", "")),
                    self._spool_dir(),
                ) as script_path:
                    sbatch_options = job.submit_payload.get("sbatch_options", {})
                    result = await self._sbatch_adapter.submit(
                        compat_job_id=job.compat_job_id,
                        script_path=str(script_path),
                        sbatch_options=dict(sbatch_options),
                    )
            except Exception as error:
                result = SbatchResult(SbatchStatus.FAILED, error=str(error))
            await self._record_result(job.compat_job_id, result)
        return len(jobs)

    async def _record_result(self, compat_job_id: str, result: SbatchResult) -> None:
        """把 sbatch 的成功、失败或不确定超时落回本地作业状态。"""
        self._increment("sbatch_attempts_total")
        if result.status == SbatchStatus.SUCCESS and result.slurm_job_id is not None:
            self._increment("sbatch_success_total")
            await self._job_service.mark_submit_result_bound(compat_job_id, result.slurm_job_id)
        elif result.status == SbatchStatus.AMBIGUOUS_TIMEOUT:
            self._increment("sbatch_timeout_total")
            await self._job_service.mark_submit_result_unknown(
                compat_job_id,
                result.error,
            )
        else:
            self._increment("sbatch_failure_total")
            await self._job_service.mark_submit_result_failed(
                compat_job_id,
                result.error,
            )

    def _increment(self, metric_name: str) -> None:
        if self._metrics is not None:
            self._metrics.increment(metric_name)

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

    def _spool_dir(self) -> Path:
        return self._script_spool_dir or Path(tempfile.gettempdir())


@asynccontextmanager
async def script_spool(compat_job_id: str, script: str, spool_dir: Path):
    """把提交脚本临时落盘给 sbatch 使用，并在退出上下文时删除。"""
    spool_dir.mkdir(parents=True, exist_ok=True)
    script_path = spool_dir / f"{compat_job_id}.sh"
    script_path.write_text(script)
    script_path.chmod(0o700)
    try:
        yield script_path
    finally:
        script_path.unlink(missing_ok=True)
