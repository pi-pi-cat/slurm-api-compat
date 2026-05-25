import asyncio
from pathlib import Path

import pytest

from slurm_api_compat.config import Settings
from slurm_api_compat.models import JobState
from slurm_api_compat.repository import JobCreate, JobRepository, create_schema
from slurm_api_compat.sbatch import SbatchResult, SbatchStatus
from slurm_api_compat.scancel import ScancelResult, ScancelStatus
from slurm_api_compat.worker_runtime import WorkerRuntime


class FakeSbatchAdapter:
    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345")


class FakeScancelAdapter:
    async def cancel(self, slurm_job_id: str) -> ScancelResult:
        return ScancelResult(ScancelStatus.SUCCESS)


@pytest.mark.asyncio
async def test_worker_runtime_processes_queued_job_once(tmp_path: Path) -> None:
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}"
    repository = JobRepository(database_url)
    await create_schema(repository.engine)
    job = await repository.create_job(
        JobCreate(
            idempotency_key="idem-1",
            submit_payload={"script": "echo hi", "sbatch_options": {}},
        )
    )
    runtime = WorkerRuntime(
        repository=repository,
        sbatch_adapter=FakeSbatchAdapter(),
        scancel_adapter=FakeScancelAdapter(),
        settings=Settings(
            database_url=database_url,
            worker_poll_interval_seconds=0,
            script_spool_dir=str(tmp_path),
        ),
    )

    await runtime.run_once()

    stored = await repository.get_by_compat_job_id(job.compat_job_id)
    assert stored is not None
    assert stored.state == JobState.SUBMITTED
    assert stored.slurm_job_id == "12345"


@pytest.mark.asyncio
async def test_worker_runtime_can_stop_polling_loop(tmp_path: Path) -> None:
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}"
    repository = JobRepository(database_url)
    await create_schema(repository.engine)
    runtime = WorkerRuntime(
        repository=repository,
        sbatch_adapter=FakeSbatchAdapter(),
        scancel_adapter=FakeScancelAdapter(),
        settings=Settings(database_url=database_url, worker_poll_interval_seconds=0.01),
    )

    task = asyncio.create_task(runtime.run_forever())
    await asyncio.sleep(0.02)
    runtime.stop()
    await asyncio.wait_for(task, timeout=1)

    assert task.done()
