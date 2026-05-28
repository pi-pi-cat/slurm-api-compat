import asyncio
from pathlib import Path

import pytest

from app.core.config import Settings
from domain.states import JobState
from app.core.database import create_job_repository, create_schema
from app.repositories.job_repo import JobCreate, JobRepository
from app.services.job_service import JobService
from runtime.worker import WorkerRuntime
from tests.support.fakes import FakeSbatchAdapter, FakeScancelAdapter


@pytest.mark.asyncio
async def test_worker_runtime_processes_queued_job_once(tmp_path: Path) -> None:
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}"
    repository = create_job_repository(database_url)
    await create_schema(repository.engine)
    job = await repository.create_job(
        JobCreate(
            idempotency_key="idem-1",
            submit_payload={"script": "echo hi", "sbatch_options": {}},
        )
    )
    assert job is not None
    runtime = WorkerRuntime(
        job_service=JobService(repository),
        engine=repository.engine,
        sbatch_adapter=FakeSbatchAdapter(),
        scancel_adapter=FakeScancelAdapter(),
        settings=Settings(
            database_url=database_url,
            worker_poll_interval_seconds=0.01,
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
    repository = create_job_repository(database_url)
    await create_schema(repository.engine)
    runtime = WorkerRuntime(
        job_service=JobService(repository),
        engine=repository.engine,
        sbatch_adapter=FakeSbatchAdapter(),
        scancel_adapter=FakeScancelAdapter(),
        settings=Settings(database_url=database_url, worker_poll_interval_seconds=0.01),
    )

    task = asyncio.create_task(runtime.run_forever())
    await asyncio.sleep(0.02)
    runtime.stop()
    await asyncio.wait_for(task, timeout=1)

    assert task.done()


@pytest.mark.asyncio
async def test_create_worker_runtime_does_not_auto_create_schema_by_default(tmp_path: Path) -> None:
    from runtime.worker import create_worker_runtime

    database_url = f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}"

    runtime = await create_worker_runtime(
        Settings(database_url=database_url, worker_poll_interval_seconds=0.01)
    )

    assert runtime is not None
    assert not (tmp_path / "jobs.db").exists()
