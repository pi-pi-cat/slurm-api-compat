from pathlib import Path

import pytest

from domain.states import JobState
from app.core.database import create_job_repository, create_schema
from app.repositories.job_repo import JobCreate, JobRepository
from app.services.job_service import JobService
from workers import SubmitWorker
from tests.support.fakes import CountingSbatchAdapter, FakeClock


@pytest.mark.asyncio
async def test_high_submit_burst_does_not_exceed_configured_qps(tmp_path: Path) -> None:
    repository = create_job_repository(f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}")
    await create_schema(repository.engine)
    for idx in range(5):
        await repository.create_job(
            JobCreate(
                idempotency_key=f"idem-{idx}",
                submit_payload={"script": "echo hi", "sbatch_options": {}},
            )
        )
    clock = FakeClock()
    adapter = CountingSbatchAdapter()
    worker = SubmitWorker(
        job_service=JobService(repository),
        sbatch_adapter=adapter,
        submit_qps=2,
        monotonic=clock.monotonic,
        sleep=clock.sleep,
    )

    await worker.run_once(limit=5)

    assert adapter.calls == 5
    assert clock.sleeps == [0.5, 0.5, 0.5, 0.5]


@pytest.mark.asyncio
async def test_duplicate_submit_retry_creates_one_row(tmp_path: Path) -> None:
    repository = create_job_repository(f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}")
    await create_schema(repository.engine)

    first = await repository.create_job(
        JobCreate(idempotency_key="stable", submit_payload={"script": "echo hi"})
    )
    second = await repository.create_job(
        JobCreate(idempotency_key="stable", submit_payload={"script": "echo hi"})
    )

    assert first is not None
    assert second is None
    assert len(await repository.claim_queued_jobs(limit=10)) == 1


@pytest.mark.asyncio
async def test_worker_restart_keeps_accepted_rows_processable(tmp_path: Path) -> None:
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}"
    repository = create_job_repository(database_url)
    await create_schema(repository.engine)
    job = await repository.create_job(
        JobCreate(idempotency_key="idem-1", submit_payload={"script": "echo hi"})
    )
    assert job is not None

    restarted_repository = create_job_repository(database_url)
    worker = SubmitWorker(
        job_service=JobService(restarted_repository),
        sbatch_adapter=CountingSbatchAdapter(),
    )
    await worker.run_once(limit=1)

    stored = await restarted_repository.get_by_compat_job_id(job.compat_job_id)
    assert stored is not None
    assert stored.state == JobState.SUBMITTED
    assert stored.slurm_job_id == "10001"
