from pathlib import Path

import pytest

from slurm_api_compat.models import JobState
from slurm_api_compat.repository import JobCreate, JobRepository, create_schema
from slurm_api_compat.sbatch import SbatchResult, SbatchStatus
from slurm_api_compat.worker import SubmitWorker


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class CountingSbatchAdapter:
    def __init__(self) -> None:
        self.calls = 0

    async def submit(self, compat_job_id: str, script_path: str, sbatch_options: dict[str, object]) -> SbatchResult:
        self.calls += 1
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id=str(10000 + self.calls))


@pytest.mark.asyncio
async def test_high_submit_burst_does_not_exceed_configured_qps(tmp_path: Path) -> None:
    repository = JobRepository(f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}")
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
        repository=repository,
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
    repository = JobRepository(f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}")
    await create_schema(repository.engine)

    first = await repository.create_job(
        JobCreate(idempotency_key="stable", submit_payload={"script": "echo hi"})
    )
    second = await repository.create_job(
        JobCreate(idempotency_key="stable", submit_payload={"script": "echo hi"})
    )

    assert second.compat_job_id == first.compat_job_id
    assert len(await repository.claim_queued_jobs(limit=10)) == 1


@pytest.mark.asyncio
async def test_worker_restart_keeps_accepted_rows_processable(tmp_path: Path) -> None:
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'jobs.db'}"
    repository = JobRepository(database_url)
    await create_schema(repository.engine)
    job = await repository.create_job(
        JobCreate(idempotency_key="idem-1", submit_payload={"script": "echo hi"})
    )

    restarted_repository = JobRepository(database_url)
    worker = SubmitWorker(
        repository=restarted_repository,
        sbatch_adapter=CountingSbatchAdapter(),
    )
    await worker.run_once(limit=1)

    stored = await restarted_repository.get_by_compat_job_id(job.compat_job_id)
    assert stored is not None
    assert stored.state == JobState.SUBMITTED
    assert stored.slurm_job_id == "10001"
