import pytest

from app.repositories.job_repo import JobCreate, JobRepository
from app.services.job_service import JobService
from slurm.sbatch import SbatchResult, SbatchStatus
from workers import SubmitWorker
from tests.support.fakes import FakeClock, FakeSbatchAdapter


@pytest.mark.asyncio
async def test_submit_worker_obeys_submit_qps(repository: JobRepository) -> None:
    for idx in range(3):
        await repository.create_job(
            JobCreate(
                idempotency_key=f"idem-{idx}",
                submit_payload={"script": "echo hi", "sbatch_options": {}},
            )
        )
    adapter = FakeSbatchAdapter(SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345"))
    clock = FakeClock()
    worker = SubmitWorker(
        job_service=JobService(repository),
        sbatch_adapter=adapter,
        submit_qps=2,
        monotonic=clock.monotonic,
        sleep=clock.sleep,
    )

    await worker.run_once(limit=3)

    assert clock.sleeps == [0.5, 0.5]
