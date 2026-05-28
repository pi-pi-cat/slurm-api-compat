import pytest
from collections.abc import Awaitable, Callable

from app.repositories.job_repo import JobRepository
from app.services.job_service import JobService
from domain.states import JobState
from slurm.sbatch import SbatchResult, SbatchStatus
from workers import SubmitWorker
from tests.support.fakes import FakeSbatchAdapter


@pytest.mark.asyncio
async def test_submit_worker_binds_successful_sbatch(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job(
        submit_payload={
            "script": "#!/bin/bash\necho hello\n",
            "sbatch_options": {"partition": "gpu"},
        }
    )
    adapter = FakeSbatchAdapter(SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345"))
    worker = SubmitWorker(job_service=JobService(repository), sbatch_adapter=adapter)

    processed = await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert processed == 1
    assert stored is not None
    assert stored.state == JobState.SUBMITTED
    assert stored.slurm_job_id == "12345"
    assert stored.submit_attempts == 1
    assert adapter.calls[0][0] == compat_job_id


@pytest.mark.asyncio
async def test_submit_worker_marks_timeout_as_unknown_without_retry(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    adapter = FakeSbatchAdapter(SbatchResult(SbatchStatus.AMBIGUOUS_TIMEOUT, error="timeout"))
    worker = SubmitWorker(job_service=JobService(repository), sbatch_adapter=adapter)

    await worker.run_once(limit=1)
    await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert stored is not None
    assert stored.state == JobState.SUBMIT_UNKNOWN
    assert len(adapter.calls) == 1
