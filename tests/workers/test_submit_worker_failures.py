import pytest
from collections.abc import Awaitable, Callable

from app.repositories.job_repo import JobRepository
from app.services.job_service import JobService
from domain.states import JobState
from slurm.sbatch import SbatchResult, SbatchStatus
from workers import SubmitWorker
from tests.support.fakes import FakeSbatchAdapter, RaisingSbatchAdapter


@pytest.mark.asyncio
async def test_submit_worker_marks_definite_failure(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    worker = SubmitWorker(
        job_service=JobService(repository),
        sbatch_adapter=FakeSbatchAdapter(SbatchResult(SbatchStatus.FAILED, error="bad")),
    )

    await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert stored is not None
    assert stored.state == JobState.FAILED_TO_SUBMIT
    assert stored.last_error == "bad"


@pytest.mark.asyncio
async def test_submit_worker_marks_adapter_exception_as_failure(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    worker = SubmitWorker(job_service=JobService(repository), sbatch_adapter=RaisingSbatchAdapter())

    processed = await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert processed == 1
    assert stored is not None
    assert stored.state == JobState.FAILED_TO_SUBMIT
    assert stored.last_error == "sbatch adapter exploded"
