from collections.abc import Awaitable, Callable

import pytest

from domain.states import JobState
from app.repositories.job_repo import JobRepository
from app.services.job_service import JobService
from slurm.scancel import ScancelResult, ScancelStatus
from workers import CancelWorker, SubmitWorker
from tests.support.fakes import CancelDuringSubmitAdapter, FakeSbatchAdapter, FakeScancelAdapter


@pytest.mark.asyncio
async def test_cancel_worker_executes_scancel_for_submitted_job(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.bind_slurm_job(compat_job_id, "12345")
    await repository.cancel_job(compat_job_id)
    adapter = FakeScancelAdapter(ScancelResult(ScancelStatus.SUCCESS))
    worker = CancelWorker(job_service=JobService(repository), scancel_adapter=adapter)

    processed = await worker.run_once(limit=10)

    assert processed == 1
    assert adapter.calls == ["12345"]
    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert stored is not None
    assert stored.state == JobState.CANCELLED

    processed_again = await worker.run_once(limit=10)

    assert processed_again == 0
    assert adapter.calls == ["12345"]


@pytest.mark.asyncio
async def test_cancel_worker_keeps_cancel_requested_after_scancel_failure(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.bind_slurm_job(compat_job_id, "12345")
    await repository.cancel_job(compat_job_id)
    adapter = FakeScancelAdapter(ScancelResult(ScancelStatus.FAILED, "busy"))
    worker = CancelWorker(job_service=JobService(repository), scancel_adapter=adapter)

    processed = await worker.run_once(limit=10)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert processed == 1
    assert adapter.calls == ["12345"]
    assert stored is not None
    assert stored.state == JobState.CANCEL_REQUESTED
    assert stored.last_error == "busy"


@pytest.mark.asyncio
async def test_queued_cancel_prevents_sbatch(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.cancel_job(compat_job_id)
    adapter = FakeSbatchAdapter()
    worker = SubmitWorker(job_service=JobService(repository), sbatch_adapter=adapter)

    processed = await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert processed == 0
    assert adapter.calls == []
    assert stored is not None
    assert stored.state == JobState.CANCELLED


@pytest.mark.asyncio
async def test_submit_cancel_race_marks_cancel_requested_after_binding(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    worker = SubmitWorker(
        job_service=JobService(repository),
        sbatch_adapter=CancelDuringSubmitAdapter(repository),
    )

    await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert stored is not None
    assert stored.slurm_job_id == "12345"
    assert stored.cancel_requested is True
    assert stored.state == JobState.CANCEL_REQUESTED
