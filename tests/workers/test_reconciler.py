from datetime import timedelta
from collections.abc import Awaitable, Callable

import pytest

from domain.states import JobState
from app.models.job import utc_now
from reconciler import Reconciler
from app.repositories.job_repo import JobRepository
from app.services.job_service import JobService
from workers import CancelWorker
from tests.support.fakes import FakeScancelAdapter


@pytest.mark.asyncio
async def test_reconciler_moves_old_submitting_to_submit_unknown(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
    set_job_updated_at,
) -> None:
    compat_job_id = await create_queued_job()
    await repository.claim_queued_jobs(limit=1)
    await set_job_updated_at(
        compat_job_id,
        utc_now() - timedelta(seconds=120),
    )
    reconciler = Reconciler(job_service=JobService(repository), submit_unknown_after_seconds=60)

    count = await reconciler.mark_stale_submitting_unknown()

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert count == 1
    assert stored is not None
    assert stored.state == JobState.SUBMIT_UNKNOWN


@pytest.mark.asyncio
async def test_reconciler_does_not_resubmit_submit_unknown(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.update_state(compat_job_id, JobState.SUBMIT_UNKNOWN)
    reconciler = Reconciler(job_service=JobService(repository), submit_unknown_after_seconds=0)

    count = await reconciler.mark_stale_submitting_unknown()

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert count == 0
    assert stored is not None
    assert stored.state == JobState.SUBMIT_UNKNOWN


@pytest.mark.asyncio
async def test_reconciler_retries_cancel_requested_jobs(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.bind_slurm_job(compat_job_id, "12345")
    await repository.cancel_job(compat_job_id)
    scancel = FakeScancelAdapter()
    reconciler = Reconciler(
        job_service=JobService(repository),
        cancel_worker=CancelWorker(job_service=JobService(repository), scancel_adapter=scancel),
    )

    count = await reconciler.retry_cancel_requested(limit=10)

    assert count == 1
    assert scancel.calls == ["12345"]
