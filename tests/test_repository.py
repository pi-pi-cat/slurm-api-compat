import asyncio
from collections.abc import Callable
from datetime import timedelta

import pytest

from slurm_api_compat.domain.states import JobState
from slurm_api_compat.persistence.models import utc_now
from slurm_api_compat.persistence.repository import JobCreate, JobRepository


@pytest.mark.asyncio
async def test_create_job_returns_existing_row_for_duplicate_idempotency_key(
    repository: JobRepository,
    build_job: Callable[..., JobCreate],
) -> None:
    first = (await repository.create_job(build_job())).job
    replay = await repository.create_job(build_job())

    assert replay.job.compat_job_id == first.compat_job_id
    assert replay.job.idempotency_key == "idem-1"
    assert replay.job.state == JobState.SUBMIT_QUEUED
    assert replay.created is False


@pytest.mark.asyncio
async def test_get_job_by_compat_and_slurm_id(
    repository: JobRepository,
    build_job: Callable[..., JobCreate],
) -> None:
    job = (await repository.create_job(build_job())).job
    await repository.bind_slurm_job(job.compat_job_id, "12345")

    by_compat_id = await repository.get_by_compat_job_id(job.compat_job_id)
    by_slurm_id = await repository.get_by_slurm_job_id("12345")

    assert by_compat_id is not None
    assert by_compat_id.slurm_job_id == "12345"
    assert by_slurm_id is not None
    assert by_slurm_id.compat_job_id == job.compat_job_id


@pytest.mark.asyncio
async def test_claim_queued_jobs_does_not_return_same_row_twice(
    repository: JobRepository,
    build_job: Callable[..., JobCreate],
) -> None:
    created = [
        (await repository.create_job(build_job(idempotency_key=f"idem-{idx}"))).job
        for idx in range(4)
    ]

    claimed_batches = await asyncio.gather(
        repository.claim_queued_jobs(limit=3),
        repository.claim_queued_jobs(limit=3),
    )
    claimed_ids = [
        job.compat_job_id
        for batch in claimed_batches
        for job in batch
    ]

    assert len(claimed_ids) == len(set(claimed_ids))
    assert set(claimed_ids) == {job.compat_job_id for job in created}
    claimed_rows = [
        await repository.get_by_compat_job_id(job_id)
        for job_id in claimed_ids
    ]
    assert all(row is not None and row.state == JobState.SUBMITTING for row in claimed_rows)


@pytest.mark.asyncio
async def test_cancel_terminal_job_does_not_touch_updated_at(
    repository: JobRepository,
    build_job: Callable[..., JobCreate],
    set_job_updated_at,
) -> None:
    job = (await repository.create_job(build_job())).job
    await repository.cancel_job(job.compat_job_id)
    cancelled_at = utc_now() - timedelta(hours=1)
    await set_job_updated_at(job.compat_job_id, cancelled_at)

    await repository.cancel_job(job.compat_job_id)

    stored = await repository.get_by_compat_job_id(job.compat_job_id)
    assert stored is not None
    assert stored.state == JobState.CANCELLED
    assert stored.updated_at == cancelled_at.replace(tzinfo=None)
