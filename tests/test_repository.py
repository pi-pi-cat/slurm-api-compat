import asyncio

import pytest

from slurm_api_compat.models import JobState
from slurm_api_compat.repository import JobCreate, JobRepository, create_schema


@pytest.fixture
async def repository() -> JobRepository:
    repo = JobRepository("sqlite+aiosqlite:///:memory:")
    await create_schema(repo.engine)
    return repo


def build_job(idempotency_key: str = "idem-1") -> JobCreate:
    return JobCreate(
        idempotency_key=idempotency_key,
        jms_job_id="jms-1",
        submit_payload={
            "idempotency_key": idempotency_key,
            "script": "#!/bin/bash\necho hello\n",
        },
    )


@pytest.mark.asyncio
async def test_create_job_returns_existing_row_for_duplicate_idempotency_key(
    repository: JobRepository,
) -> None:
    first = await repository.create_job(build_job())
    replay = await repository.create_job(build_job())

    assert replay.compat_job_id == first.compat_job_id
    assert replay.idempotency_key == "idem-1"
    assert replay.state == JobState.SUBMIT_QUEUED


@pytest.mark.asyncio
async def test_get_job_by_compat_and_slurm_id(repository: JobRepository) -> None:
    job = await repository.create_job(build_job())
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
) -> None:
    created = [await repository.create_job(build_job(f"idem-{idx}")) for idx in range(4)]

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
