from datetime import timedelta

import pytest

from slurm_api_compat.models import JobState, utc_now
from slurm_api_compat.reconciler import Reconciler
from slurm_api_compat.repository import JobCreate, JobRepository, create_schema
from slurm_api_compat.scancel import ScancelResult, ScancelStatus
from slurm_api_compat.worker import CancelWorker


class FakeScancelAdapter:
    def __init__(self) -> None:
        self.calls: list[str] = []

    async def cancel(self, slurm_job_id: str) -> ScancelResult:
        self.calls.append(slurm_job_id)
        return ScancelResult(ScancelStatus.SUCCESS)


@pytest.fixture
async def repository() -> JobRepository:
    repo = JobRepository("sqlite+aiosqlite:///:memory:")
    await create_schema(repo.engine)
    return repo


async def create_job(repository: JobRepository, idempotency_key: str = "idem-1") -> str:
    job = await repository.create_job(
        JobCreate(
            idempotency_key=idempotency_key,
            submit_payload={"script": "echo hi", "sbatch_options": {}},
        )
    )
    return job.compat_job_id


@pytest.mark.asyncio
async def test_reconciler_moves_old_submitting_to_submit_unknown(
    repository: JobRepository,
) -> None:
    compat_job_id = await create_job(repository)
    await repository.claim_queued_jobs(limit=1)
    await repository.force_updated_at_for_test(
        compat_job_id,
        utc_now() - timedelta(seconds=120),
    )
    reconciler = Reconciler(repository=repository, submit_unknown_after_seconds=60)

    count = await reconciler.mark_stale_submitting_unknown()

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert count == 1
    assert stored is not None
    assert stored.state == JobState.SUBMIT_UNKNOWN


@pytest.mark.asyncio
async def test_reconciler_does_not_resubmit_submit_unknown(
    repository: JobRepository,
) -> None:
    compat_job_id = await create_job(repository)
    await repository.update_state(compat_job_id, JobState.SUBMIT_UNKNOWN)
    reconciler = Reconciler(repository=repository, submit_unknown_after_seconds=0)

    count = await reconciler.mark_stale_submitting_unknown()

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert count == 0
    assert stored is not None
    assert stored.state == JobState.SUBMIT_UNKNOWN


@pytest.mark.asyncio
async def test_reconciler_retries_cancel_requested_jobs(repository: JobRepository) -> None:
    compat_job_id = await create_job(repository)
    await repository.bind_slurm_job(compat_job_id, "12345")
    await repository.cancel_job(compat_job_id)
    scancel = FakeScancelAdapter()
    reconciler = Reconciler(
        repository=repository,
        cancel_worker=CancelWorker(repository=repository, scancel_adapter=scancel),
    )

    count = await reconciler.retry_cancel_requested(limit=10)

    assert count == 1
    assert scancel.calls == ["12345"]
