import pytest

from slurm_api_compat.models import JobState
from slurm_api_compat.repository import JobCreate, JobRepository, create_schema
from slurm_api_compat.scancel import ScancelResult, ScancelStatus
from slurm_api_compat.sbatch import SbatchResult, SbatchStatus
from slurm_api_compat.worker import CancelWorker, SubmitWorker


class FakeScancelAdapter:
    def __init__(self, result: ScancelResult) -> None:
        self.result = result
        self.calls: list[str] = []

    async def cancel(self, slurm_job_id: str) -> ScancelResult:
        self.calls.append(slurm_job_id)
        return self.result


class FakeSbatchAdapter:
    def __init__(self) -> None:
        self.calls = 0

    async def submit(self, compat_job_id: str, script_path: str, sbatch_options: dict[str, object]) -> SbatchResult:
        self.calls += 1
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345")


class CancelDuringSubmitAdapter:
    def __init__(self, repository: JobRepository) -> None:
        self.repository = repository

    async def submit(self, compat_job_id: str, script_path: str, sbatch_options: dict[str, object]) -> SbatchResult:
        await self.repository.cancel_job(compat_job_id)
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345")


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
async def test_cancel_worker_executes_scancel_for_submitted_job(
    repository: JobRepository,
) -> None:
    compat_job_id = await create_job(repository)
    await repository.bind_slurm_job(compat_job_id, "12345")
    await repository.cancel_job(compat_job_id)
    adapter = FakeScancelAdapter(ScancelResult(ScancelStatus.SUCCESS))
    worker = CancelWorker(repository=repository, scancel_adapter=adapter)

    processed = await worker.run_once(limit=10)

    assert processed == 1
    assert adapter.calls == ["12345"]


@pytest.mark.asyncio
async def test_queued_cancel_prevents_sbatch(repository: JobRepository) -> None:
    compat_job_id = await create_job(repository)
    await repository.cancel_job(compat_job_id)
    adapter = FakeSbatchAdapter()
    worker = SubmitWorker(repository=repository, sbatch_adapter=adapter)

    processed = await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert processed == 0
    assert adapter.calls == 0
    assert stored is not None
    assert stored.state == JobState.CANCELLED


@pytest.mark.asyncio
async def test_submit_cancel_race_marks_cancel_requested_after_binding(
    repository: JobRepository,
) -> None:
    compat_job_id = await create_job(repository)
    worker = SubmitWorker(
        repository=repository,
        sbatch_adapter=CancelDuringSubmitAdapter(repository),
    )

    await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert stored is not None
    assert stored.slurm_job_id == "12345"
    assert stored.cancel_requested is True
    assert stored.state == JobState.CANCEL_REQUESTED
