import pytest
from pathlib import Path

from slurm_api_compat.models import JobState
from slurm_api_compat.repository import JobCreate, JobRepository, create_schema
from slurm_api_compat.sbatch import SbatchResult, SbatchStatus
from slurm_api_compat.worker import SubmitWorker


class FakeSbatchAdapter:
    def __init__(self, result: SbatchResult) -> None:
        self.result = result
        self.calls: list[tuple[str, str, dict[str, object]]] = []

    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        self.calls.append((compat_job_id, script_path, sbatch_options))
        return self.result


class ScriptReadingSbatchAdapter:
    def __init__(self) -> None:
        self.script_contents: list[str] = []
        self.paths_seen: list[str] = []

    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        self.paths_seen.append(script_path)
        self.script_contents.append(Path(script_path).read_text())
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345")


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
async def repository() -> JobRepository:
    repo = JobRepository("sqlite+aiosqlite:///:memory:")
    await create_schema(repo.engine)
    return repo


async def create_queued_job(repository: JobRepository) -> str:
    job = await repository.create_job(
        JobCreate(
            idempotency_key="idem-1",
            jms_job_id="jms-1",
            submit_payload={
                "script": "#!/bin/bash\necho hello\n",
                "sbatch_options": {"partition": "gpu"},
            },
        )
    )
    return job.compat_job_id


@pytest.mark.asyncio
async def test_submit_worker_binds_successful_sbatch(repository: JobRepository) -> None:
    compat_job_id = await create_queued_job(repository)
    adapter = FakeSbatchAdapter(SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345"))
    worker = SubmitWorker(repository=repository, sbatch_adapter=adapter)

    processed = await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert processed == 1
    assert stored is not None
    assert stored.state == JobState.SUBMITTED
    assert stored.slurm_job_id == "12345"
    assert stored.submit_attempts == 1
    assert adapter.calls[0][0] == compat_job_id


@pytest.mark.asyncio
async def test_submit_worker_writes_script_payload_to_spool_file(
    repository: JobRepository,
    tmp_path: Path,
) -> None:
    await repository.create_job(
        JobCreate(
            idempotency_key="script-idem",
            submit_payload={
                "script": "#!/bin/bash\necho from payload\n",
                "sbatch_options": {},
            },
        )
    )
    adapter = ScriptReadingSbatchAdapter()
    worker = SubmitWorker(
        repository=repository,
        sbatch_adapter=adapter,
        script_spool_dir=tmp_path,
    )

    await worker.run_once(limit=1)

    assert adapter.script_contents == ["#!/bin/bash\necho from payload\n"]
    assert not Path(adapter.paths_seen[0]).exists()


@pytest.mark.asyncio
async def test_submit_worker_marks_definite_failure(repository: JobRepository) -> None:
    compat_job_id = await create_queued_job(repository)
    worker = SubmitWorker(
        repository=repository,
        sbatch_adapter=FakeSbatchAdapter(SbatchResult(SbatchStatus.FAILED, error="bad")),
    )

    await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert stored is not None
    assert stored.state == JobState.FAILED_TO_SUBMIT
    assert stored.last_error == "bad"


@pytest.mark.asyncio
async def test_submit_worker_marks_timeout_as_unknown_without_retry(
    repository: JobRepository,
) -> None:
    compat_job_id = await create_queued_job(repository)
    adapter = FakeSbatchAdapter(SbatchResult(SbatchStatus.AMBIGUOUS_TIMEOUT, error="timeout"))
    worker = SubmitWorker(repository=repository, sbatch_adapter=adapter)

    await worker.run_once(limit=1)
    await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert stored is not None
    assert stored.state == JobState.SUBMIT_UNKNOWN
    assert len(adapter.calls) == 1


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
        repository=repository,
        sbatch_adapter=adapter,
        submit_qps=2,
        monotonic=clock.monotonic,
        sleep=clock.sleep,
    )

    await worker.run_once(limit=3)

    assert clock.sleeps == [0.5, 0.5]
