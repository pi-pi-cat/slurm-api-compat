import pytest
from pathlib import Path
from collections.abc import Awaitable, Callable

from slurm_api_compat.domain.states import JobState
from slurm_api_compat.persistence.repository import JobCreate, JobRepository
from slurm_api_compat.slurm.sbatch import SbatchResult, SbatchStatus
from slurm_api_compat.workers import SubmitWorker
from tests.fakes import FakeClock, FakeSbatchAdapter, ScriptReadingSbatchAdapter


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
async def test_submit_worker_marks_definite_failure(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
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
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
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
