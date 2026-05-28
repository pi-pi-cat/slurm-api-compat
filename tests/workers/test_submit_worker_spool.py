import pytest
from pathlib import Path
from collections.abc import Awaitable, Callable

from app.repositories.job_repo import JobCreate, JobRepository
from app.services.job_service import JobService
from domain.states import JobState
from workers import SubmitWorker
from workers.submit import script_spool
from tests.support.fakes import FakeSbatchAdapter, RaisingSbatchAdapter, ScriptReadingSbatchAdapter


@pytest.mark.asyncio
async def test_submit_worker_writes_script_payload_to_spool_file(
    repository: JobRepository,
    tmp_path: Path,
) -> None:
    await repository.create_job(
        JobCreate(
            idempotency_key="script-idem",
            submit_payload={"script": "#!/bin/bash\necho from payload\n", "sbatch_options": {}},
        )
    )
    adapter = ScriptReadingSbatchAdapter()
    worker = SubmitWorker(
        job_service=JobService(repository),
        sbatch_adapter=adapter,
        script_spool_dir=tmp_path,
    )

    await worker.run_once(limit=1)

    assert adapter.script_contents == ["#!/bin/bash\necho from payload\n"]
    assert not Path(adapter.paths_seen[0]).exists()


@pytest.mark.asyncio
async def test_script_spool_removes_file_after_context(tmp_path: Path) -> None:
    async with script_spool("cjob_1", "echo hi", tmp_path) as script_path:
        assert script_path.read_text() == "echo hi"
        assert script_path.exists()

    assert not script_path.exists()


@pytest.mark.asyncio
async def test_submit_worker_removes_script_when_adapter_raises(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
    tmp_path: Path,
) -> None:
    await create_queued_job()
    adapter = RaisingSbatchAdapter()
    worker = SubmitWorker(
        job_service=JobService(repository),
        sbatch_adapter=adapter,
        script_spool_dir=tmp_path,
    )

    await worker.run_once(limit=1)

    assert adapter.paths_seen
    assert not Path(adapter.paths_seen[0]).exists()


@pytest.mark.asyncio
async def test_submit_worker_marks_script_write_error_as_failure(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
    tmp_path: Path,
) -> None:
    compat_job_id = await create_queued_job()
    spool_path = tmp_path / "not-a-directory"
    spool_path.write_text("occupied")
    worker = SubmitWorker(
        job_service=JobService(repository),
        sbatch_adapter=FakeSbatchAdapter(),
        script_spool_dir=spool_path,
    )

    processed = await worker.run_once(limit=1)

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert processed == 1
    assert stored is not None
    assert stored.state == JobState.FAILED_TO_SUBMIT
    assert stored.last_error
