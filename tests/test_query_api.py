from fastapi.testclient import TestClient
import pytest

from slurm_api_compat.api import create_app
from slurm_api_compat.repository import JobCreate, JobRepository, create_schema


@pytest.fixture
async def repository() -> JobRepository:
    repo = JobRepository("sqlite+aiosqlite:///:memory:")
    await create_schema(repo.engine)
    return repo


async def create_job(repository: JobRepository) -> str:
    job = await repository.create_job(
        JobCreate(
            idempotency_key="idem-1",
            submit_payload={"script": "echo hi", "sbatch_options": {}},
        )
    )
    return job.compat_job_id


@pytest.mark.asyncio
async def test_query_queued_job_returns_local_state_without_slurm(
    repository: JobRepository,
) -> None:
    compat_job_id = await create_job(repository)
    app = create_app(repository=repository)
    app.state.command_adapter = object()
    client = TestClient(app)

    response = client.get(f"/jobs/{compat_job_id}")

    assert response.status_code == 200
    assert response.json() == {
        "compat_job_id": compat_job_id,
        "slurm_job_id": None,
        "state": "SUBMIT_QUEUED",
        "source": "local",
        "stale": False,
        "last_error": None,
    }


@pytest.mark.asyncio
async def test_query_by_slurm_job_id_resolves_bound_row(repository: JobRepository) -> None:
    compat_job_id = await create_job(repository)
    await repository.bind_slurm_job(compat_job_id, "12345")
    client = TestClient(create_app(repository=repository))

    response = client.get("/jobs/12345")

    assert response.status_code == 200
    body = response.json()
    assert body["compat_job_id"] == compat_job_id
    assert body["slurm_job_id"] == "12345"
    assert body["state"] == "SUBMITTED"
    assert body["source"] == "local"


def test_query_missing_job_returns_stable_404() -> None:
    client = TestClient(create_app())

    response = client.get("/jobs/cjob_missing")

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "JOB_NOT_FOUND"
