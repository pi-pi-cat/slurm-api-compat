from fastapi.testclient import TestClient
import pytest

from app.main import create_app
from app.repositories.job_repo import JobRepository
from slurm.query import QueryResult, QueryStatus, SlurmJobSnapshot


class FakeQueryService:
    def __init__(self, result: QueryResult) -> None:
        self.result = result
        self.calls: list[str] = []

    async def query(self, job_id: str) -> QueryResult:
        self.calls.append(job_id)
        return self.result


@pytest.mark.asyncio
async def test_query_queued_job_returns_local_state_without_slurm(
    repository: JobRepository,
    create_queued_job,
) -> None:
    compat_job_id = await create_queued_job()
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
async def test_query_by_slurm_job_id_resolves_bound_row(
    repository: JobRepository,
    create_queued_job,
) -> None:
    compat_job_id = await create_queued_job()
    await repository.bind_slurm_job(compat_job_id, "12345")
    client = TestClient(create_app(repository=repository))

    response = client.get("/jobs/12345")

    assert response.status_code == 200
    body = response.json()
    assert body["compat_job_id"] == compat_job_id
    assert body["slurm_job_id"] == "12345"
    assert body["state"] == "SUBMITTED"
    assert body["source"] == "local"


@pytest.mark.asyncio
async def test_binding_by_slurm_job_id_returns_compat_id(
    repository: JobRepository,
    create_queued_job,
) -> None:
    compat_job_id = await create_queued_job()
    await repository.bind_slurm_job(compat_job_id, "12345")
    client = TestClient(create_app(repository=repository))

    response = client.get("/bindings/slurm/12345")

    assert response.status_code == 200
    assert response.json() == {
        "compat_job_id": compat_job_id,
        "slurm_job_id": "12345",
        "bound": True,
    }


def test_binding_by_missing_slurm_job_id_returns_404() -> None:
    client = TestClient(create_app())

    response = client.get("/bindings/slurm/12345")

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "JOB_NOT_FOUND"


@pytest.mark.asyncio
async def test_query_bound_job_uses_fallback_when_available(
    repository: JobRepository,
    create_queued_job,
) -> None:
    compat_job_id = await create_queued_job()
    await repository.bind_slurm_job(compat_job_id, "12345")
    query_service = FakeQueryService(
        QueryResult(
            QueryStatus.SUCCESS,
            SlurmJobSnapshot(slurm_job_id="12345", state="RUNNING"),
        )
    )
    client = TestClient(create_app(repository=repository, query_service=query_service))

    response = client.get(f"/jobs/{compat_job_id}")

    assert response.status_code == 200
    body = response.json()
    assert body["compat_job_id"] == compat_job_id
    assert body["slurm_job_id"] == "12345"
    assert body["state"] == "RUNNING"
    assert body["source"] == "scontrol"
    assert body["stale"] is False
    assert query_service.calls == ["12345"]


@pytest.mark.asyncio
async def test_query_fallback_failure_returns_stale_local_state(
    repository: JobRepository,
    create_queued_job,
) -> None:
    compat_job_id = await create_queued_job()
    await repository.bind_slurm_job(compat_job_id, "12345")
    query_service = FakeQueryService(QueryResult(QueryStatus.TIMEOUT, error="scontrol timeout"))
    client = TestClient(create_app(repository=repository, query_service=query_service))

    response = client.get(f"/jobs/{compat_job_id}")

    assert response.status_code == 200
    body = response.json()
    assert body["state"] == "SUBMITTED"
    assert body["source"] == "local"
    assert body["stale"] is True
    assert body["last_error"] == "scontrol timeout"


def test_query_missing_job_returns_stable_404() -> None:
    client = TestClient(create_app())

    response = client.get("/jobs/cjob_missing")

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "JOB_NOT_FOUND"
