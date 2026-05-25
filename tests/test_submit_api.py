from fastapi.testclient import TestClient
import pytest

from slurm_api_compat.api import create_app
from slurm_api_compat.models import JobState
from slurm_api_compat.repository import JobRepository, create_schema


@pytest.fixture
async def repository() -> JobRepository:
    repo = JobRepository("sqlite+aiosqlite:///:memory:")
    await create_schema(repo.engine)
    return repo


@pytest.fixture
def submit_payload() -> dict[str, object]:
    return {
        "jms_job_id": "job-123",
        "idempotency_key": "stable-submit-key",
        "script": "#!/bin/bash\necho hello\n",
        "sbatch_options": {"job_name": "example", "partition": "gpu"},
        "user": {"name": "alice", "uid": 1001},
    }


@pytest.mark.asyncio
async def test_submit_persists_job_and_returns_compat_id(
    repository: JobRepository,
    submit_payload: dict[str, object],
) -> None:
    client = TestClient(create_app(repository=repository))

    response = client.post("/jobs", json=submit_payload)

    assert response.status_code == 200
    body = response.json()
    assert body["compat_job_id"].startswith("cjob_")
    assert body["slurm_job_id"] is None
    assert body["state"] == "SUBMIT_QUEUED"
    assert body["accepted"] is True
    assert body["idempotent_replay"] is False

    stored = await repository.get_by_compat_job_id(body["compat_job_id"])
    assert stored is not None
    assert stored.idempotency_key == "stable-submit-key"
    assert stored.jms_job_id == "job-123"
    assert stored.state == JobState.SUBMIT_QUEUED


def test_submit_requires_idempotency_key(submit_payload: dict[str, object]) -> None:
    payload = dict(submit_payload)
    payload.pop("idempotency_key")
    client = TestClient(create_app())

    response = client.post("/jobs", json=payload)

    assert response.status_code == 422


@pytest.mark.asyncio
async def test_submit_replay_returns_same_compat_id(
    repository: JobRepository,
    submit_payload: dict[str, object],
) -> None:
    client = TestClient(create_app(repository=repository))

    first = client.post("/jobs", json=submit_payload).json()
    replay = client.post("/jobs", json=submit_payload).json()

    assert replay["compat_job_id"] == first["compat_job_id"]
    assert replay["idempotent_replay"] is True


@pytest.mark.asyncio
async def test_submit_does_not_call_command_adapter(
    repository: JobRepository,
    submit_payload: dict[str, object],
) -> None:
    class ExplodingCommandAdapter:
        async def submit(self) -> None:
            raise AssertionError("submit endpoint must not call Slurm")

    app = create_app(repository=repository)
    app.state.command_adapter = ExplodingCommandAdapter()
    client = TestClient(app)

    response = client.post("/jobs", json=submit_payload)

    assert response.status_code == 200
