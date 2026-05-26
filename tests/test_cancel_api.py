from fastapi.testclient import TestClient
import pytest
from collections.abc import Awaitable, Callable

from slurm_api_compat.api import create_app
from slurm_api_compat.domain.states import JobState
from slurm_api_compat.persistence.repository import JobRepository


@pytest.mark.asyncio
async def test_cancel_queued_job_marks_cancelled(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    client = TestClient(create_app(repository=repository))

    response = client.post(f"/jobs/{compat_job_id}/cancel")

    assert response.status_code == 200
    body = response.json()
    assert body["compat_job_id"] == compat_job_id
    assert body["state"] == "CANCELLED"
    assert body["cancel_requested"] is True

    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert stored is not None
    assert stored.state == JobState.CANCELLED
    assert stored.cancel_requested is True


@pytest.mark.asyncio
async def test_cancel_submitted_job_marks_cancel_requested(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.bind_slurm_job(compat_job_id, "12345")
    client = TestClient(create_app(repository=repository))

    response = client.post(f"/jobs/{compat_job_id}/cancel")

    assert response.status_code == 200
    body = response.json()
    assert body["slurm_job_id"] == "12345"
    assert body["state"] == "CANCEL_REQUESTED"
    assert body["cancel_requested"] is True


@pytest.mark.asyncio
async def test_cancel_terminal_job_is_idempotent(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.cancel_queued_job(compat_job_id)
    client = TestClient(create_app(repository=repository))

    first = client.post(f"/jobs/{compat_job_id}/cancel")
    second = client.post(f"/jobs/{compat_job_id}/cancel")

    assert first.status_code == 200
    assert second.status_code == 200
    assert second.json()["state"] == "CANCELLED"


def test_cancel_missing_job_returns_404() -> None:
    client = TestClient(create_app())

    response = client.post("/jobs/cjob_missing/cancel")

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "JOB_NOT_FOUND"
