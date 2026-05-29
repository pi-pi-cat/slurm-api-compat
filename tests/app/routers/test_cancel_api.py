from fastapi.testclient import TestClient
import pytest
from collections.abc import Awaitable, Callable

from app.main import create_app
from domain.states import JobState
from app.repositories.job_repo import JobRepository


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
async def test_cancel_submitting_job_is_idempotent_until_binding(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.claim_queued_jobs(limit=1)
    client = TestClient(create_app(repository=repository))

    first = client.post(f"/jobs/{compat_job_id}/cancel")
    second = client.post(f"/jobs/{compat_job_id}/cancel")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["state"] == "SUBMITTING"
    assert second.json()["state"] == "SUBMITTING"
    assert second.json()["cancel_requested"] is True
    stored = await repository.get_by_compat_job_id(compat_job_id)
    assert stored is not None
    assert stored.state == JobState.SUBMITTING
    assert stored.cancel_requested is True


@pytest.mark.asyncio
async def test_repeat_cancel_requested_job_by_slurm_id_is_idempotent(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.bind_slurm_job(compat_job_id, "12345")
    client = TestClient(create_app(repository=repository))

    first = client.post("/jobs/12345/cancel")
    second = client.post("/jobs/12345/cancel")

    assert first.status_code == 200
    assert second.status_code == 200
    assert first.json()["compat_job_id"] == compat_job_id
    assert second.json()["state"] == "CANCEL_REQUESTED"
    assert second.json()["cancel_requested"] is True


@pytest.mark.asyncio
async def test_cancel_terminal_job_is_idempotent(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.cancel_job(compat_job_id)
    client = TestClient(create_app(repository=repository))

    first = client.post(f"/jobs/{compat_job_id}/cancel")
    second = client.post(f"/jobs/{compat_job_id}/cancel")

    assert first.status_code == 200
    assert second.status_code == 200
    assert second.json()["state"] == "CANCELLED"


@pytest.mark.asyncio
async def test_cancel_failed_submit_is_idempotent(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.update_state(compat_job_id, JobState.FAILED_TO_SUBMIT)
    client = TestClient(create_app(repository=repository))

    response = client.post(f"/jobs/{compat_job_id}/cancel")

    assert response.status_code == 200
    assert response.json()["state"] == "FAILED_TO_SUBMIT"


@pytest.mark.asyncio
async def test_cancel_submit_unknown_is_idempotent(
    repository: JobRepository,
    create_queued_job: Callable[..., Awaitable[str]],
) -> None:
    compat_job_id = await create_queued_job()
    await repository.update_state(compat_job_id, JobState.SUBMIT_UNKNOWN)
    client = TestClient(create_app(repository=repository))

    response = client.post(f"/jobs/{compat_job_id}/cancel")

    assert response.status_code == 200
    assert response.json()["state"] == "SUBMIT_UNKNOWN"


def test_cancel_missing_job_returns_404() -> None:
    client = TestClient(create_app())

    response = client.post("/jobs/cjob_missing/cancel")

    assert response.status_code == 404
    assert response.json()["error"]["code"] == "JOB_NOT_FOUND"
