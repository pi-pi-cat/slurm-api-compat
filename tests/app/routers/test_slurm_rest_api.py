from fastapi.testclient import TestClient
import pytest

from app.main import create_app
from app.repositories.job_repo import JobRepository
from app.schemas.slurm_rest import (
    SlurmSubmitRequest,
    empty_success_response,
    job_query_response,
    submit_accepted_response,
)
from app.schemas.slurm_rest_mapping import to_submit_payload
from app.models.job import Job
from domain.states import JobState


def test_slurm_submit_request_maps_to_worker_payload() -> None:
    request = SlurmSubmitRequest(
        script="#!/bin/bash\necho hello\n",
        job={
            "name": "demo",
            "partition": "debug",
            "account": "root",
            "time_limit": 60,
            "minimum_nodes": 2,
            "tasks": 4,
            "cpus_per_task": 2,
            "tres_per_node": "gres/gpu:1",
            "standard_output": "/tmp/out-%j.log",
            "standard_error": "/tmp/err-%j.log",
        },
    )

    payload = to_submit_payload(request, idempotency_key="slurm-rest:1000001")

    assert payload == {
        "idempotency_key": "slurm-rest:1000001",
        "script": "#!/bin/bash\necho hello\n",
        "sbatch_options": {
            "job_name": "demo",
            "partition": "debug",
            "account": "root",
            "time_limit": 60,
            "nodes": 2,
            "ntasks": 4,
            "cpus_per_task": 2,
            "gres": "gpu:1",
            "output": "/tmp/out-%j.log",
            "error": "/tmp/err-%j.log",
        },
        "slurm_rest": {
            "script": "#!/bin/bash\necho hello\n",
            "job": request.job,
        },
    }


def test_submit_accepted_response_matches_slurm_shape() -> None:
    response = submit_accepted_response(1000001)

    assert response["meta"]["plugin"]["type"] == "openapi/v0.0.39"
    assert response["errors"] == []
    assert response["warnings"] == []
    assert response["result"] == {
        "job_id": 1000001,
        "step_id": "batch",
        "error_code": 0,
        "error": "No error",
        "job_submit_user_msg": "",
    }
    assert response["job_id"] == 1000001
    assert response["step_id"] == "batch"
    assert response["job_submit_user_msg"] == ""


def test_job_query_response_hides_internal_fields() -> None:
    job = Job(
        compat_job_id="cjob_abc",
        idempotency_key="idem-1",
        state=JobState.SUBMIT_QUEUED,
        slurm_rest_job_id=1000001,
        submit_payload={
            "slurm_rest": {
                "job": {
                    "name": "demo",
                    "partition": "debug",
                    "standard_output": "/tmp/out-%j.log",
                    "standard_error": "/tmp/err-%j.log",
                }
            }
        },
    )

    response = job_query_response(job)

    assert response["errors"] == []
    assert response["warnings"] == []
    assert response["jobs"] == [
        {
            "job_id": 1000001,
            "job_state": "PENDING",
            "name": "demo",
            "partition": "debug",
            "comment": f"compat:{job.compat_job_id}",
            "standard_output": "/tmp/out-%j.log",
            "standard_error": "/tmp/err-%j.log",
        }
    ]


def test_empty_success_response_matches_slurm_cancel_shape() -> None:
    response = empty_success_response()

    assert response["meta"]["Slurm"]["release"] == "23.02.8"
    assert response["errors"] == []
    assert response["warnings"] == []


@pytest.mark.asyncio
async def test_slurm_rest_submit_persists_job_and_returns_virtual_job_id(
    repository: JobRepository,
) -> None:
    client = TestClient(create_app(repository=repository))

    response = client.post("/slurm/v0.0.39/job/submit", json=_slurm_submit_payload())

    assert response.status_code == 200
    body = response.json()
    assert body["job_id"] == 1000001
    assert body["result"]["job_id"] == 1000001
    assert body["errors"] == []
    assert body["warnings"] == []

    stored = await repository.get_by_slurm_rest_job_id(1000001)
    assert stored is not None
    assert stored.submit_payload["script"] == "#!/bin/bash\necho hello\n"
    assert stored.submit_payload["sbatch_options"] == {
        "job_name": "demo",
        "partition": "debug",
        "output": "/tmp/out-%j.log",
        "error": "/tmp/err-%j.log",
    }


@pytest.mark.asyncio
async def test_slurm_rest_submit_replay_returns_same_virtual_job_id(
    repository: JobRepository,
) -> None:
    client = TestClient(create_app(repository=repository))

    first = client.post("/slurm/v0.0.39/job/submit", json=_slurm_submit_payload()).json()
    replay = client.post("/slurm/v0.0.39/job/submit", json=_slurm_submit_payload()).json()

    assert replay["job_id"] == first["job_id"]
    assert replay["result"]["job_id"] == first["job_id"]


@pytest.mark.asyncio
async def test_slurm_rest_query_queued_job_returns_pending(
    repository: JobRepository,
) -> None:
    client = TestClient(create_app(repository=repository))
    submit = client.post("/slurm/v0.0.39/job/submit", json=_slurm_submit_payload()).json()

    response = client.get(f"/slurm/v0.0.39/job/{submit['job_id']}")

    assert response.status_code == 200
    body = response.json()
    assert body["errors"] == []
    assert body["warnings"] == []
    assert body["jobs"][0]["job_id"] == submit["job_id"]
    assert body["jobs"][0]["job_state"] == "PENDING"
    assert body["jobs"][0]["name"] == "demo"
    assert "compat_job_id" not in body["jobs"][0]
    assert "slurm_job_id" not in body["jobs"][0]


@pytest.mark.asyncio
async def test_slurm_rest_cancel_returns_slurm_empty_success(
    repository: JobRepository,
) -> None:
    client = TestClient(create_app(repository=repository))
    submit = client.post("/slurm/v0.0.39/job/submit", json=_slurm_submit_payload()).json()

    response = client.delete(f"/slurm/v0.0.39/job/{submit['job_id']}")

    assert response.status_code == 200
    assert response.json()["errors"] == []
    assert response.json()["warnings"] == []
    stored = await repository.get_by_slurm_rest_job_id(submit["job_id"])
    assert stored is not None
    assert stored.state == JobState.CANCELLED


def test_slurm_rest_missing_job_returns_slurm_error() -> None:
    client = TestClient(create_app())

    response = client.get("/slurm/v0.0.39/job/1000999")

    assert response.status_code == 404
    assert response.json()["errors"][0]["error"] == "job not found"


def _slurm_submit_payload() -> dict[str, object]:
    return {
        "script": "#!/bin/bash\necho hello\n",
        "job": {
            "name": "demo",
            "partition": "debug",
            "standard_output": "/tmp/out-%j.log",
            "standard_error": "/tmp/err-%j.log",
        },
    }
