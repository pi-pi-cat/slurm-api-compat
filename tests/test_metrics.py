from fastapi.testclient import TestClient
import pytest

from slurm_api_compat.api import create_app
from slurm_api_compat.metrics import MetricsRegistry
from slurm_api_compat.repository import JobCreate, JobRepository, create_schema
from slurm_api_compat.sbatch import SbatchResult, SbatchStatus
from slurm_api_compat.worker import SubmitWorker


class FakeSbatchAdapter:
    async def submit(self, compat_job_id: str, script_path: str, sbatch_options: dict[str, object]) -> SbatchResult:
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345")


@pytest.fixture
async def repository() -> JobRepository:
    repo = JobRepository("sqlite+aiosqlite:///:memory:")
    await create_schema(repo.engine)
    return repo


def test_metrics_endpoint_exposes_registry_values() -> None:
    metrics = MetricsRegistry()
    metrics.increment("sbatch_attempts_total")
    client = TestClient(create_app(metrics=metrics))

    response = client.get("/metrics")

    assert response.status_code == 200
    assert "sbatch_attempts_total 1" in response.text


@pytest.mark.asyncio
async def test_submit_worker_records_sbatch_metrics(repository: JobRepository) -> None:
    metrics = MetricsRegistry()
    await repository.create_job(
        JobCreate(
            idempotency_key="idem-1",
            submit_payload={"script": "echo hi", "sbatch_options": {}},
        )
    )
    worker = SubmitWorker(
        repository=repository,
        sbatch_adapter=FakeSbatchAdapter(),
        metrics=metrics,
    )

    await worker.run_once(limit=1)

    assert metrics.get("sbatch_attempts_total") == 1
    assert metrics.get("sbatch_success_total") == 1
