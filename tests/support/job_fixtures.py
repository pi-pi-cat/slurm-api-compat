from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any

import pytest
from sqlalchemy import update

from app.core.database import create_job_repository, create_schema
from app.models.job import Job
from app.repositories.job_repo import JobCreate, JobRepository


@pytest.fixture
async def repository() -> JobRepository:
    repo = create_job_repository("sqlite+aiosqlite:///:memory:")
    await create_schema(repo.engine)
    return repo


@pytest.fixture
def build_job() -> Callable[..., JobCreate]:
    def _build_job(
        idempotency_key: str = "idem-1",
        jms_job_id: str | None = "jms-1",
        slurm_rest_job_id: int | None = None,
        submit_payload: dict[str, Any] | None = None,
    ) -> JobCreate:
        return JobCreate(
            idempotency_key=idempotency_key,
            jms_job_id=jms_job_id,
            slurm_rest_job_id=slurm_rest_job_id,
            submit_payload=submit_payload or _submit_payload(idempotency_key),
        )

    return _build_job


@pytest.fixture
def submit_payload() -> dict[str, object]:
    return {
        "jms_job_id": "job-123",
        "idempotency_key": "stable-submit-key",
        "script": "#!/bin/bash\necho hello\n",
        "sbatch_options": {"job_name": "example", "partition": "gpu"},
        "user": {"name": "alice", "uid": 1001},
    }


@pytest.fixture
def create_queued_job(
    repository: JobRepository,
    build_job: Callable[..., JobCreate],
) -> Callable[..., Awaitable[str]]:
    async def _create_queued_job(
        idempotency_key: str = "idem-1",
        submit_payload: dict[str, Any] | None = None,
    ) -> str:
        created = await repository.create_job(
            build_job(idempotency_key=idempotency_key, submit_payload=submit_payload)
        )
        assert created is not None
        return created.compat_job_id

    return _create_queued_job


@pytest.fixture
def set_job_updated_at(repository: JobRepository):
    async def _set_job_updated_at(compat_job_id: str, updated_at: datetime) -> None:
        async with repository._sessionmaker() as session:
            await session.execute(
                update(Job)
                .where(Job.compat_job_id == compat_job_id)
                .values(updated_at=updated_at)
            )
            await session.commit()

    return _set_job_updated_at


def _submit_payload(idempotency_key: str) -> dict[str, object]:
    return {
        "idempotency_key": idempotency_key,
        "script": "#!/bin/bash\necho hello\n",
        "sbatch_options": {},
    }
