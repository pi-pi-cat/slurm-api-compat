from typing import Any

from app.repositories.job_repo import JobCreate, JobRepository
from app.schemas.slurm_rest import SlurmSubmitRequest, submit_accepted_response
from app.schemas.slurm_rest_mapping import to_submit_payload

MAX_SLURM_REST_CREATE_ATTEMPTS = 3


class SlurmRestService:
    """Create durable local jobs while returning Slurm REST-shaped responses."""

    def __init__(self, repository: JobRepository) -> None:
        self._repository = repository

    async def submit_job(
        self,
        request: SlurmSubmitRequest,
        idempotency_key: str,
    ) -> dict:
        """Return a virtual Slurm job ID before the background worker runs real sbatch."""
        existing = await self._repository.get_by_idempotency_key(idempotency_key)
        if existing is not None and existing.slurm_rest_job_id is not None:
            return submit_accepted_response(existing.slurm_rest_job_id)

        payload = to_submit_payload(request, idempotency_key=idempotency_key)
        return await self._create_response(idempotency_key, payload)

    async def _create_response(self, idempotency_key: str, payload: dict[str, Any]) -> dict:
        for _attempt in range(MAX_SLURM_REST_CREATE_ATTEMPTS):
            created = await self._repository.create_slurm_rest_job(
                JobCreate(
                    idempotency_key=idempotency_key,
                    submit_payload=payload,
                )
            )
            if created is not None:
                return submit_accepted_response(created.slurm_rest_job_id)
            replay = await self._repository.get_by_idempotency_key(idempotency_key)
            if replay is not None and replay.slurm_rest_job_id is not None:
                return submit_accepted_response(replay.slurm_rest_job_id)
        replay = await self._repository.get_by_idempotency_key(idempotency_key)
        if replay is None or replay.slurm_rest_job_id is None:
            raise RuntimeError("failed to create Slurm REST job")
        return submit_accepted_response(replay.slurm_rest_job_id)
