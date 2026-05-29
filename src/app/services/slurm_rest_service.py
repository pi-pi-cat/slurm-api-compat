from app.models.job import Job
from app.repositories.job_repo import JobCreate, JobRepository
from app.schemas.slurm_rest import SlurmSubmitRequest, submit_accepted_response
from app.schemas.slurm_rest_mapping import to_submit_payload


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

        job_id = await self._repository.next_slurm_rest_job_id()
        payload = to_submit_payload(request, idempotency_key=idempotency_key)
        created = await self._repository.create_job(
            JobCreate(
                idempotency_key=idempotency_key,
                slurm_rest_job_id=job_id,
                submit_payload=payload,
            )
        )
        return await self._submit_response(created, idempotency_key, job_id)

    async def _submit_response(
        self,
        job: Job | None,
        idempotency_key: str,
        job_id: int,
    ) -> dict:
        if job is not None:
            return submit_accepted_response(job_id)
        replay = await self._repository.get_by_idempotency_key(idempotency_key)
        if replay is None or replay.slurm_rest_job_id is None:
            raise RuntimeError("failed to create or load Slurm REST job")
        return submit_accepted_response(replay.slurm_rest_job_id)
