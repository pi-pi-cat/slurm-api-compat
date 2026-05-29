import hashlib
import json
from typing import Any

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse

from app.deps import get_query_service, get_repository
from app.services.job_service import JobService
from app.services.slurm_rest_service import SlurmRestService
from app.schemas.slurm_rest import (
    SlurmSubmitRequest,
    empty_success_response,
    job_query_response,
    slurm_error_response,
)

router = APIRouter(prefix="/slurm/v0.0.39")


@router.post("/job/submit", response_model=None)
async def submit_slurm_job(
    request: SlurmSubmitRequest,
    repository=Depends(get_repository),
) -> dict[str, Any] | JSONResponse:
    if repository is None:
        return _slurm_error("database is not configured", 503)
    idempotency_key = _idempotency_key(request)
    return await SlurmRestService(repository).submit_job(request, idempotency_key)


@router.get("/job/{job_id}", response_model=None)
async def get_slurm_job(
    job_id: int,
    repository=Depends(get_repository),
    query_service=Depends(get_query_service),
) -> dict[str, Any] | JSONResponse:
    if repository is None:
        return _slurm_error("job not found", 404)
    job = await repository.get_by_slurm_rest_job_id(job_id)
    if job is None:
        return _slurm_error("job not found", 404)
    query_response = None
    if job.slurm_job_id is not None and query_service is not None:
        query_response = await JobService(repository).get_job(job.compat_job_id, query_service)
    return job_query_response(job, query_response)


@router.delete("/job/{job_id}", response_model=None)
async def cancel_slurm_job(
    job_id: int,
    repository=Depends(get_repository),
) -> dict[str, Any] | JSONResponse:
    if repository is None:
        return _slurm_error("job not found", 404)
    job = await repository.get_by_slurm_rest_job_id(job_id)
    if job is not None:
        job = await repository.cancel_job(job.compat_job_id)
    if job is None:
        return _slurm_error("job not found", 404)
    return empty_success_response()


def _idempotency_key(request: SlurmSubmitRequest) -> str:
    """Use the whole Slurm REST body as the retry key because JMS sends no idempotency field."""
    body = request.model_dump(mode="json")
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    return f"slurm-rest:{digest}"


def _slurm_error(message: str, status_code: int) -> JSONResponse:
    return JSONResponse(slurm_error_response(message), status_code=status_code)
