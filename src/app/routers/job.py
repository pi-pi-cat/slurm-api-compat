from typing import Annotated

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse, PlainTextResponse

from app.deps import get_metrics, get_query_service, get_repository
from app.core.responses import error_response
from app.schemas.job import (
    BindingResponse,
    CancelResponse,
    QueryResponse,
    SubmitRequest,
    SubmitResponse,
)
from app.services.job_service import JobService
from metrics import MetricsRegistry

router = APIRouter()


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/metrics", response_class=PlainTextResponse)
async def get_metrics_text(metrics: Annotated[MetricsRegistry, Depends(get_metrics)]) -> str:
    return metrics.render_text()


@router.post("/jobs", response_model=SubmitResponse)
async def submit_job(
    request: SubmitRequest,
    repository=Depends(get_repository),
) -> SubmitResponse | JSONResponse:
    if repository is None:
        return error_response("SERVICE_NOT_CONFIGURED", "database is not configured", 503)
    return await JobService(repository).submit_job(request)


@router.get("/bindings/slurm/{slurm_job_id}", response_model=BindingResponse)
async def get_binding_by_slurm_job_id(
    slurm_job_id: str,
    repository=Depends(get_repository),
) -> BindingResponse | JSONResponse:
    if repository is None:
        return error_response("JOB_NOT_FOUND", "job not found", 404)
    response = await JobService(repository).get_binding_by_slurm_job_id(slurm_job_id)
    if response is None:
        return error_response("JOB_NOT_FOUND", "job not found", 404)
    return response


@router.post("/jobs/{job_id}/cancel", response_model=CancelResponse)
async def cancel_job(
    job_id: str,
    repository=Depends(get_repository),
) -> CancelResponse | JSONResponse:
    if repository is None:
        return error_response("JOB_NOT_FOUND", "job not found", 404)
    response = await JobService(repository).cancel_job(job_id)
    if response is None:
        return error_response("JOB_NOT_FOUND", "job not found", 404)
    return response


@router.get("/jobs/{job_id}", response_model=QueryResponse)
async def get_job(
    job_id: str,
    repository=Depends(get_repository),
    query_service=Depends(get_query_service),
) -> QueryResponse | JSONResponse:
    if repository is None:
        return error_response("JOB_NOT_FOUND", "job not found", 404)
    response = await JobService(repository).get_job(job_id, query_service)
    if response is None:
        return error_response("JOB_NOT_FOUND", "job not found", 404)
    return response
