from typing import Any

from fastapi import FastAPI
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, ConfigDict, Field

from slurm_api_compat.metrics import MetricsRegistry
from slurm_api_compat.repository import JobCreate, JobRepository


class SubmitRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    idempotency_key: str = Field(min_length=1)
    script: str = Field(min_length=1)
    jms_job_id: str | None = None
    sbatch_options: dict[str, Any] = Field(default_factory=dict)
    user: dict[str, Any] | None = None


class SubmitResponse(BaseModel):
    compat_job_id: str
    slurm_job_id: str | None
    state: str
    accepted: bool
    idempotent_replay: bool


class CancelResponse(BaseModel):
    compat_job_id: str
    slurm_job_id: str | None
    state: str
    cancel_requested: bool


class QueryResponse(BaseModel):
    compat_job_id: str
    slurm_job_id: str | None
    state: str
    source: str
    stale: bool
    last_error: str | None = None


def create_app(
    repository: JobRepository | None = None,
    metrics: MetricsRegistry | None = None,
) -> FastAPI:
    app = FastAPI(title="slurm-api-compat")
    app.state.repository = repository
    app.state.metrics = metrics or MetricsRegistry()

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics", response_class=PlainTextResponse)
    async def get_metrics() -> str:
        return app.state.metrics.render_text()

    @app.post("/jobs", response_model=SubmitResponse)
    async def submit_job(request: SubmitRequest) -> SubmitResponse:
        repo = app.state.repository
        if repo is None:
            raise RuntimeError("repository is not configured")

        existing = await repo.get_by_idempotency_key(request.idempotency_key)
        job = await repo.create_job(
            JobCreate(
                idempotency_key=request.idempotency_key,
                jms_job_id=request.jms_job_id,
                submit_payload=request.model_dump(),
            )
        )
        return SubmitResponse(
            compat_job_id=job.compat_job_id,
            slurm_job_id=job.slurm_job_id,
            state=str(job.state),
            accepted=True,
            idempotent_replay=existing is not None,
        )

    @app.post("/jobs/{job_id}/cancel", response_model=CancelResponse)
    async def cancel_job(job_id: str) -> CancelResponse | JSONResponse:
        repo = app.state.repository
        if repo is None:
            return error_response("JOB_NOT_FOUND", "job not found", 404)

        job = await repo.cancel_job(job_id)
        if job is None:
            return error_response("JOB_NOT_FOUND", "job not found", 404)

        return CancelResponse(
            compat_job_id=job.compat_job_id,
            slurm_job_id=job.slurm_job_id,
            state=str(job.state),
            cancel_requested=job.cancel_requested,
        )

    @app.get("/jobs/{job_id}", response_model=QueryResponse)
    async def get_job(job_id: str) -> QueryResponse | JSONResponse:
        repo = app.state.repository
        if repo is None:
            return error_response("JOB_NOT_FOUND", "job not found", 404)

        job = await repo.get_by_compat_job_id(job_id)
        if job is None:
            job = await repo.get_by_slurm_job_id(job_id)
        if job is None:
            return error_response("JOB_NOT_FOUND", "job not found", 404)

        return QueryResponse(
            compat_job_id=job.compat_job_id,
            slurm_job_id=job.slurm_job_id,
            state=str(job.state),
            source="local",
            stale=False,
            last_error=job.last_error,
        )

    return app


def error_response(code: str, message: str, status_code: int) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={
            "error": {
                "code": code,
                "message": message,
                "retryable": False,
            }
        },
    )
