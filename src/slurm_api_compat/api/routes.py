from fastapi import FastAPI
from fastapi.responses import JSONResponse, PlainTextResponse

from slurm_api_compat.api.responses import error_response
from slurm_api_compat.api.schemas import (
    CancelResponse,
    QueryResponse,
    SubmitRequest,
    SubmitResponse,
)
from slurm_api_compat.persistence.repository import JobCreate
from slurm_api_compat.slurm.query import QueryStatus


def register_routes(app: FastAPI) -> None:
    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/metrics", response_class=PlainTextResponse)
    async def get_metrics() -> str:
        return app.state.metrics.render_text()

    @app.post("/jobs", response_model=SubmitResponse)
    async def submit_job(request: SubmitRequest) -> SubmitResponse | JSONResponse:
        repo = app.state.repository
        if repo is None:
            return error_response("SERVICE_NOT_CONFIGURED", "database is not configured", 503)

        created = await repo.create_job(
            JobCreate(
                idempotency_key=request.idempotency_key,
                jms_job_id=request.jms_job_id,
                submit_payload=request.model_dump(),
            )
        )
        job = created.job
        return SubmitResponse(
            compat_job_id=job.compat_job_id,
            slurm_job_id=job.slurm_job_id,
            state=str(job.state),
            accepted=True,
            idempotent_replay=not created.created,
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

        query_service = app.state.query_service
        if job.slurm_job_id is not None and query_service is not None:
            result = await query_service.query(job.slurm_job_id)
            if result.status == QueryStatus.SUCCESS and result.job is not None:
                return QueryResponse(
                    compat_job_id=job.compat_job_id,
                    slurm_job_id=result.job.slurm_job_id,
                    state=result.job.state,
                    source="scontrol",
                    stale=False,
                    last_error=None,
                )
            return QueryResponse(
                compat_job_id=job.compat_job_id,
                slurm_job_id=job.slurm_job_id,
                state=str(job.state),
                source="local",
                stale=True,
                last_error=result.error,
            )

        return QueryResponse(
            compat_job_id=job.compat_job_id,
            slurm_job_id=job.slurm_job_id,
            state=str(job.state),
            source="local",
            stale=False,
            last_error=job.last_error,
        )
