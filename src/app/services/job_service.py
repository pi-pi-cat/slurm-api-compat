from dataclasses import dataclass
from datetime import datetime

from app.models.job import Job
from app.repositories.job_repo import JobCreate, JobRepository
from app.schemas.job import BindingResponse, CancelResponse, QueryResponse, SubmitRequest, SubmitResponse
from domain.states import JobState
from slurm.query import QueryResult, QueryStatus


@dataclass(frozen=True, slots=True)
class JobQueryResult:
    job: Job | None
    response: QueryResponse | None = None

class JobService:
    def __init__(self, repository: JobRepository) -> None:
        self._repository = repository

    async def submit_job(self, request: SubmitRequest) -> SubmitResponse:
        """创建本地队列作业；相同幂等键重复提交时返回原作业。"""
        existing = await self._repository.get_by_idempotency_key(request.idempotency_key)
        if existing is not None:
            return submit_response(existing, idempotent_replay=True)

        job = await self._repository.create_job(
            JobCreate(
                idempotency_key=request.idempotency_key,
                jms_job_id=request.jms_job_id,
                submit_payload=request.model_dump(),
            )
        )
        if job is None:
            replay = await self._repository.get_by_idempotency_key(request.idempotency_key)
            if replay is not None:
                return submit_response(replay, idempotent_replay=True)
            raise RuntimeError("failed to create or load idempotent job")
        return submit_response(job, idempotent_replay=False)

    async def cancel_job(self, job_id: str) -> CancelResponse | None:
        job = await self._repository.cancel_job(job_id)
        if job is None:
            return None
        return CancelResponse(
            compat_job_id=job.compat_job_id,
            slurm_job_id=job.slurm_job_id,
            state=str(job.state),
            cancel_requested=job.cancel_requested,
        )

    async def get_job(self, job_id: str, query_service=None) -> QueryResponse | None:
        job = await self._find_job(job_id)
        if job is None:
            return None
        if job.slurm_job_id is None or query_service is None:
            return local_query_response(job, stale=False)
        query_result = await query_service.query(job.slurm_job_id)
        return query_response_from_slurm(job, query_result)

    async def get_binding_by_slurm_job_id(self, slurm_job_id: str) -> BindingResponse | None:
        job = await self._repository.get_by_slurm_job_id(slurm_job_id)
        if job is None or job.slurm_job_id is None:
            return None
        return BindingResponse(
            compat_job_id=job.compat_job_id,
            slurm_job_id=job.slurm_job_id,
            bound=True,
        )

    async def _find_job(self, job_id: str) -> Job | None:
        job = await self._repository.get_by_compat_job_id(job_id)
        if job is not None:
            return job
        return await self._repository.get_by_slurm_job_id(job_id)

    async def claim_queued_jobs(self, limit: int) -> list[Job]:
        return await self._repository.claim_queued_jobs(limit)

    async def find_cancel_requested_jobs(self, limit: int) -> list[Job]:
        return await self._repository.find_cancel_requested_jobs(limit)

    async def mark_submit_result_bound(self, compat_job_id: str, slurm_job_id: str) -> None:
        await self._repository.bind_slurm_job(compat_job_id, slurm_job_id)

    async def mark_submit_result_unknown(self, compat_job_id: str, error: str | None) -> None:
        await self._repository.update_state_with_error(
            compat_job_id,
            JobState.SUBMIT_UNKNOWN,
            error,
        )

    async def mark_submit_result_failed(self, compat_job_id: str, error: str | None) -> None:
        await self._repository.update_state_with_error(
            compat_job_id,
            JobState.FAILED_TO_SUBMIT,
            error,
        )

    async def mark_cancelled(self, compat_job_id: str) -> None:
        await self._repository.mark_cancelled(compat_job_id)

    async def mark_cancel_retry_error(self, compat_job_id: str, error: str | None) -> None:
        await self._repository.update_state_with_error(
            compat_job_id,
            JobState.CANCEL_REQUESTED,
            error,
        )

    async def mark_stale_submitting_unknown(self, older_than: datetime) -> int:
        return await self._repository.mark_stale_submitting_unknown(older_than)


def query_response_from_slurm(job: Job, result: QueryResult) -> QueryResponse:
    """把真实 Slurm 查询结果转换成 JMS 可消费的查询响应。"""
    if result.status == QueryStatus.SUCCESS and result.job is not None:
        return QueryResponse(
            compat_job_id=job.compat_job_id,
            slurm_job_id=result.job.slurm_job_id,
            state=result.job.state,
            source="scontrol",
            stale=False,
            last_error=None,
        )
    return local_query_response(job, stale=True, last_error=result.error)


def submit_response(job: Job, *, idempotent_replay: bool) -> SubmitResponse:
    return SubmitResponse(
        compat_job_id=job.compat_job_id,
        slurm_job_id=job.slurm_job_id,
        state=str(job.state),
        accepted=True,
        idempotent_replay=idempotent_replay,
    )


def local_query_response(
    job: Job,
    *,
    stale: bool,
    last_error: str | None = None,
) -> QueryResponse:
    return QueryResponse(
        compat_job_id=job.compat_job_id,
        slurm_job_id=job.slurm_job_id,
        state=str(job.state),
        source="local",
        stale=stale,
        last_error=last_error or job.last_error,
    )
