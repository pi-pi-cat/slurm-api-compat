from datetime import timedelta

from app.models.job import utc_now
from app.services.job_service import JobService
from workers import CancelWorker


class Reconciler:
    def __init__(
        self,
        job_service: JobService,
        submit_unknown_after_seconds: int = 300,
        cancel_worker: CancelWorker | None = None,
    ) -> None:
        self._job_service = job_service
        self._submit_unknown_after_seconds = submit_unknown_after_seconds
        self._cancel_worker = cancel_worker

    async def mark_stale_submitting_unknown(self) -> int:
        """把 worker 中断后长时间停在 SUBMITTING 的作业标为 SUBMIT_UNKNOWN。"""
        older_than = utc_now() - timedelta(seconds=self._submit_unknown_after_seconds)
        return await self._job_service.mark_stale_submitting_unknown(older_than)

    async def retry_cancel_requested(self, limit: int) -> int:
        """复用取消 worker 重试仍处于 CANCEL_REQUESTED 的作业。"""
        if self._cancel_worker is None:
            return 0
        return await self._cancel_worker.run_once(limit=limit)
