from datetime import timedelta

from slurm_api_compat.persistence.models import utc_now
from slurm_api_compat.persistence.repository import JobRepository
from slurm_api_compat.workers import CancelWorker


class Reconciler:
    def __init__(
        self,
        repository: JobRepository,
        submit_unknown_after_seconds: int = 300,
        cancel_worker: CancelWorker | None = None,
    ) -> None:
        self._repository = repository
        self._submit_unknown_after_seconds = submit_unknown_after_seconds
        self._cancel_worker = cancel_worker

    async def mark_stale_submitting_unknown(self) -> int:
        older_than = utc_now() - timedelta(seconds=self._submit_unknown_after_seconds)
        return await self._repository.mark_stale_submitting_unknown(older_than)

    async def retry_cancel_requested(self, limit: int) -> int:
        if self._cancel_worker is None:
            return 0
        return await self._cancel_worker.run_once(limit=limit)
