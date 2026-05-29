import asyncio
import time
from collections.abc import Callable
from typing import Protocol

from slurm.query import QueryResult, QueryStatus


class QueryAdapterProtocol(Protocol):
    async def query(self, job_id: str) -> QueryResult:
        ...


class QueryFallbackService:
    def __init__(
        self,
        scontrol_adapter: QueryAdapterProtocol,
        sacct_adapter: QueryAdapterProtocol,
        max_scontrol_concurrency: int = 4,
        max_sacct_concurrency: int = 4,
        cache_ttl_seconds: float = 5,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._scontrol_adapter = scontrol_adapter
        self._sacct_adapter = sacct_adapter
        self._scontrol_limiter = asyncio.Semaphore(max_scontrol_concurrency)
        self._sacct_limiter = asyncio.Semaphore(max_sacct_concurrency)
        self._cache_ttl_seconds = cache_ttl_seconds
        self._monotonic = monotonic
        self._cache: dict[str, tuple[float, QueryResult]] = {}
        self._inflight: dict[str, asyncio.Task[QueryResult]] = {}
        self._lock = asyncio.Lock()

    async def query(self, job_id: str) -> QueryResult:
        """先复用缓存或并发中的同 job 查询，再按 scontrol -> sacct 顺序查询。"""
        cached = self._get_cached(job_id)
        if cached is not None:
            return cached

        task = await self._get_or_start_query(job_id)
        try:
            result = await task
        finally:
            await self._forget_inflight(job_id, task)

        self._cache_success(job_id, result)
        return result

    async def _get_or_start_query(self, job_id: str) -> asyncio.Future[QueryResult]:
        """保证同一个 Slurm job ID 的并发查询只启动一个真实命令。"""
        async with self._lock:
            cached = self._get_cached(job_id)
            if cached is not None:
                future: asyncio.Future[QueryResult] = asyncio.get_running_loop().create_future()
                future.set_result(cached)
                return future
            task = self._inflight.get(job_id)
            if task is None:
                task = asyncio.create_task(self._query_uncached(job_id))
                self._inflight[job_id] = task
            return task

    async def _forget_inflight(self, job_id: str, task: asyncio.Future[QueryResult]) -> None:
        async with self._lock:
            if self._inflight.get(job_id) is task:
                self._inflight.pop(job_id, None)

    def _cache_success(self, job_id: str, result: QueryResult) -> None:
        if result.status == QueryStatus.SUCCESS and self._cache_ttl_seconds > 0:
            self._cache[job_id] = (self._monotonic() + self._cache_ttl_seconds, result)

    async def _query_uncached(self, job_id: str) -> QueryResult:
        """未命中缓存时先查实时队列，找不到再查历史记账。"""
        async with self._scontrol_limiter:
            result = await self._scontrol_adapter.query(job_id)
        if result.status != QueryStatus.NOT_FOUND:
            return result
        async with self._sacct_limiter:
            return await self._sacct_adapter.query(job_id)

    def _get_cached(self, job_id: str) -> QueryResult | None:
        cached = self._cache.get(job_id)
        if cached is None:
            return None
        expires_at, result = cached
        if expires_at <= self._monotonic():
            self._cache.pop(job_id, None)
            return None
        return result
