import asyncio

import pytest

from slurm_api_compat.query_fallback import QueryFallbackService
from slurm_api_compat.slurm_query import QueryResult, QueryStatus, SlurmJobSnapshot


class FakeQueryAdapter:
    def __init__(self, result: QueryResult, delay: float = 0) -> None:
        self.result = result
        self.delay = delay
        self.calls: list[str] = []
        self.active = 0
        self.max_active = 0

    async def query(self, job_id: str) -> QueryResult:
        self.calls.append(job_id)
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        if self.delay:
            await asyncio.sleep(self.delay)
        self.active -= 1
        return self.result


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0

    def monotonic(self) -> float:
        return self.now


def running_result() -> QueryResult:
    return QueryResult(
        QueryStatus.SUCCESS,
        SlurmJobSnapshot(slurm_job_id="12345", state="RUNNING"),
    )


@pytest.mark.asyncio
async def test_singleflight_coalesces_concurrent_queries_for_same_job() -> None:
    scontrol = FakeQueryAdapter(running_result(), delay=0.01)
    service = QueryFallbackService(
        scontrol_adapter=scontrol,
        sacct_adapter=FakeQueryAdapter(QueryResult(QueryStatus.NOT_FOUND)),
        cache_ttl_seconds=0,
    )

    results = await asyncio.gather(*(service.query("12345") for _ in range(100)))

    assert all(result.status == QueryStatus.SUCCESS for result in results)
    assert scontrol.calls == ["12345"]


@pytest.mark.asyncio
async def test_ttl_cache_avoids_repeated_command_execution() -> None:
    clock = FakeClock()
    scontrol = FakeQueryAdapter(running_result())
    service = QueryFallbackService(
        scontrol_adapter=scontrol,
        sacct_adapter=FakeQueryAdapter(QueryResult(QueryStatus.NOT_FOUND)),
        cache_ttl_seconds=10,
        monotonic=clock.monotonic,
    )

    first = await service.query("12345")
    second = await service.query("12345")

    assert first.status == QueryStatus.SUCCESS
    assert second.status == QueryStatus.SUCCESS
    assert scontrol.calls == ["12345"]


@pytest.mark.asyncio
async def test_scontrol_and_sacct_use_separate_limiters() -> None:
    scontrol = FakeQueryAdapter(QueryResult(QueryStatus.NOT_FOUND), delay=0.01)
    sacct = FakeQueryAdapter(running_result(), delay=0.03)
    service = QueryFallbackService(
        scontrol_adapter=scontrol,
        sacct_adapter=sacct,
        max_scontrol_concurrency=1,
        max_sacct_concurrency=2,
        cache_ttl_seconds=0,
    )

    await asyncio.gather(*(service.query(str(job_id)) for job_id in range(4)))

    assert scontrol.max_active == 1
    assert sacct.max_active == 2
