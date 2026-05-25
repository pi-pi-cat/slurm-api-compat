import pytest

from slurm_api_compat import worker_main


class FakeRuntime:
    def __init__(self) -> None:
        self.run_once_calls = 0
        self.run_forever_calls = 0

    async def run_once(self) -> int:
        self.run_once_calls += 1
        return 0

    async def run_forever(self) -> None:
        self.run_forever_calls += 1


@pytest.mark.asyncio
async def test_worker_main_run_once(monkeypatch) -> None:
    runtime = FakeRuntime()

    async def fake_create_worker_runtime(settings):
        return runtime

    monkeypatch.setattr(worker_main, "create_worker_runtime", fake_create_worker_runtime)

    exit_code = await worker_main.async_main(["--once"])

    assert exit_code == 0
    assert runtime.run_once_calls == 1
    assert runtime.run_forever_calls == 0


@pytest.mark.asyncio
async def test_worker_main_run_forever(monkeypatch) -> None:
    runtime = FakeRuntime()

    async def fake_create_worker_runtime(settings):
        return runtime

    monkeypatch.setattr(worker_main, "create_worker_runtime", fake_create_worker_runtime)

    exit_code = await worker_main.async_main([])

    assert exit_code == 0
    assert runtime.run_once_calls == 0
    assert runtime.run_forever_calls == 1
