from pathlib import Path

from app.repositories.job_repo import JobRepository
from slurm.sbatch import SbatchResult, SbatchStatus
from slurm.scancel import ScancelResult, ScancelStatus


class FakeSbatchAdapter:
    def __init__(
        self,
        result: SbatchResult | None = None,
    ) -> None:
        self.result = result or SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345")
        self.calls: list[tuple[str, str, dict[str, object]]] = []

    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        self.calls.append((compat_job_id, script_path, sbatch_options))
        return self.result


class RaisingSbatchAdapter:
    def __init__(self) -> None:
        self.paths_seen: list[str] = []

    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        self.paths_seen.append(script_path)
        raise RuntimeError("sbatch adapter exploded")


class CountingSbatchAdapter:
    def __init__(self) -> None:
        self.calls = 0

    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        self.calls += 1
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id=str(10000 + self.calls))


class ScriptReadingSbatchAdapter:
    def __init__(self) -> None:
        self.script_contents: list[str] = []
        self.paths_seen: list[str] = []

    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        self.paths_seen.append(script_path)
        self.script_contents.append(Path(script_path).read_text())
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345")


class CancelDuringSubmitAdapter:
    def __init__(self, repository: JobRepository) -> None:
        self.repository = repository

    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, object],
    ) -> SbatchResult:
        await self.repository.cancel_job(compat_job_id)
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id="12345")


class FakeScancelAdapter:
    def __init__(
        self,
        result: ScancelResult | None = None,
    ) -> None:
        self.result = result or ScancelResult(ScancelStatus.SUCCESS)
        self.calls: list[str] = []

    async def cancel(self, slurm_job_id: str) -> ScancelResult:
        self.calls.append(slurm_job_id)
        return self.result


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
