from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from slurm_api_compat.slurm.command_runner import CommandResult


class CommandRunnerProtocol(Protocol):
    async def run(self, argv: list[str], timeout_seconds: float) -> CommandResult:
        ...


class ScancelStatus(StrEnum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    TIMEOUT = "TIMEOUT"


@dataclass(frozen=True)
class ScancelResult:
    status: ScancelStatus
    error: str | None = None


class ScancelAdapter:
    def __init__(self, runner: CommandRunnerProtocol, timeout_seconds: float = 30) -> None:
        self._runner = runner
        self._timeout_seconds = timeout_seconds

    async def cancel(self, slurm_job_id: str) -> ScancelResult:
        result = await self._runner.run(["scancel", slurm_job_id], self._timeout_seconds)
        if result.timed_out:
            return ScancelResult(ScancelStatus.TIMEOUT, "scancel timeout")
        if result.exit_code != 0:
            return ScancelResult(ScancelStatus.FAILED, "scancel failed")
        return ScancelResult(ScancelStatus.SUCCESS)
