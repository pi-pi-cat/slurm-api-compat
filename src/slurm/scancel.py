from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from slurm.command_runner import CommandResult
from slurm.commands import SlurmCommand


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
        """执行 scancel，并把命令结果映射为可重试的取消状态。"""
        result = await self._runner.run(
            [SlurmCommand.SCANCEL.value, slurm_job_id],
            self._timeout_seconds,
        )
        if result.timed_out:
            return ScancelResult(ScancelStatus.TIMEOUT, "scancel timeout")
        if result.exit_code != 0:
            return ScancelResult(ScancelStatus.FAILED, "scancel failed")
        return ScancelResult(ScancelStatus.SUCCESS)
