from dataclasses import dataclass
from enum import StrEnum
import re
from typing import Any, Protocol

from slurm_api_compat.slurm.command_runner import CommandResult


class CommandRunnerProtocol(Protocol):
    async def run(self, argv: list[str], timeout_seconds: float) -> CommandResult:
        ...


class SbatchStatus(StrEnum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    AMBIGUOUS_TIMEOUT = "AMBIGUOUS_TIMEOUT"


@dataclass(frozen=True)
class SbatchResult:
    status: SbatchStatus
    slurm_job_id: str | None = None
    error: str | None = None


class SbatchAdapter:
    _OPTION_NAMES = {
        "job_name": "job-name",
        "partition": "partition",
        "account": "account",
        "time_limit": "time",
        "nodes": "nodes",
        "ntasks": "ntasks",
        "cpus_per_task": "cpus-per-task",
        "gres": "gres",
        "output": "output",
        "error": "error",
    }

    def __init__(
        self,
        runner: CommandRunnerProtocol,
        timeout_seconds: float = 30,
        include_comment: bool = False,
    ) -> None:
        self._runner = runner
        self._timeout_seconds = timeout_seconds
        self._include_comment = include_comment

    async def submit(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, Any],
    ) -> SbatchResult:
        argv = self._build_argv(compat_job_id, script_path, sbatch_options)
        result = await self._runner.run(argv, timeout_seconds=self._timeout_seconds)
        if result.timed_out:
            return SbatchResult(SbatchStatus.AMBIGUOUS_TIMEOUT, error="sbatch timeout")
        if result.exit_code != 0:
            return SbatchResult(SbatchStatus.FAILED, error="sbatch failed")

        slurm_job_id = parse_sbatch_job_id(result.stdout)
        if slurm_job_id is None:
            return SbatchResult(SbatchStatus.FAILED, error="invalid sbatch stdout")
        return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id=slurm_job_id)

    def _build_argv(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, Any],
    ) -> list[str]:
        argv = ["sbatch", "--parsable"]
        if self._include_comment:
            argv.append(f"--comment={compat_job_id}")
        for request_name, cli_name in self._OPTION_NAMES.items():
            if request_name in sbatch_options:
                argv.append(f"--{cli_name}={sbatch_options[request_name]}")
        argv.append(script_path)
        return argv


def parse_sbatch_job_id(stdout: str) -> str | None:
    token = stdout.strip().split(";", 1)[0]
    if re.fullmatch(r"\d+", token):
        return token
    return None
