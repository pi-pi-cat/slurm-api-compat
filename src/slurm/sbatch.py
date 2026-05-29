from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
import re
from typing import Any, Protocol

from slurm.command_runner import CommandResult
from slurm.commands import SlurmCommand


class CommandRunnerProtocol(Protocol):
    async def run(
        self,
        argv: list[str],
        timeout_seconds: float,
        stdin: str | None = None,
    ) -> CommandResult:
        ...


class SbatchStatus(StrEnum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    AMBIGUOUS_TIMEOUT = "AMBIGUOUS_TIMEOUT"


SBATCH_OPTION_NAMES = {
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
COMPAT_COMMENT_PREFIX = "compat:"


@dataclass(frozen=True)
class SbatchResult:
    status: SbatchStatus
    slurm_job_id: str | None = None
    error: str | None = None


class SbatchAdapter:
    def __init__(
        self,
        runner: CommandRunnerProtocol,
        timeout_seconds: float = 30,
        include_comment: bool = True,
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
        """执行 sbatch；若 Slurm 容器看不到脚本路径，则用 stdin 重试一次。"""
        argv = self._build_argv(compat_job_id, script_path, sbatch_options)
        result = await self._runner.run(argv, timeout_seconds=self._timeout_seconds)
        if _should_retry_with_stdin(result):
            result = await self._runner.run(
                argv[:-1],
                timeout_seconds=self._timeout_seconds,
                stdin=Path(script_path).read_text(),
            )
        return sbatch_result_from_command(result)

    def _build_argv(
        self,
        compat_job_id: str,
        script_path: str,
        sbatch_options: dict[str, Any],
    ) -> list[str]:
        return build_sbatch_argv(
            compat_job_id=compat_job_id,
            script_path=script_path,
            sbatch_options=sbatch_options,
            include_comment=self._include_comment,
        )


def build_sbatch_argv(
    compat_job_id: str,
    script_path: str,
    sbatch_options: dict[str, Any],
    *,
    include_comment: bool,
) -> list[str]:
    """只把 allowlist 中的提交参数转换为 sbatch argv，并写入 compat comment。"""
    argv = [SlurmCommand.SBATCH.value, "--parsable"]
    if include_comment:
        argv.append(f"--comment={COMPAT_COMMENT_PREFIX}{compat_job_id}")
    for request_name, cli_name in SBATCH_OPTION_NAMES.items():
        if request_name in sbatch_options:
            argv.append(f"--{cli_name}={sbatch_options[request_name]}")
    argv.append(script_path)
    return argv


def parse_sbatch_job_id(stdout: str) -> str | None:
    """解析 sbatch --parsable 输出中的数字 Slurm job ID。"""
    token = stdout.strip().split(";", 1)[0]
    if re.fullmatch(r"\d+", token):
        return token
    return None


def sbatch_result_from_command(result: CommandResult) -> SbatchResult:
    """把底层命令结果归类为成功、确定失败或提交结果不确定。"""
    if result.timed_out:
        return SbatchResult(SbatchStatus.AMBIGUOUS_TIMEOUT, error="sbatch timeout")
    if result.exit_code != 0:
        return SbatchResult(SbatchStatus.FAILED, error="sbatch failed")
    slurm_job_id = parse_sbatch_job_id(result.stdout)
    if slurm_job_id is None:
        return SbatchResult(SbatchStatus.FAILED, error="invalid sbatch stdout")
    return SbatchResult(SbatchStatus.SUCCESS, slurm_job_id=slurm_job_id)


def _should_retry_with_stdin(result: CommandResult) -> bool:
    return result.exit_code != 0 and "Unable to open file" in result.stderr
