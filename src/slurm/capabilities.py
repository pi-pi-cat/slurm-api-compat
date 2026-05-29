from dataclasses import dataclass
import re
from typing import Protocol

from slurm.command_runner import CommandResult
from slurm.commands import SlurmCommand


class CommandRunnerProtocol(Protocol):
    async def run(self, argv: list[str], timeout_seconds: float) -> CommandResult:
        ...


@dataclass(frozen=True)
class SlurmCapabilities:
    sbatch_parsable: bool
    sbatch_comment: bool
    scontrol_json: bool
    sacct_required_fields: bool
    detected_version: str | None

    @property
    def worker_ready(self) -> bool:
        return self.sbatch_parsable and self.sacct_required_fields


class SlurmCapabilityProbe:
    _SACCT_FIELDS = {"JobIDRaw", "State", "ExitCode", "Submit", "Start", "End", "Elapsed"}

    def __init__(self, runner: CommandRunnerProtocol, timeout_seconds: float = 5) -> None:
        self._runner = runner
        self._timeout_seconds = timeout_seconds

    async def probe(self) -> SlurmCapabilities:
        """探测当前 PATH 上 Slurm CLI 的关键能力，供启动前检查使用。"""
        sbatch_help = await self._stdout([SlurmCommand.SBATCH.value, "--help"])
        scontrol_help = await self._stdout([SlurmCommand.SCONTROL.value, "--help"])
        sacct_helpformat = await self._stdout([SlurmCommand.SACCT.value, "--helpformat"])
        version_output = await self._stdout([SlurmCommand.SCONTROL.value, "--version"])

        return SlurmCapabilities(
            sbatch_parsable="--parsable" in sbatch_help,
            sbatch_comment="--comment" in sbatch_help,
            scontrol_json="--json" in scontrol_help,
            sacct_required_fields=self._SACCT_FIELDS.issubset(set(sacct_helpformat.split())),
            detected_version=parse_slurm_version(version_output),
        )

    async def _stdout(self, argv: list[str]) -> str:
        result = await self._runner.run(argv, self._timeout_seconds)
        if result.exit_code != 0 or result.timed_out:
            return ""
        return result.stdout


def parse_slurm_version(output: str) -> str | None:
    """从 scontrol --version 输出中提取 Slurm 版本号。"""
    match = re.search(r"slurm\s+([^\s]+)", output)
    if match is None:
        return None
    return match.group(1)
