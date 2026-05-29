from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from slurm.command_runner import CommandResult
from slurm.commands import SlurmCommand


class CommandRunnerProtocol(Protocol):
    async def run(self, argv: list[str], timeout_seconds: float) -> CommandResult:
        ...


class QueryStatus(StrEnum):
    SUCCESS = "SUCCESS"
    NOT_FOUND = "NOT_FOUND"
    FAILED = "FAILED"
    TIMEOUT = "TIMEOUT"


@dataclass(frozen=True)
class SlurmJobSnapshot:
    slurm_job_id: str
    state: str
    exit_code: str | None = None
    submit_time: str | None = None
    start_time: str | None = None
    end_time: str | None = None


@dataclass(frozen=True)
class QueryResult:
    status: QueryStatus
    job: SlurmJobSnapshot | None = None
    error: str | None = None


class ScontrolAdapter:
    def __init__(
        self,
        runner: CommandRunnerProtocol,
        timeout_seconds: float = 30,
    ) -> None:
        self._runner = runner
        self._timeout_seconds = timeout_seconds

    async def query(self, job_id: str) -> QueryResult:
        """用 scontrol 查询 Slurm 当前视图，适合正在排队或运行的作业。"""
        argv = [SlurmCommand.SCONTROL.value, "-o", "show", "job", job_id]
        result = await self._runner.run(argv, self._timeout_seconds)
        if result.timed_out:
            return QueryResult(QueryStatus.TIMEOUT, error="scontrol timeout")
        if result.exit_code != 0:
            return QueryResult(QueryStatus.FAILED, error="scontrol failed")
        snapshot = parse_scontrol_o_output(result.stdout)
        if snapshot is None:
            return QueryResult(QueryStatus.NOT_FOUND)
        return QueryResult(QueryStatus.SUCCESS, snapshot)


class SacctAdapter:
    def __init__(self, runner: CommandRunnerProtocol, timeout_seconds: float = 30) -> None:
        self._runner = runner
        self._timeout_seconds = timeout_seconds

    # 用 sacct 查询记账历史，作为 scontrol 找不到作业后的补充来源。
    async def query(self, job_id: str) -> QueryResult:
        result = await self._runner.run(
            [
                SlurmCommand.SACCT.value,
                "-j",
                job_id,
                "-P",
                "-n",
                "--format=JobIDRaw,State,ExitCode,Submit,Start,End,Elapsed",
            ],
            self._timeout_seconds,
        )
        if result.timed_out:
            return QueryResult(QueryStatus.TIMEOUT, error="sacct timeout")
        if result.exit_code != 0:
            return QueryResult(QueryStatus.FAILED, error="sacct failed")
        snapshot = parse_sacct_output(result.stdout, job_id=job_id)
        if snapshot is None:
            return QueryResult(QueryStatus.NOT_FOUND)
        return QueryResult(QueryStatus.SUCCESS, snapshot)


def parse_scontrol_o_output(output: str) -> SlurmJobSnapshot | None:
    """解析 scontrol -o show job 的 key=value 文本输出。"""
    fields: dict[str, str] = {}
    for token in output.strip().split():
        key, separator, value = token.partition("=")
        if separator:
            fields[key] = value
    slurm_job_id = fields.get("JobId")
    state = fields.get("JobState")
    if not slurm_job_id or not state:
        return None
    return SlurmJobSnapshot(
        slurm_job_id=slurm_job_id,
        state=state,
        exit_code=_none_if_unknown(fields.get("ExitCode")),
        submit_time=_none_if_unknown(fields.get("SubmitTime")),
        start_time=_none_if_unknown(fields.get("StartTime")),
        end_time=_none_if_unknown(fields.get("EndTime")),
    )


def parse_sacct_output(output: str, job_id: str) -> SlurmJobSnapshot | None:
    """解析 sacct -P 输出，只返回顶层 job_id 对应的作业行。"""
    for line in output.splitlines():
        parts = line.split("|")
        if len(parts) < 7:
            continue
        job_id_raw, state, exit_code, submit_time, start_time, end_time, _elapsed = parts[:7]
        if job_id_raw != job_id:
            continue
        return SlurmJobSnapshot(
            slurm_job_id=job_id_raw,
            state=state,
            exit_code=_none_if_unknown(exit_code),
            submit_time=_none_if_unknown(submit_time),
            start_time=_none_if_unknown(start_time),
            end_time=_none_if_unknown(end_time),
        )
    return None


def _none_if_unknown(value: str | None) -> str | None:
    if value in {None, "", "Unknown", "None"}:
        return None
    return value
