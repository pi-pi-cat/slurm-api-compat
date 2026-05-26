import inspect

import pytest

from slurm_api_compat.slurm.command_runner import CommandResult, CommandTimeout
from slurm_api_compat.slurm.query import (
    QueryStatus,
    SacctAdapter,
    ScontrolAdapter,
    parse_sacct_output,
    parse_scontrol_o_output,
)


class FakeRunner:
    def __init__(self, result: CommandResult) -> None:
        self.result = result
        self.calls: list[tuple[list[str], float]] = []

    async def run(self, argv: list[str], timeout_seconds: float) -> CommandResult:
        self.calls.append((argv, timeout_seconds))
        return self.result


def test_parse_scontrol_o_output_reads_needed_fields() -> None:
    parsed = parse_scontrol_o_output(
        "JobId=12345 JobName=example JobState=RUNNING ExitCode=0:0 "
        "SubmitTime=2026-05-25T10:00:00 StartTime=2026-05-25T10:01:00 EndTime=Unknown"
    )

    assert parsed is not None
    assert parsed.slurm_job_id == "12345"
    assert parsed.state == "RUNNING"
    assert parsed.exit_code == "0:0"
    assert parsed.submit_time == "2026-05-25T10:00:00"
    assert parsed.start_time == "2026-05-25T10:01:00"
    assert parsed.end_time is None


def test_parse_sacct_output_picks_top_level_job_row() -> None:
    parsed = parse_sacct_output(
        "12345.batch|COMPLETED|0:0|2026-05-25T10:00:00|2026-05-25T10:01:00|2026-05-25T10:02:00|00:01:00\n"
        "12345|COMPLETED|0:0|2026-05-25T10:00:00|2026-05-25T10:01:00|2026-05-25T10:02:00|00:01:00\n",
        job_id="12345",
    )

    assert parsed is not None
    assert parsed.slurm_job_id == "12345"
    assert parsed.state == "COMPLETED"
    assert parsed.end_time == "2026-05-25T10:02:00"


@pytest.mark.asyncio
async def test_scontrol_adapter_uses_o_fallback_when_json_disabled() -> None:
    runner = FakeRunner(
        CommandResult(
            ["scontrol"],
            exit_code=0,
            stdout="JobId=12345 JobState=RUNNING ExitCode=0:0\n",
            stderr="",
        )
    )
    adapter = ScontrolAdapter(runner=runner, timeout_seconds=9)

    result = await adapter.query("12345")

    assert result.status == QueryStatus.SUCCESS
    assert result.job is not None
    assert result.job.state == "RUNNING"
    assert runner.calls[0] == (["scontrol", "-o", "show", "job", "12345"], 9)


def test_scontrol_adapter_does_not_expose_unimplemented_json_mode() -> None:
    assert "use_json" not in inspect.signature(ScontrolAdapter).parameters


@pytest.mark.asyncio
async def test_sacct_adapter_builds_parsable_command() -> None:
    runner = FakeRunner(
        CommandResult(
            ["sacct"],
            exit_code=0,
            stdout="12345|COMPLETED|0:0|Submit|Start|End|Elapsed\n",
            stderr="",
        )
    )
    adapter = SacctAdapter(runner=runner, timeout_seconds=11)

    result = await adapter.query("12345")

    assert result.status == QueryStatus.SUCCESS
    assert runner.calls[0] == (
        [
            "sacct",
            "-j",
            "12345",
            "-P",
            "-n",
            "--format=JobIDRaw,State,ExitCode,Submit,Start,End,Elapsed",
        ],
        11,
    )


@pytest.mark.asyncio
async def test_query_adapter_timeout_returns_stale_capable_error() -> None:
    adapter = ScontrolAdapter(
        runner=FakeRunner(CommandTimeout(["scontrol"], exit_code=None, stdout="", stderr="")),
    )

    result = await adapter.query("12345")

    assert result.status == QueryStatus.TIMEOUT
    assert result.job is None
