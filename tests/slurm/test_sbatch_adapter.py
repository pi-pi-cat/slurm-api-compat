import pytest

from slurm.command_runner import CommandResult, CommandTimeout
from slurm.sbatch import SbatchAdapter, SbatchStatus, build_sbatch_argv


class FakeRunner:
    def __init__(self, result: CommandResult) -> None:
        self.result = result
        self.calls: list[tuple[list[str], float]] = []

    async def run(self, argv: list[str], timeout_seconds: float) -> CommandResult:
        self.calls.append((argv, timeout_seconds))
        return self.result


class SequenceRunner:
    def __init__(self, results: list[CommandResult]) -> None:
        self.results = results
        self.calls: list[tuple[list[str], float, str | None]] = []

    async def run(
        self,
        argv: list[str],
        timeout_seconds: float,
        stdin: str | None = None,
    ) -> CommandResult:
        self.calls.append((argv, timeout_seconds, stdin))
        return self.results.pop(0)


def success(stdout: str) -> CommandResult:
    return CommandResult(argv=["sbatch"], exit_code=0, stdout=stdout, stderr="")


def test_build_sbatch_argv_uses_allowlisted_options() -> None:
    argv = build_sbatch_argv(
        compat_job_id="cjob_abc",
        script_path="/tmp/job.sh",
        sbatch_options={
            "job_name": "example",
            "partition": "gpu",
            "nodes": 2,
            "unknown": "ignored",
        },
        include_comment=True,
    )

    assert argv == [
        "sbatch",
        "--parsable",
        "--comment=compat:cjob_abc",
        "--job-name=example",
        "--partition=gpu",
        "--nodes=2",
        "/tmp/job.sh",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("stdout", ["12345\n", "12345;cluster\n"])
async def test_sbatch_parses_parsable_stdout(stdout: str) -> None:
    runner = FakeRunner(success(stdout))
    adapter = SbatchAdapter(runner=runner, timeout_seconds=5)

    result = await adapter.submit(
        compat_job_id="cjob_1",
        script_path="/tmp/job.sh",
        sbatch_options={},
    )

    assert result.status == SbatchStatus.SUCCESS
    assert result.slurm_job_id == "12345"


@pytest.mark.asyncio
async def test_sbatch_includes_compat_comment_by_default() -> None:
    runner = FakeRunner(success("12345\n"))
    adapter = SbatchAdapter(runner=runner)

    await adapter.submit("cjob_1", "/tmp/job.sh", {})

    argv, _timeout = runner.calls[0]
    assert "--comment=compat:cjob_1" in argv


@pytest.mark.asyncio
async def test_sbatch_retries_unopenable_script_via_stdin(tmp_path) -> None:
    script_path = tmp_path / "job.sh"
    script_path.write_text("#!/bin/sh\necho hi\n")
    runner = SequenceRunner(
        [
            CommandResult(["sbatch"], exit_code=1, stdout="", stderr="Unable to open file"),
            success("12345\n"),
        ]
    )
    adapter = SbatchAdapter(runner=runner, timeout_seconds=5)

    result = await adapter.submit("cjob_1", str(script_path), {})

    assert result.status == SbatchStatus.SUCCESS
    assert result.slurm_job_id == "12345"
    first_call, retry_call = runner.calls
    assert first_call[0][-1] == str(script_path)
    assert retry_call == (["sbatch", "--parsable", "--comment=compat:cjob_1"], 5, script_path.read_text())


@pytest.mark.asyncio
async def test_sbatch_rejects_invalid_stdout() -> None:
    adapter = SbatchAdapter(runner=FakeRunner(success("Submitted batch job 12345\n")))

    result = await adapter.submit("cjob_1", "/tmp/job.sh", {})

    assert result.status == SbatchStatus.FAILED
    assert result.slurm_job_id is None


@pytest.mark.asyncio
async def test_sbatch_non_zero_exit_fails() -> None:
    adapter = SbatchAdapter(
        runner=FakeRunner(CommandResult(["sbatch"], exit_code=1, stdout="", stderr="bad option")),
    )

    result = await adapter.submit("cjob_1", "/tmp/job.sh", {})

    assert result.status == SbatchStatus.FAILED


@pytest.mark.asyncio
async def test_sbatch_timeout_is_ambiguous() -> None:
    adapter = SbatchAdapter(
        runner=FakeRunner(CommandTimeout(["sbatch"], exit_code=None, stdout="", stderr="")),
    )

    result = await adapter.submit("cjob_1", "/tmp/job.sh", {})

    assert result.status == SbatchStatus.AMBIGUOUS_TIMEOUT


@pytest.mark.asyncio
async def test_sbatch_builds_allowlisted_argv_with_comment() -> None:
    runner = FakeRunner(success("12345\n"))
    adapter = SbatchAdapter(runner=runner, include_comment=True, timeout_seconds=7)

    await adapter.submit(
        compat_job_id="cjob_abc",
        script_path="/tmp/job.sh",
        sbatch_options={
            "job_name": "example",
            "partition": "gpu",
            "nodes": 2,
            "unknown": "ignored",
        },
    )

    argv, timeout = runner.calls[0]
    assert argv == [
        "sbatch",
        "--parsable",
        "--comment=compat:cjob_abc",
        "--job-name=example",
        "--partition=gpu",
        "--nodes=2",
        "/tmp/job.sh",
    ]
    assert timeout == 7
