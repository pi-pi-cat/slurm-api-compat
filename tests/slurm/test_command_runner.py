import pytest

from slurm.command_runner import CommandRunner, CommandTimeout


@pytest.mark.asyncio
async def test_command_runner_passes_argv_without_shell_interpolation() -> None:
    runner = CommandRunner()

    result = await runner.run(
        [
            "python",
            "-c",
            "import sys; print(sys.argv[1])",
            "hello; echo should-not-run",
        ],
        timeout_seconds=2,
    )

    assert result.exit_code == 0
    assert result.stdout.strip() == "hello; echo should-not-run"


@pytest.mark.asyncio
async def test_command_runner_can_pass_stdin() -> None:
    runner = CommandRunner()

    result = await runner.run(
        ["python", "-c", "import sys; print(sys.stdin.read().strip())"],
        timeout_seconds=2,
        stdin="hello from stdin\n",
    )

    assert result.exit_code == 0
    assert result.stdout.strip() == "hello from stdin"


@pytest.mark.asyncio
async def test_command_runner_returns_typed_timeout_result() -> None:
    runner = CommandRunner()

    result = await runner.run(
        ["python", "-c", "import time; time.sleep(10)"],
        timeout_seconds=0.01,
    )

    assert isinstance(result, CommandTimeout)
    assert result.exit_code is None
    assert result.timed_out is True


@pytest.mark.asyncio
async def test_command_runner_returns_failed_result_when_command_is_missing() -> None:
    runner = CommandRunner()

    result = await runner.run(
        ["/definitely/missing/slurm-api-compat-command"],
        timeout_seconds=1,
    )

    assert result.exit_code is None
    assert result.stdout == ""
    assert result.stderr
    assert result.timed_out is False
