import asyncio
from dataclasses import dataclass


@dataclass(frozen=True)
class CommandResult:
    argv: list[str]
    exit_code: int | None
    stdout: str
    stderr: str
    timed_out: bool = False


@dataclass(frozen=True)
class CommandTimeout(CommandResult):
    timed_out: bool = True


class CommandRunner:
    async def run(self, argv: list[str], timeout_seconds: float) -> CommandResult:
        try:
            process = await _create_process(argv)
        except OSError as error:
            return _failed_to_start(argv, error)
        return await _communicate(argv, process, timeout_seconds)


async def _create_process(argv: list[str]) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


async def _communicate(
    argv: list[str],
    process: asyncio.subprocess.Process,
    timeout_seconds: float,
) -> CommandResult:
    try:
        stdout, stderr = await asyncio.wait_for(
            process.communicate(),
            timeout=timeout_seconds,
        )
    except TimeoutError:
        return await _kill_timed_out(argv, process)
    return _completed(argv, process.returncode, stdout, stderr)


async def _kill_timed_out(
    argv: list[str],
    process: asyncio.subprocess.Process,
) -> CommandTimeout:
    process.kill()
    stdout, stderr = await process.communicate()
    return CommandTimeout(
        argv=argv,
        exit_code=None,
        stdout=stdout.decode(),
        stderr=stderr.decode(),
    )


def _completed(
    argv: list[str],
    exit_code: int | None,
    stdout: bytes,
    stderr: bytes,
) -> CommandResult:
    return CommandResult(
        argv=argv,
        exit_code=exit_code,
        stdout=stdout.decode(),
        stderr=stderr.decode(),
    )


def _failed_to_start(argv: list[str], error: OSError) -> CommandResult:
    return CommandResult(
        argv=argv,
        exit_code=None,
        stdout="",
        stderr=str(error),
    )
