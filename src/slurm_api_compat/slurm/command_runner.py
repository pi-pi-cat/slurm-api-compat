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
            process = await asyncio.create_subprocess_exec(
                *argv,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except OSError as error:
            return CommandResult(
                argv=argv,
                exit_code=None,
                stdout="",
                stderr=str(error),
            )
        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=timeout_seconds,
            )
        except TimeoutError:
            process.kill()
            stdout, stderr = await process.communicate()
            return CommandTimeout(
                argv=argv,
                exit_code=None,
                stdout=stdout.decode(),
                stderr=stderr.decode(),
            )

        return CommandResult(
            argv=argv,
            exit_code=process.returncode,
            stdout=stdout.decode(),
            stderr=stderr.decode(),
        )
