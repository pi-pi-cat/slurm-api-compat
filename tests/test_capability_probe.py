import pytest

from slurm_api_compat.slurm.capabilities import SlurmCapabilityProbe
from slurm_api_compat.slurm.command_runner import CommandResult


class FakeRunner:
    def __init__(self, outputs: dict[tuple[str, ...], str]) -> None:
        self.outputs = outputs
        self.calls: list[list[str]] = []

    async def run(self, argv: list[str], timeout_seconds: float) -> CommandResult:
        self.calls.append(argv)
        stdout = self.outputs.get(tuple(argv), "")
        return CommandResult(argv=argv, exit_code=0, stdout=stdout, stderr="")


@pytest.mark.asyncio
async def test_probe_detects_supported_capabilities() -> None:
    probe = SlurmCapabilityProbe(
        runner=FakeRunner(
            {
                ("sbatch", "--help"): "--parsable\n--comment\n",
                ("scontrol", "--help"): "--json\n",
                ("sacct", "--helpformat"): "JobIDRaw State ExitCode Submit Start End Elapsed\n",
                ("scontrol", "--version"): "slurm 23.02.8\n",
            }
        )
    )

    capabilities = await probe.probe()

    assert capabilities.sbatch_parsable is True
    assert capabilities.sbatch_comment is True
    assert capabilities.scontrol_json is True
    assert capabilities.sacct_required_fields is True
    assert capabilities.detected_version == "23.02.8"
    assert capabilities.worker_ready is True


@pytest.mark.asyncio
async def test_probe_records_scontrol_json_without_selecting_query_mode() -> None:
    probe = SlurmCapabilityProbe(
        runner=FakeRunner(
            {
                ("sbatch", "--help"): "--parsable\n",
                ("scontrol", "--help"): "",
                ("sacct", "--helpformat"): "JobIDRaw State ExitCode Submit Start End Elapsed\n",
                ("scontrol", "--version"): "slurm 21.08.8-2\n",
            }
        )
    )

    capabilities = await probe.probe()

    assert capabilities.scontrol_json is False
    assert not hasattr(capabilities, "scontrol_query_mode")
    assert capabilities.detected_version == "21.08.8-2"
    assert capabilities.worker_ready is True


@pytest.mark.asyncio
async def test_missing_sbatch_parsable_fails_worker_readiness() -> None:
    probe = SlurmCapabilityProbe(
        runner=FakeRunner(
            {
                ("sbatch", "--help"): "--comment\n",
                ("scontrol", "--help"): "",
                ("sacct", "--helpformat"): "JobIDRaw State ExitCode Submit Start End Elapsed\n",
                ("scontrol", "--version"): "slurm 20.11\n",
            }
        )
    )

    capabilities = await probe.probe()

    assert capabilities.sbatch_parsable is False
    assert capabilities.worker_ready is False
