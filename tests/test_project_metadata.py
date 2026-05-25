import tomllib
from pathlib import Path


def test_worker_console_script_is_declared() -> None:
    pyproject = tomllib.loads(Path("pyproject.toml").read_text())

    assert (
        pyproject["project"]["scripts"]["slurm-api-compat-worker"]
        == "slurm_api_compat.worker_main:main"
    )
