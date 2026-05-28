import tomllib
from pathlib import Path


def test_worker_console_script_is_declared() -> None:
    pyproject = tomllib.loads(Path("pyproject.toml").read_text())

    assert (
        pyproject["project"]["scripts"]["slurm-api-compat-worker"]
        == "worker_main:main"
    )


def test_sqlmodel_is_not_a_runtime_dependency() -> None:
    pyproject = tomllib.loads(Path("pyproject.toml").read_text())

    assert not any(
        dependency.startswith("sqlmodel") for dependency in pyproject["project"]["dependencies"]
    )
