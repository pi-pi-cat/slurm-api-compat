from pathlib import Path


def test_core_code_uses_layered_packages() -> None:
    root = Path("src/slurm_api_compat")

    for package in ["api", "domain", "persistence", "runtime", "slurm", "workers"]:
        assert (root / package / "__init__.py").exists()

    for removed_flat_module in [
        "api.py",
        "models.py",
        "repository.py",
        "worker.py",
        "worker_runtime.py",
        "sbatch.py",
        "scancel.py",
        "slurm_query.py",
        "command_runner.py",
        "capabilities.py",
    ]:
        assert not (root / removed_flat_module).exists()
