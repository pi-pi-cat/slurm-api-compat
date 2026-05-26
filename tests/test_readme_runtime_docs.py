from pathlib import Path


def test_readme_documents_runtime_commands() -> None:
    readme = Path("README.md").read_text()

    assert "slurm-api-compat-migrate" in readme
    assert "uvicorn slurm_api_compat.main:app" in readme
    assert "slurm-api-compat-worker" in readme
    assert "AUTO_CREATE_SCHEMA" in readme
