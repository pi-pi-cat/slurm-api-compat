from pathlib import Path


def test_readme_documents_runtime_commands() -> None:
    readme = Path("README.md").read_text()

    assert "slurm-api-compat-migrate" in readme
    assert "uvicorn main:app" in readme
    assert "slurm-api-compat-worker" in readme
    assert "SLURM_COMPAT_DATABASE_URL" in readme
    assert "SLURM_COMPAT_AUTO_CREATE_SCHEMA" in readme
    assert "AUTO_CREATE_SCHEMA" in readme
    assert "Legacy unprefixed" not in readme
    assert "`DATABASE_URL`" not in readme
    assert "`SUBMIT_QPS`" not in readme
    assert "`AUTO_CREATE_SCHEMA`" not in readme
