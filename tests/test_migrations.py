from pathlib import Path
import tomllib
import warnings

import sqlalchemy as sa

from slurm_api_compat import migrate_main


def test_alembic_configuration_exists() -> None:
    assert Path("alembic.ini").exists()
    assert Path("migrations/env.py").exists()
    assert Path("migrations/versions").is_dir()
    assert "path_separator = os" in Path("alembic.ini").read_text()


def test_initial_jobs_migration_defines_required_table_and_indexes() -> None:
    migration_files = sorted(Path("migrations/versions").glob("*.py"))
    assert len(migration_files) == 1
    migration = migration_files[0].read_text()

    assert "op.create_table(" in migration
    assert "\"jobs\"" in migration
    assert "sa.PrimaryKeyConstraint(\"compat_job_id\")" in migration
    assert "sa.UniqueConstraint(\"idempotency_key\")" in migration
    assert "server_default=sa.false()" in migration
    assert "server_default=\"0\"" in migration
    assert "ix_jobs_slurm_job_id" in migration
    assert "ix_jobs_state_created_at" in migration
    assert "ix_jobs_jms_job_id" in migration


def test_migration_console_script_is_declared() -> None:
    pyproject = tomllib.loads(Path("pyproject.toml").read_text())

    assert pyproject["project"]["scripts"]["slurm-api-compat-migrate"] == (
        "slurm_api_compat.migrate_main:main"
    )


def test_migration_cli_upgrades_database(monkeypatch, tmp_path: Path) -> None:
    database_path = tmp_path / "migrated.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{database_path}")

    with warnings.catch_warnings(record=True) as recorded_warnings:
        warnings.simplefilter("always")
        exit_code = migrate_main.main()

    engine = sa.create_engine(f"sqlite:///{database_path}")
    inspector = sa.inspect(engine)
    assert exit_code == 0
    assert not any("path_separator" in str(warning.message) for warning in recorded_warnings)
    assert "jobs" in inspector.get_table_names()
