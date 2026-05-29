from pathlib import Path

from fastapi.testclient import TestClient

from app.main import create_app
import app.core.config as config
from app.core.config import Settings, get_settings, load_settings


def test_load_settings_ignores_legacy_database_url(monkeypatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "sqlite+aiosqlite:///runtime.db")

    settings = load_settings()

    assert settings.database_url is None


def test_load_settings_prefers_prefixed_database_url(monkeypatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "sqlite+aiosqlite:///legacy.db")
    monkeypatch.setenv("SLURM_COMPAT_DATABASE_URL", "sqlite+aiosqlite:///prefixed.db")

    settings = load_settings()

    assert settings.database_url == "sqlite+aiosqlite:///prefixed.db"


def test_load_settings_reads_prefixed_runtime_values(monkeypatch) -> None:
    monkeypatch.setenv("SLURM_COMPAT_SUBMIT_QPS", "3.5")
    monkeypatch.setenv("SLURM_COMPAT_AUTO_CREATE_SCHEMA", "true")

    settings = load_settings()

    assert settings.submit_qps == 3.5
    assert settings.auto_create_schema is True


def test_load_settings_reads_app_properties(monkeypatch, tmp_path: Path) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "app.properities").write_text(
        "\n".join(
            [
                "database_url=sqlite+aiosqlite:///from-file.db",
                "submit_qps=4.5",
                "auto_create_schema=true",
                "script_spool_dir=/tmp/slurm-spool",
            ]
        )
    )
    monkeypatch.chdir(tmp_path)

    settings = load_settings()

    assert settings.database_url == "sqlite+aiosqlite:///from-file.db"
    assert settings.submit_qps == 4.5
    assert settings.auto_create_schema is True
    assert settings.script_spool_dir == "/tmp/slurm-spool"


def test_load_settings_uses_defaults_when_app_properties_omits_values(
    monkeypatch,
    tmp_path: Path,
) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "app.properities").write_text("database_url=\n")
    monkeypatch.chdir(tmp_path)

    settings = load_settings()

    assert settings.database_url is None
    assert settings.worker_poll_interval_seconds == 1.0
    assert settings.command_timeout_seconds == 30.0
    assert settings.auto_create_schema is False


def test_get_settings_reuses_loaded_settings(monkeypatch) -> None:
    config._settings = None
    monkeypatch.setenv("SLURM_COMPAT_DATABASE_URL", "sqlite+aiosqlite:///cached.db")

    first = get_settings()
    second = get_settings()

    assert first is second
    assert second.database_url == "sqlite+aiosqlite:///cached.db"
    config._settings = None


def test_runtime_app_initializes_repository_from_settings(tmp_path: Path) -> None:
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'runtime.db'}"
    app = create_app(settings=Settings(database_url=database_url, auto_create_schema=True))

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.post(
            "/jobs",
            json={
                "idempotency_key": "runtime-idem",
                "script": "#!/bin/bash\necho hi\n",
            },
        )

    assert response.status_code == 200
    assert response.json()["state"] == "SUBMIT_QUEUED"


def test_runtime_app_does_not_auto_create_schema_by_default(tmp_path: Path) -> None:
    database_url = f"sqlite+aiosqlite:///{tmp_path / 'runtime.db'}"
    app = create_app(settings=Settings(database_url=database_url))

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.post(
            "/jobs",
            json={
                "idempotency_key": "runtime-idem",
                "script": "#!/bin/bash\necho hi\n",
            },
        )

    assert response.status_code == 500


def test_submit_without_database_configuration_returns_stable_error() -> None:
    with TestClient(create_app(settings=Settings(database_url=None))) as client:
        response = client.post(
            "/jobs",
            json={
                "idempotency_key": "runtime-idem",
                "script": "#!/bin/bash\necho hi\n",
            },
        )

    assert response.status_code == 503
    assert response.json()["error"]["code"] == "SERVICE_NOT_CONFIGURED"
