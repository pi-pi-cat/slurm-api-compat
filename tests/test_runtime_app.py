from pathlib import Path

from fastapi.testclient import TestClient

from slurm_api_compat.api import create_app
from slurm_api_compat.config import Settings, load_settings


def test_load_settings_reads_database_url_from_environment(monkeypatch) -> None:
    monkeypatch.setenv("DATABASE_URL", "sqlite+aiosqlite:///runtime.db")

    settings = load_settings()

    assert settings.database_url == "sqlite+aiosqlite:///runtime.db"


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
