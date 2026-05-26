from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    app_name: str = "slurm-api-compat"
    database_url: str | None = None
    submit_qps: float | None = None
    worker_poll_interval_seconds: float = 1.0
    command_timeout_seconds: float = 30.0
    script_spool_dir: str | None = None
    auto_create_schema: bool = False


def load_settings() -> Settings:
    return Settings(
        database_url=os.getenv("DATABASE_URL"),
        submit_qps=_optional_float("SUBMIT_QPS"),
        worker_poll_interval_seconds=_float("WORKER_POLL_INTERVAL_SECONDS", 1.0),
        command_timeout_seconds=_float("COMMAND_TIMEOUT_SECONDS", 30.0),
        script_spool_dir=os.getenv("SCRIPT_SPOOL_DIR"),
        auto_create_schema=_bool("AUTO_CREATE_SCHEMA", False),
    )


def _optional_float(name: str) -> float | None:
    value = os.getenv(name)
    if value is None or value == "":
        return None
    return float(value)


def _float(name: str, default: float) -> float:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return float(value)


def _bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None or value == "":
        return default
    return value.lower() in {"1", "true", "yes", "on"}
