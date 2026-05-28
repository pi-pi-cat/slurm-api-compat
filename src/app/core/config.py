from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

_settings: "Settings | None" = None


class Settings(BaseSettings):
    app_name: str = "slurm-api-compat"
    database_url: str | None = Field(default=None)
    submit_qps: float | None = Field(default=None, gt=0)
    worker_poll_interval_seconds: float = Field(default=1.0, gt=0)
    command_timeout_seconds: float = Field(default=30.0, gt=0)
    script_spool_dir: str | None = Field(default=None)
    auto_create_schema: bool = False

    model_config = SettingsConfigDict(
        env_prefix="SLURM_COMPAT_",
        case_sensitive=False,
        extra="ignore",
    )


def load_settings() -> Settings:
    return Settings()


def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = load_settings()
    return _settings
