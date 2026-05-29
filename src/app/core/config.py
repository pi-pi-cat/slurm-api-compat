import os
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

APP_PROPERTIES_PATH = Path("config/app.properities")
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
    """合并配置文件和环境变量，生成一次运行所需的配置对象。"""
    return Settings(**(read_app_properties(APP_PROPERTIES_PATH) | read_env_settings()))


def read_app_properties(path: Path) -> dict[str, str]:
    """读取 key=value 配置文件，空值表示继续使用应用默认值。"""
    if not path.exists():
        return {}
    values: dict[str, str] = {}
    for raw_line in path.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        if value.strip():
            values[key.strip()] = value.strip()
    return values


def read_env_settings() -> dict[str, str]:
    """只读取 SLURM_COMPAT_ 前缀变量，避免误吃宿主机同名环境变量。"""
    values: dict[str, str] = {}
    for field_name in Settings.model_fields:
        env_name = f"SLURM_COMPAT_{field_name}".upper()
        if env_name in os.environ:
            values[field_name] = os.environ[env_name]
    return values


def get_settings() -> Settings:
    """返回模块级配置单例，供 ASGI 和 CLI 入口共享同一套加载逻辑。"""
    global _settings
    if _settings is None:
        _settings = load_settings()
    return _settings
