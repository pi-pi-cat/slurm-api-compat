from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    app_name: str = "slurm-api-compat"


def load_settings() -> Settings:
    return Settings()

