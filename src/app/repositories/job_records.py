from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class JobCreate:
    idempotency_key: str
    submit_payload: dict[str, Any]
    jms_job_id: str | None = None
    slurm_rest_job_id: int | None = None
