from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class SubmitRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    idempotency_key: str = Field(min_length=1)
    script: str = Field(min_length=1)
    jms_job_id: str | None = None
    sbatch_options: dict[str, Any] = Field(default_factory=dict)
    user: dict[str, Any] | None = None


class SubmitResponse(BaseModel):
    compat_job_id: str
    slurm_job_id: str | None
    state: str
    accepted: bool
    idempotent_replay: bool


class CancelResponse(BaseModel):
    compat_job_id: str
    slurm_job_id: str | None
    state: str
    cancel_requested: bool


class QueryResponse(BaseModel):
    compat_job_id: str
    slurm_job_id: str | None
    state: str
    source: str
    stale: bool
    last_error: str | None = None


class BindingResponse(BaseModel):
    compat_job_id: str
    slurm_job_id: str
    bound: bool
