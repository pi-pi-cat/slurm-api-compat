from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.job import Job
from domain.states import JobState

SLURM_REST_VERSION = "v0.0.39"
SLURM_RELEASE = "23.02.8"


class SlurmSubmitRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    script: str = Field(min_length=1)
    job: dict[str, Any] = Field(default_factory=dict)


def submit_accepted_response(job_id: int) -> dict[str, Any]:
    """Match Slurm 23.02.8 v0.0.39 submit response shape for JMS compatibility."""
    return {
        "meta": slurm_meta(),
        "errors": [],
        "warnings": [],
        "result": {
            "job_id": job_id,
            "step_id": "batch",
            "error_code": 0,
            "error": "No error",
            "job_submit_user_msg": "",
        },
        "job_id": job_id,
        "step_id": "batch",
        "job_submit_user_msg": "",
    }


def job_query_response(job: Job) -> dict[str, Any]:
    return {
        "meta": slurm_meta(),
        "errors": [],
        "warnings": [],
        "jobs": [local_job_info(job)],
    }


def empty_success_response() -> dict[str, Any]:
    return {
        "meta": slurm_meta(),
        "errors": [],
        "warnings": [],
    }


def slurm_error_response(message: str) -> dict[str, Any]:
    return {
        "meta": slurm_meta(),
        "errors": [
            {
                "error_number": 0,
                "error": message,
                "source": "slurm-api-compat",
                "description": message,
            }
        ],
        "warnings": [],
    }


def slurm_meta() -> dict[str, Any]:
    return {
        "plugin": {
            "type": f"openapi/{SLURM_REST_VERSION}",
            "name": f"Slurm OpenAPI {SLURM_REST_VERSION}",
            "data_parser": SLURM_REST_VERSION,
        },
        "Slurm": {
            "version": {
                "major": 23,
                "minor": 2,
                "micro": 8,
            },
            "release": SLURM_RELEASE,
        },
    }


def local_job_info(job: Job) -> dict[str, Any]:
    """Expose only Slurm-style fields; internal compat identifiers stay hidden."""
    rest_job = _rest_job_payload(job)
    return {
        "job_id": job.slurm_rest_job_id,
        "job_state": _slurm_job_state(job.state),
        "name": rest_job.get("name", ""),
        "partition": rest_job.get("partition", ""),
        "comment": f"compat:{job.compat_job_id}",
        "standard_output": rest_job.get("standard_output", ""),
        "standard_error": rest_job.get("standard_error", ""),
    }


def _rest_job_payload(job: Job) -> dict[str, Any]:
    payload = job.submit_payload.get("slurm_rest", {})
    rest_job = payload.get("job", {})
    return rest_job if isinstance(rest_job, dict) else {}


def _slurm_job_state(state: JobState) -> str:
    """Collapse compat queue states into the smaller Slurm state vocabulary."""
    match state:
        case JobState.SUBMIT_QUEUED | JobState.SUBMITTING | JobState.SUBMIT_UNKNOWN:
            return "PENDING"
        case JobState.SUBMITTED | JobState.CANCEL_REQUESTED:
            return "RUNNING"
        case JobState.CANCELLED:
            return "CANCELLED"
        case JobState.FAILED_TO_SUBMIT | JobState.FAILED:
            return "FAILED"
        case JobState.COMPLETED:
            return "COMPLETED"
