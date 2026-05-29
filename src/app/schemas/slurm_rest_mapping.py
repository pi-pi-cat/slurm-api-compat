from typing import Any

from app.schemas.slurm_rest import SlurmSubmitRequest


def to_submit_payload(
    request: SlurmSubmitRequest,
    *,
    idempotency_key: str,
) -> dict[str, Any]:
    """Persist both the original Slurm REST body and the worker-friendly sbatch view."""
    return {
        "idempotency_key": idempotency_key,
        "script": request.script,
        "sbatch_options": sbatch_options_from_job(request.job),
        "slurm_rest": {
            "script": request.script,
            "job": request.job,
        },
    }


def sbatch_options_from_job(job: dict[str, Any]) -> dict[str, Any]:
    """Convert only the Slurm fields the current sbatch adapter actually supports."""
    options = _copy_known_sbatch_options(job)
    gres = _gres_from_tres_per_node(job.get("tres_per_node"))
    if gres is not None:
        options["gres"] = gres
    return options


def _copy_known_sbatch_options(job: dict[str, Any]) -> dict[str, Any]:
    mapping = {
        "name": "job_name",
        "partition": "partition",
        "account": "account",
        "time_limit": "time_limit",
        "minimum_nodes": "nodes",
        "tasks": "ntasks",
        "cpus_per_task": "cpus_per_task",
        "standard_output": "output",
        "standard_error": "error",
    }
    return {
        option_name: job[field_name]
        for field_name, option_name in mapping.items()
        if field_name in job
    }


def _gres_from_tres_per_node(value: Any) -> str | None:
    if not isinstance(value, str) or not value.startswith("gres/"):
        return None
    return value.removeprefix("gres/")
