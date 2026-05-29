# API Contract

This document defines the compatibility contract between JMS and `slurm-api-compat`.

The exact endpoint paths should match the existing JMS integration when implementation begins. If the existing JMS paths are not known yet, use the shapes below as the internal target contract.

## Submit

Purpose: accept a job from JMS without necessarily submitting it to Slurm immediately.

Request:

```json
{
  "jms_job_id": "job_123",
  "idempotency_key": "stable-submit-key-from-jms",
  "script": "#!/bin/bash\n...",
  "sbatch_options": {
    "job_name": "example",
    "partition": "gpu",
    "account": "acct",
    "time_limit": "01:00:00",
    "nodes": 1,
    "ntasks": 1,
    "cpus_per_task": 4,
    "gres": "gpu:1",
    "output": "/path/out.log",
    "error": "/path/err.log"
  },
  "user": {
    "name": "alice",
    "uid": 1001
  }
}
```

Response when newly accepted:

```json
{
  "compat_job_id": "cjob_01HX...",
  "slurm_job_id": null,
  "state": "SUBMIT_QUEUED",
  "accepted": true,
  "idempotent_replay": false
}
```

Response for same `idempotency_key` replay:

```json
{
  "compat_job_id": "cjob_01HX...",
  "slurm_job_id": "12345",
  "state": "SUBMITTED",
  "accepted": true,
  "idempotent_replay": true
}
```

Rules:

- `idempotency_key` is required.
- `idempotency_key` must be stable across JMS retries for the same intended job.
- The service must persist the job record before returning success.
- A submit response may not include `slurm_job_id` yet.
- The request handler should not wait for Slurm unless compatibility absolutely requires synchronous submit.

## Binding Query

Purpose: let JMS discover whether a virtual job has been submitted to Slurm.

Request:

```text
GET /jobs/{compat_job_id}/binding
```

Response before Slurm submission:

```json
{
  "compat_job_id": "cjob_01HX...",
  "slurm_job_id": null,
  "state": "SUBMIT_QUEUED",
  "bound": false
}
```

Response after Slurm submission:

```json
{
  "compat_job_id": "cjob_01HX...",
  "slurm_job_id": "12345",
  "state": "SUBMITTED",
  "bound": true
}
```

Optional: replace polling with a callback from `slurm-api-compat` to JMS after binding. Polling is simpler for MVP.

For Slurm callback scripts that only know the real Slurm job id, compat also exposes a narrow binding lookup:

```text
GET /bindings/slurm/{slurm_job_id}
```

Response:

```json
{
  "compat_job_id": "cjob_01HX...",
  "slurm_job_id": "12345",
  "bound": true
}
```

This endpoint should only translate identity. Runtime and terminal state still come from JMS callbacks or the normal query path.

## Query

Purpose: return job status for a `compat_job_id` or `slurm_job_id`.

Request:

```text
GET /jobs/{job_id}
```

The id may be:

- `compat_job_id`, preferred
- `slurm_job_id`, for compatibility with existing JMS paths after binding

Response when job has not entered Slurm:

```json
{
  "compat_job_id": "cjob_01HX...",
  "slurm_job_id": null,
  "state": "SUBMIT_QUEUED",
  "source": "local",
  "stale": false
}
```

Response after fallback query:

```json
{
  "compat_job_id": "cjob_01HX...",
  "slurm_job_id": "12345",
  "state": "RUNNING",
  "source": "scontrol",
  "stale": false,
  "exit_code": null,
  "submit_time": "2026-05-25T10:00:00Z",
  "start_time": "2026-05-25T10:01:00Z",
  "end_time": null
}
```

Fallback failure response may return stale local state:

```json
{
  "compat_job_id": "cjob_01HX...",
  "slurm_job_id": "12345",
  "state": "SUBMITTED",
  "source": "local",
  "stale": true,
  "last_error": "scontrol timeout"
}
```

Rules:

- If there is no `slurm_job_id`, do not call Slurm.
- If there is a `slurm_job_id`, try local known state first.
- Use Slurm fallback only when the local/JMS path cannot answer.
- Coalesce concurrent fallback requests for the same job.
- Limit fallback command concurrency.

## Cancel

Purpose: cancel a job by `compat_job_id` or `slurm_job_id`.

Request:

```text
POST /jobs/{job_id}/cancel
```

Response:

```json
{
  "compat_job_id": "cjob_01HX...",
  "slurm_job_id": "12345",
  "state": "CANCEL_REQUESTED",
  "cancel_requested": true
}
```

Rules:

- Cancel is idempotent.
- Canceling `SUBMIT_QUEUED` marks the local record `CANCELLED` and prevents later `sbatch`.
- Canceling `SUBMITTING` sets `cancel_requested=true`; if `sbatch` succeeds later, immediately run `scancel`.
- Canceling `SUBMITTED` runs `scancel <slurm_job_id>`.
- Canceling an already terminal job returns success with current state.

## Error Model

Use stable error codes in response bodies:

```json
{
  "error": {
    "code": "JOB_NOT_FOUND",
    "message": "job not found",
    "retryable": false
  }
}
```

Recommended codes:

```text
JOB_NOT_FOUND
VALIDATION_ERROR
SUBMIT_REJECTED
SLURM_COMMAND_TIMEOUT
SLURM_COMMAND_FAILED
RATE_LIMITED
INTERNAL_ERROR
```

Do not expose raw command stderr directly to clients. Include a short sanitized summary.
