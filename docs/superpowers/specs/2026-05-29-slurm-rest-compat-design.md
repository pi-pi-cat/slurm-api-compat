# Slurm REST Compatibility Design

## Goal

JMS should keep the same Slurm REST request and response shapes it used before, and only change the base URL to `slurm-api-compat`.

The compatibility layer will expose a focused Slurm REST subset for Slurm `23.02.8` / OpenAPI `v0.0.39`. It will not attempt to implement the full Slurm OpenAPI surface.

## Confirmed Local Slurm Shape

The local Docker Slurm cluster at `/Users/yxf/Downloads/slurm/files/slurm-docker` has `slurmrestd` installed inside the `slurmctld` container. A temporary Unix-socket `slurmrestd` run confirmed these shapes:

- Submit path: `POST /slurm/v0.0.39/job/submit`
- Submit request body: `{ "script": "...", "job": { ... } }`
- Submit response: `meta`, `errors`, `warnings`, `result`, top-level `job_id`, top-level `step_id`, top-level `job_submit_user_msg`
- Query path: `GET /slurm/v0.0.39/job/{job_id}`
- Query response: `meta`, `errors`, `warnings`, `jobs`
- Cancel path: `DELETE /slurm/v0.0.39/job/{job_id}`
- Cancel response: `meta`, `errors`, `warnings`

## Identity Model

`job_id` returned to JMS is a compat-generated virtual integer ID. It is not the real Slurm numeric job ID.

Reason: compat accepts the request into a durable local queue and submits to real Slurm later. Real Slurm does not have a job ID at the time the API returns.

Internally, compat keeps:

- virtual Slurm REST `job_id` for JMS
- existing string `compat_job_id` for internal worker identity
- real `slurm_job_id` after background `sbatch` succeeds

JMS only sees the virtual integer `job_id`.

## Supported Endpoints

### Submit

`POST /slurm/v0.0.39/job/submit`

Request body:

```json
{
  "script": "#!/bin/bash\necho hello\n",
  "job": {
    "name": "demo",
    "partition": "debug",
    "standard_output": "/tmp/job-%j.out",
    "standard_error": "/tmp/job-%j.err"
  }
}
```

Behavior:

- Accept exactly the Slurm-style `script` plus one `job` object.
- Store the original request body as submit payload.
- Convert only the useful Slurm job fields needed by the existing worker into `sbatch` options.
- Generate and return a virtual integer `job_id`.
- Do not call Slurm synchronously from the API request.

Response body:

```json
{
  "meta": {
    "plugin": {
      "type": "openapi/v0.0.39",
      "name": "Slurm OpenAPI v0.0.39",
      "data_parser": "v0.0.39"
    },
    "Slurm": {
      "version": {
        "major": 23,
        "minor": 2,
        "micro": 8
      },
      "release": "23.02.8"
    }
  },
  "errors": [],
  "warnings": [],
  "result": {
    "job_id": 1000001,
    "step_id": "batch",
    "error_code": 0,
    "error": "No error",
    "job_submit_user_msg": ""
  },
  "job_id": 1000001,
  "step_id": "batch",
  "job_submit_user_msg": ""
}
```

### Query One Job

`GET /slurm/v0.0.39/job/{job_id}`

Behavior:

- Resolve `{job_id}` as the compat virtual integer job ID first.
- If not yet bound to real Slurm, return a minimal Slurm-style job object using local state.
- If bound to real Slurm and fallback query succeeds, return the real Slurm state but keep `job_id` as the virtual ID JMS knows.
- If fallback query fails, return a local stale state as a Slurm-style job object and include a warning.

Minimal local job object:

```json
{
  "job_id": 1000001,
  "job_state": "PENDING",
  "name": "demo",
  "partition": "debug",
  "comment": "compat:cjob_...",
  "standard_output": "/tmp/job-%j.out",
  "standard_error": "/tmp/job-%j.err"
}
```

The response keeps the Slurm wrapper:

```json
{
  "meta": {
    "plugin": {
      "type": "openapi/v0.0.39",
      "name": "Slurm OpenAPI v0.0.39",
      "data_parser": "v0.0.39"
    },
    "Slurm": {
      "version": {
        "major": 23,
        "minor": 2,
        "micro": 8
      },
      "release": "23.02.8"
    }
  },
  "errors": [],
  "warnings": [],
  "jobs": [
    {
      "job_id": 1000001,
      "job_state": "PENDING"
    }
  ]
}
```

### Query All Jobs

`GET /slurm/v0.0.39/jobs`

For the first implementation, this can return local compat jobs in Slurm wrapper shape. It should stay minimal and avoid trying to recreate every Slurm job field.

### Cancel

`DELETE /slurm/v0.0.39/job/{job_id}`

Behavior:

- Resolve `{job_id}` as the compat virtual integer job ID.
- Apply the existing idempotent cancel transition.
- If the job has already bound to real Slurm, the existing cancel worker will run `scancel`.
- Return the Slurm-style empty-success wrapper.

Response body:

```json
{
  "meta": {
    "plugin": {
      "type": "openapi/v0.0.39",
      "name": "Slurm OpenAPI v0.0.39",
      "data_parser": "v0.0.39"
    },
    "Slurm": {
      "version": {
        "major": 23,
        "minor": 2,
        "micro": 8
      },
      "release": "23.02.8"
    }
  },
  "errors": [],
  "warnings": []
}
```

## Field Mapping

Submit request fields supported initially:

| Slurm REST field | Existing worker field |
|---|---|
| `script` | `script` |
| `job.name` | `sbatch_options.job_name` |
| `job.partition` | `sbatch_options.partition` |
| `job.account` | `sbatch_options.account` |
| `job.time_limit` | `sbatch_options.time_limit` |
| `job.minimum_nodes` | `sbatch_options.nodes` |
| `job.tasks` | `sbatch_options.ntasks` |
| `job.cpus_per_task` | `sbatch_options.cpus_per_task` |
| `job.tres_per_node` | `sbatch_options.gres` only when it starts with `gres/` |
| `job.standard_output` | `sbatch_options.output` |
| `job.standard_error` | `sbatch_options.error` |

Unknown `job` fields remain in the persisted original payload but are not converted into `sbatch` flags unless explicitly needed.

## Error Shape

Slurm-compatible endpoints should return Slurm-style errors:

```json
{
  "meta": {
    "plugin": {
      "type": "openapi/v0.0.39",
      "name": "Slurm OpenAPI v0.0.39",
      "data_parser": "v0.0.39"
    },
    "Slurm": {
      "version": {
        "major": 23,
        "minor": 2,
        "micro": 8
      },
      "release": "23.02.8"
    }
  },
  "errors": [
    {
      "error_number": 0,
      "error": "job not found",
      "source": "slurm-api-compat",
      "description": "job not found"
    }
  ],
  "warnings": []
}
```

The existing `/jobs` endpoints can keep the current stable compat error shape.

## Non-Goals

- Do not implement the full Slurm OpenAPI.
- Do not expose `compat_job_id`, `slurm_job_id`, `accepted`, `idempotent_replay`, or internal state names in Slurm-compatible responses.
- Do not make API submit wait for real `sbatch`.
- Do not add unused endpoint versions unless JMS actually needs them.
