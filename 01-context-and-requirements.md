# Context And Requirements

## Existing System

There is already a Job Management Service (JMS).

Current JMS responsibilities:

- Accept business job requests from upstream clients.
- Call Slurm API for submit/query/cancel.
- Optimize query paths with Redis TTL caching.
- Receive Slurm job lifecycle callbacks from prolog/epilog scripts.
- Expose business-oriented job status to upstream clients.

Current pain points:

- Slurm API becomes slow under very high concurrency.
- Even when concurrency is moderate, very large job counts can make submit and query slow.
- Direct submission means every accepted job quickly becomes visible to Slurm and enters Slurm controller state, such as `squeue`.
- When the number of pending/running/completing jobs is extremely large, Slurm controller and accounting paths become the bottleneck.

## New Service

The new service name is:

```text
slurm-api-compat
```

Its purpose is to replace the Slurm API endpoint currently called by JMS.

JMS should continue calling a compatible API surface. `slurm-api-compat` should translate that API into controlled Slurm command operations:

- `sbatch --parsable` for submit
- `scontrol show job` for active job fallback query
- `sacct` for completed/history fallback query
- `scancel` for cancel

## Key Design Decision

`slurm-api-compat` introduces a virtual job id:

```text
compat_job_id
```

This id is returned before the job necessarily exists in Slurm.

Later, when the submit worker successfully calls `sbatch`, the service binds:

```text
compat_job_id -> slurm_job_id
```

This avoids forcing every accepted job to immediately enter Slurm state.

## Responsibilities

`slurm-api-compat` is responsible for:

- Preserving JMS-facing submit/query/cancel compatibility for the required subset.
- Creating and storing `compat_job_id`.
- Persisting submitted requests before acknowledging them.
- Running a durable submit queue.
- Rate limiting and concurrency limiting all real Slurm operations.
- Binding `compat_job_id` to `slurm_job_id`.
- Handling cancel requests before, during, and after actual Slurm submission.
- Providing query fallback to Slurm only when local/JMS data is insufficient.
- Preventing duplicate Slurm submission on JMS retry.
- Recovering after service crash/restart.

JMS remains responsible for:

- Business job identity and business-facing job status.
- Redis query cache for business reads.
- Receiving prolog/epilog callbacks.
- Business authorization and user-facing semantics.

## Non-Goals

Do not build these in the first version:

- Full Slurm OpenAPI compatibility.
- A complete replacement for JMS query caching.
- A new business job management system.
- A general workflow engine.
- A plugin system.
- Automatic Slurm cluster tuning.
- Complex multi-cluster scheduling unless JMS already depends on it.

## Required Guarantees

The service must guarantee:

- If submit returns success, the request is durably stored.
- Retrying the same submit request does not create duplicate Slurm jobs.
- Jobs can remain in `slurm-api-compat` queue without entering Slurm.
- Canceling a queued job prevents it from being submitted later.
- Canceling a job during submission is race-safe.
- All Slurm command execution is bounded by concurrency and timeout.
- Query fallback cannot create unbounded `scontrol` or `sacct` traffic.
- Worker restart does not lose accepted jobs.

## Success Criteria

The system is successful if:

- Slurm `squeue` job count becomes bounded by configured windows instead of total business backlog.
- Submit API latency is mainly affected by local DB write latency, not Slurm controller latency.
- Slurm submit rate remains near configured `submit_qps`.
- Query fallback calls are close to cache miss job count, not request count.
- Duplicate JMS retries do not duplicate Slurm jobs.
- Crash recovery resumes queued work correctly.
