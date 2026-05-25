# Architecture Blueprint

## High-Level Flow

```text
Upstream Clients
  -> JMS
      -> slurm-api-compat API
          -> Durable Job Store
          -> Submit Queue
          -> Rate Limiters
          -> Slurm Command Adapter
              -> sbatch --parsable
              -> scontrol show job
              -> sacct
              -> scancel
          -> Reconciler
      -> Slurm
```

## Process Roles

Deploy at least two logical roles.

### API Role

The API process handles HTTP requests from JMS.

Responsibilities:

- Validate request shape.
- Enforce idempotency for submit.
- Persist job records.
- Return `compat_job_id` quickly.
- Read local state for query/cancel responses.
- Never run unbounded Slurm commands directly from request handlers.

### Worker Role

The worker process performs controlled background work.

Responsibilities:

- Pull `SUBMIT_QUEUED` jobs from durable storage.
- Enforce submit concurrency and QPS limits.
- Enforce max Slurm in-flight window.
- Execute Slurm commands with timeouts.
- Bind `compat_job_id` to `slurm_job_id`.
- Execute `scancel` for cancel requests.
- Run query fallback jobs when needed.
- Reconcile unknown or stale states.

API and worker may share the same codebase, but they should be separate runtime roles so API scaling does not accidentally increase Slurm command concurrency.

## Storage

Use PostgreSQL for durable state.

Redis may be used for:

- Distributed locks.
- Short TTL fallback cache.
- Singleflight query coalescing.
- Global token bucket rate limits.

Redis must not be the only storage for acknowledged submit requests.

## Core Table

Table: `jobs`

Required fields:

```text
compat_job_id text primary key
jms_job_id text null
idempotency_key text not null unique
slurm_job_id text null
state text not null
submit_payload jsonb not null
cancel_requested boolean not null default false
submit_attempts integer not null default 0
last_error text null
created_at timestamptz not null
updated_at timestamptz not null
submitted_at timestamptz null
bound_at timestamptz null
finished_at timestamptz null
```

Recommended indexes:

```text
unique(idempotency_key)
index(slurm_job_id)
index(state, created_at)
index(jms_job_id)
```

## API Compatibility Boundary

Only implement the subset JMS actually uses.

The compatibility layer should preserve:

- Endpoint paths used by JMS, where practical.
- Request fields JMS sends.
- Response fields JMS consumes.
- Error behavior JMS relies on.

The implementation should add compatibility metadata where useful:

```json
{
  "compat_job_id": "cjob_...",
  "slurm_job_id": null,
  "state": "SUBMIT_QUEUED"
}
```

If JMS previously required a Slurm job id immediately, update JMS to accept `compat_job_id` first and consume a later binding event or binding query.

## Slurm Protection Boundaries

Every command class must have independent limits:

- Submit: `sbatch`
- Active query: `scontrol`
- History query: `sacct`
- Cancel: `scancel`

Do not use one global semaphore for everything. A blocked history query path should not prevent cancellation, and heavy cancellation should not accidentally create unbounded submit traffic.

## Recommended Config

Initial config names:

```text
database_url
redis_url
slurm_versions=21.08.8-2,23.02.8
submit_qps
max_submit_concurrency
max_slurm_pending_jobs
max_slurm_active_jobs
max_scontrol_concurrency
max_sacct_concurrency
max_scancel_concurrency
command_timeout_seconds
fallback_cache_ttl_seconds
worker_poll_interval_seconds
submit_unknown_after_seconds
reconcile_batch_size
```

Start with conservative defaults and tune with load tests.

## Observability

Metrics:

- submit requests total
- submit idempotency hits total
- submit queue depth
- submit wait seconds
- sbatch attempts total
- sbatch success/failure/timeout total
- bound jobs total
- cancel requests total
- scancel attempts/success/failure total
- query fallback total by source: local, scontrol, sacct, stale
- scontrol latency
- sacct latency
- command timeout total by command
- `SUBMIT_UNKNOWN` count
- reconciler repaired count

Logs:

- Include `compat_job_id`, `jms_job_id`, `slurm_job_id`, and command type.
- Do not log full user scripts or sensitive environment values.
- Log command stderr summaries, not unbounded output.

Health endpoints:

- Liveness: process is alive.
- Readiness: DB reachable, Redis reachable if configured, worker role can acquire limiter state.
- Slurm command readiness should be optional because Slurm outages should not prevent API from returning known local state.
