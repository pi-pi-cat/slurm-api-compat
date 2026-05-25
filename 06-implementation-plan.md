# slurm-api-compat Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Python FastAPI service that replaces JMS direct Slurm API calls with a durable, rate-limited, command-backed compatibility service.

**Architecture:** The API role persists compatible submit/query/cancel requests and returns quickly. The worker role processes durable DB-backed queues and executes `sbatch`, `scontrol`, `sacct`, and `scancel` under strict limits. JMS remains the business job manager and query cache owner.

**Tech Stack:** Python 3.11+, FastAPI, PostgreSQL, async SQLAlchemy or asyncpg, optional Redis, asyncio subprocess, pytest, pytest-asyncio.

---

## Task 1: Project Skeleton

Create a minimal FastAPI project with separate API and worker entrypoints.

Suggested files:

```text
pyproject.toml
src/slurm_api_compat/__init__.py
src/slurm_api_compat/config.py
src/slurm_api_compat/api.py
src/slurm_api_compat/worker.py
src/slurm_api_compat/main.py
tests/test_health.py
```

Acceptance:

- `GET /healthz` returns 200.
- Tests run with `pytest`.

## Task 2: Database Model

Implement the `jobs` table and repository methods.

Required repository operations:

- create job idempotently by `idempotency_key`
- get by `compat_job_id`
- get by `slurm_job_id`
- claim queued jobs atomically
- update state
- bind `slurm_job_id`
- mark cancel requested

Acceptance:

- Duplicate `idempotency_key` returns existing row.
- Claiming queued jobs cannot return the same row twice in concurrent workers.

## Task 3: Submit API

Implement submit endpoint for the JMS-used request shape.

Behavior:

- Validate request.
- Require `idempotency_key`.
- Insert job as `SUBMIT_QUEUED`.
- Return `compat_job_id`.
- Do not call Slurm in request handler.

Acceptance:

- Submit returns before any command adapter is called.
- Replaying same `idempotency_key` returns same `compat_job_id`.

## Task 4: Slurm Command Runner

Implement a safe async command runner.

Rules:

- Use `asyncio.create_subprocess_exec`.
- Do not use `shell=True`.
- Support timeout.
- Capture stdout/stderr.
- Return structured result.

Acceptance:

- Tests prove argv is passed without shell interpolation.
- Timeout raises a typed timeout result.

## Task 5: sbatch Adapter

Implement submit command adapter.

Behavior:

- Build allowlisted `sbatch` argv.
- Always include `--parsable`.
- Include `--comment=<compat_job_id>` only if enabled by config.
- Parse stdout as `slurm_job_id`.

Acceptance:

- `12345` parses to `12345`.
- `12345;cluster` parses to `12345`.
- invalid stdout fails.
- non-zero exit fails.
- timeout maps to ambiguous submit result.

## Task 6: Submit Worker

Implement worker loop that:

- claims `SUBMIT_QUEUED` rows
- marks `SUBMITTING`
- obeys submit concurrency and QPS limits
- calls sbatch adapter
- binds `slurm_job_id` and marks `SUBMITTED`
- marks definite failures as `FAILED_TO_SUBMIT`
- marks ambiguous timeouts as `SUBMIT_UNKNOWN`

Acceptance:

- Queue drains at configured max rate.
- Worker crash simulation leaves rows recoverable.
- `SUBMIT_UNKNOWN` is never automatically retried as a new submit.

## Task 7: Cancel API And Worker

Implement cancel behavior.

Behavior:

- `SUBMIT_QUEUED`: mark `CANCELLED`.
- `SUBMITTING`: set `cancel_requested=true`.
- `SUBMITTED`: set `CANCEL_REQUESTED`.
- Terminal states: return idempotent success.
- Worker executes `scancel` for `CANCEL_REQUESTED` rows with `slurm_job_id`.

Acceptance:

- Queued cancel prevents `sbatch`.
- Submit/cancel race causes immediate `scancel` after successful `sbatch`.
- Repeated cancel returns success.

## Task 8: Query API

Implement query by `compat_job_id` and `slurm_job_id`.

Behavior:

- Return local state if no `slurm_job_id`.
- Return local mapping/state if enough for JMS.
- If fallback is requested or needed, use controlled query fallback.

Acceptance:

- Query for queued job does not call Slurm.
- Query by `slurm_job_id` resolves to local row after binding.

## Task 9: scontrol And sacct Adapters

Implement active and history query adapters.

Behavior:

- Prefer `scontrol show job --json` if capability probe enables it.
- Fallback to `scontrol -o show job`.
- Use `sacct -j <job_id> -P -n --format=JobIDRaw,State,ExitCode,Submit,Start,End,Elapsed`.
- Parse only fields JMS needs.

Acceptance:

- `scontrol -o` key-value output parses correctly.
- `sacct -P` output picks the top-level job row.
- Timeout returns a stale-capable error.

## Task 10: Query Fallback Protection

Implement:

- per-job singleflight
- short TTL fallback cache
- separate concurrency limits for `scontrol` and `sacct`

Acceptance:

- 100 concurrent queries for same job trigger only one Slurm fallback.
- Fallback cache avoids repeated command execution inside TTL.
- `scontrol` saturation does not block `sacct` limiter and vice versa.

## Task 11: Reconciler

Implement periodic reconciliation.

Behavior:

- Move old `SUBMITTING` to `SUBMIT_UNKNOWN`.
- Retry `CANCEL_REQUESTED` rows with `slurm_job_id`.
- Refresh old `SUBMITTED` rows if needed.
- Surface `SUBMIT_UNKNOWN` rows for manual review if no safe match exists.

Acceptance:

- Old `SUBMITTING` rows do not stay stuck forever.
- Cancel retries use bounded backoff.
- Reconciler never blindly resubmits `SUBMIT_UNKNOWN`.

## Task 12: Observability

Add structured logs and metrics.

Minimum metrics:

- queue depth
- submit wait time
- sbatch attempts/success/failure/timeout
- query fallback count by source
- command latency by command
- cancel attempts/success/failure
- `SUBMIT_UNKNOWN` count

Acceptance:

- Metrics endpoint exposes values.
- Logs include `compat_job_id` and command type.
- Logs do not include full job script content.

## Task 13: Load And Failure Tests

Create a test harness with fake command adapters.

Scenarios:

- high submit burst
- duplicate submit retry
- queued cancel
- submitting cancel race
- command timeout
- query fallback stampede
- worker restart

Acceptance:

- High submit burst does not exceed configured fake `sbatch` QPS.
- No duplicate Slurm job is created for one idempotency key.
- All accepted rows survive worker restart.

## Task 14: Slurm Version Deployment Probe

Add a startup or admin command that prints detected Slurm capabilities.

Probe:

- `sbatch --parsable`
- `sbatch --comment`
- `scontrol --json`
- `sacct` fields

Acceptance:

- Probe result is visible in logs.
- Missing `scontrol --json` automatically selects `scontrol -o`.
- Missing required `sbatch --parsable` fails readiness for worker role.
- Probe output records whether the detected cluster matches `21.08.8-2`, `23.02.8`, or another version.

## Implementation Discipline

Each task should be implemented with tests first.

Do not implement later tasks early.

Do not add optional abstractions until a test requires them.

Do not change JMS behavior except where required to accept `compat_job_id` and later binding.
