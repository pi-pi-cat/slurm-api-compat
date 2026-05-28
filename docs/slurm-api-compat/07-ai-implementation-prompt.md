# AI Implementation Prompt

Copy this prompt into the implementation AI session.

```text
You are implementing `slurm-api-compat`, a Python FastAPI service that replaces direct Slurm API calls from an existing Job Management Service (JMS).

Read these documents before coding:

- docs/slurm-api-compat/01-context-and-requirements.md
- docs/slurm-api-compat/02-architecture-blueprint.md
- docs/slurm-api-compat/03-api-contract.md
- docs/slurm-api-compat/04-state-machine-and-reliability.md
- docs/slurm-api-compat/05-slurm-command-strategy.md
- docs/slurm-api-compat/06-implementation-plan.md

Target Slurm versions:

- 21.08.8-2
- 23.02.8

Important context:

- JMS already exists.
- JMS already has Redis TTL query caching.
- JMS already receives prolog/epilog callbacks after jobs enter Slurm.
- Do not rebuild JMS inside this service.
- This service only replaces the Slurm API endpoint JMS used for submit/query/cancel.
- The main architectural goal is to prevent every accepted business job from immediately entering Slurm and appearing in `squeue`.

Core design:

- Submit returns a virtual `compat_job_id`.
- Actual Slurm submit happens asynchronously in a worker.
- When `sbatch --parsable` succeeds, bind `compat_job_id -> slurm_job_id`.
- All Slurm operations must be rate limited and concurrency limited.
- PostgreSQL is the durable queue and state store.
- Redis may be used for locks, short TTL fallback cache, and singleflight, but not as the only storage for accepted jobs.

Hard rules:

1. Start by restating your understanding and assumptions.
2. Work in small steps.
3. For each feature, write tests before implementation.
4. Do not implement features outside the current task.
5. Do not create a plugin framework, generic workflow engine, or full Slurm OpenAPI clone.
6. Do not duplicate JMS business Redis cache.
7. Do not use `shell=True`.
8. Do not build command strings by concatenating user input.
9. Do not pass arbitrary raw Slurm flags from clients in MVP; use an allowlist.
10. Do not call Slurm commands directly from unbounded HTTP request handlers.
11. Do not acknowledge submit success until PostgreSQL commit succeeds.
12. Do not retry `sbatch` blindly after timeout. Mark `SUBMIT_UNKNOWN`.
13. Do not allow queued jobs to be submitted after cancel returned success.
14. Do not let API process count determine Slurm command concurrency.

Implementation order:

1. Project skeleton and health endpoint.
2. Database model and repository.
3. Submit API with idempotency.
4. Safe async command runner.
5. sbatch adapter using `--parsable`.
6. Submit worker with rate limits.
7. Cancel API and scancel worker.
8. Query API.
9. scontrol/sacct adapters.
10. Query fallback singleflight, TTL, and limits.
11. Reconciler.
12. Metrics and logs.
13. Load/failure tests.
14. Slurm version capability probe.

After every step, report:

- What changed.
- What tests were added.
- What command was run.
- Whether the test passed.
- Any remaining risk.

If a requirement is ambiguous, ask a question before implementing.
If a solution seems to require a broad refactor, stop and explain the tradeoff.
```

## Extra Review Prompt

Use this after the implementation AI claims a task is done:

```text
Review your last changes against these constraints:

- Did you add any behavior not required by the current task?
- Did you call Slurm from an unbounded request handler?
- Did you use shell=True or command string concatenation?
- Does submit ack only after durable DB commit?
- Does duplicate idempotency_key return the same job?
- Can a canceled queued job still be submitted?
- Can sbatch timeout create a duplicate job?
- Are all command paths timeout bounded?
- Are tests proving the critical behavior?

If any answer is bad or uncertain, fix that before continuing.
```

## Minimal MVP Definition

The MVP is done only when:

- Submit accepts jobs, writes PostgreSQL, returns `compat_job_id`.
- Submit worker binds `compat_job_id` to `slurm_job_id`.
- Duplicate submit retries are idempotent.
- Queued cancel prevents actual Slurm submission.
- Submitted cancel calls `scancel`.
- Query returns local state for not-yet-submitted jobs.
- Query fallback can use `scontrol` then `sacct` with limits.
- Worker restart does not lose accepted jobs.
- `sbatch` timeout produces `SUBMIT_UNKNOWN`, not blind retry.
