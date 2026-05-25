# State Machine And Reliability

## States

`slurm-api-compat` owns submission states, not the full business lifecycle.

Required states:

```text
SUBMIT_QUEUED
SUBMITTING
SUBMITTED
CANCEL_REQUESTED
CANCELLED
FAILED_TO_SUBMIT
SUBMIT_UNKNOWN
```

Optional local mirror states:

```text
PENDING
RUNNING
COMPLETED
FAILED
TIMEOUT
NODE_FAIL
PREEMPTED
```

If JMS already owns business lifecycle state, optional mirror states should only be used for local fallback responses and reconciliation.

## Submit State Flow

```text
submit request
  -> insert row
  -> SUBMIT_QUEUED
  -> worker claims row
  -> SUBMITTING
  -> sbatch success
  -> SUBMITTED
```

Failure paths:

```text
SUBMITTING
  -> sbatch returns definite failure
  -> FAILED_TO_SUBMIT

SUBMITTING
  -> sbatch times out or result is ambiguous
  -> SUBMIT_UNKNOWN
```

Do not automatically retry `SUBMIT_UNKNOWN`.

Reason: `sbatch` may have succeeded inside Slurm even if the local process timed out before stdout was read.

## Cancel State Flow

Queued job:

```text
SUBMIT_QUEUED
  -> cancel
  -> CANCELLED
```

Submitting job:

```text
SUBMITTING
  -> cancel
  -> set cancel_requested=true
  -> if sbatch succeeds, immediately scancel slurm_job_id
  -> CANCEL_REQUESTED
```

Submitted job:

```text
SUBMITTED
  -> cancel
  -> scancel slurm_job_id
  -> CANCEL_REQUESTED
```

Terminal job:

```text
COMPLETED / FAILED / CANCELLED / FAILED_TO_SUBMIT
  -> cancel
  -> return current terminal state
```

## Job Claiming

Workers must claim jobs atomically.

Recommended PostgreSQL pattern:

```sql
SELECT compat_job_id
FROM jobs
WHERE state = 'SUBMIT_QUEUED'
  AND cancel_requested = false
ORDER BY created_at
FOR UPDATE SKIP LOCKED
LIMIT :batch_size;
```

Then update claimed rows to `SUBMITTING` in the same transaction.

Do not let multiple workers submit the same row.

## Idempotency

Submit idempotency is mandatory.

Rules:

- JMS must send a stable `idempotency_key`.
- `jobs.idempotency_key` must have a unique constraint.
- On duplicate insert, return the existing row.
- Do not create a new `compat_job_id` for the same key.

This protects against:

- JMS HTTP retries.
- API timeout at JMS side.
- `slurm-api-compat` restart after accepting a request.

## Durable Ack

Submit success response is allowed only after:

- Request has passed validation.
- Row has been committed to PostgreSQL.

In-memory queue insertion is not enough.

## Command Timeout Handling

Every Slurm command must have a timeout.

Timeout handling:

- `sbatch` timeout: mark `SUBMIT_UNKNOWN`.
- `scontrol` timeout: return local stale state if possible.
- `sacct` timeout: return local stale state if possible.
- `scancel` timeout: keep `CANCEL_REQUESTED`, retry by worker with backoff.

## Reconciler

The reconciler repairs ambiguous or stale states.

Responsibilities:

- Find `SUBMITTING` rows older than `submit_unknown_after_seconds` and move to `SUBMIT_UNKNOWN`.
- Investigate `SUBMIT_UNKNOWN` rows.
- Retry `scancel` for `CANCEL_REQUESTED` rows with `slurm_job_id`.
- Refresh terminal state for rows that remain non-terminal too long.

For `SUBMIT_UNKNOWN`, use conservative recovery:

1. Search by locally stored `slurm_job_id` if present.
2. If no `slurm_job_id`, search by a deterministic marker such as job name or comment if the environment supports it.
3. If no reliable match is found, mark for manual review or `FAILED_TO_SUBMIT_UNKNOWN`.

Do not submit a replacement job automatically unless the product explicitly accepts possible duplicate execution.

## Use Of sbatch Comment

When possible, include a deterministic marker:

```text
--comment=<compat_job_id>
```

This can help humans and reconcilers identify jobs.

Do not rely on comment lookup as the only correctness mechanism unless verified in both target Slurm environments: `21.08.8-2` and `23.02.8`.

## Crash Recovery

On worker startup:

- `SUBMIT_QUEUED` rows are eligible for normal submission.
- Old `SUBMITTING` rows should become `SUBMIT_UNKNOWN`.
- `CANCEL_REQUESTED` rows should be retried if they have `slurm_job_id`.
- `SUBMITTED` rows remain valid.

On API startup:

- No special queue rebuild should be required because the durable store is the queue.

## Consistency Model

The system is eventually consistent with Slurm.

Expected behavior:

- `compat_job_id` exists before `slurm_job_id`.
- Query may return `SUBMIT_QUEUED` while job is waiting in local queue.
- Query may return stale local state if Slurm fallback is unavailable.
- JMS prolog/epilog callbacks remain the fast path for runtime and terminal events after Slurm submission.

## Must Not Happen

These are correctness failures:

- Submit response success before DB commit.
- Same idempotency key creates two Slurm jobs.
- Queued job is submitted after cancel returned success.
- API scaling increases Slurm submit concurrency unintentionally.
- `sbatch` timeout triggers blind retry.
- Query fallback creates one Slurm command per HTTP request under high concurrency.
