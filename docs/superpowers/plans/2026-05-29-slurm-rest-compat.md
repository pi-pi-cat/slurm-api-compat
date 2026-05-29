# Slurm REST Compatibility Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expose a small Slurm `v0.0.39` REST-compatible API so JMS can keep its Slurm request and response shapes and only change the base URL.

**Architecture:** Add a virtual integer job ID alongside the existing internal `compat_job_id`, then add focused Slurm REST schema/response helpers and router endpoints. Reuse the current repository, service, submit worker, query fallback, and cancel transition logic.

**Tech Stack:** Python 3.11, FastAPI, Pydantic, SQLAlchemy asyncio, Alembic, pytest.

---

## File Structure

- Modify `src/app/models/job.py`: add `slurm_rest_job_id: int | None` with a unique index.
- Modify `migrations/versions/20260526_0001_create_jobs.py`: add the new nullable unique column to the initial migration.
- Modify `src/app/repositories/job_records.py`: carry optional virtual job ID during job creation.
- Modify `src/app/repositories/job_mutations.py`: set the virtual job ID on new rows.
- Modify `src/app/repositories/job_queries.py`: add query by virtual job ID.
- Modify `src/app/repositories/job_repo.py`: add virtual ID allocation, lookup, and cancel support.
- Create `src/app/schemas/slurm_rest.py`: minimal request/response dataclasses and pure mapping helpers for Slurm `v0.0.39`.
- Create `src/app/routers/slurm_rest.py`: Slurm-compatible submit/query/cancel endpoints.
- Modify `src/app/routers/__init__.py` and `src/app/main.py`: include the new router.
- Add `tests/app/routers/test_slurm_rest_api.py`: endpoint JSON shape tests.
- Add focused repository tests in `tests/app/repositories/test_repository.py`.

## Task 1: Virtual Slurm REST Job ID

**Files:**
- Modify: `src/app/models/job.py`
- Modify: `src/app/repositories/job_records.py`
- Modify: `src/app/repositories/job_mutations.py`
- Modify: `src/app/repositories/job_queries.py`
- Modify: `src/app/repositories/job_repo.py`
- Modify: `migrations/versions/20260526_0001_create_jobs.py`
- Test: `tests/app/repositories/test_repository.py`

- [ ] **Step 1: Write failing repository tests**

Add tests that create jobs with virtual IDs, load them by virtual ID, and reject duplicate virtual IDs.

- [ ] **Step 2: Verify tests fail**

Run:

```bash
uv run pytest tests/app/repositories/test_repository.py -q
```

Expected: FAIL because `JobCreate` and `JobRepository` do not support virtual Slurm REST job IDs yet.

- [ ] **Step 3: Implement the minimal repository and model support**

Add a nullable unique integer `slurm_rest_job_id` column and repository methods:

- `get_by_slurm_rest_job_id(job_id: int) -> Job | None`
- `next_slurm_rest_job_id() -> int`
- creation stores the optional virtual ID
- cancel resolves virtual ID as well as existing IDs

- [ ] **Step 4: Verify repository tests pass**

Run:

```bash
uv run pytest tests/app/repositories/test_repository.py -q
```

Expected: PASS.

## Task 2: Slurm REST Schema And Response Helpers

**Files:**
- Create: `src/app/schemas/slurm_rest.py`
- Test: `tests/app/routers/test_slurm_rest_api.py`

- [ ] **Step 1: Write failing pure helper tests**

Add tests for:

- submit request `{script, job}` maps to existing worker payload with `script` and `sbatch_options`
- response meta matches Slurm `v0.0.39`
- local queued state maps to `PENDING`
- terminal failed local states map to Slurm-style job states without exposing internal compat fields

- [ ] **Step 2: Verify tests fail**

Run:

```bash
uv run pytest tests/app/routers/test_slurm_rest_api.py -q
```

Expected: FAIL because `app.schemas.slurm_rest` does not exist yet.

- [ ] **Step 3: Implement minimal pure helpers**

Implement:

- `SlurmSubmitRequest`
- `to_submit_payload(request, idempotency_key)`
- `submit_accepted_response(job_id)`
- `job_query_response(job, query_result=None)`
- `empty_success_response()`
- `error_response(message)`

- [ ] **Step 4: Verify helper tests pass**

Run:

```bash
uv run pytest tests/app/routers/test_slurm_rest_api.py -q
```

Expected: PASS for helper tests.

## Task 3: Slurm REST Router Endpoints

**Files:**
- Create: `src/app/routers/slurm_rest.py`
- Modify: `src/app/routers/__init__.py`
- Modify: `src/app/main.py`
- Modify: `src/app/services/job_service.py` if a small service method keeps router logic short
- Test: `tests/app/routers/test_slurm_rest_api.py`

- [ ] **Step 1: Write failing endpoint tests**

Add tests for:

- `POST /slurm/v0.0.39/job/submit` returns Slurm-style `job_id`, `result`, `meta`, `errors`, and `warnings`
- persisted payload contains the original `script` and mapped `sbatch_options`
- replaying the same request returns the same virtual `job_id`
- `GET /slurm/v0.0.39/job/{job_id}` returns `jobs[0].job_id` and `PENDING` before real Slurm binding
- `DELETE /slurm/v0.0.39/job/{job_id}` returns `{meta, errors: [], warnings: []}` and marks the job cancelled

- [ ] **Step 2: Verify endpoint tests fail**

Run:

```bash
uv run pytest tests/app/routers/test_slurm_rest_api.py -q
```

Expected: FAIL with 404s for the new endpoints.

- [ ] **Step 3: Implement minimal endpoints**

Add the router and include it in the app. Keep endpoint functions short by delegating pure JSON construction to `app.schemas.slurm_rest`.

- [ ] **Step 4: Verify endpoint tests pass**

Run:

```bash
uv run pytest tests/app/routers/test_slurm_rest_api.py -q
```

Expected: PASS.

## Task 4: Worker Compatibility With Slurm REST Payload

**Files:**
- Modify: `src/workers/submit.py` only if existing payload access assumes the old submit body.
- Test: existing worker tests plus a new Slurm REST payload worker test if needed.

- [ ] **Step 1: Run worker tests against new payload shape**

Run:

```bash
uv run pytest tests/workers/test_submit_worker_success.py tests/workers/test_submit_worker_failures.py tests/workers/test_submit_worker_spool.py -q
```

Expected: Either PASS or a clear failure showing the worker expects only the old payload shape.

- [ ] **Step 2: Add a failing worker test if needed**

If the worker cannot read the mapped payload, add a test with a Slurm REST-created payload containing `script` and `sbatch_options`.

- [ ] **Step 3: Implement minimal worker adjustment if needed**

Keep the payload persisted by the Slurm REST endpoint in the existing worker-friendly shape so this task likely needs no production change.

- [ ] **Step 4: Verify worker tests pass**

Run:

```bash
uv run pytest tests/workers/test_submit_worker_success.py tests/workers/test_submit_worker_failures.py tests/workers/test_submit_worker_spool.py -q
```

Expected: PASS.

## Task 5: Final Verification And Docs

**Files:**
- Modify: `README.md` only for the new Slurm REST-compatible API example.
- Test: relevant docs/runtime tests.

- [ ] **Step 1: Update README with Slurm REST endpoint example**

Document `POST /slurm/v0.0.39/job/submit` and clarify that returned `job_id` is a compat virtual integer.

- [ ] **Step 2: Run focused tests**

Run:

```bash
uv run pytest tests/app/repositories/test_repository.py tests/app/routers/test_slurm_rest_api.py tests/app/routers/test_submit_api.py tests/app/routers/test_query_api.py tests/app/routers/test_cancel_api.py -q
```

Expected: PASS.

- [ ] **Step 3: Run full test suite**

Run:

```bash
uv run pytest -q
```

Expected: PASS.

## Self-Review

- Spec coverage: virtual integer identity, Slurm `v0.0.39` submit/query/cancel wrappers, minimal field mapping, no internal fields in Slurm-compatible responses.
- Scope control: no full OpenAPI implementation, no synchronous Slurm submit, no new unused API versions.
- TDD: each behavior starts with failing tests before production changes.
