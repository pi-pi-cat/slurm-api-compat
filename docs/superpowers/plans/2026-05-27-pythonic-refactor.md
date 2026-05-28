# Pythonic Refactor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Align core runtime code with AGENTS.md Pythonic rules without changing the public submit/query/cancel HTTP behavior.

**Architecture:** Move runtime code into the required `app/` layers. Configuration becomes a pydantic-settings model, state transitions move into pure domain functions, script spooling gets a context manager, and Slurm argv construction becomes a pure function with constants/enums.

**Tech Stack:** Python 3.11, FastAPI, SQLAlchemy asyncio, pydantic-settings, pytest, pytest-asyncio.

---

### Task 1: Settings Model

**Files:**
- Modify: `pyproject.toml`
- Create: `src/app/core/config.py`
- Modify: `tests/test_runtime_app.py`
- Modify: `README.md`

- [x] Add failing tests proving `SLURM_COMPAT_DATABASE_URL` is read and legacy unprefixed names are ignored.
- [x] Add `pydantic-settings` to runtime dependencies.
- [x] Replace manual `os.getenv` parsing with a pydantic `BaseSettings` model and `load_settings()`.
- [x] Run focused runtime settings tests.

### Task 2: Domain State Transitions

**Files:**
- Modify: `src/domain/states.py`
- Modify: `src/app/repositories/job_repo.py`
- Create: `tests/test_states.py`
- Modify: `tests/test_repository.py`

- [x] Add failing pure tests for cancel transitions from queued, submitting, submitted, and terminal states.
- [x] Implement `CancelTransition` and `apply_cancel_transition()` with `match/case`.
- [x] Use the pure transition in `JobRepository.cancel_job()`.
- [x] Run focused state and repository tests.

### Task 3: Submit Worker Spool Context

**Files:**
- Modify: `src/workers/submit.py`
- Modify: `tests/test_submit_worker.py`

- [x] Add failing test that spool files are removed when the sbatch adapter raises.
- [x] Introduce a focused script spool context manager.
- [x] Keep submit worker behavior unchanged while moving file cleanup into the context manager.
- [x] Run submit worker tests.

### Task 4: Slurm Command Builders

**Files:**
- Modify: `src/slurm/sbatch.py`
- Modify: `src/slurm/query.py`
- Modify: `src/slurm/scancel.py`
- Modify: `src/slurm/capabilities.py`
- Modify: Slurm adapter tests as needed.

- [x] Add failing tests for pure sbatch argv construction.
- [x] Extract command names and allowlisted options into enums/constants.
- [x] Keep adapter outputs and existing parsing behavior unchanged.
- [x] Run Slurm adapter tests.

### Task 5: Full Verification

**Files:**
- Modify only files directly required by failures found during verification.

- [x] Run the full test suite with `uv run pytest`.
- [x] Review `git diff` for unrelated churn.
- [x] Update documentation only where behavior or configuration names changed.

### Task 6: SQLAlchemy App Layering

**Files:**
- Create: `src/app/**`
- Delete: legacy modules under `src/api`, `src/persistence`, and `src/config.py`
- Modify: `migrations/env.py`
- Modify: `tests/test_package_structure.py`

- [x] Add failing architecture tests for required `app/` layers, SQLAlchemy `Mapped` model usage, one-way imports, and removed legacy import packages.
- [x] Move concrete config, database, model, schema, repository, service, router, and app construction code under `src/app`.
- [x] Convert the job DB model to SQLAlchemy 2.x `Mapped` style and schemas to Pydantic models.
- [x] Remove old import paths instead of keeping re-export wrappers.
- [x] Update migrations metadata to SQLAlchemy declarative metadata.
- [x] Run focused architecture/API/worker/migration tests.

### Task 7: Repository Purity

**Files:**
- Modify: `src/app/core/database.py`
- Modify: `src/app/repositories/job_repo.py`
- Modify: `src/app/services/job_service.py`
- Modify: tests using repository construction and duplicate create semantics.

- [x] Add architecture tests proving repositories do not create database infrastructure.
- [x] Add architecture tests proving repositories do not return business wrapper result objects.
- [x] Move `create_job_repository(database_url)` to `app/core/database.py`.
- [x] Change `JobRepository` to accept engine and sessionmaker.
- [x] Change duplicate create to return `None` from repository.
- [x] Move idempotent replay response semantics into `JobService`.
- [x] Update tests to use the database factory and new repository contract.

### Task 8: Background Service Boundary

**Files:**
- Modify: `src/app/services/job_service.py`
- Modify: `src/workers/submit.py`
- Modify: `src/workers/cancel.py`
- Modify: `src/reconciler.py`
- Modify: `src/runtime/worker.py`
- Modify: worker/reconciler tests.

- [x] Add architecture test proving background workers and runtime do not import repositories.
- [x] Add service methods for worker submit result transitions, cancel retry transitions, queued claims, and stale submit reconciliation.
- [x] Change submit worker, cancel worker, reconciler, and worker runtime to depend on `JobService`.
- [x] Update worker and reconciler tests to construct workers with `JobService`.

### Task 9: Remove Compatibility Surface

**Files:**
- Delete: `src/api/**`
- Delete: `src/persistence/**`
- Delete: `src/config.py`
- Modify: `README.md`
- Modify: `docs/superpowers/specs/2026-05-27-pythonic-refactor-design.md`
- Modify: `tests/test_package_structure.py`
- Modify: `tests/test_runtime_app.py`

- [x] Delete legacy re-export packages and top-level config module.
- [x] Add tests proving removed packages stay removed.
- [x] Add tests proving unprefixed legacy environment names are ignored.
- [x] Remove documentation that described legacy fallback behavior.
