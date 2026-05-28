# Pythonic Refactor Design

## Goal

Refactor `slurm-api-compat` toward the local AGENTS.md Pythonic guidelines while preserving the existing submit/query/cancel HTTP behavior and keeping every change verifiable by tests.

## Scope

This pass focuses on the code that carries runtime correctness risk:

- Configuration loading moves to a single pydantic-settings `Settings` model with `SLURM_COMPAT_` environment names.
- Job state transitions become explicit pure functions using `match/case`.
- Worker script spooling moves into a context manager so cleanup is owned by one small unit.
- Slurm command names and repeated option names become enums or constants.
- Repository and adapter return shapes remain dataclasses instead of raw dicts or tuples.
- Runtime package layout moves to the required `app/` layers with no old `api/`, `persistence/`, or top-level config re-export packages.

Out of scope for this pass:

- Changing HTTP endpoint paths or response fields.
- Adding Redis, distributed rate limits, or new reconciliation behavior.
- Rewriting tests unrelated to changed behavior.

## Architecture

The runtime implementation now lives under a strict `app/` layout:

- `app/main.py` owns FastAPI construction, lifespan, and router registration.
- `app/core/config.py` owns pydantic settings.
- `app/core/database.py` owns engine/session/schema helpers.
- `app/models/job.py` owns the SQLAlchemy 2.x `Mapped` database model.
- `app/schemas/job.py` owns Pydantic request/response schemas.
- `app/routers/job.py` owns route declarations and calls service methods only.
- `app/services/job_service.py` owns business orchestration and is the only layer that calls `JobRepository` from HTTP flows.
- `app/repositories/job_repo.py` owns SQL execution and returns ORM objects or `None`.

Legacy modules such as `persistence.repository`, `api.schemas`, and `config` are removed instead of kept as re-export wrappers.

## Compatibility

Runtime settings use `SLURM_COMPAT_DATABASE_URL`, `SLURM_COMPAT_SUBMIT_QPS`, and other `SLURM_COMPAT_` names only. Unprefixed environment names are intentionally ignored.

## Verification

Each behavior change gets a focused regression test before implementation:

- Settings read prefixed variables and ignore unprefixed legacy variables.
- Cancel transitions are tested as pure domain logic and through repository behavior.
- Submit worker cleanup is tested for success and failure paths.
- Sbatch argv construction is tested through a pure builder.
- Package structure tests verify `app/` layers, SQLAlchemy `Mapped` usage, and one-way imports.
- Full `pytest` must pass before calling the refactor complete.
