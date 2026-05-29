from pathlib import Path


def test_readme_documents_runtime_commands() -> None:
    readme = Path("README.md").read_text()

    assert "slurm-api-compat-migrate" in readme
    assert "uvicorn main:app" in readme
    assert "slurm-api-compat-worker" in readme
    assert "config/app.properities" in readme
    assert "database_url" in readme
    assert "auto_create_schema" in readme
    assert "SLURM_COMPAT_DATABASE_URL" in readme
    assert "SLURM_COMPAT_SUBMIT_QPS" in readme
    assert 'export PATH="/Users/yxf/Downloads/slurm/files/slurm-docker/bin:$PATH"' in readme
    assert "sinfo" in readme
    assert "Legacy unprefixed" not in readme
    assert "`DATABASE_URL`" not in readme
    assert "`SUBMIT_QPS`" not in readme
    assert "`AUTO_CREATE_SCHEMA`" not in readme


def test_readme_documents_callback_comment_contract() -> None:
    readme = Path("README.md").read_text()

    assert "--comment=compat:<compat_job_id>" in readme
    assert "SLURM_JOB_COMMENT" in readme
    assert 'compat:*) job_id="${comment#compat:}"' in readme
    assert "compat_job_id -> slurm_job_id" in readme


def test_readme_documents_current_project_files() -> None:
    readme = Path("README.md").read_text()
    project_files = [
        ".gitignore",
        "AGENTS.md",
        "README.md",
        "alembic.ini",
        "config/app.properities",
        "docs/slurm-api-compat/01-context-and-requirements.md",
        "docs/slurm-api-compat/02-architecture-blueprint.md",
        "docs/slurm-api-compat/03-api-contract.md",
        "docs/slurm-api-compat/04-state-machine-and-reliability.md",
        "docs/slurm-api-compat/05-slurm-command-strategy.md",
        "docs/slurm-api-compat/06-implementation-plan.md",
        "docs/slurm-api-compat/07-ai-implementation-prompt.md",
        "docs/slurm-api-compat/interface-strategy.html",
        "docs/superpowers/plans/2026-05-27-pythonic-refactor.md",
        "docs/superpowers/specs/2026-05-27-pythonic-refactor-design.md",
        "migrations/env.py",
        "migrations/versions/20260526_0001_create_jobs.py",
        "pyproject.toml",
        "src/app/__init__.py",
        "src/app/core/__init__.py",
        "src/app/core/config.py",
        "src/app/core/database.py",
        "src/app/core/exceptions.py",
        "src/app/core/responses.py",
        "src/app/deps.py",
        "src/app/main.py",
        "src/app/models/__init__.py",
        "src/app/models/job.py",
        "src/app/repositories/__init__.py",
        "src/app/repositories/job_mutations.py",
        "src/app/repositories/job_queries.py",
        "src/app/repositories/job_records.py",
        "src/app/repositories/job_repo.py",
        "src/app/routers/__init__.py",
        "src/app/routers/job.py",
        "src/app/schemas/__init__.py",
        "src/app/schemas/job.py",
        "src/app/services/__init__.py",
        "src/app/services/job_service.py",
        "src/domain/__init__.py",
        "src/domain/states.py",
        "src/main.py",
        "src/metrics.py",
        "src/migrate_main.py",
        "src/query_fallback.py",
        "src/reconciler.py",
        "src/runtime/__init__.py",
        "src/runtime/worker.py",
        "src/slurm/__init__.py",
        "src/slurm/capabilities.py",
        "src/slurm/command_runner.py",
        "src/slurm/commands.py",
        "src/slurm/query.py",
        "src/slurm/sbatch.py",
        "src/slurm/scancel.py",
        "src/worker_main.py",
        "src/workers/__init__.py",
        "src/workers/cancel.py",
        "src/workers/submit.py",
        "tests/__init__.py",
        "tests/app/core/test_runtime_app.py",
        "tests/app/repositories/test_repository.py",
        "tests/app/routers/test_cancel_api.py",
        "tests/app/routers/test_health.py",
        "tests/app/routers/test_query_api.py",
        "tests/app/routers/test_submit_api.py",
        "tests/conftest.py",
        "tests/docs/test_readme_runtime_docs.py",
        "tests/domain/test_states.py",
        "tests/integration/test_load_failure_scenarios.py",
        "tests/migrations/test_migrations.py",
        "tests/project/test_package_structure.py",
        "tests/project/test_project_metadata.py",
        "tests/runtime/test_worker_main.py",
        "tests/runtime/test_worker_runtime.py",
        "tests/slurm/test_capability_probe.py",
        "tests/slurm/test_command_runner.py",
        "tests/slurm/test_query_adapters.py",
        "tests/slurm/test_query_fallback.py",
        "tests/slurm/test_sbatch_adapter.py",
        "tests/support/__init__.py",
        "tests/support/fakes.py",
        "tests/support/job_fixtures.py",
        "tests/support/structure.py",
        "tests/workers/test_cancel_worker.py",
        "tests/workers/test_metrics.py",
        "tests/workers/test_reconciler.py",
        "tests/workers/test_submit_worker_failures.py",
        "tests/workers/test_submit_worker_rate_limit.py",
        "tests/workers/test_submit_worker_spool.py",
        "tests/workers/test_submit_worker_success.py",
        "uv.lock",
    ]

    assert "## 全部文件作用" in readme
    for project_file in project_files:
        assert f"`{project_file}`" in readme
