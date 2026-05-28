from pathlib import Path

from tests.support.structure import (
    ALLOWED_TEST_ROOT_DIRS,
    REMOVED_FLAT_MODULES,
    REQUIRED_APP_LAYERS,
    function_lengths,
    imported_modules,
)


APP_ROOT = Path("src/app")
TEST_ROOT = Path("tests")


def test_core_code_uses_layered_packages() -> None:
    root = Path("src")

    for package in ["app", "domain", "runtime", "slurm", "workers"]:
        assert (root / package / "__init__.py").exists()

    for removed_flat_module in REMOVED_FLAT_MODULES:
        assert not (root / removed_flat_module).exists()


def test_legacy_api_and_persistence_packages_are_removed() -> None:
    root = Path("src")

    assert not (root / "api").exists()
    assert not (root / "persistence").exists()


def test_app_directory_uses_required_layers() -> None:
    for package in REQUIRED_APP_LAYERS:
        assert (APP_ROOT / package / "__init__.py").exists()
    assert (APP_ROOT / "main.py").exists()
    assert (APP_ROOT / "deps.py").exists()


def test_job_model_uses_sqlalchemy_mapped_model() -> None:
    source = (APP_ROOT / "models" / "job.py").read_text()

    assert "DeclarativeBase" in source
    assert "Mapped[" in source
    assert "mapped_column(" in source
    assert "SQLModel" not in source


def test_app_layers_follow_one_way_imports() -> None:
    forbidden_imports = {
        "routers": ("repositories", "core.database"),
        "services": ("routers", "core.database"),
        "repositories": ("routers", "services"),
    }

    for layer, forbidden_parts in forbidden_imports.items():
        for path in (APP_ROOT / layer).glob("*.py"):
            modules = imported_modules(path)
            for forbidden_part in forbidden_parts:
                assert not any(forbidden_part in module for module in modules), path


def test_service_and_repository_boundaries_are_explicit() -> None:
    service_source = (APP_ROOT / "services" / "job_service.py").read_text()
    repository_source = (APP_ROOT / "repositories" / "job_repo.py").read_text()

    assert "JobRepository" in service_source
    assert "session.execute" in repository_source


def test_repository_does_not_create_database_infrastructure() -> None:
    repository_source = (APP_ROOT / "repositories" / "job_repo.py").read_text()

    assert "create_engine" not in repository_source
    assert "create_sessionmaker" not in repository_source
    assert "database_url" not in repository_source


def test_repository_returns_only_orm_or_none_shapes() -> None:
    repository_source = (APP_ROOT / "repositories" / "job_repo.py").read_text()

    assert "JobCreateResult" not in repository_source


def test_internal_code_does_not_depend_on_removed_legacy_paths() -> None:
    removed_prefixes = ("config", "persistence", "api")

    for path in Path("src").rglob("*.py"):
        for module in imported_modules(path):
            assert not module.startswith(removed_prefixes), path


def test_background_runtime_calls_services_not_repositories() -> None:
    checked_paths = [
        Path("src/workers/submit.py"),
        Path("src/workers/cancel.py"),
        Path("src/reconciler.py"),
        Path("src/runtime/worker.py"),
    ]

    for path in checked_paths:
        modules = imported_modules(path)
        assert not any("repositories" in module for module in modules), path


def test_source_functions_stay_small() -> None:
    for path in Path("src").rglob("*.py"):
        for name, line, length in function_lengths(path):
            assert length <= 20, f"{path}:{line} {name} is {length} lines"


def test_source_files_stay_focused() -> None:
    for path in Path("src").rglob("*.py"):
        lines = path.read_text().splitlines()
        assert len(lines) <= 150, f"{path} has {len(lines)} lines"


def test_tests_use_layered_directories() -> None:
    allowed_root_files = {"__init__.py", "conftest.py"}
    root_files = {path.name for path in TEST_ROOT.iterdir() if path.is_file()}
    root_dirs = {
        path.name
        for path in TEST_ROOT.iterdir()
        if path.is_dir() and path.name != "__pycache__"
    }

    assert root_files <= allowed_root_files
    assert root_dirs <= ALLOWED_TEST_ROOT_DIRS
