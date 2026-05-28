from pathlib import Path
import ast


REMOVED_FLAT_MODULES = [
    "api.py",
    "config.py",
    "models.py",
    "repository.py",
    "worker.py",
    "worker_runtime.py",
    "sbatch.py",
    "scancel.py",
    "slurm_query.py",
    "command_runner.py",
    "capabilities.py",
]

REQUIRED_APP_LAYERS = [
    "core",
    "models",
    "schemas",
    "repositories",
    "services",
    "routers",
]

ALLOWED_TEST_ROOT_DIRS = {
    "app",
    "docs",
    "domain",
    "integration",
    "migrations",
    "project",
    "runtime",
    "slurm",
    "support",
    "workers",
}


def imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text())
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            modules.add(node.module)
    return modules


def function_lengths(path: Path) -> list[tuple[str, int, int]]:
    tree = ast.parse(path.read_text())
    lengths: list[tuple[str, int, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            lengths.append((node.name, node.lineno, node.end_lineno - node.lineno + 1))
    return lengths
