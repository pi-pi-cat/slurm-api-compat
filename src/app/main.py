from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.core.config import Settings
from app.core.database import create_job_repository, create_schema
from app.repositories.job_repo import JobRepository
from app.routers import job_router, slurm_rest_router
from metrics import MetricsRegistry


@asynccontextmanager
async def lifespan(app: FastAPI):
    if app.state.repository is None and app.state.settings.database_url is not None:
        app.state.repository = create_job_repository(app.state.settings.database_url)
        if app.state.settings.auto_create_schema:
            await create_schema(app.state.repository.engine)
    yield


def create_app(
    repository: JobRepository | None = None,
    metrics: MetricsRegistry | None = None,
    settings: Settings | None = None,
    query_service=None,
) -> FastAPI:
    app = FastAPI(title="slurm-api-compat", lifespan=lifespan)
    app.state.repository = repository
    app.state.metrics = metrics or MetricsRegistry()
    app.state.settings = settings or Settings()
    app.state.query_service = query_service
    app.include_router(job_router)
    app.include_router(slurm_rest_router)
    return app
