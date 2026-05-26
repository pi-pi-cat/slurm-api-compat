from contextlib import asynccontextmanager

from fastapi import FastAPI

from slurm_api_compat.api.routes import register_routes
from slurm_api_compat.config import Settings
from slurm_api_compat.metrics import MetricsRegistry
from slurm_api_compat.persistence.database import create_schema
from slurm_api_compat.persistence.repository import JobRepository


def create_app(
    repository: JobRepository | None = None,
    metrics: MetricsRegistry | None = None,
    settings: Settings | None = None,
    query_service=None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if app.state.repository is None and app.state.settings.database_url is not None:
            app.state.repository = JobRepository(app.state.settings.database_url)
            if app.state.settings.auto_create_schema:
                await create_schema(app.state.repository.engine)
        yield

    app = FastAPI(title="slurm-api-compat", lifespan=lifespan)
    app.state.repository = repository
    app.state.metrics = metrics or MetricsRegistry()
    app.state.settings = settings or Settings()
    app.state.query_service = query_service
    register_routes(app)
    return app
