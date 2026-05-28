from typing import Any

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

from app.models.job import Base
from app.repositories.job_repo import JobRepository


def create_engine(database_url: str) -> AsyncEngine:
    engine_kwargs: dict[str, Any] = {}
    if database_url == "sqlite+aiosqlite:///:memory:":
        engine_kwargs = {
            "connect_args": {"check_same_thread": False},
            "poolclass": StaticPool,
        }
    return create_async_engine(database_url, **engine_kwargs)


def create_sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)


async def create_schema(engine: AsyncEngine) -> None:
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)


def create_job_repository(database_url: str) -> JobRepository:
    engine = create_engine(database_url)
    return JobRepository(engine, create_sessionmaker(engine))
