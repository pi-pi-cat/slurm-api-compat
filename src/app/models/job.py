from datetime import datetime, timezone
from typing import Any

from sqlalchemy import Boolean, DateTime, Enum, Index, Integer, JSON, String, Text
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from domain.states import JobState


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Base(DeclarativeBase):
    pass


class Job(Base):
    __tablename__ = "jobs"
    __table_args__ = (
        Index("ix_jobs_slurm_job_id", "slurm_job_id"),
        Index("ix_jobs_slurm_rest_job_id", "slurm_rest_job_id", unique=True),
        Index("ix_jobs_state_created_at", "state", "created_at"),
        Index("ix_jobs_jms_job_id", "jms_job_id"),
    )

    compat_job_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    jms_job_id: Mapped[str | None] = mapped_column(String(255), default=None)
    idempotency_key: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    slurm_rest_job_id: Mapped[int | None] = mapped_column(Integer, default=None)
    slurm_job_id: Mapped[str | None] = mapped_column(String(64), default=None)
    state: Mapped[JobState] = mapped_column(Enum(JobState, native_enum=False), nullable=False)
    submit_payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    cancel_requested: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    submit_attempts: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_error: Mapped[str | None] = mapped_column(Text, default=None, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        default=utc_now,
        type_=DateTime(timezone=True),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        default=utc_now,
        type_=DateTime(timezone=True),
        nullable=False,
        onupdate=utc_now,
    )
    submitted_at: Mapped[datetime | None] = mapped_column(
        default=None,
        type_=DateTime(timezone=True),
        nullable=True,
    )
    bound_at: Mapped[datetime | None] = mapped_column(
        default=None,
        type_=DateTime(timezone=True),
        nullable=True,
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        default=None,
        type_=DateTime(timezone=True),
        nullable=True,
    )
