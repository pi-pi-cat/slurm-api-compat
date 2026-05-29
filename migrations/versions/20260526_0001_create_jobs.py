"""create jobs table

Revision ID: 20260526_0001
Revises:
Create Date: 2026-05-26
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa


revision: str = "20260526_0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "jobs",
        sa.Column("compat_job_id", sa.String(length=64), nullable=False),
        sa.Column("jms_job_id", sa.String(length=255), nullable=True),
        sa.Column("idempotency_key", sa.String(length=255), nullable=False),
        sa.Column("slurm_rest_job_id", sa.Integer(), nullable=True),
        sa.Column("slurm_job_id", sa.String(length=64), nullable=True),
        sa.Column("state", sa.String(length=64), nullable=False),
        sa.Column("submit_payload", sa.JSON(), nullable=False),
        sa.Column("cancel_requested", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("submit_attempts", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("submitted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("bound_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("compat_job_id"),
        sa.UniqueConstraint("idempotency_key"),
    )
    op.create_index("ix_jobs_slurm_rest_job_id", "jobs", ["slurm_rest_job_id"], unique=True)
    op.create_index("ix_jobs_slurm_job_id", "jobs", ["slurm_job_id"])
    op.create_index("ix_jobs_state_created_at", "jobs", ["state", "created_at"])
    op.create_index("ix_jobs_jms_job_id", "jobs", ["jms_job_id"])


def downgrade() -> None:
    op.drop_index("ix_jobs_jms_job_id", table_name="jobs")
    op.drop_index("ix_jobs_state_created_at", table_name="jobs")
    op.drop_index("ix_jobs_slurm_job_id", table_name="jobs")
    op.drop_index("ix_jobs_slurm_rest_job_id", table_name="jobs")
    op.drop_table("jobs")
