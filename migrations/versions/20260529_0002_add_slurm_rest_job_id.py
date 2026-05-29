"""add slurm rest job id

Revision ID: 20260529_0002
Revises: 20260526_0001
Create Date: 2026-05-29
"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa


revision: str = "20260529_0002"
down_revision: str | None = "20260526_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("jobs", sa.Column("slurm_rest_job_id", sa.Integer(), nullable=True))
    op.create_index("ix_jobs_slurm_rest_job_id", "jobs", ["slurm_rest_job_id"], unique=True)


def downgrade() -> None:
    op.drop_index("ix_jobs_slurm_rest_job_id", table_name="jobs")
    op.drop_column("jobs", "slurm_rest_job_id")
