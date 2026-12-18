"""Store the edges of each workflow and its candidate reports."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0002_dependencies"
down_revision = "0001_runs"


def upgrade():
    op.create_table(
        "task_dependencies",
        sa.Column("task_id", sa.Uuid(), sa.ForeignKey("task_runs.id"), primary_key=True),
        sa.Column("parent_id", sa.Uuid(), sa.ForeignKey("task_runs.id"), primary_key=True),
        sa.CheckConstraint("task_id <> parent_id"),
    )
    op.create_table(
        "reports",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("task_run_id", sa.Uuid(), sa.ForeignKey("task_runs.id"), nullable=False),
        sa.Column("content", JSONB(), nullable=False),
    )


def downgrade():
    op.drop_table("reports")
    op.drop_table("task_dependencies")
