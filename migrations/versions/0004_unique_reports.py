"""Enforce one report per logical task across all attempts."""

from alembic import op

revision = "0004_unique_reports"
down_revision = "0003_leases"


def upgrade():
    op.create_unique_constraint("uq_reports_task_run_id", "reports", ["task_run_id"])


def downgrade():
    op.drop_constraint("uq_reports_task_run_id", "reports", type_="unique")
