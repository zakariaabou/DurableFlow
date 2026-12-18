"""Track task ownership, retry deadlines and attempt history."""

import sqlalchemy as sa
from alembic import op

revision = "0003_leases"
down_revision = "0002_dependencies"


def upgrade():
    op.add_column("task_runs", sa.Column("lease_token", sa.Uuid()))
    op.add_column("task_runs", sa.Column("lease_expires_at", sa.DateTime(timezone=True)))
    op.add_column("task_runs", sa.Column("next_attempt_at", sa.DateTime(timezone=True)))
    op.add_column("task_runs", sa.Column("max_attempts", sa.Integer(), nullable=False, server_default="3"))
    op.create_table(
        "task_attempts",
        sa.Column("task_id", sa.Uuid(), sa.ForeignKey("task_runs.id"), primary_key=True),
        sa.Column("attempt", sa.Integer(), primary_key=True),
        sa.Column("worker_id", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("error", sa.Text()),
    )
    # Older workers stored only the latest attempt, without its start time.
    op.execute("""
        INSERT INTO task_attempts (task_id, attempt, worker_id, status, error)
        SELECT id, attempt, 'legacy', status, error FROM task_runs WHERE attempt > 0
    """)
    op.execute("""
        UPDATE task_runs SET lease_expires_at = now() WHERE status = 'running'
    """)


def downgrade():
    op.drop_table("task_attempts")
    for column in ("max_attempts", "next_attempt_at", "lease_expires_at", "lease_token"):
        op.drop_column("task_runs", column)
