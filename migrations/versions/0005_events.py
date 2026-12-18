"""Record status transitions in the transaction that changes the run."""

from alembic import op

revision = "0005_events"
down_revision = "0004_unique_reports"


def upgrade():
    op.execute("""
        CREATE TABLE workflow_events (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            workflow_run_id uuid NOT NULL REFERENCES workflow_runs(id),
            task_id uuid,
            name text NOT NULL,
            status text NOT NULL,
            attempt integer,
            error text,
            recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )
    """)
    op.create_index("ix_events_run_id", "workflow_events", ["workflow_run_id", "id"])
    # Previous runs have no transition history. Start with their current state.
    op.execute("""
        INSERT INTO workflow_events (workflow_run_id, name, status)
        SELECT id, name, status FROM workflow_runs
    """)
    op.execute("""
        INSERT INTO workflow_events (workflow_run_id, task_id, name, status, attempt, error)
        SELECT workflow_run_id, id, name, status, attempt, error FROM task_runs
    """)
    op.execute("""
        CREATE FUNCTION log_run_status() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'UPDATE' AND NEW.status = OLD.status THEN
                RETURN NEW;
            END IF;
            IF TG_TABLE_NAME = 'workflow_runs' THEN
                INSERT INTO workflow_events (workflow_run_id, name, status)
                VALUES (NEW.id, NEW.name, NEW.status);
            ELSE
                INSERT INTO workflow_events (workflow_run_id, task_id, name, status, attempt, error)
                VALUES (NEW.workflow_run_id, NEW.id, NEW.name, NEW.status, NEW.attempt, NEW.error);
            END IF;
            RETURN NEW;
        END;
        $$
    """)
    for table in ("workflow_runs", "task_runs"):
        op.execute(f"""
            CREATE TRIGGER record_status AFTER INSERT OR UPDATE OF status ON {table}
            FOR EACH ROW EXECUTE FUNCTION log_run_status()
        """)


def downgrade():
    for table in ("workflow_runs", "task_runs"):
        op.execute(f"DROP TRIGGER record_status ON {table}")
    op.execute("DROP FUNCTION log_run_status()")
    op.drop_table("workflow_events")
