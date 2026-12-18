import asyncio
import logging
from uuid import UUID, uuid4

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncEngine

from durableflow.db import create_engine
from durableflow.tasks import execute_task

logger = logging.getLogger(__name__)


async def claim_task(engine: AsyncEngine, run_id: UUID | None = None):
    # Claims and completions lock the same workflow row, only during DB updates.
    query = text("""
        SELECT t.id, t.name, t.workflow_run_id, t.input
        FROM task_runs t
        JOIN workflow_runs w ON w.id = t.workflow_run_id
        WHERE t.status = 'pending' AND w.status IN ('pending', 'running')
          AND (CAST(:run_id AS uuid) IS NULL OR w.id = :run_id)
          AND NOT EXISTS (
              SELECT 1 FROM task_dependencies d
              JOIN task_runs p ON p.id = d.parent_id
              WHERE d.task_id = t.id AND p.status <> 'succeeded'
          )
        ORDER BY w.created_at, t.id
        LIMIT 1 FOR UPDATE OF w, t SKIP LOCKED
    """)
    async with engine.begin() as conn:
        row = (await conn.execute(query, {"run_id": run_id})).mappings().one_or_none()
        if row is None:
            return None

        task = dict(row)
        parents = await conn.execute(
            text("""
                SELECT p.name, p.result FROM task_dependencies d
                JOIN task_runs p ON p.id = d.parent_id WHERE d.task_id = :id
            """),
            {"id": task["id"]},
        )
        task["input"].update({p.name: p.result for p in parents})
        await conn.execute(
            text("""
                UPDATE task_runs SET status = 'running', attempt = attempt + 1, input = :inputs
                WHERE id = :id
            """).bindparams(bindparam("inputs", type_=JSONB)),
            {"id": task["id"], "inputs": task["input"]},
        )
        await conn.execute(
            text("UPDATE workflow_runs SET status = 'running' WHERE id = :id"),
            {"id": task["workflow_run_id"]},
        )
        return task


async def finish_task(engine: AsyncEngine, task: dict, result, error: str | None = None):
    run = {"id": task["workflow_run_id"]}
    async with engine.begin() as conn:
        # Serialize sibling completions so the last one sees the others' commits.
        await conn.execute(text("SELECT id FROM workflow_runs WHERE id = :id FOR UPDATE"), run)
        if task["name"] == "save_report" and error is None:
            report_id = uuid4()
            await conn.execute(
                text("""
                    INSERT INTO reports (id, task_run_id, content)
                    VALUES (:id, :task_id, :content)
                """).bindparams(bindparam("content", type_=JSONB)),
                {"id": report_id, "task_id": task["id"], "content": result},
            )
            result = {"report_id": str(report_id), **result}

        await conn.execute(
            text("""
                UPDATE task_runs SET status = :status, result = :result, error = :error
                WHERE id = :id
            """).bindparams(bindparam("result", type_=JSONB(none_as_null=True))),
            {
                "id": task["id"],
                "status": "failed" if error else "succeeded",
                "result": result,
                "error": error,
            },
        )
        # Stop scheduling new work on failure. Let running siblings finish.
        if error:
            await conn.execute(
                text("""
                    UPDATE task_runs SET status = 'skipped'
                    WHERE workflow_run_id = :id AND status = 'pending'
                """),
                run,
            )
        await conn.execute(
            text("""
                UPDATE workflow_runs SET finished_at = now(),
                    status = CASE WHEN EXISTS (
                        SELECT 1 FROM task_runs WHERE workflow_run_id = :id AND status = 'failed'
                    ) THEN 'failed' ELSE 'succeeded' END
                WHERE id = :id AND NOT EXISTS (
                    SELECT 1 FROM task_runs
                    WHERE workflow_run_id = :id AND status IN ('pending', 'running')
                )
            """),
            run,
        )


async def run_once(engine: AsyncEngine) -> bool:
    task = await claim_task(engine)
    if task is None:
        return False

    try:
        result = execute_task(task["name"], task["input"])
    except Exception as exc:
        logger.exception("Task %s failed", task["id"])
        await finish_task(engine, task, None, type(exc).__name__)
    else:
        await finish_task(engine, task, result)
    return True


async def main():
    engine = create_engine()
    try:
        while True:
            if not await run_once(engine):
                await asyncio.sleep(1)
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
