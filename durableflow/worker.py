import asyncio
import logging

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncEngine

from durableflow.db import create_engine
from durableflow.tasks import extract_skills

logger = logging.getLogger(__name__)


async def claim_task(engine: AsyncEngine):
    async with engine.begin() as conn:
        # Keep the row lock only until both status updates are committed.
        row = await conn.execute(text("""
            SELECT t.id, t.workflow_run_id, t.input
            FROM task_runs t
            JOIN workflow_runs w ON w.id = t.workflow_run_id
            WHERE t.status = 'pending' AND w.status = 'pending'
              AND t.name = 'extract_skills'
            ORDER BY w.created_at, t.id
            LIMIT 1 FOR UPDATE OF t SKIP LOCKED
        """))
        task = row.mappings().one_or_none()
        if task is None:
            return None

        await conn.execute(
            text("UPDATE task_runs SET status = 'running', attempt = attempt + 1 WHERE id = :id"),
            {"id": task["id"]},
        )
        await conn.execute(
            text("UPDATE workflow_runs SET status = 'running' WHERE id = :id"),
            {"id": task["workflow_run_id"]},
        )
        return task


async def run_once(engine: AsyncEngine) -> bool:
    task = await claim_task(engine)
    if task is None:
        return False

    try:
        result = extract_skills(task["input"]["text"])
        error = None
    except Exception as exc:
        logger.exception("Task %s failed", task["id"])
        result = None
        error = type(exc).__name__

    status = "failed" if error else "succeeded"
    async with engine.begin() as conn:
        update_task = text("""
            UPDATE task_runs SET status = :status, result = :result, error = :error
            WHERE id = :id
        """).bindparams(bindparam("result", type_=JSONB(none_as_null=True)))
        await conn.execute(
            update_task,
            {"id": task["id"], "status": status, "result": result, "error": error},
        )
        # In v0.1 each workflow has exactly one task.
        await conn.execute(
            text("UPDATE workflow_runs SET status = :status, finished_at = now() WHERE id = :id"),
            {"id": task["workflow_run_id"], "status": status},
        )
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
