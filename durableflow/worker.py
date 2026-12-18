import asyncio
import logging
from contextlib import suppress
from threading import Event
from uuid import UUID

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from durableflow.db import create_engine
from durableflow.leases import close_attempt, heartbeat, reserve, schedule_retry
from durableflow.notifications import notify, wait_for_work
from durableflow.reports import get_or_create_report
from durableflow.tasks import execute_task

logger = logging.getLogger(__name__)


async def claim_task(engine: AsyncEngine, run_id: UUID | None = None):
    # Claims and completions lock the same workflow row, only during DB updates.
    query = text("""
        SELECT t.id, t.name, t.workflow_run_id, t.input, t.status, t.attempt, t.max_attempts
        FROM task_runs t
        JOIN workflow_runs w ON w.id = t.workflow_run_id
        WHERE w.status IN ('pending', 'running')
          AND (
              (t.status = 'pending' AND (t.next_attempt_at IS NULL OR t.next_attempt_at <= clock_timestamp()))
              OR (t.status = 'running' AND t.lease_expires_at <= clock_timestamp())
          )
          AND (CAST(:run_id AS uuid) IS NULL OR w.id = :run_id)
          AND NOT EXISTS (
              SELECT 1 FROM task_dependencies d
              JOIN task_runs p ON p.id = d.parent_id
              WHERE d.task_id = t.id AND p.status <> 'succeeded'
          )
        ORDER BY t.lease_expires_at NULLS LAST, w.created_at, t.id
        LIMIT 1 FOR UPDATE OF w, t SKIP LOCKED
    """)
    async with engine.begin() as conn:
        row = (await conn.execute(query, {"run_id": run_id})).mappings().one_or_none()
        if row is None:
            return None

        task = dict(row)
        if task["status"] == "running":
            await close_attempt(conn, task, "expired", "LeaseExpired")
            if not await schedule_retry(conn, task, "LeaseExpired"):
                await finalize(conn, task, None, "LeaseExpired")
            return None

        await reserve(conn, task)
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
                UPDATE task_runs SET input = :inputs
                WHERE id = :id
            """).bindparams(bindparam("inputs", type_=JSONB)),
            {"id": task["id"], "inputs": task["input"]},
        )
        await conn.execute(
            text("UPDATE workflow_runs SET status = 'running' WHERE id = :id"),
            {"id": task["workflow_run_id"]},
        )
        return task


async def lock_owned_task(conn: AsyncConnection, task: dict) -> bool:
    await conn.execute(
        text("SELECT id FROM workflow_runs WHERE id = :workflow_run_id FOR UPDATE"),
        task,
    )
    # Validate ownership before any writes, including the report insert.
    owned = await conn.scalar(
        text("""
            SELECT id FROM task_runs
            WHERE id = :id AND status = 'running' AND lease_token = :lease_token
              AND lease_expires_at > clock_timestamp()
            FOR UPDATE
        """),
        task,
    )
    return owned is not None


async def persist_report(engine: AsyncEngine, task: dict, content: dict) -> dict | None:
    async with engine.begin() as conn:
        if not await lock_owned_task(conn, task):
            return None
        return await get_or_create_report(conn, task["id"], content)


async def finish_task(
    engine: AsyncEngine, task: dict, result, error: str | None = None, *, retryable: bool = False
) -> bool:
    if task["name"] == "save_report" and error is None:
        result = await persist_report(engine, task, result)
        if result is None:
            return False

    # The lease may have changed since the report transaction committed.
    async with engine.begin() as conn:
        if not await lock_owned_task(conn, task):
            return False

        await close_attempt(conn, task, "failed" if error else "succeeded", error)
        if error and retryable and await schedule_retry(conn, task, error):
            return True
        await finalize(conn, task, result, error)
        return True


async def finalize(conn, task: dict, result, error: str | None):
    run = {"id": task["workflow_run_id"]}
    await conn.execute(
        text("""
            UPDATE task_runs SET status = :status, result = :result, error = :error,
                lease_token = NULL, lease_expires_at = NULL, next_attempt_at = NULL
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
            UPDATE workflow_runs SET finished_at = clock_timestamp(),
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


async def run_once(engine: AsyncEngine, run_id: UUID | None = None) -> bool:
    task = await claim_task(engine, run_id)
    if task is None:
        return False

    stopped = Event()
    pulse = asyncio.create_task(heartbeat(engine, task, stopped))
    try:
        # Keep the event loop free to renew the lease during synchronous work.
        result = await asyncio.to_thread(execute_task, task["name"], task["input"], stopped)
    except Exception as exc:
        logger.exception("Task %s failed", task["id"])
        await finish_task(
            engine, task, None, type(exc).__name__,
            retryable=isinstance(exc, (TimeoutError, ConnectionError)),
        )
    else:
        if not stopped.is_set() and await finish_task(engine, task, result):
            await notify()
    finally:
        pulse.cancel()
        with suppress(asyncio.CancelledError):
            await pulse
    return True


async def main():
    engine = create_engine()
    try:
        while True:
            if not await run_once(engine):
                await wait_for_work()
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
