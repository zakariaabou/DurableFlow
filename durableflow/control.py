from uuid import UUID

from fastapi import APIRouter, HTTPException, Request
from sqlalchemy import text

from durableflow.notifications import notify

router = APIRouter(prefix="/workflows", tags=["control"])


async def lock_run(conn, run_id):
    status = await conn.scalar(
        text("SELECT status FROM workflow_runs WHERE id = :id FOR UPDATE"),
        {"id": run_id},
    )
    if status is None:
        raise HTTPException(404, "Workflow not found")
    return status


@router.post("/{run_id}/cancel")
async def cancel(run_id: UUID, request: Request):
    params = {"id": run_id}
    async with request.app.state.engine.begin() as conn:
        status = await lock_run(conn, run_id)
        if status == "cancelled":
            return {"status": status}
        if status not in ("pending", "running"):
            raise HTTPException(409, "Workflow already finished")
        await conn.execute(text("""
            UPDATE task_attempts a SET status = 'cancelled', finished_at = clock_timestamp()
            FROM task_runs t WHERE t.workflow_run_id = :id AND a.task_id = t.id
            AND a.attempt = t.attempt AND a.status = 'running'
        """), params)
        await conn.execute(text("""
            UPDATE task_runs SET status = 'cancelled', lease_token = NULL,
                lease_expires_at = NULL, next_attempt_at = NULL
            WHERE workflow_run_id = :id AND status IN ('pending', 'running')
        """), params)
        await conn.execute(text("""
            UPDATE workflow_runs SET status = 'cancelled', finished_at = clock_timestamp()
            WHERE id = :id
        """), params)
    return {"status": "cancelled"}


@router.get("/dead-letter")
async def dead_letter(request: Request):
    async with request.app.state.engine.connect() as conn:
        result = await conn.execute(text("""
            SELECT t.workflow_run_id, t.id AS task_id, t.name, t.attempt, t.error
            FROM task_runs t JOIN workflow_runs w ON w.id = t.workflow_run_id
            WHERE t.status = 'failed' AND w.status = 'failed'
            ORDER BY w.finished_at DESC, t.id
        """))
        return [dict(row) for row in result.mappings()]


@router.post("/{run_id}/retry", status_code=202)
async def retry(run_id: UUID, request: Request):
    params = {"id": run_id}
    async with request.app.state.engine.begin() as conn:
        if await lock_run(conn, run_id) != "failed":
            raise HTTPException(409, "Only failed workflows can be retried")
        await conn.execute(text("""
            UPDATE task_runs SET status = 'pending', error = NULL,
                max_attempts = attempt + 3, next_attempt_at = NULL
            WHERE workflow_run_id = :id AND status IN ('failed', 'skipped')
        """), params)
        await conn.execute(text("""
            UPDATE workflow_runs SET status = 'pending', finished_at = NULL WHERE id = :id
        """), params)
    await notify()
    return {"id": run_id, "status": "pending"}
