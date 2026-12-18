import asyncio
import os
import socket
from threading import Event
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

LEASE_SECONDS = 15
HEARTBEAT_SECONDS = 5


async def reserve(conn: AsyncConnection, task: dict):
    task["lease_token"] = uuid4()
    task["attempt"] += 1
    await conn.execute(
        text("""
            UPDATE task_runs SET status = 'running', attempt = :attempt,
                lease_token = :lease_token, error = NULL, next_attempt_at = NULL,
                lease_expires_at = clock_timestamp() + :seconds * interval '1 second'
            WHERE id = :id
        """),
        {**task, "seconds": LEASE_SECONDS},
    )
    await conn.execute(
        text("""
            INSERT INTO task_attempts (task_id, attempt, worker_id, status, started_at)
            VALUES (:id, :attempt, :worker, 'running', clock_timestamp())
        """),
        {**task, "worker": f"{socket.gethostname()}:{os.getpid()}"},
    )


async def renew(engine: AsyncEngine, task: dict) -> bool:
    async with engine.begin() as conn:
        result = await conn.execute(
            text("""
                UPDATE task_runs
                SET lease_expires_at = clock_timestamp() + :seconds * interval '1 second'
                WHERE id = :id AND status = 'running' AND lease_token = :lease_token
                  AND lease_expires_at > clock_timestamp()
            """),
            {**task, "seconds": LEASE_SECONDS},
        )
        return result.rowcount == 1


async def heartbeat(engine: AsyncEngine, task: dict, stopped: Event):
    while True:
        await asyncio.sleep(HEARTBEAT_SECONDS)
        if not await renew(engine, task):
            stopped.set()
            return


async def close_attempt(conn: AsyncConnection, task: dict, status: str, error: str | None):
    await conn.execute(
        text("""
            UPDATE task_attempts SET status = :outcome, error = :reason, finished_at = clock_timestamp()
            WHERE task_id = :id AND attempt = :attempt
        """),
        {**task, "outcome": status, "reason": error},
    )


async def schedule_retry(conn: AsyncConnection, task: dict, error: str) -> bool:
    if task["attempt"] >= task["max_attempts"]:
        return False

    # Each manual retry grants three new attempts, keeping the lifetime counter.
    remaining = task["max_attempts"] - task["attempt"]
    delay = 1 if remaining >= 2 else 2
    result = await conn.execute(
        text("""
            UPDATE task_runs SET status = 'pending', lease_token = NULL, lease_expires_at = NULL,
                next_attempt_at = clock_timestamp() + :delay * interval '1 second', error = :reason
            WHERE id = :id AND NOT EXISTS (
                SELECT 1 FROM task_runs WHERE workflow_run_id = :workflow_run_id AND status = 'failed'
            )
        """),
        {**task, "delay": delay, "reason": error},
    )
    return result.rowcount == 1
