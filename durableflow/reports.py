from uuid import UUID, uuid4

from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import AsyncConnection


async def get_or_create_report(conn: AsyncConnection, task_id: UUID, content: dict) -> dict:
    insert = text("""
        INSERT INTO reports (id, task_run_id, content)
        VALUES (:id, :task_id, :content)
        ON CONFLICT (task_run_id) DO NOTHING
        RETURNING id, content
    """).bindparams(bindparam("content", type_=JSONB))
    row = await conn.execute(insert, {"id": uuid4(), "task_id": task_id, "content": content})
    report = row.one_or_none()
    if report is None:
        # A previous attempt committed before it could acknowledge success.
        existing = await conn.execute(
            text("SELECT id, content FROM reports WHERE task_run_id = :task_id"),
            {"task_id": task_id},
        )
        report = existing.one()
    return {**report.content, "report_id": str(report.id)}
