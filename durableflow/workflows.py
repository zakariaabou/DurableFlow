from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, StringConstraints
from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB

router = APIRouter(prefix="/workflows", tags=["workflows"])


class SkillsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class WorkflowRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: Literal["extract_skills"]
    input: SkillsInput


@router.post("", status_code=202)
async def submit_workflow(payload: WorkflowRequest, request: Request):
    run_id = uuid4()
    async with request.app.state.engine.begin() as conn:
        await conn.execute(
            text("INSERT INTO workflow_runs (id, name) VALUES (:id, :name)"),
            {"id": run_id, "name": payload.name},
        )
        insert_task = text(
            "INSERT INTO task_runs (id, workflow_run_id, name, input) "
            "VALUES (:id, :run_id, :name, :input)"
        ).bindparams(bindparam("input", type_=JSONB))
        await conn.execute(insert_task, {
            "id": uuid4(), "run_id": run_id,
            "name": payload.name, "input": payload.input.model_dump(),
        })
    return {"id": run_id, "status": "pending"}


@router.get("/{run_id}")
async def get_workflow(run_id: UUID, request: Request):
    # A single query keeps workflow and task statuses in the same snapshot.
    query = text("""
        SELECT w.id, w.name, w.status, w.created_at, w.finished_at,
               t.id AS task_id, t.name AS task_name, t.status AS task_status,
               t.input, t.result, t.error, t.attempt
        FROM workflow_runs w
        LEFT JOIN task_runs t ON t.workflow_run_id = w.id
        WHERE w.id = :id ORDER BY t.id
    """)
    async with request.app.state.engine.connect() as conn:
        rows = (await conn.execute(query, {"id": run_id})).all()
    if not rows:
        raise HTTPException(404, detail="Workflow not found")

    run = rows[0]
    return {
        "id": run.id,
        "name": run.name,
        "status": run.status,
        "created_at": run.created_at,
        "finished_at": run.finished_at,
        "tasks": [
            {
                "id": row.task_id,
                "name": row.task_name,
                "status": row.task_status,
                "input": row.input,
                "result": row.result,
                "error": row.error,
                "attempt": row.attempt,
            }
            for row in rows if row.task_id is not None
        ],
    }
