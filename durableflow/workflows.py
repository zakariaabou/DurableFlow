from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, ConfigDict, StringConstraints
from sqlalchemy import bindparam, text
from sqlalchemy.dialects.postgresql import JSONB

from durableflow.definitions import WORKFLOWS, execution_order

from durableflow.notifications import notify

router = APIRouter(prefix="/workflows", tags=["workflows"])


class SkillsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    text: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class WorkflowRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: Literal["extract_skills", "candidate_report", "candidate_summary"]
    input: SkillsInput


@router.post("", status_code=202)
async def submit_workflow(payload: WorkflowRequest, request: Request):
    graph = WORKFLOWS[payload.name]
    try:
        order = execution_order(graph)
    except ValueError as exc:
        raise HTTPException(422, detail="Invalid workflow dependencies") from exc

    run_id = uuid4()
    ids = {name: uuid4() for name in order}
    async with request.app.state.engine.begin() as conn:
        await conn.execute(
            text("INSERT INTO workflow_runs (id, name) VALUES (:id, :name)"),
            {"id": run_id, "name": payload.name},
        )
        insert_task = text(
            "INSERT INTO task_runs (id, workflow_run_id, name, input) "
            "VALUES (:id, :run_id, :name, :input)"
        ).bindparams(bindparam("input", type_=JSONB))
        tasks = [
            {
                "id": ids[name],
                "run_id": run_id,
                "name": name,
                "input": {} if graph[name] else payload.input.model_dump(),
            }
            for name in order
        ]
        await conn.execute(insert_task, tasks)
        edges = [
            {"task": ids[name], "parent": ids[parent]}
            for name in order
            for parent in graph[name]
        ]
        if edges:
            await conn.execute(
                text("INSERT INTO task_dependencies (task_id, parent_id) VALUES (:task, :parent)"),
                edges,
            )
    await notify()
    return {"id": run_id, "status": "pending"}


@router.get("/{run_id}")
async def get_workflow(run_id: UUID, request: Request):
    # A single query keeps workflow and task statuses in the same snapshot.
    query = text("""
        SELECT w.id, w.name, w.status, w.created_at, w.finished_at,
               t.id AS task_id, t.name AS task_name, t.status AS task_status,
               t.input, t.result, t.error, t.attempt, t.max_attempts,
               t.lease_expires_at, t.next_attempt_at,
               COALESCE((
                   SELECT jsonb_agg(to_jsonb(a) - 'task_id' ORDER BY a.attempt)
                   FROM task_attempts a WHERE a.task_id = t.id
               ), '[]'::jsonb) AS attempts,
               ARRAY(SELECT p.name FROM task_dependencies d
                     JOIN task_runs p ON p.id = d.parent_id
                     WHERE d.task_id = t.id ORDER BY p.name) AS parents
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
                "attempts": row.attempts,
                "max_attempts": row.max_attempts,
                "lease_expires_at": row.lease_expires_at,
                "next_attempt_at": row.next_attempt_at,
                "depends_on": row.parents,
            }
            for row in rows if row.task_id is not None
        ],
    }
