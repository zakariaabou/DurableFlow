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
    async with request.app.state.engine.connect() as conn:
        run = (await conn.execute(
            text("SELECT id, name, status, created_at, finished_at FROM workflow_runs WHERE id = :id"),
            {"id": run_id},
        )).mappings().one_or_none()
        if run is None:
            raise HTTPException(404, detail="Workflow not found")

        tasks = (await conn.execute(
            text("SELECT id, name, status, input, result, error, attempt "
                 "FROM task_runs WHERE workflow_run_id = :id ORDER BY id"),
            {"id": run_id},
        )).mappings().all()
    return {**run, "tasks": [dict(task) for task in tasks]}
