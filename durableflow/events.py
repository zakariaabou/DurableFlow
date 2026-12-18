import asyncio
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.encoders import jsonable_encoder
from sqlalchemy import text

router = APIRouter(prefix="/workflows", tags=["events"])


async def read_events(engine, run_id: UUID, after: int):
    async with engine.connect() as conn:
        result = await conn.execute(
            text("""
                SELECT id, task_id, name, status, attempt, error, recorded_at
                FROM workflow_events
                WHERE workflow_run_id = :run AND id > :after
                ORDER BY id LIMIT 100
            """),
            {"run": run_id, "after": after},
        )
        return [dict(row) for row in result.mappings()]


async def exists(engine, run_id: UUID):
    async with engine.connect() as conn:
        return await conn.scalar(
            text("SELECT EXISTS (SELECT 1 FROM workflow_runs WHERE id = :id)"),
            {"id": run_id},
        )


@router.get("/{run_id}/events")
async def history(run_id: UUID, request: Request, after: int = Query(0, ge=0)):
    engine = request.app.state.engine
    if not await exists(engine, run_id):
        raise HTTPException(404, "Workflow not found")
    return await read_events(engine, run_id, after)


@router.get("/{run_id}/replay")
async def replay(run_id: UUID, request: Request):
    # Derive the latest workflow and task statuses exclusively from the log.
    state = {"tasks": {}}
    cursor = 0
    while events := await read_events(request.app.state.engine, run_id, cursor):
        for event in events:
            if event["task_id"] is None:
                state["status"] = event["status"]
            else:
                state["tasks"][event["name"]] = event["status"]
            cursor = event["id"]
    if not cursor:
        raise HTTPException(404, "Workflow not found")
    return {**state, "last_event_id": cursor}


@router.websocket("/{run_id}/ws")
async def stream(websocket: WebSocket, run_id: UUID, after: int = Query(0, ge=0)):
    engine = websocket.app.state.engine
    if not await exists(engine, run_id):
        await websocket.close(code=1008)
        return
    await websocket.accept()
    try:
        while True:
            events = await read_events(engine, run_id, after)
            for event in events:
                await websocket.send_json(jsonable_encoder(event))
                after = event["id"]
            if not events:
                try:
                    message = await asyncio.wait_for(websocket.receive(), timeout=0.5)
                    if message["type"] == "websocket.disconnect":
                        return
                except TimeoutError:
                    continue
    except WebSocketDisconnect:
        return
