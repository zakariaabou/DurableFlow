import asyncio
from contextlib import asynccontextmanager

from asyncpg import PostgresError
from fastapi import FastAPI, HTTPException, Request
from sqlalchemy.exc import SQLAlchemyError

from durableflow.control import router as control_router
from durableflow.events import router as event_router
from durableflow.db import check_database, create_engine
from durableflow.workflows import router as workflow_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    engine = create_engine()
    app.state.engine = engine
    try:
        yield
    finally:
        await engine.dispose()


app = FastAPI(title="DurableFlow", lifespan=lifespan)
app.include_router(control_router)
app.include_router(event_router)
app.include_router(workflow_router)


@app.get("/health", responses={503: {"description": "Database unavailable"}})
async def health(request: Request) -> dict[str, str]:
    try:
        async with asyncio.timeout(3):
            await check_database(request.app.state.engine)
    except (OSError, PostgresError, SQLAlchemyError) as exc:
        raise HTTPException(503, detail="Database unavailable") from exc
    return {"database": "ok"}
