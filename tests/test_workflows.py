import asyncio
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from durableflow.api import app
from durableflow.db import create_engine


def test_pending_workflow_survives_api_restart():
    payload = {"name": "extract_skills", "input": {"text": "Python et PostgreSQL"}}
    with TestClient(app) as client:
        created = client.post("/workflows", json=payload)
        assert created.status_code == 202
        run_id = created.json()["id"]

    with TestClient(app) as restarted_client:
        response = restarted_client.get(f"/workflows/{run_id}")

    assert response.status_code == 200
    run = response.json()
    assert run["id"] == run_id
    assert run["status"] == "pending"
    task, = run["tasks"]
    assert task["input"] == payload["input"]
    assert task["status"] == "pending"
    assert task["result"] is None
    assert task["attempt"] == 0


async def row_counts():
    engine = create_engine()
    try:
        async with engine.connect() as conn:
            return (await conn.execute(text(
                "SELECT (SELECT count(*) FROM workflow_runs), (SELECT count(*) FROM task_runs)"
            ))).one()
    finally:
        await engine.dispose()


@pytest.mark.parametrize("payload", [
    {"name": "unknown", "input": {"text": "Python"}},
    {"name": "extract_skills", "input": {"text": "  "}},
    {"name": "extract_skills"},
])
def test_invalid_request_creates_no_rows(payload):
    before = asyncio.run(row_counts())
    with TestClient(app) as client:
        assert client.post("/workflows", json=payload).status_code == 422
    assert asyncio.run(row_counts()) == before


def test_unknown_workflow():
    with TestClient(app) as client:
        assert client.get(f"/workflows/{uuid4()}").status_code == 404
