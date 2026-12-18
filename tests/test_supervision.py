import asyncio
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from durableflow.api import app
from durableflow.db import create_engine
from durableflow.worker import claim_task, finish_task, run_once


@pytest.fixture
def client():
    with TestClient(app) as session:
        yield session


def submit(client):
    payload = {"name": "candidate_report", "input": {"text": "Python et Docker"}}
    response = client.post("/workflows", json=payload)
    assert response.status_code == 202
    return "/workflows/" + response.json()["id"]


def run_db(operation, *args):
    async def execute():
        engine = create_engine()
        try:
            return await operation(engine, *args)
        finally:
            await engine.dispose()
    return asyncio.run(execute())


def assert_replay(client, url):
    run = client.get(url).json()
    replay = client.get(url + "/replay").json()
    assert replay["status"] == run["status"]
    assert replay["tasks"] == {t["name"]: t["status"] for t in run["tasks"]}


def test_cancel_invalidates_running_attempt(client):
    url = submit(client)
    run_id = UUID(url.split("/")[-1])
    task = run_db(claim_task, run_id)
    assert client.post(url + "/cancel").status_code == 200
    assert client.post(url + "/cancel").status_code == 200
    assert not run_db(finish_task, task, "late")
    assert run_db(claim_task, run_id) is None
    run = client.get(url).json()
    assert run["status"] == "cancelled"
    assert all(t["status"] == "cancelled" for t in run["tasks"])
    assert client.post(url + "/retry").status_code == 409
    assert_replay(client, url)


def test_resume_stream_and_replay(client):
    url = submit(client)
    with client.websocket_connect(url + "/ws") as stream:
        first = stream.receive_json()
        assert first["status"] == "pending"
    client.post(url + "/cancel")
    missed = client.get(url + "/events", params={"after": first["id"]}).json()
    assert missed[-1]["status"] == "cancelled"
    with client.websocket_connect(url + "/ws?after=" + str(first["id"])) as stream:
        assert [stream.receive_json() for _ in missed] == missed
    assert_replay(client, url)


def test_retry_preserves_success_and_attempts(client):
    url = submit(client)
    run_id = UUID(url.split("/")[-1])
    assert run_db(run_once, run_id)
    task = run_db(claim_task, run_id)
    assert run_db(finish_task, task, None, "ExampleError")
    failed = client.get("/workflows/dead-letter").json()
    assert any(item["task_id"] == str(task["id"]) for item in failed)
    assert_replay(client, url)
    assert client.post(url + "/retry").status_code == 202
    assert client.post(url + "/retry").status_code == 409
    assert run_db(run_once, run_id)
    assert run_db(run_once, run_id)
    run = client.get(url).json()
    assert run["status"] == "succeeded"
    tasks = {t["name"]: t for t in run["tasks"]}
    assert tasks["read_candidate"]["attempt"] == 1
    retried = tasks["extract_skills"]
    assert retried["id"] == str(task["id"])
    assert retried["max_attempts"] == 4
    assert [a["status"] for a in retried["attempts"]] == ["failed", "succeeded"]
    assert client.post(url + "/cancel").status_code == 409
    assert_replay(client, url)


async def rollback_status(engine, run_id):
    async with engine.connect() as conn:
        await conn.execute(
            text("UPDATE workflow_runs SET status = 'running' WHERE id = :id"), {"id": run_id}
        )
        await conn.rollback()


def test_rollback_leaves_no_event(client):
    url = submit(client)
    before = client.get(url + "/events").json()
    run_db(rollback_status, UUID(url.split("/")[-1]))
    assert client.get(url + "/events").json() == before
    assert client.get(f"/workflows/{uuid4()}/events").status_code == 404
    client.post(url + "/cancel")
