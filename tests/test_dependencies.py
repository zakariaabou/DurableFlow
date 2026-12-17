import asyncio
from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text

from durableflow.api import app
from durableflow.db import create_engine
from durableflow.definitions import WORKFLOWS
from durableflow.tasks import execute_task
from durableflow.worker import claim_task, finish_task

PAYLOAD = {"name": "candidate_summary", "input": {"text": "Python et Docker"}}


@pytest.mark.parametrize("graph", [
    {"a": ("b",), "b": ("a",)},
    {"a": ("missing",)},
])
def test_invalid_graph_is_rejected(monkeypatch, graph):
    monkeypatch.setitem(WORKFLOWS, "candidate_summary", graph)
    with TestClient(app) as client:
        assert client.post("/workflows", json=PAYLOAD).status_code == 422


async def exercise_branches(run_id, fail):
    engine = create_engine()
    try:
        root = await claim_task(engine, run_id)
        assert root["name"] == "read_candidate"
        await finish_task(engine, root, execute_task(root["name"], root["input"]))

        first = await claim_task(engine, run_id)
        second = await claim_task(engine, run_id)
        assert {first["name"], second["name"]} == {"count_words", "extract_skills"}
        if fail:
            await finish_task(engine, first, None, "ExampleError")
        else:
            await finish_task(engine, first, execute_task(first["name"], first["input"]))
        assert await claim_task(engine, run_id) is None
        await finish_task(engine, second, execute_task(second["name"], second["input"]))

        report = await claim_task(engine, run_id)
        if fail:
            assert report is None
            return
        assert report["name"] == "save_report"
        assert report["input"] == {"extract_skills": ["Python", "Docker"], "count_words": 3}
        await finish_task(engine, report, execute_task(report["name"], report["input"]))
        async with engine.connect() as conn:
            saved = await conn.scalar(
                text("SELECT content FROM reports WHERE task_run_id = :id"), {"id": report["id"]}
            )
            assert saved == {"skills": ["Python", "Docker"], "word_count": 3}
    finally:
        await engine.dispose()


@pytest.mark.parametrize("fail", [False, True])
def test_join_waits_for_both_parents(fail):
    with TestClient(app) as client:
        run_id = UUID(client.post("/workflows", json=PAYLOAD).json()["id"])
        asyncio.run(exercise_branches(run_id, fail))
        run = client.get(f"/workflows/{run_id}").json()
    assert run["status"] == ("failed" if fail else "succeeded")
    report = next(t for t in run["tasks"] if t["name"] == "save_report")
    assert report["depends_on"] == ["count_words", "extract_skills"]
    assert report["status"] == ("skipped" if fail else "succeeded")
    assert report["attempt"] == (0 if fail else 1)
