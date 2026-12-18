import asyncio
import multiprocessing
import os
import time
from uuid import UUID

from fastapi.testclient import TestClient
from sqlalchemy import text

from durableflow import worker
from durableflow.api import app
from durableflow.db import create_engine
from durableflow.leases import renew


def submit(client, name="extract_skills"):
    response = client.post("/workflows", json={"name": name, "input": {"text": "Python"}})
    assert response.status_code == 202
    return UUID(response.json()["id"])


def run_worker(run_id, block):
    if block:
        # Simulate a long synchronous task without changing production handlers.
        worker.execute_task = lambda name, inputs, stopped: stopped.wait(120)

    async def consume():
        engine = create_engine()
        try:
            while not await worker.run_once(engine, run_id):
                await asyncio.sleep(0.2)
        finally:
            await engine.dispose()

    asyncio.run(consume())


def test_kill_worker_and_recover():
    ctx = multiprocessing.get_context("spawn")
    with TestClient(app) as client:
        run_id = submit(client)
        url = f"/workflows/{run_id}"
        first = ctx.Process(target=run_worker, args=(run_id, True))
        second = ctx.Process(target=run_worker, args=(run_id, False))
        first.start()
        try:
            initial = None
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                task = client.get(url).json()["tasks"][0]
                expiry = task["lease_expires_at"]
                if expiry and initial and expiry != initial:
                    break
                initial = expiry
                time.sleep(0.2)
            else:
                raise AssertionError("No heartbeat observed")

            second.start()
            first.kill()
            first.join(timeout=5)
            second.join(timeout=35)
            assert second.exitcode == 0
        finally:
            for process in (first, second):
                if process.is_alive():
                    process.kill()
                    process.join(timeout=5)

        run = client.get(url).json()
        assert run["status"] == "succeeded"
        task = run["tasks"][0]
        assert task["result"] == ["Python"]
        lost, recovered = task["attempts"]
        assert lost["status"] == "expired"
        assert recovered["status"] == "succeeded"
        assert lost["worker_id"] != recovered["worker_id"]


async def make_due(engine, task):
    async with engine.begin() as conn:
        await conn.execute(
            text("UPDATE task_runs SET next_attempt_at = now() WHERE id = :id"), task
        )


async def exercise_stale_report(run_id):
    engine = create_engine()
    try:
        assert await worker.run_once(engine, run_id)
        assert await worker.run_once(engine, run_id)
        claims = await asyncio.gather(
            worker.claim_task(engine, run_id), worker.claim_task(engine, run_id)
        )
        old, = [claim for claim in claims if claim is not None]
        assert old["name"] == "save_report"
        async with engine.begin() as conn:
            await conn.execute(
                text("UPDATE task_runs SET lease_expires_at = now() WHERE id = :id"), old
            )
        assert not await renew(engine, old)
        assert not await worker.finish_task(engine, old, {"skills": []})
        assert await worker.claim_task(engine, run_id) is None
        await make_due(engine, old)
        new = await worker.claim_task(engine, run_id)
        assert new["lease_token"] != old["lease_token"]
        assert not await worker.finish_task(engine, old, {"skills": []})
        assert not await renew(engine, old)
        assert await worker.finish_task(engine, new, {"skills": ["Python"]})
        async with engine.connect() as conn:
            assert await conn.scalar(
                text("SELECT count(*) FROM reports WHERE task_run_id = :id"), old
            ) == 1
    finally:
        await engine.dispose()


def test_stale_worker_cannot_write_report():
    with TestClient(app) as client:
        run_id = submit(client, "candidate_report")
        asyncio.run(exercise_stale_report(run_id))
        tasks = client.get(f"/workflows/{run_id}").json()["tasks"]
        assert sorted(t["attempt"] for t in tasks) == [1, 1, 2]


async def exhaust_retries(run_id):
    engine = create_engine()
    try:
        for attempt in range(1, 4):
            task = await worker.claim_task(engine, run_id)
            assert task["attempt"] == attempt
            await worker.finish_task(engine, task, None, "TimeoutError", retryable=True)
            async with engine.connect() as conn:
                delay = await conn.scalar(text("""
                    SELECT extract(epoch FROM t.next_attempt_at - a.finished_at)
                    FROM task_runs t JOIN task_attempts a ON a.task_id = t.id
                    WHERE t.id = :id AND a.attempt = :attempt
                """), task)
            if attempt < 3:
                assert delay >= 2 ** (attempt - 1)
                await make_due(engine, task)
            else:
                assert delay is None
        assert await worker.claim_task(engine, run_id) is None
    finally:
        await engine.dispose()


def test_retry_limit():
    with TestClient(app) as client:
        run_id = submit(client)
        asyncio.run(exhaust_retries(run_id))
        run = client.get(f"/workflows/{run_id}").json()
        assert run["status"] == "failed"
        assert len(run["tasks"][0]["attempts"]) == 3


def crash_after_report_commit(run_id):
    persist = worker.persist_report

    async def persist_then_exit(engine, task, content):
        report = await persist(engine, task, content)
        assert report is not None
        # Kill only this spawned test process, before finish_task can acknowledge.
        os._exit(73)

    worker.persist_report = persist_then_exit
    run_worker(run_id, block=False)


async def read_reports(task_id):
    engine = create_engine()
    try:
        async with engine.connect() as conn:
            rows = await conn.execute(
                text("SELECT id, content FROM reports WHERE task_run_id = :task_id"),
                {"task_id": task_id},
            )
            return [(str(row.id), row.content) for row in rows]
    finally:
        await engine.dispose()


async def run_parents(run_id):
    engine = create_engine()
    try:
        assert await worker.run_once(engine, run_id)
        assert await worker.run_once(engine, run_id)
    finally:
        await engine.dispose()


def run_process(target, args, expected_exit):
    process = multiprocessing.get_context("spawn").Process(target=target, args=args)
    process.start()
    try:
        process.join(timeout=40)
        assert process.exitcode == expected_exit
    finally:
        if process.is_alive():
            process.kill()
            process.join(timeout=5)


def test_crash_after_report_commit():
    with TestClient(app) as client:
        run_id = submit(client, "candidate_report")
        url = f"/workflows/{run_id}"
        asyncio.run(run_parents(run_id))
        run_process(crash_after_report_commit, (run_id,), expected_exit=73)

        interrupted = client.get(url).json()
        pending = next(t for t in interrupted["tasks"] if t["name"] == "save_report")
        assert pending["status"] == "running"
        assert pending["result"] is None
        task_id = UUID(pending["id"])
        original, = asyncio.run(read_reports(task_id))
        assert original[1] == {"skills": ["Python"]}

        run_process(run_worker, (run_id, False), expected_exit=0)
        recovered = client.get(url).json()
        assert recovered["status"] == "succeeded"
        tasks = {t["name"]: t for t in recovered["tasks"]}
        assert {name: task["attempt"] for name, task in tasks.items()} == {
            "read_candidate": 1,
            "extract_skills": 1,
            "save_report": 2,
        }
        saved = tasks["save_report"]
        assert [a["status"] for a in saved["attempts"]] == ["expired", "succeeded"]
        assert saved["result"] == {"report_id": original[0], **original[1]}
        assert asyncio.run(read_reports(task_id)) == [original]
