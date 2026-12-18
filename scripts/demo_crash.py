"""Run a crash recovery demonstration on a disposable Compose network."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

API = "http://127.0.0.1:8000"


def run_compose():
    # A unique project isolates both the database and cleanup from local workers.
    compose = [
        "docker", "compose", "-p", f"durableflow-demo-{uuid4().hex[:12]}",
        "-f", "compose.demo.yaml",
    ]
    root = Path(__file__).resolve().parents[1]
    try:
        subprocess.run(
            [*compose, "up", "--build", "--abort-on-container-exit", "--exit-code-from", "demo"],
            cwd=root, check=True,
        )
    finally:
        subprocess.run([*compose, "down", "--volumes"], cwd=root, check=True)


def request(path, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = Request(API + path, data=data, headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=5) as response:
        return json.load(response)


async def consume(run_id, crash):
    from durableflow import worker
    from durableflow.db import create_engine

    if crash:
        persist = worker.persist_report

        async def commit_then_exit(engine, task, content):
            saved = await persist(engine, task, content)
            if saved is None:
                raise RuntimeError("Réservation perdue avant écriture")
            # This hook exists only in the first child process.
            os._exit(73)

        worker.persist_report = commit_then_exit

    engine = create_engine()
    try:
        while True:
            worked = await worker.run_once(engine, run_id)
            if worked and not crash:
                return
            if not worked:
                await asyncio.sleep(0.25)
    finally:
        await engine.dispose()


async def reports(task_id):
    from sqlalchemy import text
    from durableflow.db import create_engine

    engine = create_engine()
    try:
        async with engine.connect() as conn:
            rows = await conn.execute(
                text("SELECT id, content FROM reports WHERE task_run_id = :id"),
                {"id": task_id},
            )
            return [(str(row.id), row.content) for row in rows]
    finally:
        await engine.dispose()


def demonstrate():
    created = request("/workflows", {
        "name": "candidate_report",
        "input": {"text": "Python et Docker"},
    })
    run_id = created["id"]
    path = f"/workflows/{run_id}"
    command = [sys.executable, __file__, "--worker", run_id]
    print(f"Workflow {run_id} soumis. Le premier worker traite les trois tâches.")
    first = subprocess.run([*command, "--crash"], timeout=40)
    if first.returncode != 73:
        raise RuntimeError(f"Arrêt inattendu du premier worker ({first.returncode})")

    run = request(path)
    task = next(t for t in run["tasks"] if t["name"] == "save_report")
    task_id = UUID(task["id"])
    initial = asyncio.run(reports(task_id))
    if len(initial) != 1 or task["status"] != "running" or task["result"] is not None:
        raise RuntimeError("La panne doit survenir après le commit et avant la confirmation")
    report_id, content = initial[0]
    print(f"Rapport {report_id} enregistré. Le premier worker a quitté avant confirmation.")
    print("Le second worker attend l’expiration de la réservation puis reprend la tâche.")
    subprocess.run(command, timeout=45, check=True)

    recovered = request(path)
    tasks = {t["name"]: t for t in recovered["tasks"]}
    counts = {name: task["attempt"] for name, task in tasks.items()}
    expected = {"read_candidate": 1, "extract_skills": 1, "save_report": 2}
    for name in expected:
        print(f"{name} = {counts[name]} tentative(s)")
    if recovered["status"] != "succeeded" or counts != expected:
        raise RuntimeError("État final ou nombre de tentatives incorrect")
    saved = tasks["save_report"]
    if [a["status"] for a in saved["attempts"]] != ["expired", "succeeded"]:
        raise RuntimeError("Historique de reprise incorrect")
    if asyncio.run(reports(task_id)) != initial or content != {"skills": ["Python", "Docker"]}:
        raise RuntimeError("Rapport manquant, modifié ou dupliqué")
    if saved["result"] != {"report_id": report_id, **content}:
        raise RuntimeError("L’API doit retourner le rapport initial")
    print(f"SUCCÈS — un seul rapport, identifiant conservé {report_id}")


def run_demo():
    subprocess.run(["alembic", "upgrade", "head"], check=True)
    server = subprocess.Popen([sys.executable, "-m", "uvicorn", "durableflow.api:app"])
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and server.poll() is None:
            try:
                if request("/health") == {"database": "ok"}:
                    break
            except OSError:
                time.sleep(0.25)
        else:
            raise RuntimeError("API indisponible")
        demonstrate()
    finally:
        server.terminate()
        server.wait(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inside-compose", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--worker", type=UUID, help=argparse.SUPPRESS)
    parser.add_argument("--crash", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.worker:
        asyncio.run(consume(args.worker, args.crash))
    elif args.inside_compose:
        run_demo()
    else:
        run_compose()
