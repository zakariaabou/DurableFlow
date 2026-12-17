"""Run against the isolated Compose stack in CI."""

import subprocess
import time

import httpx

API = "http://127.0.0.1:8000"


def wait_for_api():
    for _ in range(60):
        try:
            if httpx.get(f"{API}/health", timeout=2).status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(0.5)
    raise AssertionError("API unavailable")


def get_run(url):
    response = httpx.get(url)
    response.raise_for_status()
    return response.json()


def main():
    wait_for_api()
    response = httpx.post(f"{API}/workflows", json={
        "name": "extract_skills",
        "input": {"text": "Python, FastAPI et PostgreSQL"},
    })
    assert response.status_code == 202
    url = f"{API}/workflows/{response.json()['id']}"
    for _ in range(60):
        run = get_run(url)
        if run["status"] in ("succeeded", "failed"):
            break
        time.sleep(0.5)

    assert run["status"] == "succeeded", run
    task, = run["tasks"]
    assert task["status"] == "succeeded"
    assert task["result"] == ["Python", "FastAPI", "PostgreSQL"]
    assert task["attempt"] == 1
    assert run["finished_at"] is not None
    subprocess.run(["docker", "compose", "restart", "api", "worker"], check=True)
    wait_for_api()
    assert get_run(url) == run


if __name__ == "__main__":
    main()
