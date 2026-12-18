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


def submit_and_wait(name):
    response = httpx.post(f"{API}/workflows", json={
        "name": name,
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
    assert all(t["attempt"] == 1 for t in run["tasks"])
    return url, run


def main():
    wait_for_api()
    url, run = submit_and_wait("extract_skills")
    task, = run["tasks"]
    assert task["status"] == "succeeded"
    assert task["result"] == ["Python", "FastAPI", "PostgreSQL"]
    assert task["attempt"] == 1
    assert run["finished_at"] is not None
    report_url, report = submit_and_wait("candidate_report")
    tasks = {t["name"]: t for t in report["tasks"]}
    assert tasks["extract_skills"]["input"]["read_candidate"] == "Python, FastAPI et PostgreSQL"
    assert tasks["save_report"]["result"]["skills"] == task["result"]
    assert tasks["save_report"]["result"]["report_id"]
    _, summary = submit_and_wait("candidate_summary")
    saved = next(t for t in summary["tasks"] if t["name"] == "save_report")
    assert saved["result"]["word_count"] == 4
    assert saved["result"]["skills"] == task["result"]
    subprocess.run(["docker", "compose", "restart", "api", "worker"], check=True)
    wait_for_api()
    assert get_run(url) == run
    assert get_run(report_url) == report
    subprocess.run(["docker", "compose", "stop", "redis"], check=True)
    try:
        fallback_url, fallback = submit_and_wait("candidate_report")
        replay = get_run(f"{fallback_url}/replay")
        assert replay["status"] == fallback["status"]
        assert replay["tasks"] == {t["name"]: t["status"] for t in fallback["tasks"]}
    finally:
        subprocess.run(["docker", "compose", "start", "redis"], check=True)


if __name__ == "__main__":
    main()
