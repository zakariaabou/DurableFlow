import socket

from fastapi.testclient import TestClient

from durableflow.api import app


def test_health_with_postgres():
    with TestClient(app) as client:
        response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"database": "ok"}


def test_health_when_connection_is_refused(monkeypatch):
    # Reserve a local port without listening for connections.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        monkeypatch.setenv(
            "DATABASE_URL", f"postgresql+asyncpg://test@127.0.0.1:{port}/test"
        )
        with TestClient(app) as client:
            response = client.get("/health")
    assert response.status_code == 503
    assert response.json() == {"detail": "Database unavailable"}
