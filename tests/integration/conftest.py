"""Integration tests: the real manager app against real Postgres and Redis.

They use their own database (job_system_test) and Redis DB 1, because every
test starts by clearing all jobs. Skipped when Postgres isn't reachable.
"""
import os
import socket

import pytest

os.environ["DB_NAME"] = os.getenv("TEST_DB_NAME", "job_system_test")
os.environ["REDIS_URL"] = os.getenv("TEST_REDIS_URL", "redis://127.0.0.1:6379/1")
os.environ["WORKER_STALE_S"] = "2"
os.environ["REAPER_INTERVAL_S"] = "0.5"
os.environ["RATE_LIMIT_MAX"] = "10000"


def _reachable(host, port):
    try:
        with socket.create_connection((host, int(port)), timeout=2):
            return True
    except OSError:
        return False


@pytest.fixture(scope="session")
def client():
    if not _reachable(os.environ["DB_HOST"], os.environ["DB_PORT"]):
        pytest.skip("Postgres not reachable; start it with `docker compose up -d postgres redis`")
    from fastapi.testclient import TestClient
    from manager.main import app

    with TestClient(app) as c:
        yield c


@pytest.fixture(autouse=True)
def clean(client):
    client.post("/jobs/clear")
    client.post("/workers/clear")
