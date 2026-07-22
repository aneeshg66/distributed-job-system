import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client():
    from manager.main import app as manager_app
    return TestClient(manager_app)


class TestWorkers:
    def test_get_worker_status(self, client):
        r = client.get("/workers/status")
        assert r.status_code == 200
        data = r.json()
        assert "counts" in data
        assert "workers" in data
        assert set(data["counts"].keys()) == {"active", "idle", "stale"}

    def test_get_worker_logs(self, client):
        r = client.get("/workers/logs")
        assert r.status_code == 200
        assert isinstance(r.json(), list)

    def test_heartbeat(self, client):
        r = client.post("/workers/heartbeat", json={"worker_id": 1})
        assert r.status_code == 200
        assert r.json() == {"ok": True}

    def test_worker_log(self, client):
        r = client.post("/workers/log", json={"worker_id": 1, "level": "info", "message": "test"})
        assert r.status_code == 200
        assert r.json() == {"ok": True}
