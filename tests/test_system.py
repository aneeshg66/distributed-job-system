import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client():
    from manager.main import app as manager_app
    return TestClient(manager_app)


class TestSystem:
    def test_get_system_state(self, client):
        r = client.get("/system/state")
        assert r.status_code == 200
        data = r.json()
        assert "system_paused" in data

    def test_stop_system(self, client):
        r = client.post("/system/stop")
        assert r.status_code == 200
        assert r.json() == {"paused": True}

        r = client.get("/system/state")
        assert r.json()["system_paused"] is True

    def test_continue_system(self, client):
        r = client.post("/system/continue")
        assert r.status_code == 200
        assert r.json() == {"paused": False}

        r = client.get("/system/state")
        assert r.json()["system_paused"] is False

    def test_clear_workers(self, client):
        r = client.post("/workers/clear")
        assert r.status_code == 200
        body = r.json()
        assert body["ok"] is True
