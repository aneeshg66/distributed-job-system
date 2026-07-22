import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client():
    from manager.main import app as manager_app
    return TestClient(manager_app)


class TestHealth:
    def test_health(self, client):
        r = client.get("/health")
        assert r.status_code == 200
        assert r.json() == {"ok": True}

    def test_health_live(self, client):
        r = client.get("/health/live")
        assert r.status_code == 200
        assert r.json() == {"status": "live"}

    def test_health_ready(self, client):
        r = client.get("/health/ready")
        assert r.status_code == 200
        data = r.json()
        assert data["status"] in ("ready", "not_ready")
