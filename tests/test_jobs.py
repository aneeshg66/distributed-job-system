import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client():
    from manager.main import app as manager_app
    return TestClient(manager_app)


class TestJobs:
    def test_create_job(self, client):
        r = client.post("/jobs", json={"total_steps": 5})
        assert r.status_code == 200
        body = r.json()
        assert "job_id" in body
        assert body["job_id"] > 0

    def test_create_job_invalid_steps(self, client):
        r = client.post("/jobs", json={"total_steps": 0})
        assert r.status_code == 422

    def test_get_job_progress(self, client):
        r = client.get("/jobs/progress")
        assert r.status_code == 200
        assert isinstance(r.json(), list)

    def test_clear_jobs(self, client):
        r = client.post("/jobs/clear")
        assert r.status_code == 200
        assert r.json() == {"ok": True}

    def test_stats(self, client):
        r = client.get("/stats")
        assert r.status_code == 200
        data = r.json()
        assert "total_jobs" in data
        assert "pending_jobs" in data
        assert "running_jobs" in data
        assert "completed_jobs" in data
        assert "total_workers" in data
        assert "system_paused" in data
