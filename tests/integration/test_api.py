import base64


def test_health(client):
    assert client.get("/health").json() == {"ok": True}
    assert client.get("/health/live").json() == {"status": "live"}
    assert client.get("/health/ready").json() == {"status": "ready"}


def test_create_job_validates_handler_and_payload(client):
    assert client.post("/jobs", json={"handler": "nope", "payload_b64": "aGk="}).status_code == 422
    assert client.post("/jobs", json={"handler": "logs.parse", "payload_b64": "not base64!"}).status_code == 422
    r = client.post("/jobs", json={"handler": "logs.parse", "payload_b64": base64.b64encode(b"x").decode()})
    assert r.status_code == 200 and r.json()["status"] == "pending"


def test_stats_include_blast_radius(client):
    data = client.get("/stats").json()
    for key in ("total_jobs", "quarantined_jobs", "failed_jobs", "fleet_crashes_per_poison_job",
                "retry_only_fleet_crashes_per_poison_job", "system_paused"):
        assert key in data


def test_pause_and_resume(client):
    assert client.post("/system/stop").json() == {"paused": True}
    assert client.get("/system/state").json()["system_paused"] is True
    assert client.post("/system/continue").json() == {"paused": False}


def test_worker_register_heartbeat_and_status(client):
    wid = client.post("/workers/register", json={"host": "host-z", "pool": "canary"}).json()["worker_id"]
    assert client.post("/workers/heartbeat", json={"worker_id": wid, "host": "host-z", "pool": "canary"}).json() == {"ok": True}
    workers = client.get("/workers/status").json()["workers"]
    assert {"id": wid, "host": "host-z", "pool": "canary"}.items() <= next(w for w in workers if w["id"] == wid).items()
    assert client.post("/workers/log", json={"worker_id": wid, "message": "hi"}).json() == {"ok": True}
