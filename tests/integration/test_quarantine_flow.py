"""The attribution pipeline through the API, with the test playing the workers."""
import base64
import time

SIG = "segv@handlers.telemetry:_read_blob"


def submit(client, data: bytes, handler="telemetry.decode"):
    r = client.post("/jobs", json={"handler": handler, "payload_b64": base64.b64encode(data).decode()})
    assert r.status_code == 200, r.text
    return r.json()


def register(client, host, pool="main"):
    return client.post("/workers/register", json={"host": host, "pool": pool}).json()["worker_id"]


def claim(client, worker_id, pool="main", tries=4):
    for _ in range(tries):
        job = client.post("/next-job", json={"worker_id": worker_id, "pool": pool, "wait_ms": 500}).json()
        if job:
            return job
    return {}


def report(client, worker_id, job, kind, signature=None, attempt=None):
    return client.post(f"/jobs/{job['job_id']}/attempts", json={
        "worker_id": worker_id, "attempt": attempt or job["attempt"], "kind": kind, "signature": signature,
        "result": {"ok": True} if kind == "ok" else None,
    })


def status_of(client, job_id):
    return next(j for j in client.get("/jobs/progress").json() if j["id"] == job_id)


def test_success_completes_and_returns_payload(client):
    job_id = submit(client, b"TLM1\x00\x00")["job_id"]
    w = register(client, "host-a")
    job = claim(client, w)
    assert job["job_id"] == job_id and job["attempt"] == 1
    assert base64.b64decode(job["payload_b64"]) == b"TLM1\x00\x00"
    assert report(client, w, job, "ok").json()["action"] == "complete"
    row = status_of(client, job_id)
    assert row["status"] == "completed" and row["step"] == row["total_steps"]


def test_poison_is_isolated_on_canary_then_quarantined(client):
    job_id = submit(client, b"poison-1")["job_id"]
    fleet, canary = register(client, "host-a"), register(client, "canary-1", "canary")

    first = report(client, fleet, claim(client, fleet), "segv", SIG).json()
    assert first["action"] == "canary"
    # The suspect must never come back to the fleet.
    assert claim(client, register(client, "host-b"), tries=1) == {}

    job = claim(client, canary, "canary")
    assert job["job_id"] == job_id and job["attempt"] == 2
    second = report(client, canary, job, "segv", SIG).json()
    assert second["action"] == "quarantine" and second["poison_p"] >= 0.9

    assert status_of(client, job_id)["status"] == "quarantined"
    incident = client.get(f"/incidents/{job_id}").json()
    assert incident["signature"] == SIG and incident["triage_status"] == "pending"
    assert [a["pool"] for a in incident["attempts"]] == ["main", "canary"]
    assert "same signature" in incident["evidence"][-1]["note"]
    stats = client.get("/stats").json()
    assert stats["poison_jobs"] == 1 and stats["fleet_crashes_per_poison_job"] == 1.0


def test_known_signature_and_identical_payload(client):
    test_poison_is_isolated_on_canary_then_quarantined(client)

    # Byte-identical file: quarantined at admission, never reaches a worker.
    dup = submit(client, b"poison-1")
    assert dup["status"] == "quarantined"
    assert client.get(f"/incidents/{dup['job_id']}").json()["triage_status"] == "duplicate"

    # Different file, same crash signature: quarantined on its first crash.
    submit(client, b"poison-2")
    w = register(client, "host-b")
    assert report(client, w, claim(client, w), "segv", SIG).json()["action"] == "quarantine"


def test_crash_burst_on_one_host_is_blamed_on_the_host(client):
    a, b = submit(client, b"job-a")["job_id"], submit(client, b"job-b")["job_id"]
    w1, w2 = register(client, "host-flaky"), register(client, "host-flaky")
    j1, j2 = claim(client, w1), claim(client, w2)
    report(client, w1, j1, "killed", "killed@telemetry.decode")
    second = report(client, w2, j2, "killed", "killed@telemetry.decode").json()
    assert second["action"] == "retry"
    assert second["poison_p"] < 0.1
    assert {status_of(client, a)["status"], status_of(client, b)["status"]} <= {"pending"}


def test_stack_crash_is_judged_even_during_a_burst(client):
    submit(client, b"job-a"), submit(client, b"poison")
    w1, w2 = register(client, "host-e"), register(client, "host-e")
    j1, j2 = claim(client, w1), claim(client, w2)
    report(client, w1, j1, "killed", "killed@telemetry.decode")
    assert report(client, w2, j2, "segv", SIG).json()["action"] == "canary"


def test_stale_reports_are_fenced(client):
    submit(client, b"job")
    w, other = register(client, "host-a"), register(client, "host-a")
    job = claim(client, w)
    assert report(client, w, job, "ok", attempt=job["attempt"] + 1).status_code == 409
    assert report(client, other, job, "ok").status_code == 409
    assert report(client, w, job, "ok").status_code == 200
    assert report(client, w, job, "ok").status_code == 409  # already finished


def test_ordinary_exceptions_never_reach_canary(client):
    submit(client, b"bad header")
    w = register(client, "host-a")
    r = report(client, w, claim(client, w), "error", "error@handlers.telemetry:run[ValueError]").json()
    assert r["action"] == "retry"


def test_reaper_records_lost_worker(client):
    job_id = submit(client, b"job")["job_id"]
    w = register(client, "host-c")
    assert claim(client, w)["job_id"] == job_id
    deadline = time.time() + 10
    while status_of(client, job_id)["status"] == "running" and time.time() < deadline:
        time.sleep(0.5)
    row = status_of(client, job_id)
    # One unexplained loss on a fresh host: suspicious enough to re-run in isolation.
    assert row["status"] == "pending" and row["pool"] == "canary"
    assert claim(client, register(client, "canary-1", "canary"), "canary")["attempt"] == 2


def test_whole_host_dying_does_not_implicate_its_jobs(client):
    ids = [submit(client, f"job-{i}".encode())["job_id"] for i in range(2)]
    for _ in ids:
        claim(client, register(client, "host-d"))
    deadline = time.time() + 10
    while any(status_of(client, i)["status"] == "running" for i in ids) and time.time() < deadline:
        time.sleep(0.5)
    assert all(status_of(client, i)["pool"] == "main" for i in ids)


def test_triage_claim_and_update(client):
    test_poison_is_isolated_on_canary_then_quarantined(client)
    incident = client.post("/triage/claim").json()
    assert base64.b64decode(incident["payload_b64"]) == b"poison-1"
    assert client.post("/triage/claim").json() == {}  # leased
    job_id = incident["job_id"]
    r = client.post(f"/triage/{job_id}", json={
        "reproduced": True, "original_size": 8, "minimized_size": 3,
        "minimized_payload_b64": base64.b64encode(b"poi").decode(),
        "triage_status": "done", "report": {"summary": "bad offset"}, "test_verified": True,
    })
    assert r.status_code == 200
    listed = client.get("/incidents").json()[0]
    assert listed["summary"] == "bad offset" and listed["minimized_size"] == 3 and listed["test_verified"]
    detail = client.get(f"/incidents/{job_id}").json()
    assert base64.b64decode(detail["minimized_payload_b64"]) == b"poi"
    assert "payload_b64" not in detail


def test_two_different_poisons_on_one_host_do_not_clear_each_other(client):
    submit(client, b"poison-a"), submit(client, b"poison-b")
    w1, w2 = register(client, "host-a"), register(client, "host-a")
    j1, j2 = claim(client, w1), claim(client, w2)
    assert report(client, w1, j1, "segv", SIG).json()["action"] == "canary"
    # The first crash is already pinned on its own job, so it is not evidence of a bad host.
    assert report(client, w2, j2, "timeout", "timeout@handlers.logs:run").json()["action"] == "canary"


def _quarantine(client, data=b"poison-1"):
    job_id = submit(client, data)["job_id"]
    fleet, canary = register(client, "host-a"), register(client, "canary-1", "canary")
    report(client, fleet, claim(client, fleet), "segv", SIG)
    report(client, canary, claim(client, canary, "canary"), "segv", SIG)
    assert status_of(client, job_id)["status"] == "quarantined"
    return job_id


def test_release_needs_a_test_or_force(client):
    job_id = _quarantine(client)
    assert client.post(f"/incidents/{job_id}/release").status_code == 409  # no regression test yet
    r = client.post(f"/incidents/{job_id}/release", json={"force": True}).json()
    assert r["released_jobs"] == [job_id]
    row = status_of(client, job_id)
    assert row["status"] == "pending" and row["pool"] == "main"
    assert client.get(f"/incidents/{job_id}").json()["resolution"] == "released"
    assert client.post(f"/incidents/{job_id}/release", json={"force": True}).status_code == 409


def test_released_job_starts_with_a_clean_slate(client):
    job_id = _quarantine(client)
    client.post(f"/incidents/{job_id}/release", json={"force": True})
    w = register(client, "host-b")
    job = claim(client, w)
    assert job["job_id"] == job_id and job["attempt"] == 3
    # Fixed code: it succeeds, and the two pre-release crashes don't count against it.
    assert report(client, w, job, "ok").json()["action"] == "complete"


def test_crash_after_release_reopens_the_incident(client):
    job_id = _quarantine(client)
    client.post(f"/incidents/{job_id}/release", json={"force": True})
    w = register(client, "host-b")
    # The released signature is no longer "known poison", so the fix gets a fair, isolated re-test.
    assert report(client, w, claim(client, w), "segv", SIG).json()["action"] == "canary"
    canary = register(client, "canary-1", "canary")
    assert report(client, canary, claim(client, canary, "canary"), "segv", SIG).json()["action"] == "quarantine"
    assert client.get(f"/incidents/{job_id}").json()["resolution"] == "open"


def test_verified_release_requeues_every_job_held_for_the_bug(client):
    job_id = _quarantine(client)
    dup = submit(client, b"poison-1")["job_id"]  # identical copy, blocked at admission
    other = submit(client, b"poison-2")["job_id"]  # different file, same crash
    w = register(client, "host-b")
    report(client, w, claim(client, w), "segv", SIG)
    assert status_of(client, other)["status"] == "quarantined"
    client.post(f"/triage/{job_id}", json={"regression_test": "def test_x(): pass", "test_verified": True})

    assert client.post(f"/incidents/{job_id}/release").json()["resolution"] == "release_requested"
    lease = client.post("/triage/release/claim").json()
    assert lease["job_id"] == job_id and lease["regression_test"]
    assert client.post("/triage/release/claim").json() == {}  # leased

    r = client.post(f"/triage/{job_id}/release-result", json={"deployed": True}).json()
    assert sorted(r["released_jobs"]) == sorted([job_id, dup, other])
    assert {status_of(client, i)["status"] for i in (job_id, dup, other)} == {"pending"}


def test_failed_verification_keeps_jobs_quarantined(client):
    job_id = _quarantine(client)
    client.post(f"/triage/{job_id}", json={"regression_test": "def test_x(): assert False"})
    client.post(f"/incidents/{job_id}/release")
    client.post("/triage/release/claim")
    r = client.post(f"/triage/{job_id}/release-result", json={"deployed": False, "output": "1 failed"}).json()
    assert r["released_jobs"] == []
    inc = client.get(f"/incidents/{job_id}").json()
    assert inc["resolution"] == "fix_not_deployed" and "1 failed" in inc["resolution_note"]
    assert status_of(client, job_id)["status"] == "quarantined"


def test_suspects_waiting_without_a_canary_worker_are_reported(client):
    submit(client, b"poison")
    w = register(client, "host-a")
    assert report(client, w, claim(client, w), "segv", SIG).json()["action"] == "canary"
    stats = client.get("/stats").json()
    assert stats["canary_pending"] == 1 and stats["canary_workers_alive"] == 0 and stats["canary_starved"]
    register(client, "canary-1", "canary")
    stats = client.get("/stats").json()
    assert stats["canary_workers_alive"] == 1 and not stats["canary_starved"]


def test_deferred_triage_is_not_claimed_before_its_retry_time(client):
    job_id = _quarantine(client)
    assert client.post("/triage/claim").json()["job_id"] == job_id
    client.post(f"/triage/{job_id}", json={"triage_status": "pending", "retry_after_s": 3600})
    assert client.post("/triage/claim").json() == {}
    client.post(f"/triage/{job_id}", json={"retry_after_s": 0})
    assert client.post("/triage/claim").json()["job_id"] == job_id
