"""Triage service: picks up quarantined jobs and explains them.

For each incident it claims from the manager:
    1. re-runs the original input in the sandbox to confirm the crash,
    2. minimizes the input (ddmin over the handler's units, then bytes),
    3. hands evidence + minimized input to the LLM agent (any configured provider),
    4. stores the report, and whether the agent's regression test and its patch
       (applied to a scratch copy of the code) were verified.

It also handles release requests: it runs the incident's regression test
against the code deployed in this container, and the manager re-queues the
quarantined jobs only if the test now passes (the fix is live).

Runs as its own process so a slow or rate-limited model or a 3-minute minimization never
touches the manager or the workers. Leases in the manager make it safe to run
several copies.

    python -m triage.service
"""
import base64
import logging
import os
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")

from common import sandbox  # noqa: E402
from triage import llm  # noqa: E402
from triage.agent import TriageAgent, fix_is_deployed  # noqa: E402
from triage.minimizer import minimize  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("triage")

API = os.getenv("MANAGER_API", "http://127.0.0.1:8000")
HEADERS = {"X-API-Key": os.getenv("WORKER_API_KEY", "")} if os.getenv("WORKER_API_KEY") else {}
POLL_S = float(os.getenv("TRIAGE_POLL_S", "3"))
TIMEOUT_S = float(os.getenv("TRIAGE_TIMEOUT_S", "3"))
MEM_MB = int(os.getenv("TRIAGE_MEM_MB", "512"))
AGENT_ENABLED = os.getenv("TRIAGE_AGENT", "1").lower() in ("1", "true", "yes")
DEFER_S = int(os.getenv("TRIAGE_DEFER_S", "3600"))


def _post(job_id: int, **fields):
    res = requests.post(f"{API}/triage/{job_id}", json=fields, headers=HEADERS, timeout=10)
    res.raise_for_status()


def triage(incident: dict, agent: TriageAgent | None):
    job_id, handler = incident["job_id"], incident["handler"]
    payload = base64.b64decode(incident["payload_b64"])

    if incident.get("reproduced") and incident.get("minimized_payload_b64") and agent is not None:
        # Deferred earlier for lack of an LLM provider: reuse the minimization.
        log.info("job %s: retrying the agent on the saved minimized input", job_id)
        return _investigate(incident, agent)

    # Intermittent crashes may need a few runs to show up.
    for _ in range(3):
        repro = sandbox.run(handler, payload, timeout_s=TIMEOUT_S, mem_mb=MEM_MB)
        if repro.is_crash:
            break
    if not repro.is_crash:
        log.info("job %s did not crash in the sandbox (%s): flaky or environment-dependent", job_id, repro.kind)
        _post(job_id, triage_status="done", reproduced=False, original_size=len(payload),
              report={"summary": f"Did not reproduce in the sandbox (outcome: {repro.kind}). Likely flaky or "
                                 "environment-dependent; the quarantine evidence is in the attempts table."})
        return

    log.info("job %s reproduced as %s; minimizing", job_id, repro.signature)
    result = minimize(handler, payload, repro.kind, repro.signature, timeout_s=TIMEOUT_S, mem_mb=MEM_MB)
    _post(job_id, reproduced=True, original_size=result.original_size, minimized_size=len(result.payload),
          minimized_payload_b64=base64.b64encode(result.payload).decode(), minimizer_probes=result.probes)
    log.info("job %s minimized %d -> %d bytes in %d probes%s", job_id, result.original_size, len(result.payload),
             result.probes, " (intermittent crash)" if result.flaky else "")

    if agent is None:
        _post(job_id, triage_status="done",
              report={"summary": "Minimized; agent skipped: no LLM provider configured (set GROQ_API_KEY, "
                                 "GEMINI_API_KEY, CEREBRAS_API_KEY, OPENROUTER_API_KEY, OLLAMA_BASE_URL or "
                                 "ANTHROPIC_API_KEY)."})
        return
    # The sandbox signature is what the agent's test must reproduce.
    _investigate({**incident, "signature": repro.signature,
                  "minimized_payload_b64": base64.b64encode(result.payload).decode(),
                  "original_size": result.original_size}, agent)


def _investigate(incident: dict, agent: TriageAgent):
    job_id = incident["job_id"]
    outcome = agent.investigate(incident)
    if outcome.deferred:
        _post(job_id, triage_status="pending", retry_after_s=DEFER_S,
              report={"summary": f"Minimized; waiting for an LLM provider (retrying in {DEFER_S // 60} min): "
                                 f"{outcome.transcript_notes[0][:200]}"})
        log.info("job %s: no LLM provider available, deferred for %ds", job_id, DEFER_S)
        return
    reason = outcome.transcript_notes[0] if outcome.transcript_notes else "unknown"
    report = outcome.report or {"summary": f"Agent did not produce a report: {reason[:300]}"}
    report["agent"] = {"sandbox_runs": outcome.sandbox_runs, "turns": outcome.turns,
                       "provider_calls": outcome.provider_calls, "notes": outcome.transcript_notes}
    _post(job_id, triage_status="done", report=report, regression_test=outcome.regression_test,
          test_verified=outcome.test_verified)
    log.info("job %s triaged: %s (test verified: %s, fix verified: %s)", job_id, report.get("summary"),
             outcome.test_verified, outcome.fix_verified)


def verify_release(request: dict):
    job_id = request["job_id"]
    deployed, output = fix_is_deployed(request["regression_test"])
    res = requests.post(f"{API}/triage/{job_id}/release-result", json={"deployed": deployed, "output": output},
                        headers=HEADERS, timeout=10)
    res.raise_for_status()
    released = res.json().get("released_jobs", [])
    log.info("job %s release: fix %s; re-queued %s", job_id, "deployed" if deployed else "NOT deployed", released)


def _claim(path: str) -> dict:
    res = requests.post(f"{API}{path}", headers=HEADERS, timeout=10)
    res.raise_for_status()
    return res.json()


def main():
    router = llm.from_env() if AGENT_ENABLED else None
    agent = TriageAgent(router) if router else None
    log.info("triage service polling %s (agent providers: %s)", API, ", ".join(router.names) if router else "none")
    while True:
        try:
            # Releases first: they unblock work and take seconds, while triage can take minutes.
            release = _claim("/triage/release/claim")
            incident = {} if release else _claim("/triage/claim")
        except requests.RequestException as e:
            log.warning("claim failed: %s", e)
            time.sleep(POLL_S)
            continue
        if release:
            try:
                verify_release(release)
            except Exception:
                log.exception("release check failed for job %s; the lease will expire and it is retried",
                              release["job_id"])
            continue
        if not incident:
            time.sleep(POLL_S)
            continue
        try:
            triage(incident, agent)
        except Exception as e:
            log.exception("triage failed for job %s", incident["job_id"])
            try:
                _post(incident["job_id"], triage_status="error", triage_error=str(e)[:1000])
            except requests.RequestException as report_error:
                # e.g. 404: the incident was deleted mid-triage. Never let this stop the service.
                log.warning("could not record the failure for job %s: %s", incident["job_id"], report_error)


if __name__ == "__main__":
    main()
