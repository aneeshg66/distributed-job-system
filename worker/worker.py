# worker/worker.py
import base64
import random
import socket
import time
import requests
import os
from pathlib import Path
from dotenv import load_dotenv
import sys
import traceback
import signal

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env")  # real environment variables win over .env

from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from common import sandbox
from common.debug import _dbg

resource = Resource(attributes={"service.name": "djs-worker", "service.version": "1.0.0"})
metric_reader = PeriodicExportingMetricReader(
    OTLPMetricExporter(endpoint=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317"), insecure=True)
)
metrics_provider = MeterProvider(resource=resource, metric_readers=[metric_reader])
metrics.set_meter_provider(metrics_provider)
meter = metrics.get_meter(__name__)

try:
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

    tracer_provider = TracerProvider(resource=resource)
    tracer_provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(
        endpoint=os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317"),
        insecure=True,
    )))
    trace.set_tracer_provider(tracer_provider)
    RequestsInstrumentor().instrument()
except Exception:
    pass

worker_jobs_total = meter.create_counter(
    "djs.worker.jobs.total",
    description="Total jobs processed by worker",
)
worker_job_duration = meter.create_histogram(
    "djs.worker.job.duration",
    description="Duration of job processing in seconds",
    unit="s",
)
worker_crashes_total = meter.create_counter(
    "djs.worker.crashes.total",
    description="Job executions that ended in a crash (timeout, oom, segv, killed)",
)
worker_heartbeat_total = meter.create_counter(
    "djs.worker.heartbeat.total",
    description="Total heartbeats sent by worker",
)

API = os.getenv("MANAGER_API", "http://127.0.0.1:8000")
WORKER_API_KEY = os.getenv("WORKER_API_KEY", "")
REQUEST_HEADERS = {"X-API-Key": WORKER_API_KEY} if WORKER_API_KEY else {}
WAIT_MS = int(os.getenv("WORKER_WAIT_MS", "5000"))
IDLE_BACKOFF_S = float(os.getenv("WORKER_IDLE_BACKOFF_S", "0.2"))
PAUSE_POLL_S = float(os.getenv("WORKER_PAUSE_POLL_S", "0.5"))
HEARTBEAT_INTERVAL_S = float(os.getenv("WORKER_HEARTBEAT_S", "2"))
POOL = os.getenv("WORKER_POOL", "main")
HOST = os.getenv("WORKER_HOST") or socket.gethostname()
# Chaos: probability that a job is SIGKILLed mid-run, imitating a flaky host.
CHAOS_KILL_P = float(os.getenv("WORKER_CHAOS_KILL_P", "0"))
_last_heartbeat = 0.0
_running = True


def _handle_signal(signum, frame):
    global _running
    _running = False


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def register():
    for attempt in range(10):
        try:
            res = requests.post(f"{API}/workers/register", json={"host": HOST, "pool": POOL},
                                headers=REQUEST_HEADERS, timeout=5)
            res.raise_for_status()
            return res.json()["worker_id"]
        except Exception as e:
            print(f"register failed (attempt {attempt + 1}): {e}", file=sys.stderr)
            time.sleep(1)
    raise SystemExit("could not register with manager")


worker_id = int(sys.argv[1]) if len(sys.argv) > 1 else register()

print(f"Worker {worker_id} started on {HOST} in pool {POOL} (talking to {API})")
_dbg("worker process started", {"worker_id": worker_id, "API": API, "host": HOST, "pool": POOL})


def send_log(level, message):
    try:
        requests.post(
            f"{API}/workers/log",
            json={"worker_id": worker_id, "level": level, "message": message},
            headers=REQUEST_HEADERS,
            timeout=5,
        )
    except Exception as e:
        print(f"[worker {worker_id}] log send failed: {e}", file=sys.stderr)


def send_heartbeat(force=False):
    global _last_heartbeat
    now = time.monotonic()
    if not force and (now - _last_heartbeat) < HEARTBEAT_INTERVAL_S:
        return
    _last_heartbeat = now
    try:
        requests.post(
            f"{API}/workers/heartbeat",
            json={"worker_id": worker_id, "host": HOST, "pool": POOL},
            headers=REQUEST_HEADERS,
            timeout=5,
        )
        worker_heartbeat_total.add(1)
    except Exception as e:
        print(f"[worker {worker_id}] heartbeat send failed: {e}", file=sys.stderr)


def is_system_paused():
    try:
        res = requests.get(f"{API}/system/state", headers=REQUEST_HEADERS, timeout=5)
        if res.ok:
            return bool(res.json().get("system_paused"))
    except Exception as e:
        print(f"[worker {worker_id}] system state check failed: {e}", file=sys.stderr)
    return False


def wait_if_paused():
    if not is_system_paused():
        return
    _dbg("system paused, waiting", {"worker_id": worker_id})
    send_log("info", "system_paused")
    while _running:
        send_heartbeat()
        time.sleep(PAUSE_POLL_S)
        if not is_system_paused():
            _dbg("system resumed", {"worker_id": worker_id})
            send_log("info", "system_resumed")
            return


def report(job_id, attempt, outcome):
    body = {"worker_id": worker_id, "attempt": attempt, **outcome.to_dict()}
    body.pop("stderr_tail")
    for attempt_no in range(5):
        try:
            res = requests.post(f"{API}/jobs/{job_id}/attempts", json=body, headers=REQUEST_HEADERS, timeout=10)
            if res.status_code == 409:
                send_log("warn", f"job:{job_id}:attempt:{attempt}:stale_report")
                return None
            res.raise_for_status()
            return res.json()
        except Exception as e:
            _dbg("attempt report failed", {"job_id": job_id, "error": str(e)})
            time.sleep(1 + attempt_no)
    # Give up: the reaper will record the attempt as lost once our heartbeat lapses.
    return None


send_log("info", "worker_started")
send_heartbeat(force=True)

while _running:
    send_heartbeat()
    if not _running:
        break
    wait_if_paused()
    if not _running:
        break
    try:
        payload = {"worker_id": worker_id, "pool": POOL}
        if WAIT_MS > 0:
            payload["wait_ms"] = WAIT_MS
        response = requests.post(
            f"{API}/next-job",
            json=payload,
            headers=REQUEST_HEADERS,
            timeout=max(5, (WAIT_MS / 1000.0) + 5),
        )
        if not response.ok:
            _dbg("worker got HTTP error from /next-job", {"status": response.status_code, "body": response.text[:400]})
            time.sleep(1)
            continue
        response = response.json()
    except Exception as e:
        _dbg("worker request failed", {"worker_id": worker_id, "error": str(e), "trace": traceback.format_exc()})
        send_log("error", f"request_failed:{str(e)}")
        time.sleep(2)
        continue

    if not response.get("job_id"):
        if WAIT_MS <= 0:
            time.sleep(IDLE_BACKOFF_S)
        continue

    job_id = response["job_id"]
    attempt = response["attempt"]
    handler = response["handler"]
    send_log("info", f"assigned_job:{job_id}:attempt:{attempt}:{handler}")

    kill_after_s = None
    if CHAOS_KILL_P and random.random() < CHAOS_KILL_P:
        kill_after_s = random.uniform(0.05, 0.3)
    outcome = sandbox.run(
        handler,
        base64.b64decode(response["payload_b64"]),
        timeout_s=response["timeout_s"],
        mem_mb=response["mem_mb"],
        on_tick=send_heartbeat,
        kill_after_s=kill_after_s,
    )
    worker_job_duration.record(outcome.duration_ms / 1000.0)
    worker_jobs_total.add(1)
    if outcome.is_crash:
        worker_crashes_total.add(1, {"kind": outcome.kind})
    verdict = report(job_id, attempt, outcome)
    send_log("info" if outcome.kind == "ok" else "warn",
             f"job:{job_id}:{outcome.kind}:{outcome.signature or ''} -> {verdict and verdict['action']}")

send_log("info", "worker_stopping")
