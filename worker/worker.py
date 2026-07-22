# worker/worker.py
import time
import requests
import psycopg2
import os
import json
from pathlib import Path
from dotenv import load_dotenv
import sys
import traceback
import signal

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env", override=True)

from opentelemetry import metrics
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.instrumentation.requests import RequestsInstrumentor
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
worker_steps_total = meter.create_counter(
    "djs.worker.steps.total",
    description="Total steps executed by worker",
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
_last_heartbeat = 0.0
_running = True


def _handle_signal(signum, frame):
    global _running
    _running = False


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def get_db(retries: int = 3, delay: float = 1.0):
    last_exc = None
    for attempt in range(retries):
        try:
            conn = psycopg2.connect(
                host=os.getenv("DB_HOST", "127.0.0.1"),
                port=int(os.getenv("DB_PORT", "5432")),
                database=os.getenv("DB_NAME", "job_system"),
                user=os.getenv("DB_USER", "postgres"),
                password=os.getenv("DB_PASSWORD", ""),
                connect_timeout=5,
            )
            return conn
        except Exception as e:
            last_exc = e
            time.sleep(delay)
    raise last_exc


worker_id = None
if len(sys.argv) > 1:
    try:
        worker_id = int(sys.argv[1])
    except Exception:
        worker_id = None

if worker_id is None:
    conn = get_db()
    try:
        cur = conn.cursor()
        cur.execute("INSERT INTO workers DEFAULT VALUES RETURNING id")
        worker_id = cur.fetchone()[0]
        conn.commit()
    finally:
        cur.close()
        conn.close()

print(f"Worker {worker_id} started (talking to {API})")
_dbg("worker process started", {"worker_id": worker_id, "API": API})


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
            json={"worker_id": worker_id},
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


send_log("info", "worker_started")
send_heartbeat(force=True)

while _running:
    send_heartbeat()
    if not _running:
        break
    wait_if_paused()
    if not _running:
        break
    _dbg("worker requesting job", {"worker_id": worker_id})
    send_log("debug", "requesting_job")
    try:
        payload = {"worker_id": worker_id}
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
        _dbg("worker got no job, sleeping", {"worker_id": worker_id, "response": response})
        if WAIT_MS <= 0:
            time.sleep(IDLE_BACKOFF_S)
        continue

    job_id = response["job_id"]
    total_steps = int(response["total_steps"])
    step = int(response.get("start_step", 0))

    _dbg("worker got job, starting execution", {"worker_id": worker_id, "job_id": job_id})
    send_log("info", f"assigned_job:{job_id}")

    try:
        job_start = time.monotonic()
        for s in range(step + 1, total_steps + 1):
            if not _running:
                _dbg("worker received signal, stopping", {"worker_id": worker_id, "job_id": job_id})
                send_log("info", "worker_stopping")
                sys.exit(0)
            send_heartbeat()
            wait_if_paused()
            if not _running:
                sys.exit(0)
            time.sleep(1)

            conn = get_db()
            try:
                cur = conn.cursor()
                cur.execute(
                    """
                    UPDATE checkpoints
                    SET step = %s, updated_at = NOW()
                    WHERE job_id = %s
                    """,
                    (s, job_id),
                )
                conn.commit()
            finally:
                cur.close()
                conn.close()

            worker_steps_total.add(1)
            send_log("debug", f"job:{job_id}:step:{s}")

        job_duration = time.monotonic() - job_start
        worker_job_duration.record(job_duration)
        worker_jobs_total.add(1)

        conn = get_db()
        try:
            cur = conn.cursor()
            cur.execute("UPDATE jobs SET status = 'completed' WHERE id = %s", (job_id,))
            conn.commit()
        finally:
            cur.close()
            conn.close()

        _dbg("worker completed job, looping for next", {"worker_id": worker_id, "job_id": job_id})
        send_log("info", f"completed_job:{job_id}")

    except Exception as e:
        _dbg("worker job failed", {"worker_id": worker_id, "job_id": job_id, "error": str(e), "trace": traceback.format_exc()})
        send_log("error", f"job:{job_id}:failed:{str(e)}")
        try:
            _conn = get_db()
            try:
                _cur = _conn.cursor()
                _cur.execute("UPDATE jobs SET status = 'pending', worker_id = NULL WHERE id = %s", (job_id,))
                _conn.commit()
            finally:
                _cur.close()
                _conn.close()
        except Exception:
            pass
        time.sleep(2)
