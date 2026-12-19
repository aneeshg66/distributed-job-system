# manager/main.py
import asyncio
import base64
import binascii
import hashlib
from fastapi import FastAPI, Depends, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from typing import Literal
import asyncpg
import redis.asyncio as aioredis
import subprocess
import sys
from pathlib import Path
import os
from dotenv import load_dotenv
import json
import time
import logging
import secrets
import socket
from collections import Counter as TallyCounter, defaultdict
from datetime import datetime, timedelta, timezone
from common.debug import _dbg
from handlers import REGISTRY as HANDLERS
from manager import attribution
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Counter, Gauge
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

ROOT = Path(__file__).resolve().parents[1]
dotenv_path = ROOT / ".env"
load_dotenv(dotenv_path)  # real environment variables win over .env

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("manager")

ENV = os.getenv("ENV", "development").lower()
REQUIRE_API_KEYS = os.getenv("REQUIRE_API_KEYS", "1" if ENV == "production" else "0").lower() in ("1", "true", "yes")
ADMIN_API_KEY = os.getenv("ADMIN_API_KEY", "")
WORKER_API_KEY = os.getenv("WORKER_API_KEY", "")
ALLOW_SPAWN_WORKERS = os.getenv("ALLOW_SPAWN_WORKERS", "0" if ENV == "production" else "1").lower() in ("1", "true", "yes")
CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ORIGINS", "http://127.0.0.1:5173,http://localhost:5173").split(",") if o.strip()]
DEBUG_LOG_PATH = os.getenv("DEBUG_LOG_PATH", "")

NEXT_JOB_MAX_WAIT_MS = int(os.getenv("NEXT_JOB_MAX_WAIT_MS", "10000"))
WORKER_STALE_S = int(os.getenv("WORKER_STALE_S", "10"))
DB_POOL_MIN = int(os.getenv("DB_POOL_MIN", "1"))
DB_POOL_MAX = int(os.getenv("DB_POOL_MAX", "10"))
SYSTEM_PAUSED_KEY = "system_paused"
RATE_LIMIT_WINDOW_S = int(os.getenv("RATE_LIMIT_WINDOW_S", "60"))
RATE_LIMIT_MAX = int(os.getenv("RATE_LIMIT_MAX", "120"))
REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379")
REDIS_STREAMS = {"main": "djs:jobs", "canary": "djs:canary"}
REDIS_GROUP = "djs-workers"
RECONCILE_INTERVAL_S = int(os.getenv("RECONCILE_INTERVAL_S", "30"))
REAPER_INTERVAL_S = float(os.getenv("REAPER_INTERVAL_S", "2"))
MAX_PAYLOAD_BYTES = int(os.getenv("MAX_PAYLOAD_MB", "16")) * 1024 * 1024
JOB_TIMEOUT_S = float(os.getenv("JOB_TIMEOUT_S", "10"))
JOB_MEM_MB = int(os.getenv("JOB_MEM_MB", "512"))
# Host baselines look at this much history; a crash burst within INFRA_WINDOW_S
# on one host, across jobs with different signatures, is blamed on the host.
BASELINE_WINDOW_S = int(os.getenv("BASELINE_WINDOW_S", "3600"))
INFRA_WINDOW_S = int(os.getenv("INFRA_WINDOW_S", "5"))
TRIAGE_LEASE_S = int(os.getenv("TRIAGE_LEASE_S", "900"))
ATTEMPT_RETENTION_DAYS = int(os.getenv("ATTEMPT_RETENTION_DAYS", "30"))
ATTRIBUTION = attribution.Config(
    max_attempts=int(os.getenv("MAX_ATTEMPTS", "5")),
    quarantine_p=float(os.getenv("QUARANTINE_P", "0.9")),
    suspect_p=float(os.getenv("SUSPECT_P", "0.1")),
)
CRASH_KINDS = sorted(attribution.CRASH_KINDS)

_pool = None
_redis: aioredis.Redis | None = None
_rate_limit_buckets = defaultdict(list)

app = FastAPI(title="Distributed Job Manager")

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS if CORS_ORIGINS else [],
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"] if ENV == "production" else ["*"],
    allow_headers=["*"],
    max_age=600,
)

FastAPIInstrumentor().instrument_app(app)

Instrumentator().instrument(app).expose(app)

job_created_total = Counter("djs_jobs_created_total", "Total jobs created")
job_completed_total = Counter("djs_jobs_completed_total", "Total jobs completed")
worker_count = Gauge("djs_worker_count", "Current worker count", ["state"])
attempts_total = Counter("djs_job_attempts_total", "Job attempts by outcome", ["kind", "pool"])
verdicts_total = Counter("djs_verdicts_total", "Attribution decisions", ["action"])
canary_backlog = Gauge("djs_canary_backlog", "Suspect jobs waiting for the canary pool")
canary_workers = Gauge("djs_canary_workers_alive", "Canary workers with a fresh heartbeat")


class JobCreate(BaseModel):
    handler: str = Field(..., description="Handler name, e.g. logs.parse")
    payload_b64: str = Field(..., description="File to process, base64 encoded")


class AssignJob(BaseModel):
    worker_id: int | None = Field(None, description="Identifier of the worker requesting a job")
    wait_ms: int = Field(0, ge=0, description="Max milliseconds to wait for a pending job")
    pool: Literal["main", "canary"] = Field("main", description="Worker pool the request comes from")


class AttemptReport(BaseModel):
    worker_id: int
    attempt: int = Field(..., ge=1, description="Attempt number returned by /next-job (fencing token)")
    kind: Literal["ok", "error", "timeout", "oom", "segv", "killed"]
    signature: str | None = None
    exit_code: int | None = None
    duration_ms: int | None = None
    peak_rss_mb: float | None = None
    error: str | None = None
    stack: list[str] = Field(default_factory=list)
    result: dict | None = None


class WorkerRegister(BaseModel):
    host: str = "local"
    pool: Literal["main", "canary"] = "main"


class WorkerStart(BaseModel):
    pool: Literal["main", "canary"] = "main"
    host: str | None = Field(None, description="Simulated host name (defaults to this machine)")
    chaos_kill_p: float = Field(0.0, ge=0, le=1, description="Chance each job is killed mid-run (flaky host)")


class WorkerLogPayload(BaseModel):
    worker_id: int | None = Field(None, description="Worker identifier")
    level: str | None = Field("info", description="Log level")
    message: str | None = Field(None, description="Log message")


class HeartbeatPayload(BaseModel):
    worker_id: int | None = Field(None, description="Worker identifier")
    host: str | None = None
    pool: Literal["main", "canary"] | None = None


class TriageUpdate(BaseModel):
    triage_status: Literal["pending", "running", "done", "error"] | None = None
    retry_after_s: int | None = Field(None, ge=0, description="With pending: don't claim again for this long")
    reproduced: bool | None = None
    original_size: int | None = None
    minimized_payload_b64: str | None = None
    minimized_size: int | None = None
    minimizer_probes: int | None = None
    report: dict | None = None
    regression_test: str | None = None
    test_verified: bool | None = None
    triage_error: str | None = None


@app.on_event("startup")
async def on_startup():
    global _pool, _redis
    _db_params = {
        "host": os.getenv("DB_HOST", "127.0.0.1"),
        "port": int(os.getenv("DB_PORT", "5432")),
        "database": os.getenv("DB_NAME", "job_system"),
        "user": os.getenv("DB_USER", "postgres"),
        "password": os.getenv("DB_PASSWORD", ""),
        "min_size": DB_POOL_MIN,
        "max_size": DB_POOL_MAX,
    }
    for attempt in range(5):
        try:
            _pool = await asyncpg.create_pool(**_db_params)
            logger.info("DB pool initialized")
            break
        except Exception as e:
            logger.error("DB pool init failed (attempt %d): %s", attempt + 1, e)
            if attempt < 4:
                await asyncio_sleep(1)
    if _pool is None:
        raise RuntimeError("Failed to initialize database pool")

    await _apply_schema()
    if REQUIRE_API_KEYS and (not ADMIN_API_KEY or not WORKER_API_KEY):
        raise RuntimeError("API keys required but not configured")

    # Redis: connect and ensure a consumer group exists on every pool's stream
    _redis = await aioredis.from_url(REDIS_URL, decode_responses=True)
    for stream in REDIS_STREAMS.values():
        try:
            await _redis.xgroup_create(stream, REDIS_GROUP, id="0", mkstream=True)
            logger.info("Redis consumer group created on %s", stream)
        except aioredis.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

    # Reconcile: push any pre-existing pending jobs into the stream
    await _reconcile_pending_jobs()
    # Background tasks: re-queue stranded pending jobs, reap jobs held by dead workers
    asyncio.create_task(_reconcile_loop())
    asyncio.create_task(_reaper_loop())
    logger.info("Redis job streams ready")


def asyncio_sleep(seconds):
    return asyncio.sleep(seconds)


@app.on_event("shutdown")
async def on_shutdown():
    global _pool, _redis
    if _pool is not None:
        await _pool.close()
        _pool = None
    if _redis is not None:
        await _redis.aclose()
        _redis = None
    _rate_limit_buckets.clear()


async def get_conn():
    if _pool is not None:
        return await _pool.acquire()
    raise HTTPException(status_code=503, detail="Database unavailable")


async def release_conn(conn):
    if _pool is not None and conn is not None:
        await _pool.release(conn)


async def _apply_schema():
    """Run db.sql (idempotent) under an advisory lock so replicas don't race."""
    conn = await get_conn()
    try:
        await conn.execute("SELECT pg_advisory_lock(7411)")
        try:
            await conn.execute((ROOT / "db.sql").read_text())
        finally:
            await conn.execute("SELECT pg_advisory_unlock(7411)")
    finally:
        await release_conn(conn)


async def fetch_system_paused(conn):
    row = await conn.fetchrow("SELECT value FROM system_settings WHERE key = $1", SYSTEM_PAUSED_KEY)
    return bool(row and row["value"] == "true")


def _check_key(expected, provided):
    if not REQUIRE_API_KEYS:
        return
    if not expected:
        raise HTTPException(status_code=500, detail="Server misconfigured")
    if not secrets.compare_digest(str(provided or ""), expected):
        raise HTTPException(status_code=401, detail="Unauthorized")


def require_admin_key(x_api_key: str = Header(None)):
    _check_key(ADMIN_API_KEY, x_api_key)


def require_worker_key(x_api_key: str = Header(None)):
    _check_key(WORKER_API_KEY, x_api_key)


def _rate_limit(request: Request, key: str):
    now = time.monotonic()
    window_start = now - RATE_LIMIT_WINDOW_S
    bucket = _rate_limit_buckets[key]
    bucket[:] = [t for t in bucket if t > window_start]
    if len(bucket) >= RATE_LIMIT_MAX:
        raise HTTPException(status_code=429, detail="Rate limit exceeded")
    bucket.append(now)


async def _enqueue(job_id: int, pool: str):
    if _redis is not None:
        await _redis.xadd(REDIS_STREAMS[pool], {"job_id": str(job_id)})


# ---------------- JOB APIs ----------------

@app.post("/jobs")
async def create_job(payload: JobCreate, _: None = Depends(require_admin_key)):
    if payload.handler not in HANDLERS:
        raise HTTPException(status_code=422, detail=f"Unknown handler; expected one of {sorted(HANDLERS)}")
    try:
        data = base64.b64decode(payload.payload_b64, validate=True)
    except (binascii.Error, ValueError):
        raise HTTPException(status_code=422, detail="payload_b64 is not valid base64")
    if len(data) > MAX_PAYLOAD_BYTES:
        raise HTTPException(status_code=413, detail="Payload too large")
    sha = hashlib.sha256(data).hexdigest()

    conn = await get_conn()
    try:
        async with conn.transaction():
            # Admission control: a byte-identical copy of a quarantined file never reaches a worker.
            duplicate_of = await conn.fetchval(
                "SELECT id FROM jobs WHERE payload_sha256 = $1 AND status = 'quarantined' ORDER BY id LIMIT 1", sha
            )
            status = "quarantined" if duplicate_of else "pending"
            reason = f"identical payload already quarantined (job {duplicate_of})" if duplicate_of else None
            job_id = await conn.fetchval(
                """
                INSERT INTO jobs (status, handler, payload, payload_sha256, verdict_reason, poison_p)
                VALUES ($1, $2, $3, $4, $5, $6) RETURNING id
                """,
                status, payload.handler, data, sha, reason, 1.0 if duplicate_of else 0.0,
            )
            await conn.execute("INSERT INTO checkpoints (job_id, step) VALUES ($1, 0)", job_id)
            if duplicate_of:
                await conn.execute(
                    """
                    INSERT INTO incidents (job_id, handler, kind, signature, reason, poison_p, duplicate_of, triage_status)
                    SELECT $1, handler, kind, signature, $2, 1.0, $3, 'duplicate' FROM incidents WHERE job_id = $3
                    """,
                    job_id, reason, duplicate_of,
                )
        job_created_total.inc()
    finally:
        await release_conn(conn)
    if not duplicate_of:
        # Push into Redis stream so waiting workers unblock immediately
        await _enqueue(job_id, "main")
    return {"job_id": job_id, "status": status}


@app.get("/jobs/progress")
async def get_job_progress(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        rows = await conn.fetch(
            """
            SELECT j.id, j.status, j.worker_id, j.total_steps, c.step, j.handler, j.pool, j.attempts, j.poison_p
            FROM jobs j
            JOIN checkpoints c ON j.id = c.job_id
            ORDER BY j.id
            """
        )
    finally:
        await release_conn(conn)
    return [dict(r) for r in rows]


async def _reconcile_pending_jobs():
    """Push any DB-pending jobs back into their pool's Redis stream.

    Idempotent: the DB FOR UPDATE SKIP LOCKED in assign_next_job deduplicates
    any duplicate stream messages, so harmless to call multiple times.
    """
    if _redis is None or _pool is None:
        return
    conn = await get_conn()
    try:
        rows = await conn.fetch("SELECT id, pool FROM jobs WHERE status = 'pending'")
        for r in rows:
            await _enqueue(r["id"], r["pool"])
        if rows:
            logger.info("Reconciled %d pending job(s) into stream", len(rows))
    except Exception as e:
        logger.warning("Reconciliation error: %s", e)
    finally:
        await release_conn(conn)


async def _reconcile_loop():
    """Background task: re-queue stranded pending jobs every RECONCILE_INTERVAL_S."""
    while True:
        await asyncio_sleep(RECONCILE_INTERVAL_S)
        await _reconcile_pending_jobs()


@app.post("/next-job")
async def assign_next_job(request: Request, payload: AssignJob, _: None = Depends(require_worker_key)):
    _rate_limit(request, payload.worker_id or "unknown")
    worker_id = payload.worker_id
    wait_ms = min(payload.wait_ms, NEXT_JOB_MAX_WAIT_MS)
    consumer = f"worker_{worker_id}"
    stream = REDIS_STREAMS[payload.pool]

    if _redis is None:
        raise HTTPException(status_code=503, detail="Job queue unavailable")

    # Block on Redis stream — unblocks the moment a job is published
    block_ms = wait_ms if wait_ms > 0 else 100  # short poll if no wait requested
    try:
        messages = await _redis.xreadgroup(
            groupname=REDIS_GROUP,
            consumername=consumer,
            streams={stream: ">"},
            count=1,
            block=block_ms,
        )
    except Exception as e:
        logger.warning("Redis xreadgroup error: %s", e)
        return {}

    if not messages:
        return {}

    # messages = [(stream_key, [(msg_id, {"job_id": "42"})])] with decode_responses=True
    msg_id, fields = messages[0][1][0]
    job_id_str = fields.get("job_id")
    if not job_id_str:
        await _redis.xack(stream, REDIS_GROUP, msg_id)
        return {}

    job_id = int(job_id_str)

    conn = await get_conn()
    try:
        # Check system pause before doing DB work
        if await fetch_system_paused(conn):
            # ACK so the message isn't stuck in PEL; reconcile will re-add pending jobs
            await _redis.xack(stream, REDIS_GROUP, msg_id)
            return {}

        async with conn.transaction():
            # pool must match: a stale message on the main stream must never hand
            # a job that was moved to the canary pool back to the fleet.
            row = await conn.fetchrow(
                """
                SELECT id FROM jobs
                WHERE id = $1 AND status = 'pending' AND pool = $2
                FOR UPDATE SKIP LOCKED
                """,
                job_id,
                payload.pool,
            )

            if not row:
                # Already claimed by another worker or doesn't exist — ACK and return
                await _redis.xack(stream, REDIS_GROUP, msg_id)
                return {}

            claimed = await conn.fetchrow(
                """
                UPDATE jobs SET status = 'running', worker_id = $1, attempts = attempts + 1
                WHERE id = $2 AND status = 'pending'
                RETURNING attempts, handler, payload
                """,
                worker_id,
                job_id,
            )

            # ACK only after a successful DB assignment
            await _redis.xack(stream, REDIS_GROUP, msg_id)
            return {
                "job_id": job_id,
                "attempt": claimed["attempts"],
                "handler": claimed["handler"],
                "payload_b64": base64.b64encode(claimed["payload"]).decode(),
                "timeout_s": JOB_TIMEOUT_S,
                "mem_mb": JOB_MEM_MB,
            }
    finally:
        await release_conn(conn)


# ---------------- ATTEMPTS & ATTRIBUTION ----------------

# A crash says something about its host only if its own job doesn't explain it.
# Attempts of jobs that are convicted (quarantined) or currently suspected
# (waiting for / running on the canary pool) are left out of host statistics.
# If a suspect is later cleared, its crashes count against the host again.
_EXPLAINED_BY_OWN_JOB = """
    job_id IN (SELECT id FROM jobs
               WHERE status = 'quarantined' OR (pool = 'canary' AND status IN ('pending', 'running')))
"""


async def _host_burst(conn, host: str, job_id: int, signature: str | None) -> bool:
    """Is this traceless crash part of a host-wide event?

    A crash that dies at a frame in handler code is evidence about the input
    and is judged normally (two different poison files hitting one host at
    once must not clear each other). A crash with no stack (external kill,
    lost worker) is ambiguous: if another job on the same host died the same
    traceless way within INFRA_WINDOW_S, the host is the likelier cause.
    """
    if attribution.is_stack_signature(signature):
        return False
    others = await conn.fetchval(
        """
        SELECT COUNT(DISTINCT job_id) FROM job_attempts
        WHERE host = $1 AND job_id <> $2 AND kind = ANY($3::text[])
          AND created_at > NOW() - make_interval(secs => $4)
          AND (signature IS NULL OR split_part(signature, '@', 2) NOT LIKE '%:%')
          AND job_id NOT IN (SELECT id FROM jobs WHERE status = 'quarantined')
        """,
        host, job_id, CRASH_KINDS, INFRA_WINDOW_S,
    )
    return others >= 1


async def _host_baselines(conn, hosts: list[str], job_id: int) -> dict[str, attribution.HostBaseline]:
    # Without the exclusion a poison flood would make every healthy host it hit
    # look unreliable, and its next victim would be waved through as "host noise".
    rows = await conn.fetch(
        f"""
        SELECT host, COUNT(*) AS attempts, COUNT(*) FILTER (WHERE kind = ANY($3::text[])) AS crashes,
               COUNT(*) FILTER (WHERE kind = ANY($3::text[]) AND split_part(signature, '@', 2) LIKE '%:%')
                   AS stack_crashes
        FROM job_attempts
        WHERE host = ANY($1::text[]) AND job_id <> $2
          AND created_at > NOW() - make_interval(secs => $4)
          AND NOT {_EXPLAINED_BY_OWN_JOB}
        GROUP BY host
        """,
        hosts, job_id, CRASH_KINDS, BASELINE_WINDOW_S,
    )
    return {r["host"]: attribution.HostBaseline(r["attempts"], r["crashes"], r["stack_crashes"]) for r in rows}


async def _record_attempt(conn, job, host: str, kind: str, *, signature=None, exit_code=None, duration_ms=None,
                          peak_rss_mb=None, error=None, stack=(), result=None, infra_hint=False):
    """Store one attempt, judge the job and move it to its next state.

    Runs inside the caller's transaction with the job row locked. Returns the
    verdict; the caller enqueues the job after commit when it goes back to a pool.
    """
    job_id, attempt_no = job["id"], job["attempts"]
    infra = infra_hint
    if kind in attribution.CRASH_KINDS and not infra:
        infra = await _host_burst(conn, host, job_id, signature)
    await conn.execute(
        """
        INSERT INTO job_attempts (job_id, attempt, worker_id, host, pool, kind, signature, exit_code,
                                  peak_rss_mb, duration_ms, error, stack, infra_suspected)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
        """,
        job_id, attempt_no, job["worker_id"], host, job["pool"], kind, signature, exit_code,
        peak_rss_mb, duration_ms, error, json.dumps(list(stack)), infra,
    )
    # A released job starts over: attempts against the old code say nothing about the new.
    history = await conn.fetch(
        """
        SELECT a.host, a.kind, a.signature, a.infra_suspected, a.pool FROM job_attempts a JOIN jobs j ON j.id = a.job_id
        WHERE a.job_id = $1 AND (j.released_at IS NULL OR a.created_at > j.released_at)
        ORDER BY a.attempt
        """,
        job_id,
    )
    attempts = [attribution.Attempt(r["host"], r["kind"], r["signature"], r["infra_suspected"], r["pool"]) for r in history]
    baselines = await _host_baselines(conn, sorted({a.host for a in attempts}), job_id)
    known = frozenset(
        r["signature"] for r in await conn.fetch(
            """
            SELECT DISTINCT signature FROM incidents
            WHERE signature IS NOT NULL AND job_id <> $1 AND resolution <> 'released'
            """,
            job_id,
        )
    )
    verdict = attribution.assess(attempts, baselines, ATTRIBUTION, known)

    await conn.execute(
        "UPDATE job_attempts SET poison_p = $3, action = $4 WHERE job_id = $1 AND attempt = $2",
        job_id, attempt_no, verdict.posterior, verdict.action,
    )
    status, pool = {
        "complete": ("completed", job["pool"]),
        "retry": ("pending", "main"),
        "canary": ("pending", "canary"),
        "quarantine": ("quarantined", job["pool"]),
        "fail": ("failed", job["pool"]),
    }[verdict.action]
    await conn.execute(
        """
        UPDATE jobs SET status = $2, pool = $3, poison_p = $4, verdict_reason = $5,
            worker_id = CASE WHEN $2 = 'completed' THEN worker_id ELSE NULL END,
            result = COALESCE($6::jsonb, result)
        WHERE id = $1
        """,
        job_id, status, pool, verdict.posterior, verdict.reason, json.dumps(result) if result is not None else None,
    )
    if verdict.action == "complete":
        await conn.execute("UPDATE checkpoints SET step = $2, updated_at = NOW() WHERE job_id = $1",
                           job_id, job["total_steps"])
        job_completed_total.inc()
    if verdict.action == "quarantine":
        await conn.execute(
            """
            INSERT INTO incidents (job_id, handler, kind, signature, reason, poison_p, evidence)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (job_id) DO UPDATE SET
                -- Quarantined again after a release: the fix didn't hold. Re-open, and
                -- re-triage only if it now fails differently.
                resolution = 'open', resolution_note = 'quarantined again after release', resolved_at = NULL,
                reason = EXCLUDED.reason, poison_p = EXCLUDED.poison_p, evidence = EXCLUDED.evidence,
                kind = EXCLUDED.kind,
                triage_status = CASE WHEN incidents.signature IS DISTINCT FROM EXCLUDED.signature
                                     THEN 'pending' ELSE incidents.triage_status END,
                signature = EXCLUDED.signature, updated_at = NOW()
            """,
            job_id, job["handler"], kind, signature, verdict.reason, verdict.posterior,
            json.dumps([e.__dict__ for e in verdict.evidence]),
        )
    attempts_total.labels(kind=kind, pool=job["pool"]).inc()
    verdicts_total.labels(action=verdict.action).inc()
    return verdict, pool


@app.post("/jobs/{job_id}/attempts")
async def report_attempt(job_id: int, report: AttemptReport, _: None = Depends(require_worker_key)):
    conn = await get_conn()
    try:
        async with conn.transaction():
            job = await conn.fetchrow(
                "SELECT id, status, worker_id, attempts, pool, handler, total_steps FROM jobs WHERE id = $1 FOR UPDATE",
                job_id,
            )
            # Fencing: if the reaper already declared this attempt lost, or the job
            # moved on, a late report from a slow worker must not overwrite it.
            if (not job or job["status"] != "running" or job["worker_id"] != report.worker_id
                    or job["attempts"] != report.attempt):
                raise HTTPException(status_code=409, detail="Stale attempt")
            host = await conn.fetchval("SELECT host FROM workers WHERE id = $1", report.worker_id) or "unknown"
            verdict, pool = await _record_attempt(
                conn, job, host, report.kind, signature=report.signature, exit_code=report.exit_code,
                duration_ms=report.duration_ms, peak_rss_mb=report.peak_rss_mb, error=report.error,
                stack=report.stack, result=report.result,
            )
    finally:
        await release_conn(conn)
    if verdict.action in ("retry", "canary"):
        await _enqueue(job_id, pool)
    return {"action": verdict.action, "poison_p": verdict.posterior, "reason": verdict.reason}


async def _reap_lost_workers():
    """Jobs held by workers whose heartbeat stopped are recorded as 'lost' attempts.

    Several workers on one host going silent in the same pass is a host failure,
    so those attempts carry no evidence against their jobs.
    """
    if _pool is None:
        return
    requeue = []
    conn = await get_conn()
    try:
        async with conn.transaction():
            rows = await conn.fetch(
                """
                SELECT j.id, j.status, j.worker_id, j.attempts, j.pool, j.handler, j.total_steps, w.host
                FROM jobs j JOIN workers w ON w.id = j.worker_id
                WHERE j.status = 'running' AND w.last_heartbeat < NOW() - make_interval(secs => $1)
                FOR UPDATE OF j SKIP LOCKED
                """,
                WORKER_STALE_S,
            )
            per_host = TallyCounter(r["host"] for r in rows)
            for r in rows:
                verdict, pool = await _record_attempt(conn, r, r["host"], "lost", infra_hint=per_host[r["host"]] >= 2)
                logger.warning("job %s lost with worker %s on %s -> %s", r["id"], r["worker_id"], r["host"], verdict.action)
                if verdict.action in ("retry", "canary"):
                    requeue.append((r["id"], pool))
            if rows:
                await conn.execute("UPDATE workers SET status = 'stopped' WHERE id = ANY($1::int[])",
                                   [r["worker_id"] for r in rows])
    finally:
        await release_conn(conn)
    for job_id, pool in requeue:
        await _enqueue(job_id, pool)


async def _check_canary_and_retention(last_purge: float) -> float:
    conn = await get_conn()
    try:
        health = await _canary_health(conn)
        if health["canary_starved"]:
            logger.warning("%d suspect job(s) waiting for the canary pool, but no canary worker is alive",
                           health["canary_pending"])
        if time.monotonic() - last_purge < 3600:
            return last_purge
        # Attempt history is only needed for recent host baselines and for incidents,
        # whose evidence is kept for as long as the incident exists.
        deleted = await conn.execute(
            """
            DELETE FROM job_attempts
            WHERE created_at < NOW() - make_interval(days => $1)
              AND job_id NOT IN (SELECT job_id FROM incidents)
            """,
            ATTEMPT_RETENTION_DAYS,
        )
        logger.info("retention: %s attempt rows older than %d days", deleted, ATTEMPT_RETENTION_DAYS)
        return time.monotonic()
    finally:
        await release_conn(conn)


async def _reaper_loop():
    last_purge = 0.0
    while True:
        await asyncio_sleep(REAPER_INTERVAL_S)
        try:
            await _reap_lost_workers()
            last_purge = await _check_canary_and_retention(last_purge)
        except Exception as e:
            logger.warning("Reaper error: %s", e)


# ---------------- WORKER CONTROL ----------------

@app.post("/workers/register")
async def register_worker(payload: WorkerRegister, _: None = Depends(require_worker_key)):
    conn = await get_conn()
    try:
        worker_id = await conn.fetchval(
            "INSERT INTO workers (host, pool) VALUES ($1, $2) RETURNING id", payload.host, payload.pool
        )
    finally:
        await release_conn(conn)
    return {"worker_id": worker_id}


@app.post("/workers/start")
async def start_worker(payload: WorkerStart | None = None, _: None = Depends(require_admin_key)):
    if not ALLOW_SPAWN_WORKERS:
        raise HTTPException(status_code=403, detail="Worker spawning disabled")
    payload = payload or WorkerStart()

    cwd = Path(__file__).resolve().parents[1]
    conn = await get_conn()
    try:
        worker_id = await conn.fetchval(
            "INSERT INTO workers (host, pool) VALUES ($1, $2) RETURNING id",
            payload.host or os.getenv("WORKER_HOST") or socket.gethostname(),
            payload.pool,
        )
    finally:
        await release_conn(conn)

    worker_script = cwd / "worker" / "worker.py"
    _dbg("start_worker: spawning", {"worker_script_abs": str(worker_script), "exists": worker_script.exists()})
    try:
        err_log = cwd / ".cursor" / f"worker_{worker_id}_stderr.log"
        err_log.parent.mkdir(parents=True, exist_ok=True)
        err_f = open(err_log, "w")
        # Build env: inherit everything, then guarantee PYTHONPATH includes the
        # repo root (/app in Docker) so `from common.debug import _dbg` resolves.
        worker_env = os.environ.copy()
        existing_pp = worker_env.get("PYTHONPATH", "")
        repo_root = str(cwd)
        if repo_root not in existing_pp.split(os.pathsep):
            worker_env["PYTHONPATH"] = repo_root + (os.pathsep + existing_pp if existing_pp else "")
        worker_env["WORKER_POOL"] = payload.pool
        worker_env["WORKER_CHAOS_KILL_P"] = str(payload.chaos_kill_p)
        if payload.host:
            worker_env["WORKER_HOST"] = payload.host
        process = subprocess.Popen(
            [str(sys.executable), str(worker_script), str(worker_id)],
            cwd=str(cwd),
            env=worker_env,
            stderr=err_f,
            stdout=subprocess.DEVNULL,
        )
        _dbg("start_worker: spawned", {"worker_id": worker_id, "pid": process.pid, "err_log": str(err_log)})
    except Exception as e:
        _dbg("start_worker: spawn FAILED", {"worker_id": worker_id, "error": str(e)})
        raise

    return {"message": "worker created", "worker_id": worker_id, "pool": payload.pool}


@app.post("/workers/log")
async def worker_log(payload: WorkerLogPayload, _: None = Depends(require_worker_key)):
    worker_id = payload.worker_id
    conn = await get_conn()
    try:
        try:
            worker_id = int(worker_id)
        except Exception:
            return {"ok": False}

        await conn.execute(
            "INSERT INTO workers (id, status) VALUES ($1, 'running') ON CONFLICT (id) DO NOTHING",
            worker_id,
        )
        await conn.execute(
            """
            INSERT INTO worker_logs (worker_id, level, message)
            SELECT $1, $2, $3
            WHERE EXISTS (SELECT 1 FROM workers WHERE id = $1)
            """,
            worker_id,
            payload.level,
            payload.message,
        )
    except Exception as e:
        _dbg("worker_log exception", {"error": str(e), "worker_id": worker_id})
        return {"ok": False}
    finally:
        await release_conn(conn)
    return {"ok": True}


@app.post("/workers/heartbeat")
async def worker_heartbeat(payload: HeartbeatPayload, _: None = Depends(require_worker_key)):
    worker_id = payload.worker_id
    if worker_id is None:
        return {"ok": False}

    conn = await get_conn()
    try:
        await conn.execute(
            """
            INSERT INTO workers (id, status, last_heartbeat, host, pool)
            VALUES ($1, 'running', NOW(), COALESCE($2, 'local'), COALESCE($3, 'main'))
            ON CONFLICT (id)
            DO UPDATE SET status = 'running', last_heartbeat = NOW(),
                host = COALESCE($2, workers.host), pool = COALESCE($3, workers.pool)
            """,
            worker_id,
            payload.host,
            payload.pool,
        )
    finally:
        await release_conn(conn)
    return {"ok": True}


@app.get("/workers/status")
async def get_worker_status(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        rows = await conn.fetch(
            """
            SELECT w.id, w.status, w.last_heartbeat, w.host, w.pool, j.id AS current_job
            FROM workers w
            LEFT JOIN jobs j
                ON j.worker_id = w.id AND j.status = 'running'
            ORDER BY w.id
            """
        )
    finally:
        await release_conn(conn)

    now = time.time()
    workers = []
    active = idle = stale = 0
    for row in rows:
        last_ts = row["last_heartbeat"].timestamp() if row["last_heartbeat"] else None
        is_stale = (last_ts is None) or ((now - last_ts) > WORKER_STALE_S)
        if is_stale:
            state = "stale"
            stale += 1
        elif row["current_job"] is not None:
            state = "active"
            active += 1
        else:
            state = "idle"
            idle += 1
        workers.append(
            {
                "id": row["id"],
                "state": state,
                "status": row["status"],
                "host": row["host"],
                "pool": row["pool"],
                # Stored as UTC without a zone; mark it so browsers don't read it as local time.
                "last_heartbeat": (row["last_heartbeat"].replace(tzinfo=timezone.utc).isoformat()
                                   if row["last_heartbeat"] else None),
                "current_job_id": row["current_job"],
            }
        )

    worker_count.labels(state="active").set(active)
    worker_count.labels(state="idle").set(idle)
    worker_count.labels(state="stale").set(stale)

    return {
        "counts": {"active": active, "idle": idle, "stale": stale},
        "workers": workers,
    }


@app.get("/workers/logs")
async def get_worker_logs(limit: int = 50, _: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        rows = await conn.fetch(
            "SELECT id, worker_id, level, message, created_at FROM worker_logs ORDER BY id DESC LIMIT $1",
            limit,
        )
    finally:
        await release_conn(conn)
    return [
        {"id": r["id"], "worker_id": r["worker_id"], "level": r["level"], "message": r["message"], "created_at": r["created_at"].isoformat()}
        for r in rows
    ]


# ---------------- INCIDENTS ----------------

_INCIDENT_SUMMARY_COLS = """
    i.job_id, i.handler, i.kind, i.signature, i.reason, i.poison_p, i.triage_status, i.duplicate_of,
    i.reproduced, i.original_size, i.minimized_size, i.minimizer_probes, i.test_verified,
    i.report->>'summary' AS summary, i.resolution, i.resolution_note, i.resolved_at, i.created_at, i.updated_at
"""


@app.get("/incidents")
async def list_incidents(limit: int = 100, _: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        rows = await conn.fetch(
            f"SELECT {_INCIDENT_SUMMARY_COLS} FROM incidents i ORDER BY i.created_at DESC LIMIT $1", limit
        )
    finally:
        await release_conn(conn)
    return [dict(r) for r in rows]


async def _incident_detail(conn, job_id: int, include_payload: bool) -> dict:
    row = await conn.fetchrow(
        f"""
        SELECT {_INCIDENT_SUMMARY_COLS}, i.evidence, i.minimized_payload, i.report, i.regression_test,
               i.triage_error, j.payload_sha256{', j.payload' if include_payload else ''}
        FROM incidents i JOIN jobs j ON j.id = i.job_id WHERE i.job_id = $1
        """,
        job_id,
    )
    if not row:
        raise HTTPException(status_code=404, detail="No incident for this job")
    attempts = await conn.fetch(
        """
        SELECT attempt, worker_id, host, pool, kind, signature, exit_code, peak_rss_mb, duration_ms,
               error, stack, infra_suspected, poison_p, action, created_at
        FROM job_attempts WHERE job_id = $1 ORDER BY attempt
        """,
        job_id,
    )
    out = dict(row)
    for key in ("evidence", "report"):
        if isinstance(out.get(key), str):
            out[key] = json.loads(out[key])
    minimized = out.pop("minimized_payload")
    out["minimized_payload_b64"] = base64.b64encode(minimized).decode() if minimized is not None else None
    if include_payload:
        out["payload_b64"] = base64.b64encode(out.pop("payload")).decode()
    out["attempts"] = [{**dict(a), "stack": json.loads(a["stack"]) if a["stack"] else []} for a in attempts]
    return out


@app.get("/incidents/{job_id}")
async def get_incident(job_id: int, _: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        return await _incident_detail(conn, job_id, include_payload=False)
    finally:
        await release_conn(conn)


# ---------------- TRIAGE (used by the triage service) ----------------

@app.post("/triage/claim")
async def claim_incident(_: None = Depends(require_worker_key)):
    """Lease the oldest untriaged incident. Leases expire so a crashed triager's work is retried."""
    conn = await get_conn()
    try:
        job_id = await conn.fetchval(
            """
            UPDATE incidents SET triage_status = 'running', updated_at = NOW()
            WHERE job_id = (
                SELECT job_id FROM incidents
                WHERE (triage_status = 'pending' AND (retry_after IS NULL OR retry_after <= NOW()))
                   OR (triage_status = 'running' AND updated_at < NOW() - make_interval(secs => $1))
                ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 1
            )
            RETURNING job_id
            """,
            TRIAGE_LEASE_S,
        )
        if job_id is None:
            return {}
        return await _incident_detail(conn, job_id, include_payload=True)
    finally:
        await release_conn(conn)


@app.post("/triage/{job_id}")
async def update_incident(job_id: int, update: TriageUpdate, _: None = Depends(require_worker_key)):
    fields = update.model_dump(exclude_none=True)
    if "minimized_payload_b64" in fields:
        fields["minimized_payload"] = base64.b64decode(fields.pop("minimized_payload_b64"))
    if "report" in fields:
        fields["report"] = json.dumps(fields["report"])
    if "retry_after_s" in fields:
        fields["retry_after"] = datetime.now(timezone.utc) + timedelta(seconds=fields.pop("retry_after_s"))
    if not fields:
        return {"ok": True}
    cols = list(fields)
    assignments = ", ".join(f"{c} = ${i + 2}" for i, c in enumerate(cols))
    conn = await get_conn()
    try:
        status = await conn.execute(
            f"UPDATE incidents SET {assignments}, updated_at = NOW() WHERE job_id = $1",
            job_id, *[fields[c] for c in cols],
        )
    finally:
        await release_conn(conn)
    if status != "UPDATE 1":
        raise HTTPException(status_code=404, detail="No incident for this job")
    return {"ok": True}


# ---------------- RELEASE (fix deployed -> retry quarantined jobs) ----------------

class ReleaseRequest(BaseModel):
    force: bool = Field(False, description="Release without running the regression test")


class ReleaseResult(BaseModel):
    deployed: bool = Field(..., description="The regression test passes on the deployed code")
    output: str = ""


async def _release(conn, job_id: int, note: str) -> list[int]:
    """Re-queue every job held for this incident's bug: the job, byte-identical copies, and
    other jobs quarantined with the same stack signature. Runs inside a transaction."""
    rows = await conn.fetch(
        """
        UPDATE incidents SET resolution = 'released', resolution_note = $2, resolved_at = NOW(), updated_at = NOW()
        WHERE resolution <> 'released' AND (
            job_id = $1 OR duplicate_of = $1
            OR (signature LIKE '%@%:%' AND signature = (SELECT signature FROM incidents WHERE job_id = $1))
        )
        RETURNING job_id
        """,
        job_id, note,
    )
    ids = [r["job_id"] for r in rows]
    await conn.execute(
        """
        UPDATE jobs SET status = 'pending', pool = 'main', worker_id = NULL, poison_p = 0,
            released_at = NOW(), verdict_reason = $2
        WHERE id = ANY($1::int[]) AND status = 'quarantined'
        """,
        ids, f"released: {note}",
    )
    return ids


@app.post("/incidents/{job_id}/release")
async def request_release(job_id: int, req: ReleaseRequest | None = None, _: None = Depends(require_admin_key)):
    """Ask to retry the jobs quarantined for this bug.

    Normally the triage service first runs the incident's regression test
    against the deployed code and only releases if it now passes. force=true
    skips the check (e.g. an incident with no test).
    """
    req = req or ReleaseRequest()
    conn = await get_conn()
    released = []
    try:
        async with conn.transaction():
            inc = await conn.fetchrow("SELECT resolution, regression_test FROM incidents WHERE job_id = $1 FOR UPDATE",
                                      job_id)
            if not inc:
                raise HTTPException(status_code=404, detail="No incident for this job")
            if inc["resolution"] == "released":
                raise HTTPException(status_code=409, detail="Already released")
            if req.force:
                released = await _release(conn, job_id, "forced by an operator without verification")
            elif not inc["regression_test"]:
                raise HTTPException(status_code=409, detail="No regression test to verify the fix; use force")
            else:
                await conn.execute(
                    "UPDATE incidents SET resolution = 'release_requested', resolution_note = NULL, "
                    "updated_at = NOW() WHERE job_id = $1", job_id)
    finally:
        await release_conn(conn)
    for released_id in released:
        await _enqueue(released_id, "main")
    return {"resolution": "released" if req.force else "release_requested", "released_jobs": released}


@app.post("/triage/release/claim")
async def claim_release(_: None = Depends(require_worker_key)):
    """Lease one release request whose regression test needs running against the deployed code."""
    conn = await get_conn()
    try:
        row = await conn.fetchrow(
            """
            UPDATE incidents SET resolution = 'verifying', updated_at = NOW()
            WHERE job_id = (
                SELECT job_id FROM incidents
                WHERE resolution = 'release_requested'
                   OR (resolution = 'verifying' AND updated_at < NOW() - make_interval(secs => $1))
                ORDER BY updated_at FOR UPDATE SKIP LOCKED LIMIT 1
            )
            RETURNING job_id, handler, signature, regression_test
            """,
            TRIAGE_LEASE_S,
        )
    finally:
        await release_conn(conn)
    return dict(row) if row else {}


@app.post("/triage/{job_id}/release-result")
async def release_result(job_id: int, result: ReleaseResult, _: None = Depends(require_worker_key)):
    conn = await get_conn()
    released = []
    try:
        async with conn.transaction():
            state = await conn.fetchval("SELECT resolution FROM incidents WHERE job_id = $1 FOR UPDATE", job_id)
            if state != "verifying":
                raise HTTPException(status_code=409, detail=f"Incident is {state}, not verifying")
            if result.deployed:
                released = await _release(conn, job_id, "regression test passes on the deployed code")
            else:
                await conn.execute(
                    "UPDATE incidents SET resolution = 'fix_not_deployed', resolution_note = $2, updated_at = NOW() "
                    "WHERE job_id = $1", job_id, result.output[-2000:])
    finally:
        await release_conn(conn)
    for released_id in released:
        await _enqueue(released_id, "main")
    return {"released_jobs": released}


# ---------------- SSE ----------------

@app.get("/events")
async def sse_events(_: None = Depends(require_admin_key)):
    async def event_generator():
        while True:
            conn = await get_conn()
            try:
                stats_row = await conn.fetchrow("""
                    SELECT
                        COUNT(*)                                          AS total_jobs,
                        COUNT(*) FILTER (WHERE status = 'pending')        AS pending_jobs,
                        COUNT(*) FILTER (WHERE status = 'running')        AS running_jobs,
                        COUNT(*) FILTER (WHERE status = 'completed')      AS completed_jobs,
                        COUNT(*) FILTER (WHERE status = 'quarantined')    AS quarantined_jobs,
                        COUNT(*) FILTER (WHERE status = 'failed')         AS failed_jobs,
                        COALESCE(SUM(total_steps), 0)                     AS total_steps,
                        COALESCE(SUM(c.step), 0)                          AS completed_steps
                    FROM jobs j
                    LEFT JOIN checkpoints c ON c.job_id = j.id
                """)
                total_workers = await conn.fetchval("SELECT COUNT(*) FROM workers")
                system_paused = await fetch_system_paused(conn)

                total_steps = int(stats_row["total_steps"]) if stats_row else 0
                completed_steps = int(stats_row["completed_steps"]) if stats_row else 0
                overall_pct = int((completed_steps / total_steps) * 100) if total_steps > 0 else 0

                jobs = await conn.fetch("""
                    SELECT j.id, j.status, j.worker_id, j.total_steps, c.step, j.handler, j.pool, j.attempts, j.poison_p
                    FROM jobs j
                    JOIN checkpoints c ON j.id = c.job_id
                    ORDER BY j.id DESC
                    LIMIT 200
                """)
                workers = await conn.fetch("""
                    SELECT w.id, w.status, w.last_heartbeat, w.host, w.pool, j.id AS current_job
                    FROM workers w
                    LEFT JOIN jobs j ON j.worker_id = w.id AND j.status = 'running'
                    ORDER BY w.id
                """)
                stats_dict = {
                    "total_jobs": stats_row["total_jobs"] if stats_row else 0,
                    "pending_jobs": stats_row["pending_jobs"] if stats_row else 0,
                    "running_jobs": stats_row["running_jobs"] if stats_row else 0,
                    "completed_jobs": stats_row["completed_jobs"] if stats_row else 0,
                    "quarantined_jobs": stats_row["quarantined_jobs"] if stats_row else 0,
                    "failed_jobs": stats_row["failed_jobs"] if stats_row else 0,
                    "total_workers": total_workers,
                    "system_paused": system_paused,
                    "overall_pct": overall_pct,
                    **await _blast_radius(conn),
                }
                payload = {
                    "stats": stats_dict,
                    "jobs": [dict(r) for r in jobs],
                    "workers": [dict(r) for r in workers],
                    "ts": datetime.now(timezone.utc).isoformat(),
                }
                yield f"data: {json.dumps(payload, default=str)}\n\n"
            except Exception as e:
                _dbg("sse exception", {"error": str(e)})
                yield f"data: {json.dumps({'error': str(e)})}\n\n"
            finally:
                await release_conn(conn)
            await asyncio_sleep(2)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


# ---------------- HEALTH ----------------

@app.get("/health")
async def health():
    return {"ok": True}


@app.get("/health/ready")
async def health_ready():
    conn = await get_conn()
    try:
        await conn.execute("SELECT 1")
        status = "ready"
    except Exception:
        status = "not_ready"
    finally:
        await release_conn(conn)
    return {"status": status}


@app.get("/health/live")
async def health_live():
    return {"status": "live"}


# ---------------- SYSTEM / STATS ----------------

@app.get("/system/state")
async def system_state(_: None = Depends(require_worker_key)):
    conn = await get_conn()
    try:
        paused = await fetch_system_paused(conn)
    finally:
        await release_conn(conn)
    return {"system_paused": paused}


async def _blast_radius(conn) -> dict:
    """How many fleet (main pool) crashes each convicted job caused before it was stopped.

    Counts main-pool attempts that crashed with the incident's own signature,
    so an unrelated kill on a flaky host isn't charged to the poison. A retry
    counter lets a poison job crash the fleet max_attempts times; the canary
    pool should hold this near 1.
    """
    row = await conn.fetchrow(
        """
        SELECT COUNT(*) AS poison_jobs, COALESCE(AVG(fleet_crashes), 0) AS per_job
        FROM (
            SELECT i.job_id,
                   COUNT(a.id) FILTER (WHERE a.pool = 'main' AND a.signature = i.signature) AS fleet_crashes
            FROM incidents i LEFT JOIN job_attempts a ON a.job_id = i.job_id
            WHERE i.triage_status <> 'duplicate'
            GROUP BY i.job_id
        ) t
        """
    )
    return {
        "poison_jobs": row["poison_jobs"],
        "fleet_crashes_per_poison_job": round(float(row["per_job"]), 2),
        "retry_only_fleet_crashes_per_poison_job": ATTRIBUTION.max_attempts,
        **await _canary_health(conn),
    }


async def _canary_health(conn) -> dict:
    """Suspects only ever run on the canary pool, so a backlog with no live canary worker is an outage."""
    row = await conn.fetchrow(
        """
        SELECT
            (SELECT COUNT(*) FROM jobs WHERE pool = 'canary' AND status = 'pending') AS pending,
            (SELECT COUNT(*) FROM workers WHERE pool = 'canary' AND status = 'running'
                AND last_heartbeat > NOW() - make_interval(secs => $1)) AS alive
        """,
        WORKER_STALE_S,
    )
    canary_backlog.set(row["pending"])
    canary_workers.set(row["alive"])
    return {"canary_pending": row["pending"], "canary_workers_alive": row["alive"],
            "canary_starved": row["pending"] > 0 and row["alive"] == 0}


@app.get("/stats")
async def get_stats(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        total_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs")
        pending_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE status = 'pending'")
        running_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE status = 'running'")
        completed_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE status = 'completed'")
        quarantined_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE status = 'quarantined'")
        failed_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE status = 'failed'")
        total_steps = await conn.fetchval("SELECT COALESCE(SUM(total_steps),0) FROM jobs") or 0
        completed_steps = await conn.fetchval("SELECT COALESCE(SUM(c.step),0) FROM checkpoints c") or 0
        total_workers = await conn.fetchval("SELECT COUNT(*) FROM workers")
        system_paused = await fetch_system_paused(conn)
        blast = await _blast_radius(conn)
    finally:
        await release_conn(conn)

    overall_pct = 0
    if total_steps > 0:
        overall_pct = int((completed_steps / total_steps) * 100)

    return {
        "total_jobs": total_jobs,
        "pending_jobs": pending_jobs,
        "running_jobs": running_jobs,
        "completed_jobs": completed_jobs,
        "quarantined_jobs": quarantined_jobs,
        "failed_jobs": failed_jobs,
        "total_workers": total_workers,
        "total_steps": total_steps,
        "completed_steps": completed_steps,
        "overall_pct": overall_pct,
        "system_paused": system_paused,
        **blast,
    }


@app.post("/jobs/clear")
async def clear_jobs(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        await conn.execute("TRUNCATE TABLE incidents, job_attempts, checkpoints, jobs RESTART IDENTITY CASCADE")
    finally:
        await release_conn(conn)
    return {"ok": True}


@app.post("/workers/clear")
async def clear_workers(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        await conn.execute("UPDATE jobs SET status = 'pending' WHERE status = 'running'")
        await conn.execute("UPDATE jobs SET worker_id = NULL WHERE worker_id IS NOT NULL")
        await conn.execute("DELETE FROM workers")
        try:
            await conn.execute("ALTER SEQUENCE workers_id_seq RESTART WITH 1")
        except Exception:
            pass
    finally:
        await release_conn(conn)
    return {"ok": True, "note": "worker IDs reset if sequence existed"}


@app.post("/system/stop")
async def stop_system(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        await conn.execute(
            "UPDATE system_settings SET value = $1, updated_at = NOW() WHERE key = $2",
            "true",
            SYSTEM_PAUSED_KEY,
        )
    finally:
        await release_conn(conn)
    return {"paused": True}


@app.post("/system/continue")
async def continue_system(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        await conn.execute(
            "UPDATE system_settings SET value = $1, updated_at = NOW() WHERE key = $2",
            "false",
            SYSTEM_PAUSED_KEY,
        )
    finally:
        await release_conn(conn)
    return {"paused": False}
