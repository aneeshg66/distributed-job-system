# manager/main.py
import asyncio
from fastapi import FastAPI, Depends, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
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
from collections import defaultdict
from datetime import datetime, timezone
from common.debug import _dbg
from prometheus_fastapi_instrumentator import Instrumentator
from prometheus_client import Counter, Gauge
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

ROOT = Path(__file__).resolve().parents[1]
dotenv_path = ROOT / ".env"
load_dotenv(dotenv_path, override=True)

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
REDIS_STREAM = "djs:jobs"
REDIS_GROUP = "djs-workers"
RECONCILE_INTERVAL_S = int(os.getenv("RECONCILE_INTERVAL_S", "30"))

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


class JobCreate(BaseModel):
    total_steps: int = Field(..., gt=0, description="Total number of steps for the job")


class AssignJob(BaseModel):
    worker_id: int | None = Field(None, description="Identifier of the worker requesting a job")
    wait_ms: int = Field(0, ge=0, description="Max milliseconds to wait for a pending job")


class WorkerLogPayload(BaseModel):
    worker_id: int | None = Field(None, description="Worker identifier")
    level: str | None = Field("info", description="Log level")
    message: str | None = Field(None, description="Log message")


class HeartbeatPayload(BaseModel):
    worker_id: int | None = Field(None, description="Worker identifier")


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

    await _ensure_system_settings()
    if REQUIRE_API_KEYS and (not ADMIN_API_KEY or not WORKER_API_KEY):
        raise RuntimeError("API keys required but not configured")

    # Redis: connect and ensure consumer group exists
    _redis = await aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        await _redis.xgroup_create(REDIS_STREAM, REDIS_GROUP, id="0", mkstream=True)
        logger.info("Redis consumer group created")
    except aioredis.ResponseError as e:
        if "BUSYGROUP" in str(e):
            logger.info("Redis consumer group already exists")
        else:
            raise

    # Reconcile: push any pre-existing pending jobs into the stream
    await _reconcile_pending_jobs()
    # Background task: re-queue stranded pending jobs periodically
    asyncio.create_task(_reconcile_loop())
    logger.info("Redis job stream ready")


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


async def _ensure_system_settings():
    conn = await get_conn()
    try:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS system_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TIMESTAMP DEFAULT NOW()
            )
            """
        )
        await conn.execute(
            """
            INSERT INTO system_settings (key, value)
            VALUES ($1, $2)
            ON CONFLICT (key) DO NOTHING
            """,
            SYSTEM_PAUSED_KEY,
            "false",
        )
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


# ---------------- JOB APIs ----------------

@app.post("/jobs")
async def create_job(payload: JobCreate, _: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        job_id = await conn.fetchval(
            "INSERT INTO jobs (status, total_steps) VALUES ('pending', $1) RETURNING id",
            payload.total_steps,
        )
        await conn.execute("INSERT INTO checkpoints (job_id, step) VALUES ($1, 0)", job_id)
        job_created_total.inc()
    finally:
        await release_conn(conn)
    # Push into Redis stream so waiting workers unblock immediately
    if _redis is not None:
        await _redis.xadd(REDIS_STREAM, {"job_id": str(job_id)})
    return {"job_id": job_id}


@app.get("/jobs/progress")
async def get_job_progress(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        rows = await conn.fetch(
            """
            SELECT j.id, j.status, j.worker_id, j.total_steps, c.step
            FROM jobs j
            JOIN checkpoints c ON j.id = c.job_id
            ORDER BY j.id
            """
        )
    finally:
        await release_conn(conn)
    return [
        {
            "id": r["id"],
            "status": r["status"],
            "worker_id": r["worker_id"],
            "total_steps": r["total_steps"],
            "step": r["step"],
        }
        for r in rows
    ]


async def _reconcile_pending_jobs():
    """Push any DB-pending jobs back into the Redis stream.

    Idempotent: the DB FOR UPDATE SKIP LOCKED in assign_next_job deduplicates
    any duplicate stream messages, so harmless to call multiple times.
    """
    if _redis is None or _pool is None:
        return
    conn = await get_conn()
    try:
        rows = await conn.fetch("SELECT id FROM jobs WHERE status = 'pending'")
        for r in rows:
            await _redis.xadd(REDIS_STREAM, {"job_id": str(r["id"])})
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

    if _redis is None:
        raise HTTPException(status_code=503, detail="Job queue unavailable")

    # Block on Redis stream — unblocks the moment a job is published
    block_ms = wait_ms if wait_ms > 0 else 100  # short poll if no wait requested
    try:
        messages = await _redis.xreadgroup(
            groupname=REDIS_GROUP,
            consumername=consumer,
            streams={REDIS_STREAM: ">"},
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
        await _redis.xack(REDIS_STREAM, REDIS_GROUP, msg_id)
        return {}

    job_id = int(job_id_str)

    conn = await get_conn()
    try:
        # Check system pause before doing DB work
        if await fetch_system_paused(conn):
            # ACK so the message isn't stuck in PEL; reconcile will re-add pending jobs
            await _redis.xack(REDIS_STREAM, REDIS_GROUP, msg_id)
            return {}

        async with conn.transaction():
            row = await conn.fetchrow(
                """
                SELECT j.id, j.total_steps, c.step
                FROM jobs j
                JOIN checkpoints c ON j.id = c.job_id
                WHERE j.id = $1 AND j.status = 'pending'
                FOR UPDATE SKIP LOCKED
                """,
                job_id,
            )

            if not row:
                # Already claimed by another worker or doesn't exist — ACK and return
                await _redis.xack(REDIS_STREAM, REDIS_GROUP, msg_id)
                return {}

            updated = await conn.execute(
                "UPDATE jobs SET status = 'running', worker_id = $1 WHERE id = $2 AND status = 'pending'",
                worker_id,
                job_id,
            )
            if updated != "UPDATE 1":
                await _redis.xack(REDIS_STREAM, REDIS_GROUP, msg_id)
                return {}

            # ACK only after a successful DB assignment
            await _redis.xack(REDIS_STREAM, REDIS_GROUP, msg_id)
            return {
                "job_id": job_id,
                "total_steps": row["total_steps"],
                "start_step": row["step"],
            }
    finally:
        await release_conn(conn)


# ---------------- WORKER CONTROL ----------------

@app.post("/workers/start")
async def start_worker(_: None = Depends(require_admin_key)):
    if not ALLOW_SPAWN_WORKERS:
        raise HTTPException(status_code=403, detail="Worker spawning disabled")

    cwd = Path(__file__).resolve().parents[1]
    conn = await get_conn()
    try:
        worker_id = await conn.fetchval("INSERT INTO workers DEFAULT VALUES RETURNING id")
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

    return {"message": "worker created", "worker_id": worker_id}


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
            INSERT INTO workers (id, status, last_heartbeat)
            VALUES ($1, 'running', NOW())
            ON CONFLICT (id)
            DO UPDATE SET status = 'running', last_heartbeat = NOW()
            """,
            worker_id,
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
            SELECT w.id, w.status, w.last_heartbeat, j.id AS current_job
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
                "last_heartbeat": row["last_heartbeat"].isoformat() if row["last_heartbeat"] else None,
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
                    SELECT j.id, j.status, j.worker_id, j.total_steps, c.step
                    FROM jobs j
                    JOIN checkpoints c ON j.id = c.job_id
                    ORDER BY j.id
                """)
                workers = await conn.fetch("""
                    SELECT w.id, w.status, w.last_heartbeat, j.id AS current_job
                    FROM workers w
                    LEFT JOIN jobs j ON j.worker_id = w.id AND j.status = 'running'
                    ORDER BY w.id
                """)
                stats_dict = {
                    "total_jobs": stats_row["total_jobs"] if stats_row else 0,
                    "pending_jobs": stats_row["pending_jobs"] if stats_row else 0,
                    "running_jobs": stats_row["running_jobs"] if stats_row else 0,
                    "completed_jobs": stats_row["completed_jobs"] if stats_row else 0,
                    "total_workers": total_workers,
                    "system_paused": system_paused,
                    "overall_pct": overall_pct,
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


@app.get("/stats")
async def get_stats(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        total_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs")
        pending_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE status = 'pending'")
        running_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE status = 'running'")
        completed_jobs = await conn.fetchval("SELECT COUNT(*) FROM jobs WHERE status = 'completed'")
        total_steps = await conn.fetchval("SELECT COALESCE(SUM(total_steps),0) FROM jobs") or 0
        completed_steps = await conn.fetchval("SELECT COALESCE(SUM(c.step),0) FROM checkpoints c") or 0
        total_workers = await conn.fetchval("SELECT COUNT(*) FROM workers")
        system_paused = await fetch_system_paused(conn)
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
        "total_workers": total_workers,
        "total_steps": total_steps,
        "completed_steps": completed_steps,
        "overall_pct": overall_pct,
        "system_paused": system_paused,
    }


@app.post("/jobs/clear")
async def clear_jobs(_: None = Depends(require_admin_key)):
    conn = await get_conn()
    try:
        await conn.execute("TRUNCATE TABLE checkpoints, jobs RESTART IDENTITY CASCADE")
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
