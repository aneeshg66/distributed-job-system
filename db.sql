-- Idempotent: run by Postgres on first boot and by the manager on every startup,
-- so existing volumes pick up new columns.

CREATE TABLE IF NOT EXISTS workers (
    id SERIAL PRIMARY KEY,
    status TEXT CHECK (status IN ('running','stopped')) DEFAULT 'running',
    created_at TIMESTAMP DEFAULT NOW(),
    last_heartbeat TIMESTAMP DEFAULT NOW()
);
ALTER TABLE workers ADD COLUMN IF NOT EXISTS host TEXT NOT NULL DEFAULT 'local';
ALTER TABLE workers ADD COLUMN IF NOT EXISTS pool TEXT NOT NULL DEFAULT 'main';

CREATE TABLE IF NOT EXISTS jobs (
    id SERIAL PRIMARY KEY,
    status TEXT NOT NULL,
    total_steps INTEGER NOT NULL DEFAULT 1,
    worker_id INTEGER REFERENCES workers(id),
    created_at TIMESTAMP DEFAULT NOW()
);
ALTER TABLE jobs ALTER COLUMN total_steps SET DEFAULT 1;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS handler TEXT;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS payload BYTEA;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS payload_sha256 TEXT;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS pool TEXT NOT NULL DEFAULT 'main';
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS poison_p REAL NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS verdict_reason TEXT;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS result JSONB;
ALTER TABLE jobs DROP CONSTRAINT IF EXISTS jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
    CHECK (status IN ('pending','running','paused','completed','failed','quarantined'));
CREATE INDEX IF NOT EXISTS jobs_payload_sha256 ON jobs (payload_sha256) WHERE status = 'quarantined';

CREATE TABLE IF NOT EXISTS checkpoints (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    step INTEGER NOT NULL DEFAULT 0,
    updated_at TIMESTAMP DEFAULT NOW()
);

-- One row per execution attempt: the evidence the attribution model reads.
CREATE TABLE IF NOT EXISTS job_attempts (
    id BIGSERIAL PRIMARY KEY,
    job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL,
    worker_id INTEGER,
    host TEXT NOT NULL,
    pool TEXT NOT NULL,
    kind TEXT NOT NULL,
    signature TEXT,
    exit_code INTEGER,
    peak_rss_mb REAL,
    duration_ms INTEGER,
    error TEXT,
    stack JSONB,
    infra_suspected BOOLEAN NOT NULL DEFAULT FALSE,
    poison_p REAL,
    action TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (job_id, attempt)
);
CREATE INDEX IF NOT EXISTS job_attempts_host_time ON job_attempts (host, created_at);

-- One row per quarantined job, filled in by the triage service.
CREATE TABLE IF NOT EXISTS incidents (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    handler TEXT NOT NULL,
    kind TEXT,
    signature TEXT,
    reason TEXT,
    poison_p REAL,
    evidence JSONB,
    duplicate_of INTEGER REFERENCES jobs(id) ON DELETE SET NULL,
    triage_status TEXT NOT NULL DEFAULT 'pending'
        CHECK (triage_status IN ('pending','running','done','error','duplicate')),
    reproduced BOOLEAN,
    original_size INTEGER,
    minimized_payload BYTEA,
    minimized_size INTEGER,
    minimizer_probes INTEGER,
    report JSONB,
    regression_test TEXT,
    test_verified BOOLEAN,
    triage_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS incidents_signature ON incidents (signature);
-- Release lifecycle: open -> release_requested -> verifying -> released | fix_not_deployed
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS resolution TEXT NOT NULL DEFAULT 'open';
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS resolution_note TEXT;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS resolved_at TIMESTAMPTZ;
-- Triage deferred (e.g. every LLM provider out of quota) is not claimed again before this.
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS retry_after TIMESTAMPTZ;
-- Attempts before a release are about the old code; attribution only reads later ones.
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS released_at TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS worker_logs (
    id SERIAL PRIMARY KEY,
    worker_id INTEGER REFERENCES workers(id) ON DELETE CASCADE,
    level TEXT,
    message TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS system_settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TIMESTAMP DEFAULT NOW()
);

INSERT INTO system_settings (key, value)
VALUES ('system_paused', 'false')
ON CONFLICT (key) DO NOTHING;
