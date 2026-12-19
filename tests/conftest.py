import os

# Integration tests import manager.main, which reads these at import time.
os.environ.setdefault("REQUIRE_API_KEYS", "0")
os.environ.setdefault("ALLOW_SPAWN_WORKERS", "0")
os.environ.setdefault("DB_HOST", "127.0.0.1")
os.environ.setdefault("DB_PORT", "5432")
os.environ.setdefault("DB_NAME", "job_system")
os.environ.setdefault("DB_USER", "postgres")
os.environ.setdefault("DB_PASSWORD", "change-me")
