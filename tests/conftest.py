import os
import pytest
from manager.main import app as manager_app


@pytest.fixture(scope="session", autouse=True)
def test_env():
    os.environ["REQUIRE_API_KEYS"] = "0"
    os.environ["ALLOW_SPAWN_WORKERS"] = "0"
    os.environ.setdefault("DB_HOST", "127.0.0.1")
    os.environ.setdefault("DB_PORT", "5432")
    os.environ.setdefault("DB_NAME", "job_system")
    os.environ.setdefault("DB_USER", "postgres")
    os.environ.setdefault("DB_PASSWORD", "change-me")
