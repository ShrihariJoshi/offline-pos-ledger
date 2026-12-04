import os
import uuid
from datetime import datetime, timedelta, timezone

from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text

STORE_EDGE_DIR = Path(__file__).resolve().parents[1]
DB_HOST = os.environ.get("TEST_DB_HOST", "localhost:5433")
os.environ["DATABASE_URL"] = f"postgresql+psycopg://edge:edge@{DB_HOST}/store_edge_test"
os.environ["TERMINAL_TOKENS"] = ",".join(f"POS-{n:03}:token-{n:03}" for n in range(1, 9))

from fastapi.testclient import TestClient  # noqa: E402

from app.db import engine  # noqa: E402
from app.main import app  # noqa: E402


@pytest.fixture(scope="session", autouse=True)
def test_database():
    admin = create_engine(f"postgresql+psycopg://edge:edge@{DB_HOST}/postgres", isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        conn.execute(text("DROP DATABASE IF EXISTS store_edge_test WITH (FORCE)"))
        conn.execute(text("CREATE DATABASE store_edge_test"))
    admin.dispose()
    command.upgrade(Config(str(STORE_EDGE_DIR / "alembic.ini")), "head")


@pytest.fixture
def client():
    with TestClient(app) as client:
        with engine.begin() as conn:
            conn.execute(text("TRUNCATE events, sync_batch_events, sync_batches"))
        yield client


def auth(terminal: str = "POS-001") -> dict:
    return {"Authorization": f"Bearer token-{terminal[-3:]}"}


def make_event(event_type: str = "sale", terminal: str = "POS-001", sequence: int = 1,
               hours_ago: float = 0, **payload) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "store_id": "STORE-001",
        "terminal_id": terminal,
        "terminal_sequence": sequence,
        "event_type": event_type,
        "occurred_at": (datetime.now(timezone.utc) - timedelta(hours=hours_ago)).isoformat(),
        "schema_version": 1,
        "customer_id": None,
        "payload": payload or {"total_minor": 1250},
    }


def stored_count() -> int:
    with engine.connect() as conn:
        return conn.execute(text("SELECT count(*) FROM events")).scalar_one()
