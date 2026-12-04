import json
import os
import uuid
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text

CENTRAL_DIR = Path(__file__).resolve().parents[1]
DB_HOST = os.environ.get("TEST_DB_HOST", "localhost:5434")
os.environ["DATABASE_URL"] = f"postgresql+psycopg://central:central@{DB_HOST}/central_test"
os.environ["STORE_TOKENS"] = "STORE-001:token-001,STORE-002:token-002"
os.environ["STORE_SETTINGS"] = json.dumps({store: {"timezone": "Asia/Kolkata", "currency": "INR"}
                                           for store in ("STORE-001", "STORE-002")})

from fastapi.testclient import TestClient  # noqa: E402

from app.db import engine  # noqa: E402
from app.main import app  # noqa: E402

AUTH = {"Authorization": "Bearer token-001"}


@pytest.fixture(scope="session", autouse=True)
def test_database():
    admin = create_engine(f"postgresql+psycopg://central:central@{DB_HOST}/postgres", isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        conn.execute(text("DROP DATABASE IF EXISTS central_test WITH (FORCE)"))
        conn.execute(text("CREATE DATABASE central_test"))
    admin.dispose()
    command.upgrade(Config(str(CENTRAL_DIR / "alembic.ini")), "head")


@pytest.fixture
def client():
    empty_database()
    with TestClient(app) as client:
        yield client


def empty_database() -> None:
    """Everything but the store settings. TRUNCATE is an operator action the row triggers do not see."""
    with engine.begin() as conn:
        conn.execute(text("""
            TRUNCATE event_log, ingestion_batches, processing_jobs, financial_event_processing, sale_cases,
                     sale_actions, financial_ledger_entries, store_day_sales_totals, store_business_days,
                     financial_event_context
        """))


def make_event(event_type: str = "sale", sequence: int = 1, **payload) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "store_id": "STORE-001",
        "terminal_id": "POS-001",
        "terminal_sequence": sequence,
        "event_type": event_type,
        "occurred_at": "2026-12-04T12:00:00Z",
        "schema_version": 1,
        "customer_id": None,
        "payload": payload or {"total_minor": 1250},
    }


def make_batch(*events: dict) -> dict:
    return {"batch_id": str(uuid.uuid4()), "store_id": "STORE-001", "events": list(events)}


def count(sql: str) -> int:
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar_one()
