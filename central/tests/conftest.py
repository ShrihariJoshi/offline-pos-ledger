import os
import uuid

import pytest
from sqlalchemy import create_engine, text

TEST_DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql+psycopg://pos:pos@localhost:5432/ledger"
)
STORE = "store-12"


def uid(name: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, name))


def event(name: str, type_: str, occurred_at: str, seq: int = 1, **fields) -> dict:
    return {
        "event_id": uid(name),
        "type": type_,
        "store_id": STORE,
        "terminal_id": "t-1",
        "terminal_seq": seq,
        "occurred_at": occurred_at,
        **fields,
    }


@pytest.fixture
def engine():
    engine = create_engine(TEST_DATABASE_URL, pool_size=10)
    with engine.begin() as conn:
        conn.execute(text(
            "TRUNCATE event_log, rejected_events, sales, pending_dependents, store_day_totals CASCADE"
        ))
    yield engine
    engine.dispose()


def net_total(engine, day: str) -> int:
    with engine.connect() as conn:
        return conn.execute(
            text("SELECT net_minor FROM store_day_totals WHERE store_id = :store AND business_date = :day"),
            {"store": STORE, "day": day},
        ).scalar_one()
