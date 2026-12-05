"""Workers killed with SIGKILL in the middle of a transaction, then restarted, with the whole central stack.

Each test uses a store of its own whose business day ends a few seconds after it starts, so the real
clock and the real close worker are used. A row lock held by the test stops a worker at a known point
inside its transaction; the worker is killed there.
"""
import json
import time
import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, text

from harness.tests.stack import compose
from harness.tests.test_sync_system import CENTRAL_DB_URL

LEDGER, CLOSER = "sales-ledger-worker", "business-day-close-worker"
INGEST = """
import sys
from app.batch_ingestion import ingest_batch
from app.db import engine
from app.schemas import EventBatch
ingest_batch(engine, EventBatch.model_validate_json(sys.argv[1]))
"""


@pytest.fixture(scope="module")
def central():
    compose("build", "central-migrate", "central-api-1", "central-api-2", LEDGER, CLOSER)
    compose("up", "-d", "--wait", "--scale", f"{LEDGER}=1", "--scale", f"{CLOSER}=1", "central-lb", LEDGER, CLOSER)
    engine = create_engine(CENTRAL_DB_URL)
    yield engine
    compose("up", "-d", LEDGER, CLOSER)
    engine.dispose()


def new_store(central, day_ends_in_seconds: int) -> str:
    """A store in UTC whose business day starts, and so its current day ends, that many seconds from now."""
    store_id = f"STORE-T{uuid.uuid4().hex[:8].upper()}"
    with central.begin() as conn:
        conn.execute(text("""
            INSERT INTO store_settings_versions (store_id, version, timezone, currency, business_day_start, effective_from)
            VALUES (:store_id, 1, 'UTC', 'INR',
                    CAST((clock_timestamp() AT TIME ZONE 'UTC') + make_interval(secs => :seconds) AS time(0)),
                    DATE '0001-01-01')
        """), {"store_id": store_id, "seconds": day_ends_in_seconds})
    return store_id


def event(store_id: str, event_type: str, payload: dict) -> dict:
    return {"event_id": str(uuid.uuid4()), "store_id": store_id, "terminal_id": "POS-001", "terminal_sequence": 1,
            "event_type": event_type, "occurred_at": datetime.now(timezone.utc).isoformat(), "schema_version": 1,
            "customer_id": None, "payload": payload}


def sale(store_id: str, amount: int) -> dict:
    return event(store_id, "sale", {"total_minor": amount, "currency": "INR", "lines": []})


def ret(store_id: str, sale_id: str, amount: int) -> dict:
    return event(store_id, "return", {"sale_id": sale_id, "amount_minor": amount, "reason": "customer_return"})


def ingest(store_id: str, *events: dict) -> None:
    """Through central's own ingestion code, inside a replica container."""
    batch = {"batch_id": str(uuid.uuid4()), "store_id": store_id, "events": list(events)}
    compose("exec", "-T", "central-api-1", "python", "-c", INGEST, json.dumps(batch))


def wait_for(check, timeout: float, what: str):
    deadline = time.monotonic() + timeout
    while not (result := check()):
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.5)
    return result


def scalar(central, sql: str, **params):
    with central.connect() as conn:
        return conn.execute(text(sql), params).scalar()


def pending_jobs(central, store_id: str) -> int:
    return scalar(central, "SELECT count(*) FROM processing_jobs WHERE store_id = :s AND status = 'PENDING'",
                  s=store_id)


def blocked_backend(central, statement: str) -> int | None:
    """The server process of a worker waiting for a lock while running `statement`."""
    return scalar(central, """
        SELECT pid FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE :statement
    """, statement=f"%{statement}%")


def backend_gone(central, pid: int) -> bool:
    return not scalar(central, "SELECT count(*) FROM pg_stat_activity WHERE pid = :pid", pid=pid)


def day(central, store_id: str) -> dict:
    with central.connect() as conn:
        return dict(conn.execute(text("""
            SELECT * FROM store_business_days WHERE store_id = :s ORDER BY business_date LIMIT 1
        """), {"s": store_id}).mappings().one())


def verify() -> None:
    result = json.loads(compose("exec", "-T", LEDGER, "python", "-m", "app.sales_ledger", "verify"))
    assert result["matches"], result["differences"]


def test_ledger_worker_killed_mid_job_applies_it_exactly_once_after_restart(central):
    store = new_store(central, day_ends_in_seconds=3600)
    first = sale(store, 1000)
    ingest(store, first)
    wait_for(lambda: pending_jobs(central, store) == 0, 30, "the first job")

    holder = central.connect()
    lock = holder.begin()
    holder.execute(text("SELECT 1 FROM store_day_sales_totals WHERE store_id = :s FOR UPDATE"), {"s": store})
    second, back = sale(store, 500), ret(store, first["event_id"], 300)
    ingest(store, second, back)
    # Ledger entries inserted, now waiting to add them to the day's totals: kill it there.
    pid = wait_for(lambda: blocked_backend(central, "INSERT INTO store_day_sales_totals"), 30, "the job to block")
    compose("kill", "-s", "SIGKILL", LEDGER)
    lock.rollback()
    holder.close()
    wait_for(lambda: backend_gone(central, pid), 30, "the killed worker's transaction to end")

    assert pending_jobs(central, store) == 1  # rolled back: still to do
    assert scalar(central, "SELECT count(*) FROM financial_ledger_entries WHERE store_id = :s", s=store) == 1

    compose("up", "-d", LEDGER)
    wait_for(lambda: pending_jobs(central, store) == 0, 60, "the job to be retried")
    with central.connect() as conn:
        entries = sorted(conn.execute(text("""
            SELECT source_event_id::text, entry_type, amount_minor FROM financial_ledger_entries WHERE store_id = :s
        """), {"s": store}).all())
        totals = conn.execute(text("""
            SELECT gross_sales_minor, returns_minor, net_sales_minor FROM store_day_sales_totals WHERE store_id = :s
        """), {"s": store}).one()
    assert entries == sorted([(first["event_id"], "SALE", 1000), (second["event_id"], "SALE", 500),
                              (back["event_id"], "RETURN", -300)])
    assert tuple(totals) == (1500, 300, 1200)
    verify()


def test_close_worker_killed_while_a_day_is_closing_finishes_it_after_restart(central):
    store = new_store(central, day_ends_in_seconds=8)
    compose("stop", LEDGER)  # the day's job stays pending, so the day cannot get past CLOSING
    ingest(store, sale(store, 700))
    wait_for(lambda: day(central, store)["status"] == "CLOSING", 60, "the day to start closing")
    compose("kill", "-s", "SIGKILL", CLOSER)

    closing = day(central, store)
    assert (closing["status"], closing["close_hash"]) == ("CLOSING", None)

    compose("up", "-d", LEDGER)
    wait_for(lambda: pending_jobs(central, store) == 0, 60, "the job")
    compose("up", "-d", CLOSER)
    closed = wait_for(lambda: (d := day(central, store))["status"] == "CLOSED" and d, 60, "the close")
    assert (closed["net_sales_minor"], closed["closing_started_at"]) == (700, closing["closing_started_at"])
    verify()


def test_close_worker_killed_during_the_final_close_commits_nothing_and_closes_after_restart(central):
    store = new_store(central, day_ends_in_seconds=8)
    orphan = ret(store, str(uuid.uuid4()), 50)  # names a sale that never arrives
    ingest(store, sale(store, 400), orphan)
    wait_for(lambda: pending_jobs(central, store) == 0, 30, "the job")

    holder = central.connect()
    lock = holder.begin()
    holder.execute(text("SELECT 1 FROM financial_event_context WHERE event_id = :e FOR UPDATE"),
                   {"e": orphan["event_id"]})
    # The final transaction flags references still pending before it snapshots the totals: kill it there.
    pid = wait_for(lambda: blocked_backend(central, "UPDATE financial_event_context"), 60, "the final close")
    compose("kill", "-s", "SIGKILL", CLOSER)
    lock.rollback()
    holder.close()
    wait_for(lambda: backend_gone(central, pid), 30, "the killed worker's transaction to end")

    interrupted = day(central, store)
    assert (interrupted["status"], interrupted["close_hash"], interrupted["close_attempts"]) == ("CLOSING", None, 0)
    assert scalar(central, "SELECT reference_pending_at_close FROM financial_event_context WHERE event_id = :e",
                  e=orphan["event_id"]) is None

    compose("up", "-d", CLOSER)
    closed = wait_for(lambda: (d := day(central, store))["status"] == "CLOSED" and d, 60, "the close")
    assert (closed["net_sales_minor"], closed["close_attempts"]) == (400, 1)
    assert scalar(central, "SELECT reference_pending_at_close FROM financial_event_context WHERE event_id = :e",
                  e=orphan["event_id"]) is True
    verify()
