"""Business-day closing with the whole central stack: two close workers, two ledger workers, the real clock."""
import json
import time
import uuid
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import httpx
import pytest
from sqlalchemy import create_engine, text

from harness.tests.stack import compose
from harness.tests.test_sales_ledger_system import CENTRAL_URL, wait_until_jobs_processed
from harness.tests.test_sync_system import CENTRAL_DB_URL

AUTH = {"Authorization": "Bearer dev-store-token-001"}
KOLKATA = ZoneInfo("Asia/Kolkata")
WORKERS = ("sales-ledger-worker", "business-day-close-worker")


@pytest.fixture(scope="module", autouse=True)
def stack():
    compose("build", "central-migrate", *WORKERS)
    compose("up", "-d", "--wait", "--scale", "sales-ledger-worker=2", "--scale", "business-day-close-worker=2",
            "central-lb", *WORKERS)
    yield
    compose("up", "-d", "--scale", "sales-ledger-worker=1", "--scale", "business-day-close-worker=1", *WORKERS)


def upload_sale(occurred_at: datetime, amount: int) -> str:
    event_id = str(uuid.uuid4())
    event = {"event_id": event_id, "store_id": "STORE-001", "terminal_id": "POS-001", "terminal_sequence": 1,
             "event_type": "sale", "occurred_at": occurred_at.isoformat(), "schema_version": 1, "customer_id": None,
             "payload": {"total_minor": amount, "currency": "INR", "lines": []}}
    httpx.post(f"{CENTRAL_URL}/api/v1/events/batch", headers=AUTH,
               json={"batch_id": str(uuid.uuid4()), "store_id": "STORE-001", "events": [event]}).raise_for_status()
    return event_id


def business_day(day: date) -> dict:
    return httpx.get(f"{CENTRAL_URL}/api/v1/stores/STORE-001/business-days/{day}", headers=AUTH).json()


def wait_until_closed(day: date, timeout: float = 60) -> dict:
    deadline = time.monotonic() + timeout
    while (body := business_day(day))["status"] != "CLOSED":
        assert time.monotonic() < deadline, body
        time.sleep(1)
    return body


def posting(event_id: str) -> tuple:
    engine = create_engine(CENTRAL_DB_URL)
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT amount_minor, economic_business_date, posting_business_date, adjustment_for_business_date
            FROM financial_ledger_entries WHERE source_event_id = :id
        """), {"id": event_id}).one()
    engine.dispose()
    return tuple(row)


def test_late_sales_for_a_past_monday_never_change_it():
    # A Monday long ago that no earlier run has used, so it starts without a business-day row.
    monday = date(1990, 1, 1) + timedelta(weeks=time.time_ns() % 1500)
    nine_pm = datetime(monday.year, monday.month, monday.day, 21, tzinfo=KOLKATA)

    first = upload_sale(nine_pm, 450)
    wait_until_jobs_processed(timeout=120)
    closed = wait_until_closed(monday)
    second = upload_sale(nine_pm + timedelta(minutes=1), 700)
    wait_until_jobs_processed(timeout=120)
    compose("restart", "business-day-close-worker")
    time.sleep(8)  # more than one poll of the restarted workers

    assert business_day(monday) == closed
    assert closed["frozen_totals"]["net_sales_minor"] == 0
    for event_id, amount in ((first, 450), (second, 700)):
        posted_amount, economic, posted, adjustment_for = posting(event_id)
        assert (posted_amount, economic, adjustment_for) == (amount, monday, monday)
        assert posted >= datetime.now(KOLKATA).date() - timedelta(days=1)
    verification = json.loads(compose("exec", "-T", "sales-ledger-worker", "python", "-m", "app.sales_ledger", "verify"))
    assert verification["matches"], verification["differences"]
