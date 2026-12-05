"""Sales ledger with the whole stack: terminals -> edge -> sync -> central -> two ledger workers -> daily totals."""
import json
import subprocess
import time
from datetime import date, datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import create_engine, text

from harness.tests.stack import compose, run_simulator_in_store_lan, wait_until_ready
from harness.tests.test_sync_system import CENTRAL_DB_URL, wait_until_delivered
from terminal_simulator.event_client import STORED

CENTRAL_URL = "http://localhost:8080"


@pytest.fixture(scope="module", autouse=True)
def stack():
    compose("build", "store-edge", "store-sync-worker", "terminal-simulator", "central-migrate", "sales-ledger-worker")
    compose("up", "-d", "--wait", "--scale", "sales-ledger-worker=2", "store-edge", "store-sync-worker",
            "central-lb", "sales-ledger-worker")
    wait_until_ready()
    yield
    compose("up", "-d", "--scale", "sales-ledger-worker=1", "sales-ledger-worker")


def wait_until_jobs_processed(timeout: float) -> None:
    central = create_engine(CENTRAL_DB_URL)
    deadline = time.monotonic() + timeout
    try:
        while True:
            with central.connect() as conn:
                pending = conn.execute(text("SELECT count(*) FROM processing_jobs WHERE status = 'PENDING'")).scalar()
            if pending == 0:
                return
            assert time.monotonic() < deadline, f"{pending} ledger jobs still pending after {timeout}s"
            time.sleep(1)
    finally:
        central.dispose()


def test_out_of_order_store_traffic_gives_totals_equal_to_a_rebuild():
    report = run_simulator_in_store_lan(
        "--seed", str(time.time_ns()), "--events-per-terminal", "300", "--interval-seconds", "60", "--rate", "0",
        "--retry-rate", "0.1", "--late-rate", "0.1", "--shuffle-window", "6", "--dependents-first",
        # 300 events a minute apart: start 6 hours ago so none is dated beyond Central's clock-skew tolerance.
        "--start", (datetime.now(timezone.utc) - timedelta(hours=6)).isoformat(),
    )
    assert set(report["outcomes"]) == {STORED}

    wait_until_delivered(timeout=180)
    wait_until_jobs_processed(timeout=300)

    # Rebuilds every store-day from the event log with the same projector and compares with the live totals.
    try:
        output = compose("exec", "-T", "sales-ledger-worker", "python", "-m", "app.sales_ledger", "verify")
    except subprocess.CalledProcessError as exc:  # exit 1 means a mismatch; its report is still on stdout
        output = exc.stdout
    verification = json.loads(output)
    assert verification["matches"], verification["differences"]

    today = date.today()
    body = httpx.get(f"{CENTRAL_URL}/api/v1/stores/STORE-001/daily-totals",
                     params={"from": str(today - timedelta(days=30)), "to": str(today + timedelta(days=1))},
                     headers={"Authorization": "Bearer dev-store-token-001"}).json()
    assert body["days"] and body["freshness"]["pending_jobs"] == 0
    for day in body["days"]:
        assert day["net_sales_minor"] == (day["gross_sales_minor"] - day["returns_minor"] - day["voids_minor"]
                                          + day["void_return_reversals_minor"])

