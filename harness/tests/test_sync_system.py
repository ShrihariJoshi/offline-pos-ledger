"""Store edge -> central synchronization with the whole stack running, including WAN loss and restarts."""
import asyncio
import subprocess
import time

import pytest
from sqlalchemy import create_engine, text

from harness.tests.stack import (
    DB_URL, compose, events_for, metrics, network, run_simulator_in_store_lan, wait_until_ready,
)
from harness.tests.test_store_system import submit_from_all_terminals
from terminal_simulator.event_client import STORED

CENTRAL_DB_URL = "postgresql+psycopg://central:central@localhost:5434/central"


@pytest.fixture(scope="module", autouse=True)
def stack():
    compose("build", "store-edge", "store-sync-worker", "terminal-simulator", "central-migrate")
    compose("up", "-d", "--wait", "store-edge", "store-sync-worker", "central-lb")
    wait_until_ready()


def undelivered() -> int:
    """Events not yet acknowledged by central: PENDING_CENTRAL or BATCHED."""
    m = metrics()
    return m["stored_events"] - m["sync"]["delivered_events"]


def wait_until_delivered(timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while undelivered() > 0:
        assert time.monotonic() < deadline, f"{undelivered()} events still undelivered after {timeout}s"
        time.sleep(1)


def assert_edge_and_central_agree() -> None:
    """Every event the edge accepted is in central exactly once, with the same fingerprint."""
    edge_db, central_db = create_engine(DB_URL), create_engine(CENTRAL_DB_URL)
    with edge_db.connect() as conn:
        edge = dict(conn.execute(text("SELECT event_id::text, fingerprint FROM events")).all())
        undelivered = conn.execute(text("SELECT count(*) FROM events WHERE delivery_status <> 'DELIVERED'")).scalar()
    with central_db.connect() as conn:
        central = dict(conn.execute(text(
            "SELECT event_id::text, fingerprint FROM event_log WHERE store_id = 'STORE-001' AND event_id::text = ANY(:ids)"
        ), {"ids": list(edge)}).all())
    edge_db.dispose()
    central_db.dispose()
    assert undelivered == 0
    assert central == edge  # event_id is unique in central, so equal dicts mean exactly once


def worker_can_reach_central() -> bool:
    probe = "import urllib.request; urllib.request.urlopen('http://central-lb/health/live', timeout=2)"
    try:
        compose("exec", "-T", "store-sync-worker", "python", "-c", probe)
        return True
    except subprocess.CalledProcessError:
        return False


def test_six_hour_wan_outage_then_full_reconciliation():
    wait_until_delivered(timeout=120)
    delivered_before = metrics()["sync"]["delivered_events"]
    worker = compose("ps", "-q", "store-sync-worker").strip()
    wan = network("wan")

    subprocess.run(["docker", "network", "disconnect", wan, worker], check=True)
    try:
        assert not worker_can_reach_central()
        # 8 terminals x 720 events, one every 30 simulated seconds = 6 hours of trading, sent unthrottled.
        report = run_simulator_in_store_lan(
            "--seed", str(time.time_ns()),
            "--events-per-terminal", "720", "--interval-seconds", "30", "--rate", "0",
            "--retry-rate", "0.05", "--late-rate", "0.05", "--shuffle-window", "4", "--dependents-first",
        )
        assert report["outcomes"] == {STORED: report["requests"]}  # the LAN path never noticed the outage
        assert report["statuses"]["201"] == 8 * 720
        assert undelivered() == 8 * 720
        assert metrics()["sync"]["failed_upload_attempts"] > 0

        compose("restart", "store-sync-worker")  # a restart keeps it off the wan
        assert not worker_can_reach_central()
        time.sleep(5)
        assert undelivered() == 8 * 720
        assert metrics()["sync"]["delivered_events"] == delivered_before  # nothing falsely acknowledged
    finally:
        subprocess.run(["docker", "network", "connect", wan, worker], check=True)

    wait_until_delivered(timeout=180)  # includes up to one capped backoff
    assert_edge_and_central_agree()


def test_sync_worker_killed_mid_upload_resumes_its_batch():
    wait_until_delivered(timeout=120)
    streams = {f"POS-00{n}": events_for(f"POS-00{n}", 300) for n in range(1, 9)}

    async def ingest_while_killing_worker():
        upload = asyncio.create_task(submit_from_all_terminals(streams))
        await asyncio.sleep(1)
        await asyncio.to_thread(compose, "kill", "-s", "SIGKILL", "store-sync-worker")
        return await upload

    assert all(s.outcome == STORED for s in asyncio.run(ingest_while_killing_worker()))
    assert undelivered() > 0
    compose("up", "-d", "store-sync-worker")

    wait_until_delivered(timeout=180)  # same SYNC_WORKER_ID, so its IN_FLIGHT batch resumes at once
    assert_edge_and_central_agree()


def test_edge_and_central_restarts_during_sync_lose_and_duplicate_nothing():
    wait_until_delivered(timeout=120)
    streams = {f"POS-00{n}": events_for(f"POS-00{n}", 300) for n in range(1, 9)}

    async def ingest_while_restarting():
        upload = asyncio.create_task(submit_from_all_terminals(streams))
        await asyncio.sleep(1)
        await asyncio.to_thread(compose, "restart", "central-api-1", "central-api-2", "central-db")
        return await upload

    assert all(s.outcome == STORED for s in asyncio.run(ingest_while_restarting()))
    compose("restart", "store-postgres", "store-edge", "store-sync-worker")
    compose("up", "-d", "--wait", "central-lb", "store-sync-worker")
    wait_until_ready()

    wait_until_delivered(timeout=180)
    assert_edge_and_central_agree()
