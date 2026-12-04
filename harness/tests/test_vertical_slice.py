"""One POS -> Store Edge -> PostgreSQL, step by step, before scaling to eight terminals."""
import asyncio

import httpx
import pytest
from sqlalchemy import create_engine, text

from harness.tests.stack import (
    DB_URL, EDGE_URL, compose, events_for, run_response_dropping_proxy, token, wait_until_ready,
)
from terminal_simulator.event_client import AMBIGUOUS, EventClient

HEADERS = {"Authorization": f"Bearer {token('POS-001')}"}


@pytest.fixture(scope="module", autouse=True)
def stack():
    compose("build", "store-edge")
    compose("up", "-d", "store-postgres", "store-edge")
    compose("stop", "store-sync-worker")  # this slice ends at the edge; events must stay PENDING_CENTRAL
    wait_until_ready()
    yield
    compose("start", "store-sync-worker")


def stored_rows(event_id: str) -> list:
    engine = create_engine(DB_URL)
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT event_id::text, received_at, delivery_status FROM events WHERE event_id = :id"),
            {"id": event_id},
        ).all()
    engine.dispose()
    return rows


def submit(event: dict) -> httpx.Response:
    return httpx.post(f"{EDGE_URL}/api/v1/events", json=event, headers=HEADERS)


def test_one_terminal_store_retry_restart():
    e1 = events_for("POS-001", 1)[0]

    first = submit(e1)
    assert first.status_code == 201
    [row] = stored_rows(e1["event_id"])  # committed before the ack arrived
    assert row.delivery_status == "PENDING_CENTRAL"

    retry = submit(e1)
    assert retry.status_code == 200
    assert retry.json() == {**first.json(), "duplicate": True}
    assert len(stored_rows(e1["event_id"])) == 1

    compose("restart", "store-edge")
    wait_until_ready()
    assert stored_rows(e1["event_id"]) == [row]
    assert submit(e1).json() == {**first.json(), "duplicate": True}


def test_response_lost_after_commit_then_retry_gets_original_receipt():
    e2 = events_for("POS-001", 1)[0]

    async def submit_through_lossy_link():
        proxy = await run_response_dropping_proxy(target_port=8000)
        async with proxy, httpx.AsyncClient(base_url="http://localhost:8099", timeout=5) as http:
            return await EventClient(http, token("POS-001"), max_attempts=1).submit(e2)

    lost = asyncio.run(submit_through_lossy_link())

    assert lost.outcome == AMBIGUOUS  # the terminal cannot know whether E2 was stored
    [row] = stored_rows(e2["event_id"])  # but it was committed
    retry = submit(e2)
    assert retry.status_code == 200
    assert retry.json()["duplicate"] is True
    assert retry.json()["received_at"].replace("Z", "+00:00") == row.received_at.isoformat()
    assert len(stored_rows(e2["event_id"])) == 1
