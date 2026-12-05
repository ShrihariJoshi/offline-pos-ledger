"""Level 1/2 loyalty scope: loyalty_earn and loyalty_burn are stored exactly once over at-least-once delivery.

Balances and their convergence are Level 3 (M7) and are not tested or claimed here.
"""
import asyncio
import uuid
from datetime import datetime, timezone

import httpx
from sqlalchemy import create_engine, text

from harness.tests.stack import compose

CENTRAL_DB_URL = "postgresql+psycopg://central:central@localhost:5434/central"
REPLICAS = ["http://localhost:8001", "http://localhost:8002"]
STORE = {"Authorization": "Bearer dev-store-token-001"}


def loyalty(event_type: str, sequence: int, points: int) -> dict:
    return {"event_id": str(uuid.uuid4()), "store_id": "STORE-001", "terminal_id": "POS-LOY",
            "terminal_sequence": sequence, "event_type": event_type,
            "occurred_at": datetime.now(timezone.utc).isoformat(), "schema_version": 1, "customer_id": "CUST-1",
            "payload": {"account_id": "CUST-1", "points": points}}


async def deliver(batches: list[list[dict]]) -> list[httpx.Response]:
    async with httpx.AsyncClient(timeout=30) as client:
        return await asyncio.gather(*[
            client.post(f"{REPLICAS[i % 2]}/api/v1/events/batch", headers=STORE,
                        json={"batch_id": str(uuid.uuid4()), "store_id": "STORE-001", "events": events})
            for i, events in enumerate(batches)])


def test_loyalty_events_are_stored_once_through_both_replicas_and_conflicts_are_refused():
    compose("up", "-d", "--build", "--wait", "central-api-1", "central-api-2")
    events = [loyalty("loyalty_earn", 1, 120), loyalty("loyalty_burn", 2, 50)]
    # Each event three times at once, in different batches, through both replicas.
    responses = asyncio.run(deliver([[e] for e in events for _ in range(3)]))
    assert all(r.status_code == 201 for r in responses), [r.text for r in responses]
    assert sum(r.json()["new_events"] for r in responses) == 2
    assert sum(r.json()["duplicate_events"] for r in responses) == 4

    changed = {**events[1], "payload": {"account_id": "CUST-1", "points": 5000}}  # same id, other content
    conflict = asyncio.run(deliver([[changed]]))[0]
    assert conflict.status_code == 409 and conflict.json()["detail"]["error"] == "event_id_conflict"

    engine = create_engine(CENTRAL_DB_URL)
    with engine.connect() as conn:
        stored = conn.execute(text("""
            SELECT event_type, payload FROM event_log WHERE event_id::text = ANY(:ids) ORDER BY event_type
        """), {"ids": [e["event_id"] for e in events]}).all()
    engine.dispose()
    assert [(t, p["points"]) for t, p in stored] == [("loyalty_burn", 50), ("loyalty_earn", 120)]
