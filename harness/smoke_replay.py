"""SMOKE TEST, not the 100,000-event DoD run: a small replay against the running docker compose stack.

    python harness/smoke_replay.py            # 2,000 unique events, STORE-001
    SMOKE_EVENTS=5000 SMOKE_STORES="STORE-001:dev-store-token-001,STORE-002:dev-store-token-002" python ...

Per store it sends sales, returns (3% of them orphans: uploaded before their sale) and voids, dated over the
last 47 hours, shuffled, with 12% of events sent again in later batches. It computes the expected change in
net sales itself, with no code from central, then waits until central's totals moved by exactly that much.
"""
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import create_engine, text

CENTRAL_URL = os.environ.get("SMOKE_CENTRAL_URL", "http://localhost:8080")
DB_URL = os.environ.get("SMOKE_DB_URL", "postgresql+psycopg://central:central@localhost:5434/central")
EVENTS = int(os.environ.get("SMOKE_EVENTS", "2000"))
STORES = dict(pair.split(":", 1) for pair in os.environ.get("SMOKE_STORES", "STORE-001:dev-store-token-001").split(","))
BATCH_SIZE = 100


def event(store: str, event_type: str, at: datetime, payload: dict) -> dict:
    return {"event_id": str(uuid.uuid4()), "store_id": store, "terminal_id": "POS-SMOKE", "terminal_sequence": 1,
            "event_type": event_type, "occurred_at": at.isoformat(), "schema_version": 1, "customer_id": None,
            "payload": payload}


def generate(store: str, count: int, rng: random.Random) -> tuple[list[dict], list[dict], int]:
    """(orphan returns sent first, everything else, expected change in net sales)"""
    now = datetime.now(timezone.utc) - timedelta(minutes=5)
    orphans, events, expected = [], [], 0
    while len(orphans) + len(events) < count:
        at = now - timedelta(seconds=rng.randrange(47 * 3600))
        amount = rng.randrange(100, 5000)
        sale = event(store, "sale", at, {"total_minor": amount, "currency": "INR", "lines": []})
        events.append(sale)
        roll = rng.random()
        if roll < 0.10:  # voided: the sale contributes nothing
            events.append(event(store, "void", at + timedelta(minutes=1), {"sale_id": sale["event_id"],
                                                                           "reason": "cashier_cancel"}))
        elif roll < 0.20:  # partly returned; about a third of these returns arrive before their sale
            refund = rng.randrange(1, amount)
            returned = event(store, "return", at + timedelta(minutes=2), {"sale_id": sale["event_id"],
                                                                          "amount_minor": refund, "reason": "smoke"})
            (orphans if rng.random() < 0.3 else events).append(returned)
            expected += amount - refund
        else:
            expected += amount
    return orphans, events, expected


def batches(events: list[dict], rng: random.Random) -> list[list[dict]]:
    """Shuffled, plus 12% resent; a copy never shares a batch with its original."""
    stream = events + rng.sample(events, int(len(events) * 0.12))
    rng.shuffle(stream)
    result = []
    for e in stream:
        target = next((b for b in result[-3:] if len(b) < BATCH_SIZE and e not in b), None)
        if target is None:
            target = []
            result.append(target)
        target.append(e)
    return result


def net_sales(engine, store: str) -> int:
    with engine.connect() as conn:
        return int(conn.execute(text("SELECT coalesce(sum(net_sales_minor), 0) FROM store_day_sales_totals "
                                 "WHERE store_id = :store"), {"store": store}).scalar_one())


def upload(client: httpx.Client, store: str, events: list[dict]) -> None:
    """A dropped connection is retried with the same batch id, as the sync worker does."""
    batch = {"batch_id": str(uuid.uuid4()), "store_id": store, "events": events}
    for attempt in range(5):
        try:
            response = client.post(f"{CENTRAL_URL}/api/v1/events/batch", json=batch,
                                   headers={"Authorization": f"Bearer {STORES[store]}"})
            response.raise_for_status()
            return
        except httpx.TransportError:
            time.sleep(2 ** attempt)
    raise RuntimeError(f"batch {batch['batch_id']} was not accepted")


def main() -> int:
    seed = int(os.environ.get("SMOKE_SEED", time.time_ns()))
    rng = random.Random(seed)
    engine = create_engine(DB_URL)
    report = {"seed": seed, "stores": {}}
    started = time.monotonic()
    with httpx.Client(timeout=30) as client:
        for store in STORES:
            before = net_sales(engine, store)
            orphans, events, expected = generate(store, EVENTS // len(STORES), rng)
            for chunk in batches(orphans, rng):
                upload(client, store, chunk)
            sent = batches(events, rng)
            for chunk in sent:
                upload(client, store, chunk)
            report["stores"][store] = {"before": before, "expected_change": expected, "orphan_returns": len(orphans),
                                       "batches": len(sent), "events_sent": len(orphans) + sum(map(len, sent))}
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        for store, r in report["stores"].items():
            r["actual_change"] = net_sales(engine, store) - r["before"]
        if all(r["actual_change"] == r["expected_change"] for r in report["stores"].values()):
            break
        time.sleep(1)
    report["seconds"] = round(time.monotonic() - started, 1)
    report["passed"] = all(r["actual_change"] == r["expected_change"] for r in report["stores"].values())
    print(report)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
