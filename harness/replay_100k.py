"""P2 replay: 100,000 delivered events (12% duplicates, 3% orphan returns, 20 outages) against the running stack.

    .venv/bin/python harness/replay_100k.py      # REPLAY_SEED, REPLAY_EVENTS, REPLAY_STORES to change

The expected totals come from the oracle below, written from the documented rules (docs/SALES_LEDGER.md,
docs/BUSINESS_DAY_CLOSE.md) with no code from central. Every store/date/currency row that the run changes is
compared on all seven total columns. Writes harness/reports/replay_100k_report.json.

Outages are simulated in this uploader: while a store is "offline" its batches stay queued here, then go
out in their original order when it reconnects, as the store sync worker does. The real Store Edge is not
used, so this does not cut a real WAN link.
"""
import json
import os
import random
import sys
import time
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import create_engine, text

CENTRAL_URL = os.environ.get("REPLAY_CENTRAL_URL", "http://localhost:8080")
DB_URL = os.environ.get("REPLAY_DB_URL", "postgresql+psycopg://central:central@localhost:5434/central")
DELIVERED = int(os.environ.get("REPLAY_EVENTS", "100000"))
STORES = [f"STORE-{n:03d}" for n in range(201, 201 + int(os.environ.get("REPLAY_STORES", "20")))]
DUPLICATE_SHARE, ORPHAN_SHARE, OUTAGES, BATCH_SIZE = 0.12, 0.03, 20, 100
TZ, DAY_START = ZoneInfo("Asia/Kolkata"), timedelta(hours=2)  # the seeded dev stores' settings
COLUMNS = ("gross_sales_minor", "returns_minor", "voids_minor", "void_return_reversals_minor", "net_sales_minor",
           "adjustment_count", "adjustment_net_minor")
REPORT = Path(__file__).resolve().parent / "reports" / "replay_100k_report.json"


def business_date(instant: datetime) -> date:
    """Business date D runs from 02:00 local on D to 02:00 local on D+1."""
    return (instant.astimezone(TZ) - DAY_START).date()


def event(store: str, terminal: str, event_type: str, at: datetime, payload: dict) -> dict:
    return {"event_id": str(uuid.uuid4()), "store_id": store, "terminal_id": terminal, "terminal_sequence": 1,
            "event_type": event_type, "occurred_at": at.isoformat(), "schema_version": 1, "customer_id": None,
            "payload": payload}


def generate(rng: random.Random, unique: int) -> list[tuple[dict, dict | None, dict | None]]:
    """(sale, return or None, void or None) cases over the last 47 hours, about `unique` events in all."""
    now = datetime.now(timezone.utc) - timedelta(minutes=5)
    cases, count = [], 0
    while count < unique:
        store, terminal = rng.choice(STORES), f"POS-{rng.randint(1, 4):03d}"
        at = now - timedelta(seconds=rng.randrange(47 * 3600))
        amount = rng.randrange(100, 5000)
        sale = event(store, terminal, "sale", at, {"total_minor": amount, "currency": "INR", "lines": []})
        roll, ret, void = rng.random(), None, None
        if roll < 0.18 + ORPHAN_SHARE * 1.2:  # returned, never more than the sale
            ret = event(store, terminal, "return", at + timedelta(minutes=2),
                        {"sale_id": sale["event_id"], "amount_minor": rng.randrange(1, amount), "reason": "replay"})
        if roll < 0.03 or 0.30 < roll < 0.38:  # voided; the first 3% are returned and voided
            void = event(store, terminal, "void", at + timedelta(minutes=3),
                         {"sale_id": sale["event_id"], "reason": "cashier_cancel"})
        cases.append((sale, ret, void))
        count += 1 + (ret is not None) + (void is not None)
    return cases


def oracle(cases, today: date) -> dict:
    """Expected change per (store, posting date, currency). Every event is received today, so it posts today;
    an entry is an adjustment when its event's business date is earlier (posting = max(economic, received))."""
    expected = defaultdict(lambda: dict.fromkeys(COLUMNS, 0))
    for sale, ret, void in cases:
        entries = [(sale, "gross_sales_minor", sale["payload"]["total_minor"], +1)]
        if ret:
            entries.append((ret, "returns_minor", ret["payload"]["amount_minor"], -1))
        if void:
            entries.append((void, "voids_minor", sale["payload"]["total_minor"], -1))
            if ret:  # a return of a voided sale is neutralised on the return's date
                entries.append((ret, "void_return_reversals_minor", ret["payload"]["amount_minor"], +1))
        for source, column, amount, sign in entries:
            row = expected[sale["store_id"], today, "INR"]
            row[column] += amount
            row["net_sales_minor"] += sign * amount
            if business_date(datetime.fromisoformat(source["occurred_at"])) < today:
                row["adjustment_count"] += 1
                row["adjustment_net_minor"] += sign * amount
    return expected


def stream(cases, rng: random.Random, delivered: int, orphans: int) -> dict[str, list[dict]]:
    """Per store, the delivery order: orphan returns first, then everything shuffled, with duplicates."""
    returns = [ret for _, ret, _ in cases if ret]
    orphan_ids = {r["event_id"] for r in rng.sample(returns, orphans)}
    unique = [e for case in cases for e in case if e]
    duplicates = rng.sample(unique, delivered - len(unique))  # same id, payload and timestamp
    rest = [e for e in unique if e["event_id"] not in orphan_ids] + duplicates
    rng.shuffle(rest)
    per_store = defaultdict(list)
    for e in [e for e in unique if e["event_id"] in orphan_ids] + rest:
        per_store[e["store_id"]].append(e)
    return per_store


def batches(events: list[dict]) -> list[list[dict]]:
    """Batches of up to 100; an event and its copy never share a batch (a batch must not repeat an id)."""
    result = []
    for e in events:
        target = next((b for b in result[-3:] if len(b) < BATCH_SIZE and e not in b), None)
        if target is None:
            target = []
            result.append(target)
        target.append(e)
    return result


def upload(client: httpx.Client, store: str, events: list[dict]) -> None:
    batch = {"batch_id": str(uuid.uuid4()), "store_id": store, "events": events}
    for attempt in range(6):
        try:
            response = client.post(f"{CENTRAL_URL}/api/v1/events/batch", json=batch,
                                   headers={"Authorization": f"Bearer dev-store-token-{store[-3:]}"})
            response.raise_for_status()
            return
        except httpx.TransportError:
            time.sleep(2 ** attempt)  # same batch id: a retry, as the sync worker does
    raise RuntimeError(f"batch {batch['batch_id']} was not accepted")


def run_store(store: str, chunks: list[list[dict]], outages: list[int]) -> None:
    """Uploads in order; an outage starting at batch i holds batches i..i+4 back, then sends them together."""
    held = []
    with httpx.Client(timeout=60) as client:
        for i, chunk in enumerate(chunks):
            if any(start <= i < start + 5 for start in outages):
                held.append(chunk)  # offline: the batch waits at the store
                continue
            for queued in held:  # reconnected: the backlog first, oldest batch first
                upload(client, store, queued)
            held = []
            upload(client, store, chunk)
        for queued in held:
            upload(client, store, queued)


def totals(engine) -> dict:
    with engine.connect() as conn:
        rows = conn.execute(text(f"""
            SELECT store_id, business_date, currency, {', '.join(COLUMNS)} FROM store_day_sales_totals
            WHERE store_id = ANY(:stores)
        """), {"stores": STORES}).mappings().all()
    return {(r["store_id"], r["business_date"], r["currency"]): {c: int(r[c]) for c in COLUMNS} for r in rows}


def mismatches(before: dict, after: dict, expected: dict) -> list:
    keys = set(expected) | {k for k in after if after[k] != before.get(k)}
    zero = dict.fromkeys(COLUMNS, 0)
    return [(k, c, expected.get(k, zero)[c], after.get(k, zero)[c] - before.get(k, zero)[c])
            for k in sorted(keys) for c in COLUMNS
            if after.get(k, zero)[c] - before.get(k, zero)[c] != expected.get(k, zero)[c]]


def main() -> int:
    seed = int(os.environ.get("REPLAY_SEED", "2026"))
    rng = random.Random(seed)
    engine = create_engine(DB_URL)
    duplicates, orphans = round(DELIVERED * DUPLICATE_SHARE), round(DELIVERED * ORPHAN_SHARE)
    cases = generate(rng, DELIVERED - duplicates)
    unique = sum(1 for case in cases for e in case if e)
    per_store = stream(cases, rng, DELIVERED, orphans)
    chunks = {store: batches(events) for store, events in per_store.items()}
    outages = defaultdict(list)
    for store in rng.choices(sorted(chunks), k=OUTAGES):
        outages[store].append(rng.randrange(len(chunks[store])))
    today = business_date(datetime.now(timezone.utc))
    expected = oracle(cases, today)
    before = totals(engine)

    started = time.monotonic()
    with ThreadPoolExecutor(len(chunks)) as pool:
        list(pool.map(lambda s: run_store(s, chunks[s], outages[s]), chunks))
    uploaded = time.monotonic() - started
    deadline = time.monotonic() + 600
    while (wrong := mismatches(before, totals(engine), expected)) and time.monotonic() < deadline:
        time.sleep(2)
    assert today == business_date(datetime.now(timezone.utc)), "the business day changed during the run"

    report = {"seed": seed, "delivered_events": sum(map(len, per_store.values())), "unique_events": unique,
              "duplicates": sum(map(len, per_store.values())) - unique, "orphan_returns": orphans,
              "simulated_outages": sum(map(len, outages.values())), "stores_involved": len(chunks),
              "batches": sum(map(len, chunks.values())), "expected_store_day_rows": len(expected),
              "actual_changed_store_day_rows": len({k for k, v in totals(engine).items() if v != before.get(k)}),
              "mismatched_values": len(wrong), "first_mismatches": [list(map(str, m)) for m in wrong[:10]],
              "upload_seconds": round(uploaded, 1), "total_seconds": round(time.monotonic() - started, 1),
              "result": "FAIL" if wrong else "PASS", "generated_at": datetime.now(timezone.utc).isoformat()}
    REPORT.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
