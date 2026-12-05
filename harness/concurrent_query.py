"""P2 read-under-write test: totals read at 50 requests per second while batches are ingested.

    .venv/bin/python harness/concurrent_query.py    # QUERY_RPS, QUERY_SECONDS to change

The writer uploads batches through central-lb (both replicas) for one store. Every batch holds 10 sales of
exactly 1,000, so each committed batch moves the store-day totals by exactly 10,000. A reader that saw part
of a batch would see a change that is not a multiple of 10,000 (or gross and net out of step).
Writes harness/reports/concurrent_query_report.json.
"""
import asyncio
import json
import os
import statistics
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx

CENTRAL_URL = os.environ.get("QUERY_CENTRAL_URL", "http://localhost:8080")
STORE = os.environ.get("QUERY_STORE", "STORE-250")
AUTH = {"Authorization": f"Bearer dev-store-token-{STORE[-3:]}"}
RPS, SECONDS = int(os.environ.get("QUERY_RPS", "50")), int(os.environ.get("QUERY_SECONDS", "60"))
SALES_PER_BATCH, AMOUNT = 10, 1000
REPORT = Path(__file__).resolve().parent / "reports" / "concurrent_query_report.json"
TODAY = (datetime.now(ZoneInfo("Asia/Kolkata")) - timedelta(hours=2)).date().isoformat()


def sale(sequence: int) -> dict:
    return {"event_id": str(uuid.uuid4()), "store_id": STORE, "terminal_id": "POS-LOAD", "terminal_sequence": sequence,
            "event_type": "sale", "occurred_at": datetime.now(timezone.utc).isoformat(), "schema_version": 1,
            "customer_id": None, "payload": {"total_minor": AMOUNT, "currency": "INR", "lines": []}}


async def totals(client: httpx.AsyncClient) -> tuple[int, int]:
    response = await client.get(f"{CENTRAL_URL}/api/v1/stores/{STORE}/daily-totals",
                                params={"from": TODAY, "to": TODAY}, headers=AUTH)
    response.raise_for_status()
    day = next((d for d in response.json()["days"] if d["currency"] == "INR"), None)
    return (day["gross_sales_minor"], day["net_sales_minor"]) if day else (0, 0)


async def writer(client: httpx.AsyncClient, stop: asyncio.Event, sent: list) -> None:
    sequence = 0
    while not stop.is_set():
        events = [sale(sequence := sequence + 1) for _ in range(SALES_PER_BATCH)]
        response = await client.post(f"{CENTRAL_URL}/api/v1/events/batch", headers=AUTH,
                                     json={"batch_id": str(uuid.uuid4()), "store_id": STORE, "events": events})
        response.raise_for_status()
        sent.append(len(events))
        await asyncio.sleep(0.1)


async def read_once(client, baseline, results) -> None:
    started = time.perf_counter()
    try:
        gross, net = await totals(client)
        change = gross - baseline[0]
        partial = change % (SALES_PER_BATCH * AMOUNT) != 0 or net - baseline[1] != change
        results.append({"ok": True, "ms": (time.perf_counter() - started) * 1000, "partial": partial})
    except httpx.HTTPError:
        results.append({"ok": False, "ms": (time.perf_counter() - started) * 1000, "partial": False})


async def main() -> int:
    async with httpx.AsyncClient(timeout=10, limits=httpx.Limits(max_connections=100)) as client:
        baseline = await totals(client)
        stop, sent, results, tasks = asyncio.Event(), [], [], []
        write = asyncio.create_task(writer(client, stop, sent))
        started = time.perf_counter()
        for i in range(RPS * SECONDS):  # one request every 1/RPS seconds, not waiting for the previous one
            await asyncio.sleep(max(0, started + i / RPS - time.perf_counter()))
            tasks.append(asyncio.create_task(read_once(client, baseline, results)))
        await asyncio.gather(*tasks)
        elapsed = time.perf_counter() - started
        stop.set()
        await write
        expected = sum(sent) * AMOUNT
        for _ in range(120):  # let the ledger worker finish, then the final totals must match what was sent
            final = await totals(client)
            if final[0] - baseline[0] == expected:
                break
            await asyncio.sleep(1)

    latencies = sorted(r["ms"] for r in results if r["ok"])
    report = {"store": STORE, "requested_rps": RPS, "seconds": round(elapsed, 1),
              "achieved_rps": round(len(results) / elapsed, 1), "reads": len(results),
              "successful_reads": len(latencies), "failed_reads": len(results) - len(latencies),
              "latency_ms": {"p50": round(statistics.median(latencies), 1),
                             "p95": round(latencies[int(len(latencies) * 0.95)], 1), "max": round(latencies[-1], 1)},
              "batches_written": len(sent), "events_written": sum(sent),
              "writer_events_per_second": round(sum(sent) / elapsed, 1),
              "partial_batch_observations": sum(r["partial"] for r in results),
              "final_gross_change": final[0] - baseline[0], "expected_gross_change": expected}
    report["result"] = "PASS" if (report["partial_batch_observations"] == 0 and report["failed_reads"] == 0
                                  and final[0] - baseline[0] == expected and report["achieved_rps"] >= RPS * 0.95) \
        else "FAIL"
    report["generated_at"] = datetime.now(timezone.utc).isoformat()
    REPORT.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return 0 if report["result"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
