"""Central ingestion with both replicas, a load balancer and one shared database."""
import asyncio
import threading
import uuid

import httpx
import pytest
from sqlalchemy import create_engine, text

from harness.tests.stack import (
    DB_URL, EDGE_URL, compose, events_for, run_response_dropping_proxy, token,
)
from terminal_simulator.event_client import STORED, EventClient

CENTRAL_DB_URL = "postgresql+psycopg://central:central@localhost:5434/central"
REPLICAS = ["http://localhost:8001", "http://localhost:8002"]
LOAD_BALANCER = "http://localhost:8080"
STORE_AUTH = {"Authorization": "Bearer dev-store-token-001"}


@pytest.fixture(scope="module", autouse=True)
def stack():
    compose("up", "-d", "--build", "--wait", "central-lb", "store-edge")


@pytest.fixture(scope="module")
def central_db():
    engine = create_engine(CENTRAL_DB_URL, pool_pre_ping=True)
    yield engine
    engine.dispose()


def batch_of(events: list[dict]) -> dict:
    return {"batch_id": str(uuid.uuid4()), "store_id": "STORE-001", "events": events}


def central_rows(engine, event_ids: list[str]) -> int:
    with engine.connect() as conn:
        return conn.execute(text("SELECT count(*) FROM event_log WHERE event_id::text = ANY(:ids)"),
                            {"ids": event_ids}).scalar_one()


async def upload_to_both_replicas(batches: list[dict]) -> list[httpx.Response]:
    async with httpx.AsyncClient(timeout=30) as http:
        return await asyncio.gather(*(
            http.post(f"{REPLICAS[i % 2]}/api/v1/events/batch", json=batch, headers=STORE_AUTH)
            for i, batch in enumerate(batches)
        ))


def test_same_event_on_both_replicas_at_once_is_stored_once(central_db):
    events = events_for("POS-001", 20)
    # Every event goes to both replicas at the same moment, in two different batches.
    batches = [batch_of([event]) for event in events for _ in range(2)]

    responses = asyncio.run(upload_to_both_replicas(batches))

    assert all(r.status_code == 201 for r in responses)
    assert sum(r.json()["new_events"] for r in responses) == 20
    assert sum(r.json()["duplicate_events"] for r in responses) == 20
    assert {r.json()["replica"] for r in responses} == {"central-api-1", "central-api-2"}
    assert central_rows(central_db, [e["event_id"] for e in events]) == 20


def test_same_batch_on_both_replicas_gives_one_receipt(central_db):
    batch = batch_of(events_for("POS-002", 50))

    first, second = asyncio.run(upload_to_both_replicas([batch, batch]))

    ignore = {"replica", "batch_retry"}
    assert {k: v for k, v in first.json().items() if k not in ignore} == \
           {k: v for k, v in second.json().items() if k not in ignore}
    assert sorted([first.json()["batch_retry"], second.json()["batch_retry"]]) == [False, True]
    assert central_rows(central_db, [e["event_id"] for e in batch["events"]]) == 50


def test_both_replicas_reject_the_same_invalid_batch_identically():
    event = {**events_for("POS-003", 1)[0], "store_id": "STORE-999"}

    responses = asyncio.run(upload_to_both_replicas([batch_of([event]), batch_of([event])]))

    assert [r.status_code for r in responses] == [422, 422]
    assert responses[0].json()["detail"][0]["msg"] == responses[1].json()["detail"][0]["msg"]


def test_readers_never_see_part_of_a_batch(central_db):
    batch = batch_of(events_for("POS-004", 1000))
    seen_counts = set()
    done = threading.Event()

    def read_continuously():
        with central_db.connect() as conn:
            while not done.is_set():
                seen_counts.add(conn.execute(
                    text("SELECT count(*) FROM event_log WHERE batch_id = :batch_id"),
                    {"batch_id": batch["batch_id"]},
                ).scalar_one())
                conn.commit()

    reader = threading.Thread(target=read_continuously)
    reader.start()
    response = httpx.post(f"{LOAD_BALANCER}/api/v1/events/batch", json=batch, headers=STORE_AUTH, timeout=30)
    with central_db.connect() as conn:
        seen_counts.add(conn.execute(text("SELECT count(*) FROM event_log WHERE batch_id = :b"),
                                     {"b": batch["batch_id"]}).scalar_one())
    done.set()
    reader.join()

    assert response.status_code == 201
    assert seen_counts <= {0, 1000}
    assert 1000 in seen_counts


def test_lost_response_then_retry_adds_no_rows(central_db):
    batch = batch_of(events_for("POS-005", 10))

    async def upload_through_lossy_link():
        async with await run_response_dropping_proxy(target_port=8080):
            async with httpx.AsyncClient(timeout=5) as http:
                with pytest.raises(httpx.RemoteProtocolError):
                    await http.post("http://localhost:8099/api/v1/events/batch", json=batch, headers=STORE_AUTH)

    asyncio.run(upload_through_lossy_link())
    assert central_rows(central_db, [e["event_id"] for e in batch["events"]]) == 10  # committed

    retry = httpx.post(f"{LOAD_BALANCER}/api/v1/events/batch", json=batch, headers=STORE_AUTH)

    assert retry.json()["batch_retry"] is True
    assert central_rows(central_db, [e["event_id"] for e in batch["events"]]) == 10


def test_committed_events_survive_restart_of_replicas_and_database(central_db):
    batch = batch_of(events_for("POS-006", 25))
    assert httpx.post(f"{LOAD_BALANCER}/api/v1/events/batch", json=batch, headers=STORE_AUTH).status_code == 201

    compose("restart", "central-db", "central-api-1", "central-api-2")
    compose("up", "-d", "--wait", "central-lb")

    assert central_rows(central_db, [e["event_id"] for e in batch["events"]]) == 25


def test_events_stored_by_the_edge_keep_their_fingerprint_centrally(central_db):
    events = events_for("POS-007", 30)

    async def submit_to_edge():
        async with httpx.AsyncClient(base_url=EDGE_URL) as http:
            client = EventClient(http, token("POS-007"))
            return [await client.submit(event) for event in events]

    assert all(s.outcome == STORED for s in asyncio.run(submit_to_edge()))

    # Rebuild each envelope from the edge database, as the future sync worker will.
    edge = create_engine(DB_URL)
    with edge.connect() as conn:
        rows = conn.execute(text("""
            SELECT event_id::text, store_id, terminal_id, terminal_sequence, event_type, occurred_at,
                   schema_version, customer_id, payload, fingerprint
            FROM events WHERE event_id::text = ANY(:ids) ORDER BY received_seq
        """), {"ids": [e["event_id"] for e in events]}).mappings().all()
    edge.dispose()
    envelopes = [{**{k: v for k, v in row.items() if k != "fingerprint"},
                  "occurred_at": row["occurred_at"].isoformat()} for row in rows]

    response = httpx.post(f"{LOAD_BALANCER}/api/v1/events/batch", json=batch_of(envelopes), headers=STORE_AUTH)

    assert response.status_code == 201
    with central_db.connect() as conn:
        central = dict(conn.execute(text(
            "SELECT event_id::text, fingerprint FROM event_log WHERE event_id::text = ANY(:ids)"
        ), {"ids": [r["event_id"] for r in rows]}).all())
    assert central == {r["event_id"]: r["fingerprint"] for r in rows}
