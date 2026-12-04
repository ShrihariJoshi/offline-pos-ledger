"""Sync worker against the real store database and the real central API (docker compose: central-lb)."""
import json
import threading
import uuid

import httpx
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError, ProgrammingError

from app import sync_repository
from app.central_client import ACKNOWLEDGED, BLOCK, PAUSE, RETRY, CentralClient
from app.db import engine
from app.sync_worker import SyncWorker
from event_contract.fingerprint import canonical_json
from tests.conftest import auth, make_event

CENTRAL_URL = "http://localhost:8080"
CENTRAL_DB_URL = "postgresql+psycopg://central:central@localhost:5434/central"
STORE_TOKEN = "dev-store-token-001"


@pytest.fixture(scope="module")
def central_db():
    central = create_engine(CENTRAL_DB_URL)
    yield central
    central.dispose()


def make_worker(transport: httpx.BaseTransport | None = None, worker_id: str = "worker-a", **settings) -> SyncWorker:
    http = httpx.Client(base_url=CENTRAL_URL, transport=transport or httpx.HTTPTransport(), timeout=10)
    return SyncWorker(engine, CentralClient(http, STORE_TOKEN), worker_id, **settings)


class WorkerDied(BaseException):
    """Stands in for the process being killed: nothing in the worker catches it."""


class FlakyCentral(httpx.BaseTransport):
    """Real central, except that the first `failures` uploads go wrong in the given way."""

    def __init__(self, failure: str, failures: int = 1, retry_after: str = "7"):
        self.real = httpx.HTTPTransport()
        self.failure = failure
        self.failures = failures
        self.retry_after = retry_after

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        if self.failures == 0:
            return self.real.handle_request(request)
        self.failures -= 1
        if self.failure == "down":
            raise httpx.ConnectError("central unreachable", request=request)
        if self.failure == "timeout_before_commit":
            raise httpx.ReadTimeout("no answer", request=request)
        if self.failure == "lost_response":
            response = self.real.handle_request(request)
            response.read()  # central has committed
            raise httpx.ReadTimeout("answer lost", request=request)
        if self.failure == "die_before_sending":
            raise WorkerDied()
        if self.failure == "500":
            return httpx.Response(500, request=request)
        if self.failure == "429":
            return httpx.Response(429, headers={"Retry-After": self.retry_after}, request=request)
        if self.failure == "401":
            return httpx.Response(401, request=request)
        if self.failure == "422":
            return httpx.Response(422, json={"detail": [{"loc": ["body", "events"], "msg": "bad"}]}, request=request)
        raise ValueError(self.failure)


def ingest(client, count: int) -> list[str]:
    events = [make_event(sequence=n + 1) for n in range(count)]
    for event in events:
        assert client.post("/api/v1/events", json=event, headers=auth()).status_code == 201
    return [e["event_id"] for e in events]


def central_count(central_db, event_ids: list[str]) -> int:
    with central_db.connect() as conn:
        return conn.execute(text("SELECT count(*) FROM event_log WHERE event_id::text = ANY(:ids)"),
                            {"ids": event_ids}).scalar_one()


def query(sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).all()


def batches() -> list:
    return query("SELECT batch_id, status, event_count, attempt_count, last_error FROM sync_batches ORDER BY created_at")


def make_due():
    with engine.begin() as conn:
        conn.execute(text("UPDATE sync_batches SET next_attempt_at = now() WHERE status = 'READY'"))


def run_until_idle(worker: SyncWorker) -> list[str]:
    actions = []
    while (action := worker.step()) != "idle":
        actions.append(action)
    return actions


def test_nothing_pending_does_nothing(client):
    assert make_worker().step() == "idle"
    assert batches() == []


def test_one_event_is_delivered(client, central_db):
    [event_id] = ingest(client, 1)

    assert make_worker().step() == ACKNOWLEDGED

    assert query("SELECT delivery_status FROM events")[0].delivery_status == "DELIVERED"
    assert [(b.status, b.event_count, b.attempt_count) for b in batches()] == [("ACKNOWLEDGED", 1, 1)]
    assert central_count(central_db, [event_id]) == 1


def test_events_are_split_by_count_in_arrival_order(client, central_db):
    event_ids = ingest(client, 7)

    assert run_until_idle(make_worker(max_events=3)) == [ACKNOWLEDGED] * 3

    assert [b.event_count for b in batches()] == [3, 3, 1]
    members = query("""
        SELECT m.event_id::text FROM sync_batch_events m
        JOIN sync_batches b USING (batch_id) JOIN events e USING (event_id)
        ORDER BY b.created_at, m.position
    """)
    assert [m.event_id for m in members] == event_ids
    assert central_count(central_db, event_ids) == 7


def test_events_are_split_by_size(client):
    ingest(client, 6)
    with engine.connect() as conn:
        row = conn.execute(text("SELECT * FROM events LIMIT 1")).mappings().one()
    empty_body = len(sync_repository.request_body(uuid.uuid4(), "STORE-001", []))
    one_event = len(canonical_json(sync_repository.envelope(row)).encode())

    run_until_idle(make_worker(max_bytes=empty_body + 2 * one_event + 1))  # two events and the comma between them

    assert [b.event_count for b in batches()] == [2, 2, 2]


@pytest.mark.parametrize("failure", ["down", "timeout_before_commit", "500"])
def test_transient_failure_retries_the_same_batch(client, central_db, failure):
    event_ids = ingest(client, 3)
    worker = make_worker(FlakyCentral(failure))

    assert worker.step() == RETRY
    [batch] = batches()
    assert (batch.status, batch.attempt_count) == ("READY", 1)
    assert query("SELECT count(*) AS n FROM events WHERE delivery_status = 'BATCHED'")[0].n == 3
    assert worker.step() == "idle"  # backing off

    make_due()
    assert worker.step() == ACKNOWLEDGED
    [retried] = batches()
    assert (retried.batch_id, retried.status, retried.attempt_count) == (batch.batch_id, "ACKNOWLEDGED", 2)
    assert central_count(central_db, event_ids) == 3


def test_rate_limit_waits_for_retry_after(client):
    ingest(client, 1)

    assert make_worker(FlakyCentral("429", retry_after="7")).step() == RETRY

    [wait] = query("SELECT next_attempt_at - now() AS wait FROM sync_batches")
    assert 6 < wait.wait.total_seconds() <= 7


def test_lost_acknowledgement_is_recovered_by_resending_the_same_batch(client, central_db):
    event_ids = ingest(client, 5)
    worker = make_worker(FlakyCentral("lost_response"))

    assert worker.step() == RETRY
    assert central_count(central_db, event_ids) == 5  # central committed, the edge does not know yet

    make_due()
    assert worker.step() == ACKNOWLEDGED
    with central_db.connect() as conn:
        receipt = conn.execute(text("SELECT event_count, new_events FROM ingestion_batches WHERE batch_id = :b"),
                               {"b": batches()[0].batch_id}).one()
    assert (receipt.event_count, receipt.new_events) == (5, 5)
    assert central_count(central_db, event_ids) == 5
    assert query("SELECT count(*) AS n FROM events WHERE delivery_status = 'DELIVERED'")[0].n == 5


def test_worker_crash_before_upload_is_resumed_after_the_lease_expires(client, central_db):
    event_ids = ingest(client, 4)
    crashed = make_worker(worker_id="crashed", lease_seconds=60)
    frozen = crashed.claim()  # batch committed and leased; the process dies before uploading

    assert make_worker(worker_id="replacement").step() == "idle"  # lease still held

    with engine.begin() as conn:
        conn.execute(text("UPDATE sync_batches SET lease_expires_at = now() - interval '1 second'"))
    assert make_worker(worker_id="replacement").step() == ACKNOWLEDGED
    assert batches()[0].batch_id == frozen.batch_id
    assert central_count(central_db, event_ids) == 4


def test_worker_crash_after_upload_is_resumed_without_duplicates(client, central_db):
    event_ids = ingest(client, 4)
    crashed = make_worker(worker_id="crashed")
    frozen = crashed.claim()
    with engine.connect() as conn:
        events = sync_repository.batch_events(conn, frozen.batch_id)
    assert crashed.central.upload(frozen.batch_id, frozen.store_id, frozen.fingerprint, events).action == ACKNOWLEDGED
    # ... and dies before recording the acknowledgement.

    with engine.begin() as conn:
        conn.execute(text("UPDATE sync_batches SET lease_expires_at = now() - interval '1 second'"))
    assert make_worker(worker_id="replacement").step() == ACKNOWLEDGED

    assert central_count(central_db, event_ids) == 4
    assert query("SELECT count(*) AS n FROM events WHERE delivery_status = 'DELIVERED'")[0].n == 4


def test_wrong_credentials_pause_the_batch(client):
    ingest(client, 1)

    assert make_worker(FlakyCentral("401"), max_backoff_seconds=30).step() == PAUSE

    [batch] = batches()
    assert (batch.status, batch.last_error) == ("READY", "auth: 401")


def test_invalid_batch_is_blocked_and_later_events_still_flow(client, central_db):
    ingest(client, 2)
    worker = make_worker(FlakyCentral("422"))

    assert worker.step() == BLOCK
    later = ingest(client, 3)
    assert worker.step() == ACKNOWLEDGED

    assert [b.status for b in batches()] == ["BLOCKED", "ACKNOWLEDGED"]
    assert batches()[0].last_error.startswith("invalid_batch")
    assert query("SELECT count(*) AS n FROM events WHERE delivery_status = 'BATCHED'")[0].n == 2
    assert central_count(central_db, later) == 3


def test_conflict_at_central_blocks_the_batch(client, central_db):
    [event_id] = ingest(client, 1)
    stored = query("SELECT * FROM events")[0]._asdict()
    tampered = {k: stored[k] for k in ("store_id", "terminal_id", "terminal_sequence", "event_type",
                                       "schema_version", "customer_id")}
    tampered.update(event_id=event_id, occurred_at=stored["occurred_at"].isoformat(), payload={"total_minor": 1})
    httpx.post(f"{CENTRAL_URL}/api/v1/events/batch", headers={"Authorization": f"Bearer {STORE_TOKEN}"},
               json={"batch_id": str(uuid.uuid4()), "store_id": "STORE-001", "events": [tampered]}).raise_for_status()

    assert make_worker().step() == BLOCK

    [batch] = batches()
    assert batch.status == "BLOCKED" and batch.last_error.startswith("conflict")


def test_store_database_unavailable_is_reported_not_raised():
    broken = create_engine("postgresql+psycopg://edge:edge@localhost:1/none")
    worker = SyncWorker(broken, CentralClient(httpx.Client(base_url=CENTRAL_URL), STORE_TOKEN), "worker-a")

    assert worker.step() == "database_unavailable"


def test_concurrent_workers_deliver_every_event_exactly_once(client, central_db):
    event_ids = ingest(client, 60)
    workers = [make_worker(worker_id=f"worker-{n}", max_events=5) for n in range(4)]

    def drain(worker: SyncWorker):
        for _ in range(200):
            worker.step()

    threads = [threading.Thread(target=drain, args=(w,)) for w in workers]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert {b.status for b in batches()} == {"ACKNOWLEDGED"}
    assert sum(b.event_count for b in batches()) == 60
    assert query("SELECT count(*) AS n FROM events WHERE delivery_status = 'DELIVERED'")[0].n == 60
    assert central_count(central_db, event_ids) == 60


def expire_leases():
    with engine.begin() as conn:
        conn.execute(text("UPDATE sync_batches SET lease_expires_at = now() - interval '1 second'"))


def test_an_event_cannot_join_a_second_batch(client):
    [event_id] = ingest(client, 1)
    make_worker().claim()

    with pytest.raises(IntegrityError), engine.begin() as conn:
        other = uuid.uuid4()
        conn.execute(text("INSERT INTO sync_batches (batch_id, store_id, status, fingerprint, event_count) "
                          "VALUES (:b, 'STORE-001', 'READY', 'x', 1)"), {"b": other})
        conn.execute(text("INSERT INTO sync_batch_events VALUES (:b, :e, 0)"), {"b": other, "e": event_id})


@pytest.mark.parametrize("change", ["UPDATE sync_batch_events SET position = position + 10",
                                    "DELETE FROM sync_batch_events"])
def test_batch_membership_cannot_be_changed(client, change):
    ingest(client, 2)
    make_worker().claim()

    with pytest.raises(ProgrammingError, match="immutable"), engine.begin() as conn:
        conn.execute(text(change))


class WrongReceipt(httpx.BaseTransport):
    """Real central, but one field of its receipt is changed on the way back."""

    def __init__(self, field: str, value):
        self.real = httpx.HTTPTransport()
        self.field, self.value = field, value

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        response = self.real.handle_request(request)
        receipt = {**json.loads(response.read()), self.field: self.value}
        return httpx.Response(response.status_code, json=receipt, request=request)


@pytest.mark.parametrize("field, value", [("batch_id", str(uuid.uuid4())), ("store_id", "STORE-002"),
                                          ("status", "PENDING"), ("event_count", 99),
                                          ("batch_fingerprint", "0" * 64), ("new_events", 0)])
def test_receipt_for_a_different_batch_is_never_acknowledged(client, field, value):
    ingest(client, 2)

    assert make_worker(WrongReceipt(field, value)).step() == BLOCK

    [batch] = batches()
    assert batch.status == "BLOCKED" and batch.last_error.startswith("invalid_acknowledgement")
    assert query("SELECT count(*) AS n FROM events WHERE delivery_status = 'DELIVERED'")[0].n == 0


def test_worker_crash_during_upload_is_resumed_after_the_lease_expires(client, central_db):
    event_ids = ingest(client, 3)
    with pytest.raises(WorkerDied):
        make_worker(FlakyCentral("die_before_sending"), worker_id="crashed").step()
    [batch] = batches()
    assert batch.status == "IN_FLIGHT"

    expire_leases()
    assert make_worker(worker_id="replacement").step() == ACKNOWLEDGED
    assert batches()[0].batch_id == batch.batch_id
    assert central_count(central_db, event_ids) == 3


def test_restarted_worker_resumes_its_own_batch_without_waiting_for_the_lease(client, central_db):
    event_ids = ingest(client, 3)
    make_worker(worker_id="store-sync-worker-1", lease_seconds=600).claim()  # then the process dies

    restarted = make_worker(worker_id="store-sync-worker-1")
    restarted.recover()

    assert restarted.step() == ACKNOWLEDGED
    assert central_count(central_db, event_ids) == 3


def test_two_workers_claiming_at_once_never_get_the_same_batch(client):
    ingest(client, 3)
    make_worker(worker_id="crashed").claim()
    expire_leases()
    workers = [make_worker(worker_id=f"worker-{n}") for n in range(2)]
    start = threading.Barrier(2)
    claimed = []

    def claim(worker: SyncWorker):
        start.wait()
        claimed.append(worker.claim())

    threads = [threading.Thread(target=claim, args=(w,)) for w in workers]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len([c for c in claimed if c is not None]) == 1
    assert len(batches()) == 1


def test_pos_ingestion_continues_while_central_is_down(client, central_db):
    worker = make_worker(FlakyCentral("down", failures=100))
    ingest(client, 2)
    assert worker.step() == RETRY

    later = ingest(client, 3)  # every request still gets 201 from the edge

    make_due()
    assert worker.step() == RETRY
    assert query("SELECT delivery_status, count(*) AS n FROM events GROUP BY 1 ORDER BY 1") == [
        ("BATCHED", 2), ("PENDING_CENTRAL", 3)]
    assert central_count(central_db, later) == 0


class IngestDuringUpload(httpx.BaseTransport):
    """Real central; while the first upload is on the wire, terminals submit more events."""

    def __init__(self, client):
        self.real = httpx.HTTPTransport()
        self.client = client
        self.arrived: list[str] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        if not self.arrived:
            self.arrived = ingest(self.client, 2)
        return self.real.handle_request(request)


def test_events_arriving_during_an_upload_go_into_the_next_batch(client, central_db):
    first = ingest(client, 3)
    transport = IngestDuringUpload(client)

    assert run_until_idle(make_worker(transport)) == [ACKNOWLEDGED, ACKNOWLEDGED]

    members = query("""
        SELECT array_agg(m.event_id::text ORDER BY m.position) AS ids
        FROM sync_batch_events m JOIN sync_batches b USING (batch_id)
        GROUP BY b.batch_id, b.created_at ORDER BY b.created_at
    """)
    assert [m.ids for m in members] == [first, transport.arrived]
    assert central_count(central_db, first + transport.arrived) == 5
