from datetime import datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from app import repository
from app.db import engine
from tests.conftest import auth, make_event, stored_count


def test_new_event_is_acknowledged_after_storage(client):
    event = make_event()

    response = client.post("/api/v1/events", json=event, headers=auth())

    assert response.status_code == 201
    receipt = response.json()
    assert receipt["event_id"] == event["event_id"]
    assert receipt["status"] == "DURABLY_STORED"
    assert receipt["delivery_status"] == "PENDING_CENTRAL"
    assert receipt["duplicate"] is False
    assert stored_count() == 1


def test_retries_return_the_original_receipt(client):
    event = make_event()

    responses = [client.post("/api/v1/events", json=event, headers=auth()) for _ in range(3)]

    assert [r.status_code for r in responses] == [201, 200, 200]
    assert [r.json()["duplicate"] for r in responses] == [False, True, True]
    assert len({r.json()["received_at"] for r in responses}) == 1
    assert stored_count() == 1


def test_same_event_id_with_different_contents_is_a_conflict(client):
    event = make_event(total_minor=500)
    tampered = {**event, "payload": {"total_minor": 50000}}

    client.post("/api/v1/events", json=event, headers=auth())
    response = client.post("/api/v1/events", json=tampered, headers=auth())

    assert response.status_code == 409
    with engine.connect() as conn:
        payload = conn.execute(text("SELECT payload FROM events")).scalar_one()
    assert payload == {"total_minor": 500}


def test_float_money_is_rejected(client):
    response = client.post("/api/v1/events", json=make_event(total_minor=12.5), headers=auth())

    assert response.status_code == 422
    assert stored_count() == 0


def test_terminal_must_use_its_own_token_and_store(client):
    event = make_event(terminal="POS-002")

    assert client.post("/api/v1/events", json=event, headers={"Authorization": "Bearer nope"}).status_code == 401
    assert client.post("/api/v1/events", json=event, headers=auth("POS-001")).status_code == 403
    assert client.post("/api/v1/events", json={**event, "store_id": "store-99"},
                       headers=auth("POS-002")).status_code == 403
    assert stored_count() == 0


def test_return_and_void_are_stored_before_their_sale(client):
    sale = make_event("sale", sequence=1)
    refund = make_event("return", sequence=2, sale_id=sale["event_id"], amount_minor=300)
    void = make_event("void", sequence=3, sale_id=sale["event_id"])

    for event in (refund, void, sale):
        assert client.post("/api/v1/events", json=event, headers=auth()).status_code == 201
    assert stored_count() == 3


def test_late_event_keeps_its_occurrence_time(client):
    event = make_event(hours_ago=48)

    client.post("/api/v1/events", json=event, headers=auth())

    with engine.connect() as conn:
        row = conn.execute(text("SELECT occurred_at, received_at FROM events")).one()
    assert row.occurred_at == datetime.fromisoformat(event["occurred_at"])
    assert row.received_at - row.occurred_at > timedelta(hours=47)


def test_database_failure_is_never_acknowledged(client, monkeypatch):
    def fail(*args):
        raise OperationalError("INSERT", {}, Exception("connection lost"))

    monkeypatch.setattr(repository, "insert_event", fail)
    response = client.post("/api/v1/events", json=make_event(), headers=auth())

    assert response.status_code == 503
    assert stored_count() == 0


def test_crash_before_commit_leaves_nothing_and_retry_stores(client):
    # The server dies mid-transaction: Postgres rolls the insert back and no receipt was sent.
    event = make_event()
    with engine.connect() as conn:
        conn.execute(text("INSERT INTO events (event_id, store_id, terminal_id, terminal_sequence, event_type,"
                          " occurred_at, schema_version, payload, fingerprint)"
                          " VALUES (:id, 'STORE-001', 'POS-001', 1, 'sale', now(), 1, '{}', 'x')"),
                     {"id": event["event_id"]})
        conn.rollback()

    assert client.post("/api/v1/events", json=event, headers=auth()).status_code == 201


@pytest.mark.parametrize("event_type", ["sale", "return", "void", "giftcard_redeem", "loyalty_earn", "loyalty_burn"])
def test_every_event_type_is_stored(client, event_type):
    assert client.post("/api/v1/events", json=make_event(event_type), headers=auth()).status_code == 201


def test_metrics_count_events_by_type_and_terminal(client):
    client.post("/api/v1/events", json=make_event("sale", terminal="POS-001"), headers=auth("POS-001"))
    client.post("/api/v1/events", json=make_event("void", terminal="POS-002"), headers=auth("POS-002"))

    metrics = client.get("/metrics").json()

    assert metrics["stored_events"] == metrics["pending_central_events"] == 2
    assert metrics["events_by_type"] == {"sale": 1, "void": 1}
    assert metrics["events_by_terminal"] == {"POS-001": 1, "POS-002": 1}


def test_retry_with_the_same_instant_in_another_offset_is_a_duplicate(client):
    event = make_event()
    event["occurred_at"] = "2026-12-04T12:00:00+00:00"
    ist = {**event, "occurred_at": "2026-12-04T17:30:00+05:30"}

    assert client.post("/api/v1/events", json=event, headers=auth()).status_code == 201
    assert client.post("/api/v1/events", json=ist, headers=auth()).json()["duplicate"] is True
