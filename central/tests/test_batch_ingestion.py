from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from app import repository
from app.db import engine
from event_contract.envelope import EventEnvelope
from event_contract.fingerprint import batch_fingerprint, fingerprint
from tests.conftest import AUTH, count, make_batch, make_event


def upload(client, batch: dict):
    return client.post("/api/v1/events/batch", json=batch, headers=AUTH)


def test_batch_is_stored(client):
    batch = make_batch(make_event(), make_event("void"), make_event("loyalty_earn"))

    response = upload(client, batch)

    assert response.status_code == 201
    assert response.json()["status"] == "COMMITTED"
    assert (response.json()["new_events"], response.json()["duplicate_events"]) == (3, 0)
    assert response.json()["batch_fingerprint"] == batch_fingerprint(
        "STORE-001", [fingerprint(EventEnvelope.model_validate(e)) for e in batch["events"]])
    assert count("SELECT count(*) FROM event_log") == 3


def test_retried_batch_returns_the_original_receipt(client):
    batch = make_batch(make_event(), make_event())

    first = upload(client, batch).json()
    retry = upload(client, batch).json()

    assert retry == {**first, "batch_retry": True}
    assert count("SELECT count(*) FROM event_log") == 2


def test_event_in_a_new_batch_is_not_stored_twice(client):
    event = make_event()
    upload(client, make_batch(event))

    response = upload(client, make_batch(event, make_event()))

    assert (response.json()["new_events"], response.json()["duplicate_events"]) == (1, 1)
    assert count("SELECT count(*) FROM event_log") == 2


def test_reused_event_id_with_new_contents_is_rejected_and_not_overwritten(client):
    event = make_event(total_minor=500)
    upload(client, make_batch(event))

    response = upload(client, make_batch({**event, "payload": {"total_minor": 50000}}))

    assert response.status_code == 409
    assert response.json()["detail"] == {"error": "event_id_conflict", "event_ids": [event["event_id"]]}
    assert count("SELECT (payload->>'total_minor')::int FROM event_log") == 500


def test_one_conflicting_event_rolls_back_the_whole_batch(client):
    event = make_event(total_minor=500)
    upload(client, make_batch(event))
    batch = make_batch(make_event(), {**event, "payload": {"total_minor": 1}}, make_event())

    assert upload(client, batch).status_code == 409
    assert count("SELECT count(*) FROM event_log") == 1
    assert count("SELECT count(*) FROM ingestion_batches") == 1


def test_identical_copies_inside_one_batch_are_stored_once(client):
    event = make_event()

    response = upload(client, make_batch(event, event, event))

    assert (response.json()["new_events"], response.json()["duplicate_events"]) == (1, 2)
    assert count("SELECT count(*) FROM event_log") == 1


def test_different_copies_inside_one_batch_are_a_conflict(client):
    event = make_event(total_minor=500)

    response = upload(client, make_batch(event, {**event, "payload": {"total_minor": 501}}))

    assert response.status_code == 409
    assert count("SELECT count(*) FROM event_log") == 0


def test_batch_id_reused_for_different_events_is_rejected(client):
    batch = make_batch(make_event())
    upload(client, batch)

    response = upload(client, {**batch, "events": [make_event()]})

    assert response.status_code == 409
    assert response.json()["detail"]["error"] == "batch_id_conflict"
    assert count("SELECT count(*) FROM event_log") == 1


def test_equivalent_timestamps_are_the_same_event(client):
    event = make_event()
    upload(client, make_batch(event))

    response = upload(client, make_batch({**event, "occurred_at": "2026-12-04T17:30:00+05:30"}))

    assert response.json()["duplicate_events"] == 1
    assert count("SELECT count(*) FROM event_log") == 1


def test_sequence_gaps_and_resets_are_accepted(client):
    batch = make_batch(make_event(sequence=7), make_event(sequence=90), make_event(sequence=1))

    assert upload(client, batch).json()["new_events"] == 3


def test_event_from_another_store_invalidates_the_batch(client):
    batch = make_batch(make_event(), {**make_event(), "store_id": "STORE-002"})

    assert upload(client, batch).status_code == 422
    assert count("SELECT count(*) FROM event_log") == 0


def test_store_token_only_uploads_for_its_own_store(client):
    batch = {**make_batch({**make_event(), "store_id": "STORE-002"}), "store_id": "STORE-002"}

    assert upload(client, batch).status_code == 403
    assert client.post("/api/v1/events/batch", json=batch,
                       headers={"Authorization": "Bearer wrong"}).status_code == 401


def test_database_failure_is_never_acknowledged(client, monkeypatch):
    def fail(*args, **kwargs):
        raise OperationalError("INSERT", {}, Exception("connection lost"))

    monkeypatch.setattr(repository, "insert_new_events", fail)

    assert upload(client, make_batch(make_event())).status_code == 503
    assert count("SELECT count(*) FROM ingestion_batches") == 0


def test_float_money_is_rejected(client):
    assert upload(client, make_batch(make_event(total_minor=12.5))).status_code == 422


def test_occurred_at_is_stored_in_utc(client):
    upload(client, make_batch({**make_event(), "occurred_at": "2026-12-04T17:30:00+05:30"}))

    with engine.connect() as conn:
        stored = conn.execute(text("SELECT occurred_at AT TIME ZONE 'UTC' FROM event_log")).scalar_one()
    assert stored.isoformat() == "2026-12-04T12:00:00"
