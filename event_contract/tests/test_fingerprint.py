import uuid

import pytest
from pydantic import ValidationError

from event_contract.envelope import EventEnvelope
from event_contract.fingerprint import fingerprint

EVENT_ID = str(uuid.uuid4())


def envelope(**changes) -> EventEnvelope:
    fields = {
        "event_id": EVENT_ID,
        "store_id": "STORE-001",
        "terminal_id": "POS-001",
        "terminal_sequence": 42,
        "event_type": "sale",
        "occurred_at": "2026-12-04T12:00:00Z",
        "schema_version": 1,
        "customer_id": None,
        "payload": {"total_minor": 1250, "lines": [{"sku": "sku-1", "quantity": 1}]},
    }
    return EventEnvelope.model_validate({**fields, **changes})


def test_identical_events_have_identical_fingerprints():
    assert fingerprint(envelope()) == fingerprint(envelope())


def test_same_instant_in_different_offsets_is_the_same_event():
    ist = envelope(occurred_at="2026-12-04T17:30:00+05:30")

    assert ist.model_dump(mode="json")["occurred_at"] == "2026-12-04T12:00:00.000000Z"
    assert fingerprint(ist) == fingerprint(envelope())


def test_key_order_does_not_matter():
    reordered = envelope(payload={"lines": [{"quantity": 1, "sku": "sku-1"}], "total_minor": 1250})

    assert fingerprint(reordered) == fingerprint(envelope())


@pytest.mark.parametrize("change", [
    {"payload": {"total_minor": 1251, "lines": [{"sku": "sku-1", "quantity": 1}]}},
    {"store_id": "STORE-002"},
    {"terminal_id": "POS-002"},
    {"terminal_sequence": 43},
    {"event_type": "return"},
    {"occurred_at": "2026-12-04T12:00:00.000001Z"},
    {"customer_id": "cust-0001"},
])
def test_any_changed_field_changes_the_fingerprint(change):
    assert fingerprint(envelope(**change)) != fingerprint(envelope())


def test_floats_are_rejected_anywhere_in_the_payload():
    with pytest.raises(ValidationError):
        envelope(payload={"lines": [{"unit_price_minor": 12.5}]})


def test_timestamp_without_offset_is_rejected():
    with pytest.raises(ValidationError):
        envelope(occurred_at="2026-12-04T12:00:00")
