import hashlib
import json

from sqlalchemy.engine import Engine

from app import repository
from app.schemas import EventEnvelope, Receipt


class IdentityConflict(Exception):
    pass


def fingerprint(event: EventEnvelope) -> str:
    canonical = json.dumps(event.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def ingest(engine: Engine, event: EventEnvelope) -> Receipt:
    """Stores the event and returns its receipt only after the transaction has committed."""
    event_fingerprint = fingerprint(event)
    with engine.begin() as conn:
        row = repository.insert_event(conn, event, event_fingerprint)
        duplicate = row is None
        if duplicate:
            # A concurrent insert of the same event_id has committed by now:
            # ON CONFLICT waits for it before reporting the conflict.
            row = repository.find_receipt(conn, event.event_id)

    if row.fingerprint != event_fingerprint:
        raise IdentityConflict(f"event_id {event.event_id} was already stored with different contents")
    return Receipt(
        event_id=row.event_id,
        store_id=row.store_id,
        delivery_status=row.delivery_status,
        received_at=row.received_at,
        duplicate=duplicate,
    )
