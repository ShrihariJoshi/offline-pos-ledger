import json

from sqlalchemy import text
from sqlalchemy.engine import Connection, Row

from event_contract.envelope import EventEnvelope

RECEIPT_COLUMNS = "event_id, store_id, received_at, delivery_status, fingerprint"


def insert_event(conn: Connection, event: EventEnvelope, fingerprint: str) -> Row | None:
    """Returns the new row, or None if the event_id is already stored."""
    return conn.execute(
        text(f"""
            INSERT INTO events (event_id, store_id, terminal_id, terminal_sequence, event_type,
                                occurred_at, schema_version, customer_id, payload, fingerprint)
            VALUES (:event_id, :store_id, :terminal_id, :terminal_sequence, :event_type,
                    :occurred_at, :schema_version, :customer_id, CAST(:payload AS jsonb), :fingerprint)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING {RECEIPT_COLUMNS}
        """),
        {**event.model_dump(exclude={"payload"}), "payload": json.dumps(event.payload),
         "fingerprint": fingerprint},
    ).first()


def find_receipt(conn: Connection, event_id) -> Row:
    return conn.execute(
        text(f"SELECT {RECEIPT_COLUMNS} FROM events WHERE event_id = :event_id"),
        {"event_id": event_id},
    ).one()


def event_stats(conn: Connection) -> dict:
    totals = conn.execute(text("""
        SELECT count(*) AS stored_events,
               count(*) FILTER (WHERE delivery_status = 'PENDING_CENTRAL') AS pending_central_events
        FROM events
    """)).one()
    by_type = conn.execute(text("SELECT event_type, count(*) FROM events GROUP BY event_type")).all()
    by_terminal = conn.execute(text("SELECT terminal_id, count(*) FROM events GROUP BY terminal_id")).all()
    return {**totals._asdict(), "events_by_type": dict(by_type), "events_by_terminal": dict(by_terminal)}
