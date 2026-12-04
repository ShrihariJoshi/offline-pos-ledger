import hashlib
import json
from datetime import date

from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine, Row

from app.business_day import business_date
from app.events import Event, Return, Sale, Void, event_adapter


def ingest_batch(engine: Engine, store_id: str, raw_events: list[dict]) -> list[dict]:
    with engine.begin() as conn:
        # One store's batches are applied one at a time, whichever replica receives them.
        conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:store_id))"), {"store_id": store_id})
        return [ingest_event(conn, store_id, raw) for raw in raw_events]


def ingest_event(conn: Connection, store_id: str, raw: dict) -> dict:
    try:
        event = event_adapter.validate_python(raw)
    except ValidationError as exc:
        return reject(conn, raw, f"invalid: {exc.errors()[0]['msg']}")
    if event.store_id != store_id:
        return reject(conn, raw, "store_id does not match batch")

    payload = event.model_dump(mode="json")
    payload_hash = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    ingest_seq = conn.execute(
        text("""
            INSERT INTO event_log (event_id, event_type, store_id, terminal_id, terminal_seq,
                                   occurred_at, business_date, payload, payload_hash)
            VALUES (:event_id, :event_type, :store_id, :terminal_id, :terminal_seq,
                    :occurred_at, :business_date, CAST(:payload AS jsonb), :payload_hash)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING ingest_seq
        """),
        {
            "event_id": event.event_id,
            "event_type": event.type,
            "store_id": event.store_id,
            "terminal_id": event.terminal_id,
            "terminal_seq": event.terminal_seq,
            "occurred_at": event.occurred_at,
            "business_date": business_date(event.occurred_at),
            "payload": json.dumps(payload),
            "payload_hash": payload_hash,
        },
    ).scalar()

    if ingest_seq is None:
        stored_hash = conn.execute(
            text("SELECT payload_hash FROM event_log WHERE event_id = :event_id"),
            {"event_id": event.event_id},
        ).scalar_one()
        if stored_hash != payload_hash:
            return reject(conn, raw, "same event_id with a different payload")
        return {"event_id": str(event.event_id), "status": "duplicate"}

    return {"event_id": str(event.event_id), "status": apply(conn, event, ingest_seq)}


def apply(conn: Connection, event: Event, ingest_seq: int) -> str:
    if isinstance(event, Sale):
        apply_sale(conn, event)
        return "applied"
    if isinstance(event, (Void, Return)):
        sale = find_sale(conn, event.sale_id, event.store_id)
        if sale is None:
            park(conn, event, ingest_seq)
            return "parked"
        return apply_to_sale(conn, event, sale)
    return "recorded"


def apply_sale(conn: Connection, sale: Sale) -> None:
    day = business_date(sale.occurred_at)
    conn.execute(
        text("""
            INSERT INTO sales (sale_id, store_id, business_date, amount_minor)
            VALUES (:sale_id, :store_id, :business_date, :amount_minor)
        """),
        {"sale_id": sale.event_id, "store_id": sale.store_id,
         "business_date": day, "amount_minor": sale.amount_minor},
    )
    add_to_totals(conn, sale.store_id, day, sales=sale.amount_minor)

    for parked in unpark(conn, sale.event_id, sale.store_id):
        apply_to_sale(conn, parked, find_sale(conn, sale.event_id, sale.store_id))


def apply_to_sale(conn: Connection, event: Void | Return, sale: Row) -> str:
    if sale.voided:
        return "no_effect"

    if isinstance(event, Void):
        if sale.returned_minor > 0:
            return "no_effect"
        conn.execute(text("UPDATE sales SET voided = TRUE WHERE sale_id = :sale_id"),
                     {"sale_id": sale.sale_id})
        add_to_totals(conn, sale.store_id, sale.business_date, voids=sale.amount_minor)
        return "applied"

    if event.amount_minor > sale.amount_minor - sale.returned_minor:
        return "no_effect"
    conn.execute(
        text("UPDATE sales SET returned_minor = returned_minor + :amount WHERE sale_id = :sale_id"),
        {"amount": event.amount_minor, "sale_id": sale.sale_id},
    )
    add_to_totals(conn, event.store_id, business_date(event.occurred_at), returns=event.amount_minor)
    return "applied"


def find_sale(conn: Connection, sale_id, store_id: str) -> Row | None:
    return conn.execute(
        text("SELECT * FROM sales WHERE sale_id = :sale_id AND store_id = :store_id"),
        {"sale_id": sale_id, "store_id": store_id},
    ).first()


def park(conn: Connection, event: Void | Return, ingest_seq: int) -> None:
    conn.execute(
        text("""
            INSERT INTO pending_dependents (event_id, sale_id, store_id, ingest_seq)
            VALUES (:event_id, :sale_id, :store_id, :ingest_seq)
        """),
        {"event_id": event.event_id, "sale_id": event.sale_id,
         "store_id": event.store_id, "ingest_seq": ingest_seq},
    )


def unpark(conn: Connection, sale_id, store_id: str) -> list[Event]:
    rows = conn.execute(
        text("""
            DELETE FROM pending_dependents p
            USING event_log e
            WHERE p.event_id = e.event_id AND p.sale_id = :sale_id AND p.store_id = :store_id
            RETURNING e.payload, p.ingest_seq
        """),
        {"sale_id": sale_id, "store_id": store_id},
    ).all()
    rows.sort(key=lambda row: row.ingest_seq)
    return [event_adapter.validate_python(row.payload) for row in rows]


def add_to_totals(conn: Connection, store_id: str, day: date,
                  sales: int = 0, returns: int = 0, voids: int = 0) -> None:
    conn.execute(
        text("""
            INSERT INTO store_day_totals (store_id, business_date, sales_minor, returns_minor, voids_minor)
            VALUES (:store_id, :day, :sales, :returns, :voids)
            ON CONFLICT (store_id, business_date) DO UPDATE SET
                sales_minor   = store_day_totals.sales_minor   + EXCLUDED.sales_minor,
                returns_minor = store_day_totals.returns_minor + EXCLUDED.returns_minor,
                voids_minor   = store_day_totals.voids_minor   + EXCLUDED.voids_minor
        """),
        {"store_id": store_id, "day": day, "sales": sales, "returns": returns, "voids": voids},
    )


def reject(conn: Connection, raw: dict, reason: str) -> dict:
    event_id = raw.get("event_id")
    conn.execute(
        text("INSERT INTO rejected_events (event_id, reason, raw) VALUES (:event_id, :reason, CAST(:raw AS jsonb))"),
        {"event_id": str(event_id) if event_id is not None else None, "reason": reason, "raw": json.dumps(raw)},
    )
    return {"event_id": event_id, "status": "rejected", "reason": reason}
