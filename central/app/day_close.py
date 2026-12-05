"""Closes business days: OPEN -> CLOSING at the cutoff, then CLOSED with a frozen snapshot once
every ledger job accepted before the cutoff is done.

Run the worker with `python -m app.day_close`. Safe to run more than one and to restart at any point.
"""
import hashlib
import json
import time
from datetime import date, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine, RowMapping
from sqlalchemy.exc import SQLAlchemyError

from app import business_days, config, db
from app.observability import configure_logging

# The close hash covers these and the day's identity: no timestamps or database ids.
SNAPSHOT_COLUMNS = ("gross_sales_minor", "returns_minor", "voids_minor", "void_return_reversals_minor",
                    "net_sales_minor", "adjustment_count", "adjustment_net_minor")
DAY = "store_id = :store_id AND business_date = :day"

log = configure_logging("day_close")


def close_due_days(engine: Engine) -> dict[tuple[str, date], str]:
    """One pass over every day past its cutoff, oldest first. Returns each day's status afterwards."""
    open_business_days(engine)
    with engine.connect() as conn:
        due = conn.execute(text("""
            SELECT store_id, business_date FROM store_business_days
            WHERE status <> 'CLOSED' AND scheduled_close_at <= :now
            ORDER BY store_id, business_date
        """), {"now": business_days.database_now(conn)}).all()
    statuses = {(store_id, day): close_day(engine, store_id, day) for store_id, day in due}
    warn_stalled_closes(engine)
    return statuses


def open_business_days(engine: Engine) -> None:
    """Gives every configured store a row for each business date from its latest one up to today, sales or
    not, so a day without activity still closes, with zero totals and a hash. Days before a store's first
    row (before it went live) are not created."""
    with engine.connect() as conn:
        stores = conn.execute(text("SELECT DISTINCT store_id FROM store_settings_versions ORDER BY 1")).scalars().all()
    for store_id in stores:
        with engine.begin() as conn:
            business_days.lock_settings(conn, store_id)
            versions = business_days.load_versions(conn, store_id)
            today = business_days.business_date(business_days.database_now(conn), versions)
            latest = conn.execute(text("""
                SELECT max(business_date) FROM store_business_days WHERE store_id = :store_id AND business_date <= :today
            """), {"store_id": store_id, "today": today}).scalar()
            first = latest + timedelta(days=1) if latest else today
            days = {first + timedelta(days=n) for n in range((today - first).days + 1)}
            if days:
                business_days.lock_days(conn, store_id, days, versions)


def close_day(engine: Engine, store_id: str, day: date) -> str:
    """Two transactions, so CLOSING is durable and visible while the day drains."""
    key = {"store_id": store_id, "day": day}
    try:
        with engine.begin() as conn:
            started = begin_closing(conn, key)
        if started:
            log.info("day closing", extra=started)
        with engine.begin() as conn:
            status, closed = finalize(conn, key)
        if closed:
            log.info("day closed", extra=closed)
        return status
    except Exception as exc:  # rolled back; the day keeps its state and the next pass retries
        log.error("close failed", extra={"store_id": store_id, "business_date": day,
                                         "error_category": type(exc).__name__})
        with engine.begin() as conn:
            conn.execute(text(f"""
                UPDATE store_business_days SET close_failures = close_failures + 1, last_close_error = :error
                WHERE {DAY} AND status <> 'CLOSED'
            """), key | {"error": f"{type(exc).__name__}: {exc}"[:500]})
        return "failed"


def lock_day(conn: Connection, key: dict) -> RowMapping:
    """Exclusive: waits for every batch and ledger write holding the day, and keeps new ones out."""
    return conn.execute(text(f"SELECT * FROM store_business_days WHERE {DAY} FOR UPDATE"), key).mappings().one()


def begin_closing(conn: Connection, key: dict) -> dict | None:
    """Returns what to log if this call moved the day to CLOSING."""
    day = lock_day(conn, key)
    now = business_days.database_now(conn)
    if day["status"] != "OPEN" or now < day["scheduled_close_at"]:
        return
    conn.execute(text(f"""
        UPDATE store_business_days SET status = 'CLOSING', closing_started_at = :now, close_event_watermark = (
            SELECT coalesce(max(e.ingest_seq), 0) FROM event_log e JOIN financial_event_context c USING (event_id)
            WHERE c.store_id = :store_id AND c.first_received_at < :cutoff)
        WHERE {DAY}
    """), key | {"now": now, "cutoff": day["scheduled_close_at"]})
    return log_fields(key, "CLOSING", day["scheduled_close_at"])


def log_fields(key: dict, status: str, cutoff: datetime, **more) -> dict:
    return {"store_id": key["store_id"], "business_date": key["day"], "status": status, "cutoff": cutoff, **more}


def pending_eligible_jobs(conn: Connection, store_id: str, cutoff: datetime) -> int:
    """Unfinished ledger jobs of batches accepted before the cutoff: their effects may belong to the day."""
    return conn.execute(text("""
        SELECT count(*) FROM processing_jobs j
        WHERE j.store_id = :store_id AND j.status = 'PENDING' AND EXISTS (
            SELECT 1 FROM financial_event_context c
            WHERE c.store_id = j.store_id AND c.first_batch_id = j.batch_id AND c.first_received_at < :cutoff)
    """), {"store_id": store_id, "cutoff": cutoff}).scalar_one()


def finalize(conn: Connection, key: dict) -> tuple[str, dict | None]:
    """The day's status, and what to log if this call closed it."""
    day = lock_day(conn, key)
    if day["status"] != "CLOSING":
        return day["status"], None  # already CLOSED: the stored snapshot and hash stand
    conn.execute(text(f"UPDATE store_business_days SET close_attempts = close_attempts + 1 WHERE {DAY}"), key)
    # Days close in order: closing an earlier one waits for the batches accepted while it was current.
    earlier = conn.execute(text("""
        SELECT count(*) FROM store_business_days
        WHERE store_id = :store_id AND business_date < :day AND status <> 'CLOSED'
    """), key).scalar_one()
    if earlier or pending_eligible_jobs(conn, key["store_id"], day["scheduled_close_at"]):
        return "CLOSING", None

    # References still unresolved do not hold the day open; their context notes that they missed it.
    conn.execute(text("""
        UPDATE financial_event_context c SET reference_pending_at_close = true
        FROM financial_event_processing p
        WHERE p.event_id = c.event_id AND p.status = 'PENDING_REFERENCE' AND c.reference_pending_at_close IS NULL
          AND c.store_id = :store_id AND c.first_received_at < :cutoff
    """), key | {"cutoff": day["scheduled_close_at"]})
    currency, totals = day_totals(conn, key, day["settings_version"])
    digest = close_hash(key["store_id"], key["day"], currency, totals)
    conn.execute(text(f"""
        UPDATE store_business_days SET status = 'CLOSED', closed_at = :now, close_hash = :hash,
            {", ".join(f"{c} = :{c}" for c in SNAPSHOT_COLUMNS)}
        WHERE {DAY}
    """), key | totals | {"now": business_days.database_now(conn), "hash": digest})
    return "CLOSED", log_fields(key, "CLOSED", day["scheduled_close_at"], close_hash=digest)


def day_totals(conn: Connection, key: dict, settings_version: int) -> tuple[str, dict]:
    currency = conn.execute(text(
        "SELECT currency FROM store_settings_versions WHERE store_id = :store_id AND version = :version"),
        key | {"version": settings_version}).scalar_one()
    row = conn.execute(text(f"SELECT * FROM store_day_sales_totals WHERE {DAY} AND currency = :currency"),
                       key | {"currency": currency}).mappings().first()
    return currency, {c: row[c] if row else 0 for c in SNAPSHOT_COLUMNS}


def close_hash(store_id: str, day: date, currency: str, totals: dict) -> str:
    canonical = json.dumps([["store_id", store_id], ["business_date", day.isoformat()], ["currency", currency],
                            *([c, int(totals[c])] for c in SNAPSHOT_COLUMNS)], separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def closing_days(conn: Connection, store_id: str | None = None, day: date | None = None) -> list[dict]:
    """Why each CLOSING day is still waiting, and whether it has waited longer than the warning threshold."""
    rows = conn.execute(text("""
        SELECT d.store_id, d.business_date, d.closing_started_at, d.close_failures, d.last_close_error,
               (SELECT count(*) FROM store_business_days e WHERE e.store_id = d.store_id
                  AND e.business_date < d.business_date AND e.status <> 'CLOSED') AS earlier_days_not_closed,
               count(j.job_id) AS blocking_jobs,
               extract(epoch FROM now() - min(j.created_at))::int AS oldest_blocking_job_age_seconds,
               coalesce(sum(j.error_count), 0) AS job_retries,
               (array_agg(j.last_error ORDER BY j.error_count DESC, j.job_id)
                    FILTER (WHERE j.last_error IS NOT NULL))[1] AS last_job_error
        FROM store_business_days d
        LEFT JOIN processing_jobs j ON j.store_id = d.store_id AND j.status = 'PENDING' AND EXISTS (
            SELECT 1 FROM financial_event_context c
            WHERE c.store_id = j.store_id AND c.first_batch_id = j.batch_id AND c.first_received_at < d.scheduled_close_at)
        WHERE d.status = 'CLOSING' AND (CAST(:store_id AS text) IS NULL OR d.store_id = :store_id)
          AND (CAST(:day AS date) IS NULL OR d.business_date = :day)
        GROUP BY d.store_id, d.business_date
        ORDER BY d.store_id, d.business_date
    """), {"store_id": store_id, "day": day}).mappings().all()
    now = business_days.database_now(conn)
    return [{
        "store_id": row["store_id"], "business_date": row["business_date"],
        "closing_started_at": row["closing_started_at"],
        "closing_seconds": int((now - row["closing_started_at"]).total_seconds()),
        "stalled": now - row["closing_started_at"] >= timedelta(seconds=config.CLOSE_STALL_WARNING_SECONDS),
        "blocking_jobs": row["blocking_jobs"], "earlier_days_not_closed": row["earlier_days_not_closed"],
        "oldest_blocking_job_age_seconds": row["oldest_blocking_job_age_seconds"],
        "retries": row["job_retries"] + row["close_failures"],
        "last_error": row["last_job_error"] or row["last_close_error"],
    } for row in rows]


def warn_stalled_closes(engine: Engine) -> None:
    """A warning only: the day keeps waiting for its jobs however long that takes."""
    with engine.connect() as conn:
        stalled = [d for d in closing_days(conn) if d["stalled"]]
    for d in stalled:
        log.warning("close stalled", extra={
            "store_id": d["store_id"], "business_date": d["business_date"], "status": "CLOSING",
            "closing_seconds": d["closing_seconds"], "blocking_jobs": d["blocking_jobs"],
            "oldest_blocking_job_age_seconds": d["oldest_blocking_job_age_seconds"], "retries": d["retries"],
            "error_category": d["last_error"] and d["last_error"].split(":")[0]})


def changed_closed_days(conn: Connection) -> list[str]:
    """Closed days whose live totals or hash no longer match the snapshot. Always empty unless tampered with."""
    changed = []
    for day in conn.execute(text("SELECT * FROM store_business_days WHERE status = 'CLOSED'")).mappings().all():
        key = {"store_id": day["store_id"], "day": day["business_date"]}
        currency, live = day_totals(conn, key, day["settings_version"])
        frozen = {c: day[c] for c in SNAPSHOT_COLUMNS}
        if live != frozen or close_hash(day["store_id"], day["business_date"], currency, frozen) != day["close_hash"]:
            changed.append(f"{day['store_id']} {day['business_date']}")
    return changed


def main() -> None:
    log.info("business day close worker started")
    while True:
        try:
            close_due_days(db.engine)
        except SQLAlchemyError as exc:
            log.error("central database unavailable", extra={"error_category": type(exc).__name__})
        time.sleep(config.BUSINESS_DAY_CLOSE_POLL_SECONDS)


if __name__ == "__main__":
    main()
