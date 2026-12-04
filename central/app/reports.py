"""Read-only queries over the sales projection. They never aggregate the event log."""
from datetime import date

from sqlalchemy import text
from sqlalchemy.engine import Connection

from app.day_close import SNAPSHOT_COLUMNS, pending_eligible_jobs


def daily_totals(conn: Connection, store_id: str, from_date: date, to_date: date) -> dict:
    days = conn.execute(text("""
        SELECT business_date, currency, t.gross_sales_minor, t.returns_minor, t.voids_minor,
               t.void_return_reversals_minor, t.net_sales_minor, t.adjustment_count, t.adjustment_net_minor, updated_at,
               d.status AS business_day_status, d.closed_at, d.status = 'CLOSED' AS is_final
        FROM store_day_sales_totals t JOIN store_business_days d USING (store_id, business_date)
        WHERE t.store_id = :store_id AND business_date BETWEEN :from_date AND :to_date
        ORDER BY business_date, currency
    """), {"store_id": store_id, "from_date": from_date, "to_date": to_date}).mappings().all()
    return {"store_id": store_id, "from": from_date, "to": to_date,
            "days": [dict(day) for day in days], "freshness": freshness(conn, store_id)}


def freshness(conn: Connection, store_id: str) -> dict:
    """Shows whether the totals are behind: unprocessed batches, failing jobs and events still waiting."""
    jobs = conn.execute(text("""
        SELECT count(*) FILTER (WHERE status = 'PENDING') AS pending_jobs,
               count(*) FILTER (WHERE status = 'PENDING' AND error_count > 0) AS failing_jobs,
               min(created_at) FILTER (WHERE status = 'PENDING') AS oldest_pending_job_created_at,
               max(processed_at) AS last_processed_at
        FROM processing_jobs WHERE store_id = :store_id
    """), {"store_id": store_id}).mappings().one()
    events = conn.execute(text("""
        SELECT status, count(*) FROM financial_event_processing
        WHERE store_id = :store_id AND status <> 'APPLIED' GROUP BY status
    """), {"store_id": store_id}).all()
    return {**jobs, "events_not_applied": dict(events)}


def business_day(conn: Connection, store_id: str, day: date) -> dict | None:
    row = conn.execute(text("SELECT * FROM store_business_days d JOIN store_settings_versions s "
                            "ON s.store_id = d.store_id AND s.version = d.settings_version "
                            "WHERE d.store_id = :store_id AND d.business_date = :day"),
                       {"store_id": store_id, "day": day}).mappings().first()
    if row is None:
        return None
    unresolved = conn.execute(text("""
        SELECT count(*) FROM financial_event_processing p JOIN financial_event_context c USING (event_id)
        WHERE c.store_id = :store_id AND c.economic_business_date = :day AND p.status = 'PENDING_REFERENCE'
    """), {"store_id": store_id, "day": day}).scalar_one()
    return {
        "store_id": store_id, "business_date": day, "status": row["status"], "currency": row["currency"],
        "timezone": row["timezone"], "settings_version": row["settings_version"],
        "opens_at": row["opens_at"], "scheduled_close_at": row["scheduled_close_at"],
        "closing_started_at": row["closing_started_at"], "closed_at": row["closed_at"],
        "frozen_totals": {c: row[c] for c in SNAPSHOT_COLUMNS} if row["status"] == "CLOSED" else None,
        "close_hash": row["close_hash"],
        "pending_eligible_jobs": pending_eligible_jobs(conn, store_id, row["scheduled_close_at"])
        if row["status"] != "CLOSED" else 0,
        "unresolved_references": unresolved,
    }


def business_day_metrics(conn: Connection) -> dict:
    days = conn.execute(text("SELECT status, count(*) FROM store_business_days GROUP BY status")).all()
    closes = conn.execute(text("""
        SELECT count(*) FILTER (WHERE status = 'CLOSING' AND EXISTS (
                   SELECT 1 FROM processing_jobs j JOIN financial_event_context c
                       ON c.store_id = j.store_id AND c.first_batch_id = j.batch_id
                   WHERE j.status = 'PENDING' AND j.store_id = d.store_id
                     AND c.first_received_at < d.scheduled_close_at)) AS closing_days_waiting_for_jobs,
               extract(epoch FROM now() - min(closing_started_at) FILTER (WHERE status = 'CLOSING'))::int
                   AS oldest_closing_age_seconds,
               sum(close_attempts) AS close_attempts,
               sum(close_failures) AS close_failures,
               count(*) FILTER (WHERE status = 'CLOSED') AS successful_closes,
               max(closed_at) AS last_successful_close_at
        FROM store_business_days d
    """)).mappings().one()
    adjustments = conn.execute(text("""
        SELECT count(*) AS late_adjustments, coalesce(sum(amount_minor), 0) AS late_adjustment_net_minor
        FROM financial_ledger_entries WHERE is_adjustment
    """)).mappings().one()
    rejected = conn.execute(text(
        "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM closed_day_write_rejections")).scalar_one()
    return {"days_by_status": dict(days), **closes, **adjustments, "closed_day_write_rejections": rejected}


def sales_ledger_metrics(conn: Connection) -> dict:
    """Operational counts for all stores. No event or customer ids."""
    jobs = conn.execute(text("""
        SELECT count(*) FILTER (WHERE status = 'PENDING') AS pending_jobs,
               count(*) FILTER (WHERE status <> 'PENDING') AS processed_jobs,
               count(*) FILTER (WHERE status = 'PROCESSED_WITH_ERRORS') AS processed_with_errors_jobs,
               count(*) FILTER (WHERE status = 'PENDING' AND error_count > 0) AS failing_jobs,
               extract(epoch FROM now() - min(created_at) FILTER (WHERE status = 'PENDING'))::int
                   AS oldest_pending_job_age_seconds,
               avg(processing_ms)::int AS mean_processing_ms,
               max(processing_ms) AS max_processing_ms
        FROM processing_jobs
    """)).mappings().one()
    events = conn.execute(text("SELECT status, count(*) FROM financial_event_processing GROUP BY status")).all()
    entries = conn.execute(text("SELECT entry_type, count(*) FROM financial_ledger_entries GROUP BY entry_type")).all()
    totals_updated = conn.execute(text("SELECT max(updated_at) FROM store_day_sales_totals")).scalar()
    return {**jobs, "events_by_status": dict(events), "ledger_entries_by_type": dict(entries),
            "daily_totals_updated_at": totals_updated}
