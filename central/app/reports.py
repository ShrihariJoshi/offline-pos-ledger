"""Read-only queries over the sales projection. They never aggregate the event log."""
from datetime import date

from sqlalchemy import text
from sqlalchemy.engine import Connection

from app.day_close import SNAPSHOT_COLUMNS, closing_days, pending_eligible_jobs


def daily_totals(conn: Connection, store_id: str, from_date: date, to_date: date) -> dict:
    # Every business day of the store, with zeros where nothing was posted.
    days = conn.execute(text(f"""
        SELECT d.business_date, s.currency, {", ".join(f"coalesce(t.{c}, 0) AS {c}" for c in SNAPSHOT_COLUMNS)},
               t.updated_at, d.status AS business_day_status, d.closed_at, d.status = 'CLOSED' AS is_final
        FROM store_business_days d
        JOIN store_settings_versions s ON s.store_id = d.store_id AND s.version = d.settings_version
        LEFT JOIN store_day_sales_totals t
            ON t.store_id = d.store_id AND t.business_date = d.business_date AND t.currency = s.currency
        WHERE d.store_id = :store_id AND d.business_date BETWEEN :from_date AND :to_date
        ORDER BY d.business_date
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
        "closing": next(iter(closing_days(conn, store_id, day)), None),  # why a CLOSING day still waits
    }


def business_day_metrics(conn: Connection) -> dict:
    days = conn.execute(text("SELECT status, count(*) FROM store_business_days GROUP BY status")).all()
    closing = closing_days(conn)
    closes = conn.execute(text("""
        SELECT sum(close_attempts) AS close_attempts,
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
    return {"days_by_status": dict(days), **closes, **adjustments, "closed_day_write_rejections": rejected,
            "closing_days_waiting_for_jobs": sum(1 for d in closing if d["blocking_jobs"]),
            "oldest_closing_age_seconds": max((d["closing_seconds"] for d in closing), default=None),
            "stalled_closes": [d for d in closing if d["stalled"]]}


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


def gift_card_metrics(conn: Connection) -> dict:
    """Balances, escrow and reconciliation backlog across all cards. No card ids, customers or keys."""
    by_currency = conn.execute(text("""
        SELECT currency,
               (SELECT coalesce(sum(amount_minor), 0) FROM gift_card_ledger_entries e WHERE e.currency = c.currency)::bigint
                   AS balance_minor,
               coalesce(sum(funded_minor) FILTER (WHERE state IN ('ALLOCATED', 'PROVISIONED', 'ACTIVATED')), 0)::bigint
                   AS funded_escrow_minor,
               coalesce(sum(overspend_minor) FILTER (WHERE state IN ('ALLOCATED', 'PROVISIONED', 'ACTIVATED')), 0)::bigint
                   AS risk_escrow_minor
        FROM (SELECT DISTINCT currency FROM gift_cards) c LEFT JOIN gift_card_permits p USING (currency)
        GROUP BY currency
    """)).mappings().all()
    permits = conn.execute(text("SELECT store_id, state, count(*) FROM gift_card_permits GROUP BY 1, 2")).all()
    cards = conn.execute(text("""
        SELECT count(*) FILTER (WHERE balance < 0) AS negative_balance_cards,
               min(balance) AS lowest_balance_minor,
               count(*) FILTER (WHERE limit_minor > 0 AND risk + greatest(0, -balance) >= 0.8 * limit_minor)
                   AS cards_near_overspend_limit,
               count(*) FILTER (WHERE exposure > balance + limit_minor) AS cards_with_exposure_shortfall
        FROM (SELECT c.overspend_limit_minor AS limit_minor,
                     (SELECT coalesce(sum(amount_minor), 0) FROM gift_card_ledger_entries e
                      WHERE e.gift_card_id = c.gift_card_id)::bigint AS balance,
                     coalesce(sum(p.funded_minor + p.overspend_minor), 0) AS exposure,
                     coalesce(sum(p.overspend_minor), 0) AS risk
              FROM gift_cards c LEFT JOIN gift_card_permits p
                ON p.gift_card_id = c.gift_card_id AND p.state IN ('ALLOCATED', 'PROVISIONED', 'ACTIVATED')
              GROUP BY c.gift_card_id) per_card
    """)).mappings().one()
    waiting = conn.execute(text("""
        SELECT count(*) AS offline_redemptions_waiting,
               extract(epoch FROM now() - min(e.central_received_at))::int AS oldest_waiting_seconds
        FROM event_log e LEFT JOIN financial_event_processing p USING (event_id)
        WHERE e.event_type = 'giftcard_redeem' AND p.event_id IS NULL
    """)).mappings().one()
    rejected = conn.execute(text("""
        SELECT p.error_code, count(*) FROM financial_event_processing p JOIN event_log e USING (event_id)
        WHERE e.event_type = 'giftcard_redeem' AND p.status = 'REJECTED' GROUP BY 1
    """)).all()
    declined = conn.execute(text("""
        SELECT decline_reason, count(*) FROM gift_card_redemptions WHERE status = 'DECLINED' GROUP BY 1
    """)).all()
    incidents = conn.execute(text("""
        SELECT resolution_state, count(*) FROM gift_card_overspend_incidents GROUP BY 1
    """)).all()
    permits_by_store = {}
    for store_id, state, count in permits:
        permits_by_store.setdefault(store_id, {})[state] = count
    return {"by_currency": [dict(row) for row in by_currency], "permits_by_store": permits_by_store, **cards,
            **waiting, "offline_rejections_by_reason": dict(rejected), "online_declines_by_reason": dict(declined),
            "overspend_incidents": dict(incidents)}
