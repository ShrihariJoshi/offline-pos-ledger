"""Reconciles offline gift-card redemptions uploaded through the store sync, one ingestion batch per job.

Run the worker with `python -m app.gift_card_reconciliation`.
"""
import time

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.exc import SQLAlchemyError

from app import config, db, gift_cards
from app.observability import configure_logging
from app.sales_ledger import claim_job, fetch_events, record_failure, record_outcomes
from app.sales_projector import REJECTED

PROCESSOR = "gift_cards"
EVENT_TYPES = ("giftcard_redeem",)

log = configure_logging("gift_card_reconciliation")


def process_next_job(engine: Engine) -> str:
    """Processes one pending job in one transaction. Returns 'idle', the job's new status, or 'failed'."""
    job = None
    try:
        with engine.begin() as conn:
            job = claim_job(conn, PROCESSOR)
            if job is None:
                return "idle"
            outcome = process_job(conn, job)
        log.info("job processed", extra={"job_id": job.job_id, "store_id": job.store_id, "batch_id": job.batch_id})
        return outcome
    except Exception as exc:  # rolled back: nothing of this job is applied and it stays PENDING
        log.error("job failed", extra={"job_id": job and job.job_id, "store_id": job and job.store_id,
                                       "batch_id": job and job.batch_id, "error_category": type(exc).__name__})
        if job is not None:
            record_failure(engine, job.job_id, exc)
        return "failed"


def process_job(conn: Connection, job) -> str:
    started = time.monotonic()
    events = fetch_events(conn, "e.store_id = :store_id AND e.batch_id = :batch_id AND e.event_type = ANY(:types)",
                          store_id=job.store_id, batch_id=job.batch_id, types=list(EVENT_TYPES))
    # Cards are locked in id order, so jobs touching the same cards wait for each other instead of deadlocking.
    events.sort(key=lambda e: (gift_cards.card_of(e), e["event_id"]))
    outcomes = {e["event_id"]: gift_cards.reconcile_offline(conn, e) for e in events}
    record_outcomes(conn, outcomes)
    status = "PROCESSED_WITH_ERRORS" if any(o.status == REJECTED for o in outcomes.values()) else "PROCESSED"
    conn.execute(text("""
        UPDATE processing_jobs SET status = :status, processed_at = now(), processing_ms = :ms WHERE job_id = :job_id
    """), {"status": status, "ms": int((time.monotonic() - started) * 1000), "job_id": job.job_id})
    return status


def main() -> None:
    log.info("gift card reconciliation worker started")
    while True:
        try:
            result = process_next_job(db.engine)
        except SQLAlchemyError as exc:
            log.error("central database unavailable", extra={"error_category": type(exc).__name__})
            result = "failed"
        if result in ("idle", "failed"):
            time.sleep(config.SALES_LEDGER_POLL_SECONDS)


if __name__ == "__main__":
    main()
