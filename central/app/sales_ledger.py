"""Applies sale, return and void events to the financial ledger, one ingestion batch per job.

Run the worker with `python -m app.sales_ledger`; `python -m app.sales_ledger verify` rebuilds the daily
totals from the event log and compares them with the live ones; `python -m app.sales_ledger rebuild` rebuilds the
totals table physically from the ledger and compares the SHA-256 of both tables.
"""
import hashlib
import json
import sys
import time
from collections import defaultdict
from dataclasses import dataclass, replace
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Engine, RowMapping
from sqlalchemy.exc import SQLAlchemyError

from app import config, db
from app.day_close import changed_closed_days
from app.observability import configure_logging
from app.sales_projector import (
    BLOCKED, REJECTED, Action, Effect, Outcome, Rejected, add_to_totals, missing_entries, parse_action, project,
)

PROCESSOR = "sales_ledger"
FINANCIAL_EVENT_TYPES = ("sale", "return", "void")
MAX_RETRY_SECONDS = 300

log = configure_logging("sales_ledger")


class ClosedDayPosting(Exception):
    pass


def process_next_job(engine: Engine) -> str:
    """Processes one pending job in one transaction. Returns 'idle', the job's new status, or 'failed'."""
    job = None
    try:
        with engine.begin() as conn:
            job = claim_job(conn)
            if job is None:
                return "idle"
            result = process_job(conn, job)
        log.info("job processed", extra={"job_id": job.job_id, "store_id": job.store_id, "batch_id": job.batch_id,
                                         **vars(result)})
        return result.outcome
    except Exception as exc:  # rolled back: nothing of this job is applied and it stays PENDING
        log.error("job failed", extra={"job_id": job and job.job_id, "store_id": job and job.store_id,
                                       "batch_id": job and job.batch_id, "error_category": type(exc).__name__})
        if job is not None:
            record_failure(engine, job.job_id, exc)
        return "failed"


def claim_job(conn: Connection, processor: str = PROCESSOR):
    return conn.execute(text("""
        SELECT job_id, store_id, batch_id FROM processing_jobs
        WHERE processor_name = :processor AND status = 'PENDING' AND next_attempt_at <= now()
        ORDER BY job_id
        LIMIT 1
        FOR UPDATE SKIP LOCKED
    """), {"processor": processor}).first()


@dataclass
class JobResult:
    outcome: str  # PROCESSED or PROCESSED_WITH_ERRORS
    events: int
    entries_inserted: int
    duration_ms: int


def process_job(conn: Connection, job) -> JobResult:
    started = time.monotonic()
    events = fetch_events(conn, "e.store_id = :store_id AND e.batch_id = :batch_id "
                                f"AND e.event_type IN {FINANCIAL_EVENT_TYPES}",
                          store_id=job.store_id, batch_id=job.batch_id)
    case_ids = set()
    for event in events:
        if event["event_type"] == "sale":
            case_ids.add(event["event_id"])
            continue
        try:
            case_ids.add(parse_action(event).sale_event_id)
        except Rejected as exc:
            record_outcomes(conn, {event["event_id"]: Outcome(REJECTED, exc.code, exc.detail)})

    # Placeholders and locks in sale id order, so jobs touching the same sales wait instead of deadlocking.
    case_ids = sorted(case_ids)
    conn.execute(text("""
        INSERT INTO sale_cases (sale_event_id) SELECT unnest(CAST(:ids AS uuid[])) ORDER BY 1
        ON CONFLICT DO NOTHING
    """), {"ids": case_ids})
    conn.execute(text("SELECT 1 FROM sale_cases WHERE sale_event_id = ANY(:ids) ORDER BY sale_event_id FOR UPDATE"),
                 {"ids": case_ids})

    inserted = resolve_cases(conn, case_ids)

    errors = conn.execute(text("""
        SELECT count(*) FROM financial_event_processing
        WHERE event_id = ANY(:ids) AND status IN (:rejected, :blocked)
    """), {"ids": [e["event_id"] for e in events], "rejected": REJECTED, "blocked": BLOCKED}).scalar_one()
    result = JobResult("PROCESSED_WITH_ERRORS" if errors else "PROCESSED", len(events), len(inserted),
                       int((time.monotonic() - started) * 1000))
    conn.execute(text("""
        UPDATE processing_jobs SET status = :status, processed_at = now(), processing_ms = :ms WHERE job_id = :job_id
    """), {"status": result.outcome, "ms": result.duration_ms, "job_id": job.job_id})
    return result


def fetch_events(conn: Connection, where: str, **params) -> list[dict]:
    """event_log rows with their receipt context (null for events that are not financial)."""
    return [dict(row) for row in conn.execute(text(f"""
        SELECT e.event_id, e.store_id, e.event_type, e.payload, e.occurred_at, s.currency,
               c.economic_business_date AS business_date, c.received_business_date, c.receipt_seq,
               c.future_timestamp
        FROM event_log e
        LEFT JOIN financial_event_context c ON c.event_id = e.event_id
        LEFT JOIN store_settings_versions s ON s.store_id = c.store_id AND s.version = c.settings_version
        WHERE {where}
    """), params).mappings()]


def parse_actions(events: list[dict]) -> list[Action]:
    """The well-formed ones; a malformed return or void was rejected by its own job."""
    actions = []
    for event in events:
        try:
            actions.append(parse_action(event))
        except Rejected:
            pass
    return actions


def insert_actions(conn: Connection, actions: list[Action]) -> None:
    if actions:
        conn.execute(text("""
            INSERT INTO sale_actions (action_event_id, sale_event_id, store_id, action_type, amount_minor, currency,
                                      occurred_at, resolution_status)
            VALUES (:event_id, :sale_event_id, :store_id, :action_type, :amount_minor, :currency,
                    :occurred_at, 'PENDING_REFERENCE')
            ON CONFLICT DO NOTHING
        """), [vars(a) for a in actions])


def settle_arrived_references(engine: Engine, limit: int = 100) -> int:
    """Resolves waiting cases whose referenced event has been stored since, whatever batch brought it.

    This catches what no job can: an event arriving in a batch without sales, returns or voids (so no job),
    or committed while the job that parked the reference was still running. The waiting case and the
    event log are both durable, so any worker finds it on a later pass; resolving twice changes nothing.
    """
    try:
        with engine.begin() as conn:
            case_ids = conn.execute(text("""
                SELECT c.sale_event_id FROM sale_cases c
                WHERE c.status = 'AWAITING_SALE'
                  AND EXISTS (SELECT 1 FROM event_log e WHERE e.event_id = c.sale_event_id)
                ORDER BY c.sale_event_id
                LIMIT :limit
                FOR UPDATE OF c SKIP LOCKED
            """), {"limit": limit}).scalars().all()
            resolve_cases(conn, case_ids)
    except Exception as exc:  # rolled back; the cases still wait and the next pass retries
        log.error("settling references failed", extra={"error_category": type(exc).__name__})
        return 0
    if case_ids:
        log.info("references settled", extra={"events": len(case_ids)})
    return len(case_ids)


def resolve_cases(conn: Connection, case_ids: list[UUID]) -> list[Effect]:
    """Resolves locked cases and adds the entries this call inserted to the daily totals."""
    inserted = []
    for case_id in case_ids:
        inserted += resolve_case(conn, case_id)
    add_to_daily_totals(conn, inserted)
    return inserted


def resolve_case(conn: Connection, sale_event_id: UUID) -> list[Effect]:
    """Re-projects one locked sale from every accepted fact and appends whatever the ledger is missing.

    The facts are replayed one accepted batch at a time, in receipt order, so the day that receives each
    effect depends on when its events arrived and not on when, or in which order, workers got to them.
    Batches accepted at the same instant are still ordered, by receipt_seq.
    """
    referenced = next(iter(fetch_events(conn, "e.event_id = :id", id=sale_event_id)), None)
    naming = fetch_events(conn, "c.referenced_event_id = :id", id=sale_event_id)
    actions = parse_actions(naming)
    insert_actions(conn, actions)
    posted = posted_entries(conn, sale_event_id)

    inserted = []
    if referenced and referenced["event_type"] == "sale":
        facts = {e["event_id"]: e for e in [referenced, *naming]}
        for step in sorted({e["receipt_seq"] for e in facts.values()}):
            known = {i for i, e in facts.items() if e["receipt_seq"] <= step}
            projection = project(referenced if sale_event_id in known else None,
                                 [a for a in actions if a.event_id in known])
            visible = [entry for entry, decided in posted if decided <= step]
            arrived = {i for i in known if facts[i]["receipt_seq"] == step}
            for effect in missing_entries(projection, visible):
                entry = post(conn, effect, decision_event(effect, arrived, facts), posted)
                if entry:
                    posted.append((entry, step))
                    inserted.append(entry)

    final = project(referenced, actions)
    sale_arrived = referenced is not None and referenced["event_type"] == "sale"
    sale = final.sale
    conn.execute(text("""
        UPDATE sale_cases
        SET status = :status, sale_present = :present, store_id = :store_id, amount_minor = :amount,
            currency = :currency, sale_occurred_at = :occurred_at, updated_at = now()
        WHERE sale_event_id = :id
    """), {"id": sale_event_id, "status": final.case_status, "present": sale_arrived,
           "store_id": referenced["store_id"] if sale_arrived else None,
           "amount": sale and sale.amount_minor, "currency": sale and sale.currency,
           "occurred_at": sale and sale.occurred_at})
    record_outcomes(conn, final.outcomes)
    return inserted


def posted_entries(conn: Connection, sale_event_id: UUID) -> list[tuple]:
    """(entry, receipt_seq of the event that decided it) for everything already in the ledger."""
    rows = conn.execute(text("""
        SELECT l.source_event_id, l.sale_event_id, l.store_id, l.entry_type, l.amount_minor, l.currency, l.occurred_at,
               l.economic_business_date AS business_date, l.caused_by_event_id, l.ledger_entry_id,
               l.corrects_entry_id, l.correction_reason, l.posting_business_date,
               coalesce(d.receipt_seq,  -- entries from before migration 0003 have no decision event
                        (SELECT max(receipt_seq) FROM financial_event_context
                         WHERE event_id IN (l.source_event_id, l.sale_event_id, l.caused_by_event_id))) AS decided
        FROM financial_ledger_entries l
        LEFT JOIN financial_event_context d ON d.event_id = l.decision_event_id
        WHERE l.sale_event_id = :id
    """), {"id": sale_event_id}).mappings()
    return [(Effect(**{k: v for k, v in row.items() if k != "decided"}), row["decided"]) for row in rows]


def decision_event(effect: Effect, arrived: set, facts: dict) -> dict:
    """Of the events accepted at this step, the one that brought the effect about."""
    preferred = (effect.source_event_id, effect.caused_by_event_id, effect.sale_event_id)
    return facts[next((i for i in preferred if i in arrived), min(arrived))]


def post(conn: Connection, effect: Effect, decision: dict, posted: list[tuple]) -> Effect | None:
    """Appends one entry on the day it belongs to, or on the day open when its decision event arrived
    if that is later. Returns None if the entry is already in the ledger.
    """
    target = effect.posting_business_date or effect.business_date  # a correction aims at its original's day
    posting = max(target, decision["received_business_date"])
    adjustment = posting != effect.business_date
    adjusts = effect.corrects_entry_id
    if adjustment and adjusts is None and effect.entry_type != "SALE":
        # A late return or void adjusts the sale's entry; a late reversal adjusts its return's.
        wanted = ((effect.source_event_id, "RETURN") if effect.entry_type == "VOID_RETURN_REVERSAL"
                  else (effect.sale_event_id, "SALE"))
        adjusts = next((e.ledger_entry_id for e, _ in posted if (e.source_event_id, e.entry_type) == wanted), None)

    status = conn.execute(text("""
        SELECT status FROM store_business_days WHERE store_id = :store_id AND business_date = :day
    """), {"store_id": effect.store_id, "day": posting}).scalar()
    if status in (None, "CLOSED"):
        raise ClosedDayPosting(f"{effect.entry_type} of event {effect.source_event_id} would post to "
                               f"{effect.store_id} {posting}, which is {status or 'missing'}")

    ledger = db.financial_ledger_entries
    row = {**vars(effect), "economic_business_date": effect.business_date, "posting_business_date": posting,
           "is_adjustment": adjustment, "adjustment_for_business_date": effect.business_date if adjustment else None,
           "adjusts_ledger_entry_id": adjusts if adjustment else None, "decision_event_id": decision["event_id"]}
    del row["business_date"], row["ledger_entry_id"]
    entry_id = conn.execute(
        insert(ledger).values(row).on_conflict_do_nothing(index_elements=["source_event_id", "entry_type"])
        .returning(ledger.c.ledger_entry_id)
    ).scalar()
    return entry_id and replace(effect, ledger_entry_id=entry_id, posting_business_date=posting)


def add_to_daily_totals(conn: Connection, entries: list[Effect], table: str = "store_day_sales_totals") -> None:
    """Adds only the entries this job inserted. Rows are updated in key order to avoid deadlocks."""
    totals = {}
    for entry in entries:
        add_to_totals(totals, entry)
    for (store_id, business_date, currency), columns in sorted(totals.items()):
        conn.execute(text(f"""
            INSERT INTO {table} AS t
                (store_id, business_date, currency, gross_sales_minor, returns_minor, voids_minor,
                 void_return_reversals_minor, net_sales_minor, adjustment_count, adjustment_net_minor)
            VALUES (:store_id, :business_date, :currency, :gross_sales_minor, :returns_minor, :voids_minor,
                    :void_return_reversals_minor, :net_sales_minor, :adjustment_count, :adjustment_net_minor)
            ON CONFLICT (store_id, business_date, currency) DO UPDATE SET
                gross_sales_minor = t.gross_sales_minor + excluded.gross_sales_minor,
                returns_minor = t.returns_minor + excluded.returns_minor,
                voids_minor = t.voids_minor + excluded.voids_minor,
                void_return_reversals_minor = t.void_return_reversals_minor + excluded.void_return_reversals_minor,
                net_sales_minor = t.net_sales_minor + excluded.net_sales_minor,
                adjustment_count = t.adjustment_count + excluded.adjustment_count,
                adjustment_net_minor = t.adjustment_net_minor + excluded.adjustment_net_minor,
                updated_at = now()
        """), {"store_id": store_id, "business_date": business_date, "currency": currency, **columns})


def record_outcomes(conn: Connection, outcomes: dict[UUID, Outcome]) -> None:
    for event_id, outcome in outcomes.items():
        conn.execute(text("""
            INSERT INTO financial_event_processing (event_id, store_id, status, error_code, error_detail)
            SELECT event_id, store_id, :status, :code, :detail FROM event_log WHERE event_id = :id
            ON CONFLICT (event_id) DO UPDATE SET
                status = excluded.status, error_code = excluded.error_code, error_detail = excluded.error_detail,
                processed_at = now()
        """), {"id": event_id, "status": outcome.status, "code": outcome.error_code, "detail": outcome.error_detail})
        conn.execute(text("""
            UPDATE sale_actions SET resolution_status = :status, error_code = :code WHERE action_event_id = :id
        """), {"id": event_id, "status": outcome.status, "code": outcome.error_code})


def record_failure(engine: Engine, job_id: int, exc: Exception) -> None:
    """A technical failure: the job is retried with backoff and the error stays visible on the job."""
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE processing_jobs
            SET error_count = error_count + 1, last_error = :error,
                next_attempt_at = now() + make_interval(secs => least(:max_seconds, 2 ^ (error_count + 1)))
            WHERE job_id = :job_id
        """), {"job_id": job_id, "error": f"{type(exc).__name__}: {exc}"[:500], "max_seconds": MAX_RETRY_SECONDS})


def rebuild_totals(conn: Connection) -> dict:
    """Totals by economic date, computed from the event log with the same projector as live processing."""
    events = fetch_events(conn, f"e.event_type IN {FINANCIAL_EVENT_TYPES}")
    sales = {e["event_id"]: e for e in events if e["event_type"] == "sale"}
    actions = defaultdict(list)
    for action in parse_actions([e for e in events if e["event_type"] != "sale"]):
        actions[action.sale_event_id].append(action)
    referenced = sales | {e["event_id"]: e for e in fetch_events(
        conn, "e.event_id = ANY(:ids)", ids=[i for i in actions if i not in sales])}

    totals = {}
    for sale_event_id in sales.keys() | actions.keys():
        for effect in project(referenced.get(sale_event_id), actions[sale_event_id]).effects:
            add_to_totals(totals, effect)
    return without_empty_days(totals)


def ledger_effects(conn: Connection, by: str = "posting") -> list[Effect]:
    """Every ledger entry, dated by 'economic' or 'posting' business date, in the order it was posted."""
    posting = "posting_business_date" if by == "posting" else "NULL::date AS posting_business_date"
    rows = conn.execute(text(f"""
        SELECT source_event_id, sale_event_id, store_id, entry_type, amount_minor, currency, occurred_at,
               economic_business_date AS business_date, {posting}
        FROM financial_ledger_entries ORDER BY ledger_entry_id
    """)).mappings()
    return [Effect(**row) for row in rows]


def ledger_totals(conn: Connection, by: str) -> dict:
    """Totals summed from the ledger, by 'economic' or 'posting' business date."""
    totals = {}
    for effect in ledger_effects(conn, by):
        add_to_totals(totals, effect)
    return without_empty_days(totals)


TOTALS_COLUMNS = ("store_id, business_date, currency, gross_sales_minor, returns_minor, voids_minor, "
                  "void_return_reversals_minor, net_sales_minor, adjustment_count, adjustment_net_minor")


def totals_sha256(conn: Connection, table: str = "store_day_sales_totals") -> str:
    """SHA-256 over every row of a totals table in key order. updated_at is bookkeeping and left out."""
    rows = conn.execute(text(f"SELECT {TOTALS_COLUMNS} FROM {table} ORDER BY store_id, business_date, currency"))
    return hashlib.sha256("\n".join("|".join(map(str, row)) for row in rows).encode()).hexdigest()


def rebuild_daily_totals(engine: Engine) -> dict:
    """Builds a new totals table from the append-only ledger and compares its SHA-256 with the live table's.

    The new table is a temporary copy of the live one's structure, dropped at commit. The live table, the
    ledger and the closed-day triggers are never touched. A share lock on both holds the workers off, so
    the two tables describe the same ledger.
    """
    with engine.begin() as conn:
        conn.execute(text("LOCK TABLE financial_ledger_entries, store_day_sales_totals IN SHARE MODE"))
        conn.execute(text("CREATE TEMP TABLE rebuilt_totals (LIKE store_day_sales_totals INCLUDING ALL) "
                          "ON COMMIT DROP"))
        add_to_daily_totals(conn, ledger_effects(conn), table="rebuilt_totals")
        live, rebuilt = totals_sha256(conn), totals_sha256(conn, "rebuilt_totals")
        rows = conn.execute(text("SELECT count(*) FROM rebuilt_totals")).scalar_one()
    return {"live_sha256": live, "rebuilt_sha256": rebuilt, "rows": rows, "identical": live == rebuilt}


def stored_totals(conn: Connection) -> dict:
    rows = conn.execute(text("SELECT * FROM store_day_sales_totals")).mappings()
    return without_empty_days({
        (r["store_id"], r["business_date"], r["currency"]):
            {k: v for k, v in r.items() if k.endswith("_minor") or k == "adjustment_count"}
        for r in rows})


def without_empty_days(totals: dict) -> dict:
    """A day whose entries were all corrected away is all zeros live and absent in a rebuild: the same thing."""
    return {key: columns for key, columns in totals.items() if any(columns.values())}


def broken_corrections(conn: Connection) -> list[int]:
    """Corrections that do not mirror the entry they cancel. A correction may post on a later day than the
    original (its day may have closed), and then must be an adjustment pointing at the original."""
    return conn.execute(text("""
        SELECT c.ledger_entry_id FROM financial_ledger_entries c
        LEFT JOIN financial_ledger_entries o ON o.ledger_entry_id = c.corrects_entry_id
        LEFT JOIN financial_event_processing p ON p.event_id = c.source_event_id
        WHERE c.entry_type LIKE '%_CORRECTION'
          AND (o.ledger_entry_id IS NULL OR c.entry_type <> o.entry_type || '_CORRECTION'
               OR c.source_event_id <> o.source_event_id OR c.sale_event_id <> o.sale_event_id
               OR c.amount_minor <> -o.amount_minor OR c.currency <> o.currency
               OR c.economic_business_date <> o.economic_business_date
               OR c.posting_business_date < o.posting_business_date
               OR (c.posting_business_date <> o.posting_business_date
                   AND c.adjusts_ledger_entry_id IS DISTINCT FROM o.ledger_entry_id)
               OR c.correction_reason IS DISTINCT FROM p.error_code)
        ORDER BY 1
    """)).scalars().all()


def verify(engine: Engine) -> bool:
    """The event log must explain the ledger, the ledger the totals, and the totals every closed day."""
    with engine.connect() as conn:
        checks = {
            "ledger_by_economic_date": (rebuild_totals(conn), ledger_totals(conn, "economic")),
            "totals_by_posting_date": (ledger_totals(conn, "posting"), stored_totals(conn)),
        }
        changed_closes = changed_closed_days(conn)
        broken = broken_corrections(conn)
    differences = {
        name: {str(key): {"expected": expected.get(key), "found": found.get(key)}
               for key in expected.keys() | found.keys() if expected.get(key) != found.get(key)}
        for name, (expected, found) in checks.items()
    } | {"closed_days": changed_closes, "corrections_without_lineage": broken}
    matches = not any(differences.values())
    print(json.dumps({"days": len(checks["totals_by_posting_date"][0]), "matches": matches,
                      "differences": differences}))
    return matches


def main() -> None:
    if sys.argv[1:] == ["verify"]:
        sys.exit(0 if verify(db.engine) else 1)
    if sys.argv[1:] == ["rebuild"]:
        result = rebuild_daily_totals(db.engine)
        print(json.dumps(result))
        sys.exit(0 if result["identical"] else 1)
    log.info("sales ledger worker started")
    while True:
        try:
            result = process_next_job(db.engine)
        except SQLAlchemyError as exc:
            log.error("central database unavailable", extra={"error_category": type(exc).__name__})
            result = "failed"
        settled = settle_arrived_references(db.engine)
        if result in ("idle", "failed") and not settled:
            time.sleep(config.SALES_LEDGER_POLL_SECONDS)


if __name__ == "__main__":
    main()
