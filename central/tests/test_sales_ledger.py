"""Sales ledger against the real central database: ingestion creates jobs, the worker applies them."""
import itertools
import random
import threading
import uuid
from datetime import date, datetime, time, timedelta, timezone

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, ProgrammingError

from app import sales_ledger
from app.business_days import SettingsVersion, business_date
from app.db import engine
from app.sales_ledger import (
    claim_job, process_job, process_next_job, rebuild_totals, settle_arrived_references, stored_totals,
)
from terminal_simulator.event_generator import EventGenerator
from terminal_simulator.scenarios import dependents_first, shuffled_within, with_retries
from tests.conftest import count, empty_database

# Far in the future, so every business day is still open and these tests do not depend on when they run.
# Closing and lateness are tested in test_business_day_close.py.
NOON = datetime(2100, 12, 4, 6, 30, tzinfo=timezone.utc)  # 12:00 in Kolkata, business date 2100-12-04
TOKENS = {"STORE-001": "token-001", "STORE-002": "token-002"}


def event(event_type: str, payload: dict, store: str = "STORE-001", at: datetime = NOON) -> dict:
    return {"event_id": str(uuid.uuid4()), "store_id": store, "terminal_id": "POS-001", "terminal_sequence": 1,
            "event_type": event_type, "occurred_at": at.isoformat(), "schema_version": 1, "customer_id": None,
            "payload": payload}


def sale(amount: int = 1000, **kwargs) -> dict:
    return event("sale", {"total_minor": amount, "currency": "INR", "lines": []}, **kwargs)


def ret(of: dict | str, amount: int, **kwargs) -> dict:
    sale_id = of if isinstance(of, str) else of["event_id"]
    return event("return", {"sale_id": sale_id, "amount_minor": amount, "reason": "customer_return"}, **kwargs)


def void(of: dict, **kwargs) -> dict:
    return event("void", {"sale_id": of["event_id"], "reason": "cashier_cancel"}, **kwargs)


def upload(client, *events: dict, batch_id: str | None = None):
    store = events[0]["store_id"]
    response = client.post("/api/v1/events/batch", headers={"Authorization": f"Bearer {TOKENS[store]}"},
                           json={"batch_id": batch_id or str(uuid.uuid4()), "store_id": store, "events": list(events)})
    assert response.status_code == 201, response.text
    return response


def run_jobs() -> list[str]:
    """What the worker loop does until there is nothing left: jobs, then waiting references."""
    results = []
    while (result := process_next_job(engine)) != "idle":
        results.append(result)
    settle_arrived_references(engine)
    return results


def deliver(client, *events: dict) -> None:
    """Each event in its own batch, processed before the next arrives."""
    for e in events:
        upload(client, e)
        run_jobs()


def totals(store: str = "STORE-001", day: date = date(2100, 12, 4)) -> tuple:
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT gross_sales_minor, returns_minor, voids_minor, void_return_reversals_minor, net_sales_minor
            FROM store_day_sales_totals WHERE store_id = :store AND business_date = :day
        """), {"store": store, "day": day}).first()
    return tuple(row) if row else (0, 0, 0, 0, 0)


def status(e: dict) -> tuple:
    with engine.connect() as conn:
        row = conn.execute(text("SELECT status, error_code FROM financial_event_processing WHERE event_id = :id"),
                           {"id": e["event_id"]}).first()
    return tuple(row) if row else None


def case_status(e: dict) -> str:
    with engine.connect() as conn:
        return conn.execute(text("SELECT status FROM sale_cases WHERE sale_event_id = :id"),
                            {"id": e["event_id"]}).scalar_one()


def ledger() -> list[tuple]:
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text("""
            SELECT source_event_id::text, entry_type, amount_minor FROM financial_ledger_entries ORDER BY 1, 2
        """))]


def assert_rebuild_matches() -> None:
    """Every column of every store-day equals a rebuild from scratch, and every correction has its lineage."""
    with engine.connect() as conn:
        assert rebuild_totals(conn) == stored_totals(conn)
        broken = conn.execute(text("""
            SELECT c.ledger_entry_id FROM financial_ledger_entries c
            LEFT JOIN financial_ledger_entries o ON o.ledger_entry_id = c.corrects_entry_id
            LEFT JOIN financial_event_processing p ON p.event_id = c.source_event_id
            WHERE c.entry_type LIKE '%_CORRECTION'
              AND (o.ledger_entry_id IS NULL OR c.entry_type <> o.entry_type || '_CORRECTION'
                   OR c.source_event_id <> o.source_event_id OR c.sale_event_id <> o.sale_event_id
                   OR c.amount_minor <> -o.amount_minor OR c.currency <> o.currency
                   OR c.economic_business_date <> o.economic_business_date
                   OR c.posting_business_date <> o.posting_business_date
                   OR c.correction_reason IS DISTINCT FROM p.error_code)
        """)).all()
    assert broken == []


# Jobs

def test_only_batches_with_new_financial_events_create_a_job(client):
    s = sale()
    batch = {"batch_id": str(uuid.uuid4())}
    upload(client, s, **batch)
    upload(client, s, **batch)                              # identical retry: original receipt, no new job
    upload(client, s)                                       # new batch, only a duplicate
    upload(client, event("loyalty_earn", {"account_id": "c", "points": 5}))  # not financial

    assert count("SELECT count(*) FROM processing_jobs") == 1


# Duplicates

def test_sale_delivered_three_times_is_counted_once(client):
    s = sale(1000)
    deliver(client, s, s, s)

    assert totals() == (1000, 0, 0, 0, 1000)
    assert status(s) == ("APPLIED", None)


def test_duplicate_return_and_duplicate_void_apply_once(client):
    s = sale(1000)
    r, v = ret(s, 300), void(s)
    deliver(client, s, r, r, v, v)

    assert totals() == (1000, 300, 1000, 300, 0)
    assert len(ledger()) == 4


def test_second_distinct_void_is_a_duplicate_command(client):
    s = sale(1000)
    first, second = void(s), void(s, at=NOON + timedelta(minutes=5))
    deliver(client, s, first, second)

    assert totals() == (1000, 0, 1000, 0, 0)
    assert status(first) == ("APPLIED", None)
    assert status(second) == ("REJECTED", "DUPLICATE_VOID")


def test_earlier_void_arriving_later_takes_over_without_changing_totals(client):
    s = sale(1000)
    earlier, later = void(s), void(s, at=NOON + timedelta(minutes=5))
    deliver(client, s, later, earlier)

    assert totals() == (1000, 0, 1000, 0, 0)
    assert (status(earlier), status(later)) == (("APPLIED", None), ("REJECTED", "DUPLICATE_VOID"))
    types = sorted(t for source, t, _ in ledger() if source == later["event_id"])
    assert types == ["VOID", "VOID_CORRECTION"]  # the original stays; a correction cancels it
    assert_rebuild_matches()


# Arrival order

def test_return_before_sale_waits_then_applies(client):
    s = sale(1000)
    r = ret(s, 300)

    deliver(client, r)
    assert status(r) == ("PENDING_REFERENCE", None)
    assert totals() == (0, 0, 0, 0, 0)

    deliver(client, s)
    assert status(r) == ("APPLIED", None)
    assert totals() == (1000, 300, 0, 0, 700)


def test_void_before_sale_waits_then_cancels_it(client):
    s = sale(1000)
    v = void(s)

    deliver(client, v)
    assert status(v) == ("PENDING_REFERENCE", None)

    deliver(client, s)
    assert totals() == (1000, 0, 1000, 0, 0)


@pytest.mark.parametrize("order", list(itertools.permutations(["sale", "return", "void"])))
def test_sale_return_and_void_give_the_same_result_in_any_order(client, order):
    s = sale(1000)
    events = {"sale": s, "return": ret(s, 300), "void": void(s)}
    deliver(client, *(events[name] for name in order))

    assert totals() == (1000, 300, 1000, 300, 0)
    assert sorted((t, a) for _, t, a in ledger()) == [
        ("RETURN", -300), ("SALE", 1000), ("VOID", -1000), ("VOID_RETURN_REVERSAL", 300)]
    void_reversal = next(r for r in ledger() if r[1] == "VOID_RETURN_REVERSAL")
    assert void_reversal[0] == events["return"]["event_id"]
    assert {name: status(e) for name, e in events.items()} == {name: ("APPLIED", None) for name in events}
    assert case_status(s) == "VOIDED"


def test_sale_then_return_without_void(client):
    s = sale(1000)
    deliver(client, s, ret(s, 300))

    assert totals() == (1000, 300, 0, 0, 700)


# Returns

def test_multiple_partial_returns_up_to_the_sale_amount(client):
    s = sale(1000)
    returns = [ret(s, 300), ret(s, 200), ret(s, 500)]
    deliver(client, s, *returns)

    assert totals() == (1000, 1000, 0, 0, 0)
    assert all(status(r) == ("APPLIED", None) for r in returns)


@pytest.mark.parametrize("sale_first", [True, False])
def test_returns_exceeding_the_sale_are_all_blocked(client, sale_first):
    s = sale(1000)
    first, second = ret(s, 600), ret(s, 500)
    deliver(client, *([s, first, second] if sale_first else [first, second, s]))

    assert totals() == (1000, 0, 0, 0, 1000)
    assert status(first) == status(second) == ("BLOCKED", "RETURNS_EXCEED_SALE")
    assert_rebuild_matches()


def test_returns_exceeding_a_voided_sale_are_blocked_and_the_void_stands(client):
    s = sale(1000)
    deliver(client, s, ret(s, 600), void(s), ret(s, 500))

    assert totals() == (1000, 0, 1000, 0, 0)
    assert_rebuild_matches()


# Invalid references and values

def test_return_naming_a_non_sale_event_is_rejected(client):
    loyalty = event("loyalty_earn", {"account_id": "c", "points": 5})
    deliver(client, loyalty, sale())
    r = ret(loyalty, 100)
    deliver(client, r)

    assert status(r) == ("REJECTED", "NOT_A_SALE")


def test_return_naming_an_event_that_later_arrives_as_a_return_is_rejected(client):
    s = sale(1000)
    other = ret(s, 100)
    r = ret(other, 50)

    deliver(client, r)
    assert status(r) == ("PENDING_REFERENCE", None)
    deliver(client, s, other)

    assert status(r) == ("REJECTED", "NOT_A_SALE")
    assert totals() == (1000, 100, 0, 0, 900)


def test_cross_store_reference_is_rejected_and_cannot_claim_the_sale(client):
    s = sale(1000, store="STORE-001")
    foreign = ret(s, 300, store="STORE-002")

    deliver(client, foreign)  # arrives first, while the sale is unknown
    deliver(client, s)

    assert status(foreign) == ("REJECTED", "CROSS_STORE_REFERENCE")
    assert totals("STORE-001") == (1000, 0, 0, 0, 1000)
    assert totals("STORE-002") == (0, 0, 0, 0, 0)
    with engine.connect() as conn:
        assert conn.execute(text("SELECT store_id FROM sale_cases WHERE sale_event_id = :id"),
                            {"id": s["event_id"]}).scalar_one() == "STORE-001"


def test_currency_mismatch_is_rejected(client):
    s = sale(1000)
    usd_return = ret(s, 100)
    usd_return["payload"]["currency"] = "USD"
    usd_sale = event("sale", {"total_minor": 500, "currency": "USD", "lines": []})
    its_return = ret(usd_sale, 100)
    deliver(client, s, usd_return, usd_sale, its_return)

    assert status(usd_return) == ("REJECTED", "CURRENCY_MISMATCH")
    assert status(usd_sale) == ("REJECTED", "CURRENCY_MISMATCH")
    assert status(its_return) == ("REJECTED", "SALE_REJECTED")
    assert totals() == (1000, 0, 0, 0, 1000)


@pytest.mark.parametrize("payload", [{"amount_minor": 0}, {"amount_minor": True}, {"amount_minor": "100"},
                                     {"sale_id": "not-a-uuid", "amount_minor": 100}])
def test_malformed_return_is_rejected(client, payload):
    r = ret(sale(), 100)
    r["payload"].update(payload)
    deliver(client, r)

    assert status(r)[0] == "REJECTED"
    assert count("SELECT count(*) FROM processing_jobs WHERE status = 'PROCESSED_WITH_ERRORS'") == 1


# Batches, concurrency and crashes

def test_several_batches_referencing_one_sale(client):
    s = sale(1000)
    upload(client, ret(s, 100), ret(s, 200))
    upload(client, s, ret(s, 300))
    upload(client, void(s))
    run_jobs()

    assert totals() == (1000, 600, 1000, 600, 0)


def test_workers_running_concurrently_apply_related_events_exactly_once(client):
    sales = [sale(1000) for _ in range(20)]
    related = [e for s in sales for e in (ret(s, 100), ret(s, 200), void(s))]
    events = sales + related
    random.Random(1).shuffle(events)
    for start in range(0, len(events), 4):  # 20 batches, each touching several sales
        upload(client, *events[start:start + 4])

    results = []
    workers = [threading.Thread(target=lambda: results.extend(run_jobs())) for _ in range(4)]
    for w in workers:
        w.start()
    for w in workers:
        w.join()

    assert "failed" not in results and len(results) == 20
    assert totals() == (20_000, 6_000, 20_000, 6_000, 0)
    assert_rebuild_matches()


class Crash(BaseException):
    """The process dying: not an Exception, so nothing in the worker catches it."""


def test_crash_before_commit_applies_nothing_and_the_job_is_retried(client, monkeypatch):
    s = sale(1000)
    upload(client, s, ret(s, 300))

    def crash(conn, entries):
        raise Crash()
    monkeypatch.setattr(sales_ledger, "add_to_daily_totals", crash)  # after the ledger inserts
    with pytest.raises(Crash):
        process_next_job(engine)
    assert ledger() == [] and status(s) is None
    assert count("SELECT count(*) FROM processing_jobs WHERE status = 'PENDING'") == 1

    monkeypatch.undo()
    assert run_jobs() == ["PROCESSED"]
    assert totals() == (1000, 300, 0, 0, 700)


def test_crash_after_commit_never_applies_twice(client):
    s = sale(1000)
    upload(client, s, ret(s, 300))
    run_jobs()

    with engine.begin() as conn:  # the same job handled again, as if its completion had been lost
        job = conn.execute(text("SELECT job_id, store_id, batch_id FROM processing_jobs")).one()
        process_job(conn, job)

    assert totals() == (1000, 300, 0, 0, 700)
    assert len(ledger()) == 2


def test_database_failure_during_processing_rolls_back_and_retries(client, monkeypatch):
    s = sale(1000)
    upload(client, s, ret(s, 300))
    real = sales_ledger.add_to_daily_totals

    def lose_connection(conn, entries):
        conn.execute(text("SELECT pg_terminate_backend(pg_backend_pid())"))  # the server drops this session
    monkeypatch.setattr(sales_ledger, "add_to_daily_totals", lose_connection)

    assert process_next_job(engine) == "failed"
    assert ledger() == [] and totals() == (0, 0, 0, 0, 0)
    with engine.connect() as conn:
        job = conn.execute(text("SELECT status, error_count, last_error FROM processing_jobs")).one()
    assert (job.status, job.error_count) == ("PENDING", 1) and job.last_error.startswith("OperationalError")

    monkeypatch.setattr(sales_ledger, "add_to_daily_totals", real)
    with engine.begin() as conn:
        conn.execute(text("UPDATE processing_jobs SET next_attempt_at = now()"))
    assert run_jobs() == ["PROCESSED"]
    assert totals() == (1000, 300, 0, 0, 700)


def test_a_job_is_never_created_or_claimed_twice(client):
    upload(client, sale(1000))
    with engine.connect() as conn:
        job = conn.execute(text("SELECT store_id, batch_id, processor_name FROM processing_jobs")).one()

    with pytest.raises(IntegrityError), engine.begin() as conn:
        conn.execute(text("INSERT INTO processing_jobs (store_id, batch_id, processor_name) VALUES (:s, :b, :p)"),
                     {"s": job.store_id, "b": job.batch_id, "p": job.processor_name})

    with engine.begin() as first, engine.begin() as second:
        assert claim_job(first) is not None
        assert claim_job(second) is None  # locked by the first worker: skipped, not waited for


def test_totals_never_show_part_of_a_batch(client, monkeypatch):
    s = sale(1000)
    upload(client, s, ret(s, 300), void(s))
    inside, release = threading.Event(), threading.Event()
    real = sales_ledger.add_to_daily_totals

    def pause_before_commit(conn, entries):
        real(conn, entries)
        inside.set()
        release.wait(10)
    monkeypatch.setattr(sales_ledger, "add_to_daily_totals", pause_before_commit)
    worker = threading.Thread(target=process_next_job, args=(engine,))
    worker.start()
    url = "/api/v1/stores/STORE-001/daily-totals?from=2100-12-04&to=2100-12-04"
    auth = {"Authorization": "Bearer token-001"}

    assert inside.wait(10)
    during = client.get(url, headers=auth).json()
    release.set()
    worker.join()
    after = client.get(url, headers=auth).json()

    assert during["days"] == [] and during["freshness"]["pending_jobs"] == 1
    assert [(d["gross_sales_minor"], d["net_sales_minor"]) for d in after["days"]] == [(1000, 0)]


def test_technical_failure_is_retried_later_and_visible(client, monkeypatch):
    upload(client, sale(1000))
    def broken(conn, entries):
        raise RuntimeError("disk full")
    monkeypatch.setattr(sales_ledger, "add_to_daily_totals", broken)

    assert process_next_job(engine) == "failed"
    job = client.get("/api/v1/stores/STORE-001/daily-totals?from=2100-12-01&to=2100-12-31",
                     headers={"Authorization": "Bearer token-001"}).json()["freshness"]
    assert (job["pending_jobs"], job["failing_jobs"]) == (1, 1)
    assert process_next_job(engine) == "idle"  # backing off

    monkeypatch.undo()
    with engine.begin() as conn:
        conn.execute(text("UPDATE processing_jobs SET next_attempt_at = now()"))
    assert run_jobs() == ["PROCESSED"]


def test_ledger_entries_cannot_be_changed(client):
    deliver(client, sale(1000))

    with pytest.raises(ProgrammingError, match="append-only"), engine.begin() as conn:
        conn.execute(text("UPDATE financial_ledger_entries SET amount_minor = 1"))


# Business date

@pytest.mark.parametrize("utc, expected", [
    ("2100-12-04T20:29:59Z", date(2100, 12, 4)),  # 01:59:59 on the 5th in Kolkata: still the 4th
    ("2100-12-04T20:30:00Z", date(2100, 12, 5)),  # 02:00 on the 5th
    ("2100-12-04T18:30:00Z", date(2100, 12, 4)),  # midnight
])
def test_business_day_starts_at_two_local_time(utc, expected):
    kolkata = SettingsVersion(1, "Asia/Kolkata", "INR", time(2), date.min)
    assert business_date(datetime.fromisoformat(utc), [kolkata]) == expected


def test_return_and_its_void_reversal_use_the_return_date(client):
    s = sale(1000)
    r = ret(s, 300, at=NOON + timedelta(days=1))
    deliver(client, s, r, void(s, at=NOON + timedelta(days=2)))

    assert totals(day=date(2100, 12, 4)) == (1000, 0, 0, 0, 1000)
    assert totals(day=date(2100, 12, 5)) == (0, 300, 0, 300, 0)
    assert totals(day=date(2100, 12, 6)) == (0, 0, 1000, 0, -1000)


# Daily totals API

def test_daily_totals_are_scoped_to_the_token_store(client):
    deliver(client, sale(1000))
    url = "/api/v1/stores/STORE-001/daily-totals?from=2100-12-04&to=2100-12-04"

    body = client.get(url, headers={"Authorization": "Bearer token-001"}).json()
    assert [(d["business_date"], d["net_sales_minor"]) for d in body["days"]] == [("2100-12-04", 1000)]
    assert body["freshness"]["pending_jobs"] == 0

    assert client.get(url, headers={"Authorization": "Bearer token-002"}).status_code == 403
    assert client.get(url.replace("from=2100-12-04", "from=2100-12-05"),
                      headers={"Authorization": "Bearer token-001"}).status_code == 422


def test_metrics_report_jobs_events_and_entries(client):
    s = sale(1000)
    deliver(client, s, ret(s, 700), ret(s, 600))
    upload(client, sale(1000))

    metrics = client.get("/metrics").json()["sales_ledger"]

    assert (metrics["pending_jobs"], metrics["processed_jobs"], metrics["processed_with_errors_jobs"]) == (1, 3, 1)
    assert metrics["events_by_status"] == {"APPLIED": 1, "BLOCKED": 2}
    assert metrics["ledger_entries_by_type"] == {"SALE": 1, "RETURN": 1, "RETURN_CORRECTION": 1}
    assert metrics["oldest_pending_job_age_seconds"] >= 0 and metrics["mean_processing_ms"] is not None


def test_unprocessed_batches_show_as_lag(client):
    upload(client, sale(1000))

    body = client.get("/api/v1/stores/STORE-001/daily-totals?from=2100-12-04&to=2100-12-04",
                      headers={"Authorization": "Bearer token-001"}).json()

    assert body["days"] == []
    assert body["freshness"]["pending_jobs"] == 1 and body["freshness"]["oldest_pending_job_created_at"]


# Rebuild

def simulated_events(seed: int) -> list[dict]:
    start = datetime(2100, 12, 4, 18, tzinfo=timezone.utc)  # spans the 02:00 boundary in Kolkata
    events = []
    for terminal in ("POS-001", "POS-002", "POS-003"):
        events += EventGenerator("STORE-001", terminal, seed, start, timedelta(minutes=3)).generate(150)
    return events


def deliver_shuffled(client, events: list[dict], seed: int) -> None:
    rng = random.Random(seed)
    stream = shuffled_within(with_retries(dependents_first(events), rng, 0.1), rng, 8)
    position = 0
    while position < len(stream):
        size = rng.randint(1, 25)
        batch = list({e["event_id"]: e for e in stream[position:position + size]}.values())
        upload(client, *batch)
        position += size
        if rng.random() < 0.5:
            run_jobs()
    run_jobs()


def test_rebuild_from_the_event_log_matches_live_totals_in_any_arrival_order(client):
    events = simulated_events(seed=7)
    deliver_shuffled(client, events, seed=1)
    with engine.connect() as conn:
        first = stored_totals(conn)
        assert rebuild_totals(conn) == first
    assert len(first) >= 2

    empty_database()  # start again and deliver the same events another way
    deliver_shuffled(client, list(reversed(events)), seed=2)
    with engine.connect() as conn:
        assert stored_totals(conn) == first


# References that arrive later as something other than a sale

def test_return_waiting_for_an_event_that_arrives_without_any_financial_event_is_rejected(client):
    loyalty = event("loyalty_earn", {"account_id": "c", "points": 5})
    r = ret(loyalty, 100)
    deliver(client, r)
    assert status(r) == ("PENDING_REFERENCE", None)

    upload(client, loyalty)  # a batch with no sale, return or void: no job is created for it
    assert count("SELECT count(*) FROM processing_jobs") == 1
    run_jobs()

    assert status(r) == ("REJECTED", "NOT_A_SALE")
    assert case_status(loyalty) == "NOT_A_SALE"
    assert settle_arrived_references(engine) == 0  # settled once; a second pass finds nothing


def test_non_sale_event_committed_while_the_parking_job_runs_is_still_settled(client, monkeypatch):
    """The race: the job looks for the referenced event before its batch commits, and parks the return."""
    loyalty = event("loyalty_earn", {"account_id": "c", "points": 5})
    r = ret(loyalty, 100)
    upload(client, r)
    inside, release = threading.Event(), threading.Event()
    real = sales_ledger.add_to_daily_totals

    def pause_before_commit(conn, entries):
        real(conn, entries)
        inside.set()
        release.wait(10)
    monkeypatch.setattr(sales_ledger, "add_to_daily_totals", pause_before_commit)
    worker = threading.Thread(target=process_next_job, args=(engine,))
    worker.start()
    assert inside.wait(10)
    upload(client, loyalty)  # commits while the job that parks the return is still open
    release.set()
    worker.join()
    monkeypatch.undo()
    assert status(r) == ("PENDING_REFERENCE", None)

    run_jobs()
    assert status(r) == ("REJECTED", "NOT_A_SALE")


def test_concurrent_settling_passes_resolve_each_case_once(client):
    loyalties = [event("loyalty_earn", {"account_id": "c", "points": n}) for n in range(30)]
    returns = [ret(lo, 100) for lo in loyalties]
    upload(client, *returns)
    run_jobs()
    upload(client, *loyalties)

    settled = []
    passes = [threading.Thread(target=lambda: settled.append(settle_arrived_references(engine, limit=7)))
              for _ in range(8)]
    for t in passes:
        t.start()
    for t in passes:
        t.join()
    while settle_arrived_references(engine):
        pass

    assert all(status(r) == ("REJECTED", "NOT_A_SALE") for r in returns)
    assert sum(settled) <= 30 and count("SELECT count(*) FROM sale_cases WHERE status = 'NOT_A_SALE'") == 30


# Returns against voided sales. Policy: a void cancels the sale, and every valid return against it is
# applied and then neutralised (RETURN -R and VOID_RETURN_REVERSAL +R, both on the return's date), whether
# the return happened before or after the void and whatever order they arrive in.

DAY = timedelta(days=1)
ARRIVAL_PLANS = [[[e] for e in order] for order in itertools.permutations(["sale", "return", "void"])] + [
    [["sale", "return", "void"]],
    [["sale", "void"], ["return"]],
    [["return"], ["sale", "void"]],
    [["return", "void"], ["sale"]],
    [["void"], ["return", "sale"]],
]


def snapshot() -> tuple:
    with engine.connect() as conn:
        entries = conn.execute(text("""
            SELECT source_event_id::text, entry_type, amount_minor, currency, economic_business_date,
                   posting_business_date, caused_by_event_id::text, correction_reason
            FROM financial_ledger_entries ORDER BY 1, 2
        """)).all()
        outcomes = conn.execute(text("""
            SELECT event_id::text, status, error_code FROM financial_event_processing ORDER BY 1
        """)).all()
        cases = conn.execute(text("SELECT sale_event_id::text, status FROM sale_cases ORDER BY 1")).all()
        days = conn.execute(text("""
            SELECT business_date, gross_sales_minor, returns_minor, voids_minor, void_return_reversals_minor,
                   net_sales_minor FROM store_day_sales_totals ORDER BY 1
        """)).all()
    return [tuple(r) for r in entries], [tuple(r) for r in outcomes], [tuple(r) for r in cases], [tuple(r) for r in days]


@pytest.mark.parametrize("return_day", [1, 3], ids=["return_before_void", "return_after_void"])
def test_return_on_a_voided_sale_has_the_same_effect_in_any_arrival_and_batch_order(client, return_day):
    s = sale(1000)
    events = {"sale": s, "return": ret(s, 300, at=NOON + return_day * DAY), "void": void(s, at=NOON + 2 * DAY)}

    snapshots = []
    for plan in ARRIVAL_PLANS:
        empty_database()
        for batch in plan:
            upload(client, *(events[name] for name in batch))
            run_jobs()
        snapshots.append(snapshot())
        assert_rebuild_matches()

    entries, outcomes, cases, days = snapshots[0]
    assert all(other == snapshots[0] for other in snapshots[1:])
    return_date, void_date = date(2100, 12, 4 + return_day), date(2100, 12, 6)
    assert sorted((t, a, d, c) for _, t, a, _, d, _, c, _ in entries) == sorted([
        ("SALE", 1000, date(2100, 12, 4), None),
        ("RETURN", -300, return_date, None),
        ("VOID_RETURN_REVERSAL", 300, return_date, events["void"]["event_id"]),
        ("VOID", -1000, void_date, None),
    ])
    assert {status for _, status, _ in outcomes} == {"APPLIED"} and cases == [(s["event_id"], "VOIDED")]
    assert sorted(days) == sorted([(date(2100, 12, 4), 1000, 0, 0, 0, 1000),
                                   (return_date, 0, 300, 0, 300, 0),
                                   (void_date, 0, 0, 1000, 0, -1000)])


# Corrections

def test_corrections_name_the_entry_they_cancel_and_why(client):
    s = sale(1000)
    first_return, earlier_void = ret(s, 600), void(s)
    later_void = void(s, at=NOON + timedelta(minutes=5))
    # first_return is applied and neutralised by later_void, then the second return blocks it, then an
    # earlier void takes over from later_void.
    deliver(client, s, first_return, later_void, ret(s, 500), earlier_void)

    with engine.connect() as conn:
        corrections = conn.execute(text("""
            SELECT c.entry_type, c.correction_reason, c.caused_by_event_id::text, o.entry_type AS corrects
            FROM financial_ledger_entries c JOIN financial_ledger_entries o ON o.ledger_entry_id = c.corrects_entry_id
            ORDER BY 1
        """)).all()
    assert [tuple(c) for c in corrections] == [
        ("RETURN_CORRECTION", "RETURNS_EXCEED_SALE", None, "RETURN"),
        ("VOID_CORRECTION", "DUPLICATE_VOID", earlier_void["event_id"], "VOID"),
        ("VOID_RETURN_REVERSAL_CORRECTION", "RETURNS_EXCEED_SALE", None, "VOID_RETURN_REVERSAL"),
    ]
    assert totals() == (1000, 0, 1000, 0, 0)  # every column, not only net
    assert_rebuild_matches()


def test_a_correction_without_lineage_is_refused(client):
    deliver(client, sale(1000))

    with pytest.raises(IntegrityError), engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO financial_ledger_entries (source_event_id, sale_event_id, store_id, entry_type, amount_minor,
                currency, occurred_at, economic_business_date, posting_business_date)
            SELECT source_event_id, sale_event_id, store_id, 'RETURN_CORRECTION', 1, currency, occurred_at,
                   economic_business_date, posting_business_date FROM financial_ledger_entries
        """))
