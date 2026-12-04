"""Business-day closing against the real central database, with the database clock under test control."""
import threading
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import text
from sqlalchemy.exc import ProgrammingError

from app import business_days, day_close
from app.db import engine
from app.day_close import close_day, close_due_days
from app.sales_ledger import process_next_job, verify
from tests.conftest import count, empty_database
from tests.test_sales_ledger import Crash, ledger, ret, run_jobs, sale, status, upload, void

KOLKATA = ZoneInfo("Asia/Kolkata")
MONDAY, TUESDAY, WEDNESDAY, THURSDAY = (date(2026, 11, 30) + timedelta(days=n) for n in range(4))
AUTH = {"Authorization": "Bearer token-001"}


def local(day: date, hour: int, minute: int = 0) -> datetime:
    return datetime.combine(day, time(hour, minute), KOLKATA)


class Clock:
    now = local(MONDAY, 12)

    def set(self, day: date, hour: int, minute: int = 0) -> None:
        self.now = local(day, hour, minute)


@pytest.fixture
def clock(client, monkeypatch):
    """Stands in for PostgreSQL's clock_timestamp() in ingestion and in the close worker."""
    clock = Clock()
    monkeypatch.setattr(business_days, "database_now", lambda conn: clock.now)
    return clock


def day_row(day: date = MONDAY) -> dict:
    with engine.connect() as conn:
        return dict(conn.execute(text(
            "SELECT * FROM store_business_days WHERE store_id = 'STORE-001' AND business_date = :day"
        ), {"day": day}).mappings().one())


def totals(day: date) -> tuple:
    """(gross, returns, voids, reversals, net, adjustment count, adjustment net)"""
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT gross_sales_minor, returns_minor, voids_minor, void_return_reversals_minor, net_sales_minor,
                   adjustment_count, adjustment_net_minor
            FROM store_day_sales_totals WHERE store_id = 'STORE-001' AND business_date = :day
        """), {"day": day}).first()
    return tuple(row) if row else (0,) * 7


def entries(source: dict) -> list[tuple]:
    """(type, amount, economic date, posting date, adjustment for, type of the entry adjusted, decided by)"""
    with engine.connect() as conn:
        return [tuple(r) for r in conn.execute(text("""
            SELECT l.entry_type, l.amount_minor, l.economic_business_date, l.posting_business_date,
                   l.adjustment_for_business_date, o.entry_type, l.decision_event_id::text
            FROM financial_ledger_entries l
            LEFT JOIN financial_ledger_entries o ON o.ledger_entry_id = l.adjusts_ledger_entry_id
            WHERE l.source_event_id = :id ORDER BY l.ledger_entry_id
        """), {"id": source["event_id"]})]


def close() -> dict:
    return {day: result for (_, day), result in close_due_days(engine).items()}


def closed_monday(client, clock, *events: dict) -> dict:
    """Delivers the events on Monday, processes them and closes Monday at Tuesday 02:00."""
    for e in events:
        upload(client, e)
    run_jobs()
    clock.set(TUESDAY, 2)
    assert close()[MONDAY] == "CLOSED"
    return day_row()


@pytest.fixture(autouse=True)
def books_balance(client):
    yield
    assert verify(engine)  # event log = ledger = totals = frozen closes, after every scenario


def assert_frozen(before: dict) -> None:
    after = day_row(before["business_date"])
    assert after == before


# The P2 scenario

def test_monday_sale_arriving_tuesday_morning_is_a_tuesday_adjustment(client, clock):
    monday = closed_monday(client, clock, sale(1000, at=local(MONDAY, 10)))
    late = sale(450, at=local(MONDAY, 21))

    clock.set(TUESDAY, 9)
    upload(client, late)
    run_jobs()

    assert totals(MONDAY) == (1000, 0, 0, 0, 1000, 0, 0)
    assert totals(TUESDAY) == (450, 0, 0, 0, 450, 1, 450)
    assert entries(late) == [("SALE", 450, MONDAY, TUESDAY, MONDAY, None, late["event_id"])]
    assert_frozen(monday)
    assert (monday["net_sales_minor"], len(monday["close_hash"])) == (1000, 64)


# Cutoff and worker delay

def test_sale_accepted_before_the_cutoff_stays_on_its_day_however_late_the_worker_is(client, clock):
    clock.set(MONDAY, 23)
    s = sale(450, at=local(MONDAY, 22))
    upload(client, s)

    clock.set(TUESDAY, 6)
    assert close()[MONDAY] == "CLOSING"  # waits for the job, however long past the cutoff
    assert day_row()["status"] == "CLOSING" and day_row()["close_hash"] is None

    run_jobs()
    assert close()[MONDAY] == "CLOSED"
    assert totals(MONDAY) == (450, 0, 0, 0, 450, 0, 0)
    assert day_row()["net_sales_minor"] == 450


@pytest.mark.parametrize("seconds, posting", [(-1, MONDAY), (0, TUESDAY)])
def test_the_cutoff_instant_itself_is_late_even_if_no_scheduler_has_run(client, clock, seconds, posting):
    clock.now = local(TUESDAY, 2) + timedelta(seconds=seconds)
    s = sale(450, at=local(MONDAY, 21))
    upload(client, s)
    run_jobs()

    assert entries(s)[0][3] == posting


def test_close_waits_for_a_batch_that_was_accepted_just_before_the_cutoff(client, clock, monkeypatch):
    clock.set(MONDAY, 12)
    upload(client, sale(1000, at=local(MONDAY, 11)))
    run_jobs()
    clock.now = local(TUESDAY, 2) - timedelta(seconds=1)
    inside, release = threading.Event(), threading.Event()
    real = business_days.record_context

    def pause_before_commit(*args):
        real(*args)
        inside.set()
        release.wait(10)
    monkeypatch.setattr(business_days, "record_context", pause_before_commit)
    ingestion = threading.Thread(target=upload, args=(client, sale(450, at=local(MONDAY, 21))))
    ingestion.start()
    assert inside.wait(10)

    clock.set(TUESDAY, 2, 1)
    result = {}
    closer = threading.Thread(target=lambda: result.update(close()))
    closer.start()
    closer.join(1)
    assert closer.is_alive() and day_row()["status"] == "OPEN"  # blocked on the day's row lock

    release.set()
    ingestion.join()
    closer.join(10)
    assert result[MONDAY] == "CLOSING"  # it now sees the batch's pending job
    run_jobs()
    assert close()[MONDAY] == "CLOSED" and day_row()["net_sales_minor"] == 1450


# Late events

def test_late_return_adjusts_the_closed_sale(client, clock):
    s = sale(1000, at=local(MONDAY, 10))
    monday = closed_monday(client, clock, s)
    r = ret(s, 300, at=local(MONDAY, 11))
    clock.set(TUESDAY, 9)
    upload(client, r)
    run_jobs()

    assert entries(r) == [("RETURN", -300, MONDAY, TUESDAY, MONDAY, "SALE", r["event_id"])]
    assert totals(TUESDAY) == (0, 300, 0, 0, -300, 1, -300)
    assert_frozen(monday)


def test_late_void_adjusts_the_closed_sale_and_its_return(client, clock):
    s = sale(1000, at=local(MONDAY, 10))
    r = ret(s, 300, at=local(MONDAY, 11))
    monday = closed_monday(client, clock, s, r)
    v = void(s, at=local(MONDAY, 12))
    clock.set(TUESDAY, 9)
    upload(client, v)
    run_jobs()

    assert entries(v) == [("VOID", -1000, MONDAY, TUESDAY, MONDAY, "SALE", v["event_id"])]
    assert entries(r)[1] == ("VOID_RETURN_REVERSAL", 300, MONDAY, TUESDAY, MONDAY, "RETURN", v["event_id"])
    assert totals(TUESDAY) == (0, 0, 1000, 300, -700, 2, -700)
    assert_frozen(monday)


def test_event_more_than_a_day_late_goes_to_the_day_open_when_it_arrived(client, clock):
    monday = closed_monday(client, clock, sale(1000, at=local(MONDAY, 10)))
    late = sale(450, at=local(MONDAY, 21))
    clock.set(THURSDAY, 9)
    upload(client, late)
    run_jobs()

    assert entries(late)[0][2:5] == (MONDAY, THURSDAY, MONDAY)
    assert totals(TUESDAY) == totals(WEDNESDAY) == (0,) * 7
    assert_frozen(monday)


@pytest.mark.parametrize("make_action", [lambda s: ret(s, 300, at=local(MONDAY, 11)),
                                         lambda s: void(s, at=local(MONDAY, 11))], ids=["return", "void"])
def test_action_orphaned_before_the_close_posts_with_its_sale_on_the_next_open_day(client, clock, make_action):
    s = sale(1000, at=local(MONDAY, 10))
    action = make_action(s)
    monday = closed_monday(client, clock, action)  # does not wait for the missing sale
    assert status(action) == ("PENDING_REFERENCE", None)
    assert count("SELECT count(*) FROM financial_event_context WHERE reference_pending_at_close") == 1

    clock.set(TUESDAY, 9)
    upload(client, s)
    run_jobs()

    assert entries(s)[0][2:5] == (MONDAY, TUESDAY, MONDAY)
    posted = entries(action)[0]
    assert posted[2:5] == (MONDAY, TUESDAY, MONDAY) and posted[6] == s["event_id"]  # the sale made it resolvable
    assert_frozen(monday)
    assert monday["net_sales_minor"] == 0


def test_correction_after_the_close_is_posted_on_the_open_day(client, clock):
    s = sale(1000, at=local(MONDAY, 10))
    first = ret(s, 600, at=local(MONDAY, 11))
    monday = closed_monday(client, clock, s, first)
    second = ret(s, 500, at=local(MONDAY, 12))
    clock.set(TUESDAY, 9)
    upload(client, second)
    run_jobs()

    assert entries(first) == [
        ("RETURN", -600, MONDAY, MONDAY, None, None, first["event_id"]),
        ("RETURN_CORRECTION", 600, MONDAY, TUESDAY, MONDAY, "RETURN", second["event_id"]),
    ]
    assert totals(TUESDAY) == (0, -600, 0, 0, 600, 1, 600)
    assert_frozen(monday)


def test_earlier_void_arriving_after_the_close_supersedes_the_posted_one(client, clock):
    s = sale(1000, at=local(MONDAY, 10))
    later = void(s, at=local(MONDAY, 12))
    monday = closed_monday(client, clock, s, later)
    earlier = void(s, at=local(MONDAY, 11))
    clock.set(TUESDAY, 9)
    upload(client, earlier)
    run_jobs()

    assert entries(earlier) == [("VOID", -1000, MONDAY, TUESDAY, MONDAY, "SALE", earlier["event_id"])]
    assert entries(later)[1] == ("VOID_CORRECTION", 1000, MONDAY, TUESDAY, MONDAY, "VOID", earlier["event_id"])
    assert totals(TUESDAY) == (0, 0, 0, 0, 0, 2, 0)
    assert_frozen(monday)


@pytest.mark.parametrize("held_back", [None, 0, 1], ids=["in_order", "sale_job_last", "first_return_job_last"])
def test_posting_days_do_not_depend_on_the_order_workers_take_jobs(client, clock, held_back):
    """Return A is accepted on Monday and return B, which pushes the total over the sale, on Tuesday.
    Nothing is processed until Tuesday morning."""
    s = sale(1000, at=local(MONDAY, 10))
    a, b = ret(s, 600, at=local(MONDAY, 11)), ret(s, 600, at=local(MONDAY, 12))
    upload(client, s)
    upload(client, a)
    clock.set(TUESDAY, 9)
    upload(client, b)
    if held_back is not None:
        with engine.begin() as conn:
            conn.execute(text("""
                UPDATE processing_jobs SET next_attempt_at = now() + interval '1 hour'
                WHERE job_id = (SELECT job_id FROM processing_jobs ORDER BY job_id OFFSET :n LIMIT 1)
            """), {"n": held_back})
        run_jobs()
        with engine.begin() as conn:
            conn.execute(text("UPDATE processing_jobs SET next_attempt_at = now()"))
    run_jobs()

    assert close()[MONDAY] == "CLOSED"
    assert totals(MONDAY) == (1000, 600, 0, 0, 400, 0, 0)
    assert totals(TUESDAY) == (0, -600, 0, 0, 600, 1, 600)


# Close worker failures and concurrency

def accepted_monday_sale(client) -> None:
    upload(client, sale(450, at=local(MONDAY, 11)))
    run_jobs()


def crash(*args):
    raise Crash()


def crash_after(real):
    def run(*args):
        real(*args)
        raise Crash()  # inside the transaction, so nothing of it commits
    return run


@pytest.mark.parametrize("name, wrap, left_as", [
    ("begin_closing", crash_after, "OPEN"),       # before CLOSING commits
    ("finalize", lambda real: crash, "CLOSING"),  # right after CLOSING commits
    ("pending_eligible_jobs", lambda real: crash, "CLOSING"),  # while draining
    ("finalize", crash_after, "CLOSING"),         # before the snapshot commits
])
def test_a_crashed_close_is_resumed(client, clock, monkeypatch, name, wrap, left_as):
    accepted_monday_sale(client)
    clock.set(TUESDAY, 2)
    real = getattr(day_close, name)
    monkeypatch.setattr(day_close, name, wrap(real))
    with pytest.raises(Crash):
        close()
    assert day_row()["status"] == left_as and day_row()["close_hash"] is None

    monkeypatch.setattr(day_close, name, real)  # the restarted worker
    assert close()[MONDAY] == "CLOSED" and day_row()["net_sales_minor"] == 450


def test_crash_after_the_close_commits_changes_nothing_on_restart(client, clock, monkeypatch):
    accepted_monday_sale(client)
    clock.set(TUESDAY, 2)
    real = day_close.log.info

    def die_on_closed(message, **kwargs):
        if message == "day closed":
            raise Crash()
        real(message, **kwargs)
    monkeypatch.setattr(day_close.log, "info", die_on_closed)
    with pytest.raises(Crash):
        close()
    before = day_row()
    assert before["status"] == "CLOSED"

    assert close_day(engine, "STORE-001", MONDAY) == "CLOSED"
    assert_frozen(before)


def test_concurrent_close_workers_close_a_day_once(client, clock):
    accepted_monday_sale(client)
    clock.set(TUESDAY, 2)
    results = []
    workers = [threading.Thread(target=lambda: results.append(close_day(engine, "STORE-001", MONDAY)))
               for _ in range(6)]
    for w in workers:
        w.start()
    for w in workers:
        w.join()

    assert results == ["CLOSED"] * 6
    assert (day_row()["close_attempts"], day_row()["close_failures"]) == (1, 0)


def test_two_ledger_workers_and_the_close_worker_racing(client, clock):
    sales = [sale(100, at=local(MONDAY, 11)) for _ in range(20)]
    for s in sales:
        upload(client, s, ret(s, 10, at=local(MONDAY, 12)))
    clock.set(TUESDAY, 2)

    def drain():
        while process_next_job(engine) != "idle":
            pass

    def close_until_closed():
        while close_day(engine, "STORE-001", MONDAY) != "CLOSED":
            pass
    threads = [threading.Thread(target=t) for t in (drain, drain, close_until_closed)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)

    assert (day_row()["status"], day_row()["net_sales_minor"]) == ("CLOSED", 1800)
    assert day_row()["close_failures"] == 0 and len(ledger()) == 40


def test_closing_again_returns_the_same_hash(client, clock):
    monday = closed_monday(client, clock, sale(450, at=local(MONDAY, 11)))

    assert close_day(engine, "STORE-001", MONDAY) == "CLOSED" and MONDAY not in close()
    assert_frozen(monday)
    assert monday["close_hash"] == day_close.close_hash(
        "STORE-001", MONDAY, "INR", {c: monday[c] for c in day_close.SNAPSHOT_COLUMNS})


# Database protections

@pytest.mark.parametrize("sql", [
    """INSERT INTO financial_ledger_entries (source_event_id, sale_event_id, store_id, entry_type, amount_minor,
           currency, occurred_at, economic_business_date, posting_business_date)
       SELECT gen_random_uuid(), sale_event_id, store_id, entry_type, amount_minor, currency, occurred_at,
              economic_business_date, posting_business_date FROM financial_ledger_entries""",
    """INSERT INTO financial_ledger_entries (source_event_id, sale_event_id, store_id, entry_type, amount_minor,
           currency, occurred_at, economic_business_date, posting_business_date, corrects_entry_id, correction_reason)
       SELECT source_event_id, sale_event_id, store_id, 'SALE_CORRECTION', -amount_minor, currency, occurred_at,
              economic_business_date, posting_business_date, ledger_entry_id, 'x' FROM financial_ledger_entries""",
    "UPDATE financial_ledger_entries SET amount_minor = 1",
    "DELETE FROM financial_ledger_entries",
    "UPDATE store_day_sales_totals SET net_sales_minor = 1",
    "UPDATE store_day_sales_totals SET business_date = business_date + 1",
    "DELETE FROM store_day_sales_totals",
    "INSERT INTO store_day_sales_totals VALUES ('STORE-001', '2026-11-30', 'EUR', 1, 0, 0, 0, 1)",
    "UPDATE store_business_days SET status = 'OPEN' WHERE status = 'CLOSED'",
    "UPDATE store_business_days SET status = 'CLOSING', closed_at = NULL, close_hash = NULL WHERE status = 'CLOSED'",
    "UPDATE store_business_days SET net_sales_minor = 1 WHERE status = 'CLOSED'",
    "DELETE FROM store_business_days",
    "UPDATE financial_event_context SET first_received_at = now()",
    "UPDATE store_settings_versions SET timezone = 'UTC'",
    "DELETE FROM store_settings_versions",
])
def test_the_database_refuses_to_change_a_closed_day_or_history(client, clock, sql):
    monday = closed_monday(client, clock, sale(450, at=local(MONDAY, 11)))

    with pytest.raises(ProgrammingError), engine.begin() as conn:
        conn.execute(text(sql))
    assert_frozen(monday)


def test_a_posting_the_application_aims_at_a_closed_day_fails_with_details(client, clock):
    monday = closed_monday(client, clock, sale(450, at=local(MONDAY, 11)))
    clock.set(TUESDAY, 9)
    upload(client, sale(100, at=local(MONDAY, 12)))
    with engine.begin() as conn:  # corrupt the receipt day, as a bug in ingestion would
        conn.execute(text("ALTER TABLE financial_event_context DISABLE TRIGGER USER"))
        conn.execute(text("UPDATE financial_event_context SET received_business_date = :m"), {"m": MONDAY})
        conn.execute(text("ALTER TABLE financial_event_context ENABLE TRIGGER USER"))

    assert process_next_job(engine) == "failed"
    with engine.connect() as conn:
        error = conn.execute(text("SELECT last_error FROM processing_jobs WHERE status = 'PENDING'")).scalar_one()
    assert error.startswith("ClosedDayPosting") and "STORE-001 2026-11-30, which is CLOSED" in error
    assert_frozen(monday)
    with engine.begin() as conn:  # let the autouse verify pass: the stuck job posted nothing
        conn.execute(text("DELETE FROM processing_jobs WHERE status = 'PENDING'"))
        conn.execute(text("TRUNCATE event_log, financial_event_context, financial_ledger_entries, "
                          "store_day_sales_totals, store_business_days, financial_event_processing, "
                          "sale_actions, sale_cases"))


# Settings versions

@pytest.fixture
def restore_settings():
    with engine.connect() as conn:
        original = conn.execute(text("SELECT * FROM store_settings_versions WHERE version = 1")).mappings().all()
    yield
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE store_settings_versions CASCADE"))
        for row in original:
            conn.execute(text("""
                INSERT INTO store_settings_versions VALUES
                    (:store_id, :version, :timezone, :currency, :business_day_start, :effective_from, :created_at)
            """), dict(row))
    empty_database()  # the truncate above emptied the tables that referenced the settings


def test_a_timezone_change_applies_from_a_future_day_and_never_reclassifies_history(client, clock, restore_settings):
    before = sale(100, at=local(MONDAY, 11))
    upload(client, before)
    run_jobs()
    with engine.begin() as conn:
        for too_early in (MONDAY, MONDAY - timedelta(days=3)):
            with pytest.raises(ValueError):
                business_days.add_settings_version(conn, "STORE-001", "UTC", "INR", time(2), too_early)
        assert business_days.add_settings_version(conn, "STORE-001", "UTC", "INR", time(2), WEDNESDAY) == 2
        versions = business_days.load_versions(conn, "STORE-001")

    # Tuesday still opens and closes by the old rules; Wednesday opens when Tuesday closes.
    assert business_days.opens_at(WEDNESDAY, versions) == local(WEDNESDAY, 2)
    assert business_days.opens_at(THURSDAY, versions) == datetime(2026, 12, 3, 2, tzinfo=ZoneInfo("UTC"))
    clock.set(WEDNESDAY, 12)
    late_wednesday_utc = sale(200, at=datetime(2026, 12, 3, 1, tzinfo=ZoneInfo("UTC")))  # 06:30 Thursday in Kolkata
    upload(client, late_wednesday_utc)
    run_jobs()

    assert entries(before)[0][2] == MONDAY and entries(late_wednesday_utc)[0][2] == WEDNESDAY
    assert (day_row(MONDAY)["settings_version"], day_row(WEDNESDAY)["settings_version"]) == (1, 2)
    with pytest.raises(ProgrammingError, match="later effective_from and the same currency"), engine.begin() as conn:
        business_days.add_settings_version(conn, "STORE-001", "UTC", "USD", time(2), date(2027, 1, 1))
    assert verify(engine)  # replay from the event log agrees, before the fixture removes version 2


def test_financial_events_for_an_unconfigured_store_are_refused(client, clock, restore_settings):
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE store_settings_versions CASCADE"))
    response = client.post("/api/v1/events/batch", headers=AUTH, json={
        "batch_id": "6f1c9c1e-0000-4000-8000-000000000001", "store_id": "STORE-001", "events": [sale()]})

    assert response.status_code == 503 and count("SELECT count(*) FROM event_log") == 0


# APIs

def test_business_day_api_through_open_closing_and_closed(client, clock):
    s = sale(450, at=local(MONDAY, 11))
    orphan = ret("0b0e7b52-0000-4000-8000-000000000002", 5, at=local(MONDAY, 11))
    upload(client, s, orphan)
    url = f"/api/v1/stores/STORE-001/business-days/{MONDAY}"
    totals_url = f"/api/v1/stores/STORE-001/daily-totals?from={MONDAY}&to={MONDAY}"

    opened = client.get(url, headers=AUTH).json()
    assert (opened["status"], opened["pending_eligible_jobs"], opened["frozen_totals"]) == ("OPEN", 1, None)
    assert (opened["timezone"], opened["settings_version"]) == ("Asia/Kolkata", 1)

    clock.set(TUESDAY, 3)
    close()
    assert client.get(url, headers=AUTH).json()["status"] == "CLOSING"
    metrics = client.get("/metrics").json()["business_days"]
    assert (metrics["days_by_status"]["CLOSING"], metrics["closing_days_waiting_for_jobs"]) == (1, 1)

    run_jobs()
    close()
    closed = client.get(url, headers=AUTH).json()
    assert (closed["status"], closed["pending_eligible_jobs"], closed["unresolved_references"]) == ("CLOSED", 0, 1)
    assert closed["frozen_totals"]["net_sales_minor"] == 450 and len(closed["close_hash"]) == 64
    day = client.get(totals_url, headers=AUTH).json()["days"][0]
    assert (day["business_day_status"], day["is_final"], day["net_sales_minor"]) == ("CLOSED", True, 450)
    assert (day["adjustment_count"], day["adjustment_net_minor"]) == (0, 0) and day["closed_at"]
    assert client.get("/metrics").json()["business_days"]["successful_closes"] == 1

    assert client.get(url, headers={"Authorization": "Bearer token-002"}).status_code == 403
    assert client.get(url).status_code == 403
    assert client.get("/api/v1/stores/STORE-001/business-days/1999-01-01", headers=AUTH).status_code == 404


def test_rejected_closed_day_writes_are_counted(client, clock):
    closed_monday(client, clock, sale(450, at=local(MONDAY, 11)))
    before = client.get("/metrics").json()["business_days"]["closed_day_write_rejections"]

    with pytest.raises(ProgrammingError, match="business day 2026-11-30 of STORE-001 is CLOSED"), engine.begin() as conn:
        conn.execute(text("UPDATE store_day_sales_totals SET net_sales_minor = 0"))

    assert client.get("/metrics").json()["business_days"]["closed_day_write_rejections"] == before + 1
