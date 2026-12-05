"""Rebuilding the daily totals with a SHA-256 comparison, provisioning many stores, and a late event at two stores."""
from datetime import time

from sqlalchemy import text

from app import config, seed_stores
from app.business_days import load_versions
from app.config import StoreSettings
from app.day_close import close_due_days
from app.db import engine
from app.sales_ledger import rebuild_daily_totals, totals_sha256
from tests.test_business_day_close import (  # noqa: F401 (pytest fixtures)
    MONDAY, TUESDAY, books_balance, clock, day_row, local, restore_settings,
)
from tests.test_sales_ledger import ret, run_jobs, sale, upload, void


def store_totals(store: str, day) -> tuple:
    """(net, adjustment count, adjustment net)"""
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT net_sales_minor, adjustment_count, adjustment_net_minor FROM store_day_sales_totals
            WHERE store_id = :store AND business_date = :day
        """), {"store": store, "day": day}).first()
    return tuple(row) if row else (0, 0, 0)


def two_stores_with_a_late_sale(client, clock) -> None:
    """Both stores sell on Monday (with a return and a void), Monday closes, and a late STORE-002 sale arrives."""
    for store, amount in (("STORE-001", 1000), ("STORE-002", 2000)):
        first, second = sale(amount, store=store, at=local(MONDAY, 8)), sale(700, store=store, at=local(MONDAY, 9))
        upload(client, first, ret(first, 300, store=store, at=local(MONDAY, 10)), second,
               void(second, store=store, at=local(MONDAY, 11)))
    run_jobs()
    clock.set(TUESDAY, 2)
    closed = close_due_days(engine)
    assert closed[("STORE-001", MONDAY)] == closed[("STORE-002", MONDAY)] == "CLOSED"
    clock.set(TUESDAY, 9)
    upload(client, sale(450, store="STORE-002", at=local(MONDAY, 21)))
    run_jobs()


# A late event at two stores

def test_a_late_event_adjusts_only_its_own_store(client, clock):
    two_stores_with_a_late_sale(client, clock)
    monday_close = day_row(MONDAY, "STORE-002")["close_hash"]

    assert store_totals("STORE-001", MONDAY) == (700, 0, 0)
    assert store_totals("STORE-002", MONDAY) == (1700, 0, 0)
    assert store_totals("STORE-002", TUESDAY) == (450, 1, 450)
    assert store_totals("STORE-001", TUESDAY) == (0, 0, 0)
    with engine.connect() as conn:
        adjustment = conn.execute(text("""
            SELECT adjustment_for_business_date FROM financial_ledger_entries
            WHERE store_id = 'STORE-002' AND posting_business_date = :day
        """), {"day": TUESDAY}).scalar_one()
    assert adjustment == MONDAY
    assert day_row(MONDAY, "STORE-002")["close_hash"] == monday_close


# Rebuild

def test_rebuilding_the_totals_table_from_the_ledger_gives_the_same_sha256(client, clock):
    two_stores_with_a_late_sale(client, clock)
    with engine.connect() as conn:
        live = totals_sha256(conn)
        ledger = conn.execute(text("SELECT * FROM financial_ledger_entries ORDER BY 1")).all()
    closes = (day_row(MONDAY, "STORE-001")["close_hash"], day_row(MONDAY, "STORE-002")["close_hash"])

    result = rebuild_daily_totals(engine)

    assert result == {"live_sha256": live, "rebuilt_sha256": live, "rows": 3, "identical": True}
    with engine.connect() as conn:  # the rebuild changed nothing it read
        assert totals_sha256(conn) == live
        assert conn.execute(text("SELECT * FROM financial_ledger_entries ORDER BY 1")).all() == ledger
    assert (day_row(MONDAY, "STORE-001")["close_hash"], day_row(MONDAY, "STORE-002")["close_hash"]) == closes


def test_a_rebuild_detects_a_totals_row_that_does_not_match_the_ledger(client, clock):
    two_stores_with_a_late_sale(client, clock)
    with engine.begin() as conn:
        conn.execute(text("UPDATE store_day_sales_totals SET net_sales_minor = net_sales_minor + 1 "
                          "WHERE store_id = 'STORE-002' AND business_date = :day"), {"day": TUESDAY})

    result = rebuild_daily_totals(engine)

    assert not result["identical"] and result["live_sha256"] != result["rebuilt_sha256"]
    with engine.begin() as conn:  # put it back so the autouse verify passes
        conn.execute(text("UPDATE store_day_sales_totals SET net_sales_minor = net_sales_minor - 1 "
                          "WHERE store_id = 'STORE-002' AND business_date = :day"), {"day": TUESDAY})
    assert rebuild_daily_totals(engine)["identical"]


# Provisioning

def test_seeding_adds_each_new_store_once(client, restore_settings, monkeypatch):
    monkeypatch.setattr(config, "STORE_SETTINGS", config.STORE_SETTINGS | {
        "STORE-003": StoreSettings("America/New_York", "USD", time(2, 0))})

    assert seed_stores.seed_stores(engine) == ["STORE-003"]
    assert seed_stores.seed_stores(engine) == []

    with engine.connect() as conn:
        versions = load_versions(conn, "STORE-003")
    assert [(v.version, v.timezone, v.currency) for v in versions] == [(1, "America/New_York", "USD")]


def test_twenty_seeded_stores_each_ingest_and_an_unknown_token_is_refused(client, clock, restore_settings, monkeypatch):
    stores = {f"STORE-{n:03d}": f"dev-store-token-{n:03d}" for n in range(101, 121)}
    monkeypatch.setattr(config, "STORE_SETTINGS", config.STORE_SETTINGS | {
        store: StoreSettings("Asia/Kolkata", "INR") for store in stores})
    for store, token in stores.items():
        monkeypatch.setitem(config.STORE_TOKENS, token, store)  # the same dict app.auth reads
    assert len(seed_stores.seed_stores(engine)) == 20

    for store, token in stores.items():
        event = sale(100, store=store, at=local(MONDAY, 11))
        response = client.post("/api/v1/events/batch", headers={"Authorization": f"Bearer {token}"},
                               json={"batch_id": event["event_id"], "store_id": store, "events": [event]})
        assert response.status_code == 201, response.text
    run_jobs()
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(DISTINCT store_id) FROM store_day_sales_totals "
                                 "WHERE store_id = ANY(:s)"), {"s": list(stores)}).scalar_one() == 20

    unknown = sale(100, store="STORE-999", at=local(MONDAY, 11))
    response = client.post("/api/v1/events/batch", headers={"Authorization": "Bearer not-a-token"},
                           json={"batch_id": unknown["event_id"], "store_id": "STORE-999", "events": [unknown]})
    assert response.status_code == 401
