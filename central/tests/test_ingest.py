import threading

from sqlalchemy import text

from app.ledger import ingest_batch
from tests.conftest import STORE, event, net_total, uid

MONDAY_EVENING = "2026-11-30T21:00:00+05:30"
MONDAY = "2026-11-30"


def statuses(results: list[dict]) -> list[str]:
    return [r["status"] for r in results]


def test_duplicate_sale_counts_once(engine):
    sale = event("e-101", "sale", MONDAY_EVENING, amount_minor=1250)

    first = ingest_batch(engine, STORE, [sale, sale])
    second = ingest_batch(engine, STORE, [sale])

    assert statuses(first) == ["applied", "duplicate"]
    assert statuses(second) == ["duplicate"]
    assert net_total(engine, MONDAY) == 1250


def test_same_batch_on_two_replicas_at_once_counts_once(engine):
    batch = [event(f"s-{i}", "sale", MONDAY_EVENING, seq=i, amount_minor=100) for i in range(50)]
    start = threading.Barrier(8)

    def upload():
        start.wait()
        ingest_batch(engine, STORE, batch)

    threads = [threading.Thread(target=upload) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert net_total(engine, MONDAY) == 50 * 100


def test_void_before_sale_cancels_it(engine):
    void = event("v-7", "void", MONDAY_EVENING, seq=2, sale_id=uid("s-40"))
    sale = event("s-40", "sale", MONDAY_EVENING, seq=1, amount_minor=900)

    assert statuses(ingest_batch(engine, STORE, [void])) == ["parked"]
    assert statuses(ingest_batch(engine, STORE, [sale])) == ["applied"]
    assert net_total(engine, MONDAY) == 0


def test_orphan_return_is_parked_then_resolved(engine):
    ret = event("r-9", "return", MONDAY_EVENING, seq=2, sale_id=uid("s-55"), amount_minor=300)
    sale = event("s-55", "sale", MONDAY_EVENING, seq=1, amount_minor=1000)

    assert statuses(ingest_batch(engine, STORE, [ret])) == ["parked"]
    assert ingest_batch(engine, STORE, [sale])[0]["status"] == "applied"
    assert net_total(engine, MONDAY) == 700

    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM pending_dependents")).scalar_one() == 0


def test_returns_cannot_exceed_the_sale(engine):
    sale = event("s-1", "sale", MONDAY_EVENING, seq=1, amount_minor=1000)
    first = event("r-1", "return", MONDAY_EVENING, seq=2, sale_id=uid("s-1"), amount_minor=600)
    second = event("r-2", "return", MONDAY_EVENING, seq=3, sale_id=uid("s-1"), amount_minor=600)

    assert statuses(ingest_batch(engine, STORE, [sale, first, second])) == ["applied", "applied", "no_effect"]
    assert net_total(engine, MONDAY) == 400


def test_same_id_with_different_payload_is_rejected(engine):
    original = event("s-2", "sale", MONDAY_EVENING, amount_minor=500)
    tampered = {**original, "amount_minor": 50000}

    ingest_batch(engine, STORE, [original])
    result = ingest_batch(engine, STORE, [tampered])

    assert statuses(result) == ["rejected"]
    assert net_total(engine, MONDAY) == 500


def test_invalid_event_is_kept_not_lost(engine):
    bad = event("s-3", "sale", MONDAY_EVENING, amount_minor=12.5)

    assert statuses(ingest_batch(engine, STORE, [bad])) == ["rejected"]
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM rejected_events")).scalar_one() == 1
