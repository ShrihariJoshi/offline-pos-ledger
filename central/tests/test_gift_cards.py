"""Gift cards against the real database: funding lots, escrow, signed permits and exact online redemption.

Amounts are minor units: 3000 is $30.00 or ₹30.00.
"""
import threading
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from app import business_days, day_close, gift_card_reconciliation, gift_cards
from app.db import engine
from app.gift_cards import GiftCardError
from conftest import EDGE_KEYS, SIGNING_KEY, empty_database, make_event
from event_contract.envelope import canonical_timestamp
from event_contract.signing import sign, verify

OPERATOR = {"Authorization": "Bearer operator-token"}
STORE_1 = {"Authorization": "Bearer token-001"}
STORE_2 = {"Authorization": "Bearer token-002"}


@pytest.fixture(autouse=True)
def clean():
    empty_database()


def card(limit: int = 0, *lots: tuple, card_id: str = "GC-1") -> str:
    """`lots` are (amount, source, beneficiary) or (amount, source, beneficiary, status, expires_at)."""
    with engine.begin() as conn:
        gift_cards.create_card(conn, card_id, "INR", limit)
        for n, (amount, source, beneficiary, *rest) in enumerate(lots):
            status, expires = [*rest, "AVAILABLE", None][:2]
            gift_cards.issue_lot(conn, card_id, f"{card_id}-{n}", source, amount, "INR", status, beneficiary,
                                 expires_at=expires)
    return card_id


def summary(card_id: str = "GC-1", user_ref: str | None = None) -> dict:
    with engine.connect() as conn:
        return gift_cards.summary(conn, card_id, user_ref)


def permit(amount: int, store: str = "STORE-001", user_ref: str | None = None, card_id: str = "GC-1") -> dict:
    with engine.begin() as conn:
        return gift_cards.allocate_permit(conn, card_id, store, amount, user_ref)


def redeem(amount: int, user_ref: str | None = None, bill: int | None = None, redemption_id=None,
           card_id: str = "GC-1") -> dict:
    with engine.begin() as conn:
        return gift_cards.redeem_online(conn, card_id, redemption_id or uuid.uuid4(), "STORE-001", user_ref,
                                        "BILL-1", bill or amount, amount, "INR")


def lots(card_id: str = "GC-1") -> list[dict]:
    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(text("""
            SELECT lot_id, source, status, beneficiary_user_ref FROM gift_card_funding_lots
            WHERE gift_card_id = :id ORDER BY source_ref
        """), {"id": card_id}).mappings()]


def run_together(*targets) -> list:
    """Starts every target at once; returns what each returned or raised, in order."""
    results = [None] * len(targets)
    start = threading.Barrier(len(targets))

    def run(i, target):
        start.wait()
        try:
            results[i] = target()
        except Exception as exc:
            results[i] = exc
    threads = [threading.Thread(target=run, args=(i, t)) for i, t in enumerate(targets)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    return results


def assert_invariants(card_id: str = "GC-1") -> None:
    """Checked from the tables, not through the module under test."""
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT c.overspend_limit_minor AS h,
                   (SELECT coalesce(sum(amount_minor), 0) FROM gift_card_ledger_entries WHERE gift_card_id = c.gift_card_id) AS b,
                   (SELECT coalesce(sum(funded_minor + overspend_minor), 0) FROM gift_card_permits
                    WHERE gift_card_id = c.gift_card_id AND state IN ('ALLOCATED', 'PROVISIONED', 'ACTIVATED')) AS e,
                   (SELECT coalesce(sum(overspend_minor), 0) FROM gift_card_permits
                    WHERE gift_card_id = c.gift_card_id AND state IN ('ALLOCATED', 'PROVISIONED', 'ACTIVATED')) AS risk
            FROM gift_cards c WHERE c.gift_card_id = :id
        """), {"id": card_id}).mappings().one()
        over_reserved = conn.execute(text("""
            SELECT l.lot_id FROM gift_card_funding_lots l
            WHERE l.gift_card_id = :id AND l.status <> 'REVERSED'
              AND (SELECT coalesce(sum(a.amount_minor), 0) FROM gift_card_permit_allocations a
                   JOIN gift_card_permits p USING (permit_id)
                   WHERE a.lot_id = l.lot_id AND p.state IN ('ALLOCATED', 'PROVISIONED', 'ACTIVATED'))
                > (SELECT coalesce(sum(amount_minor), 0) FROM gift_card_ledger_entries WHERE lot_id = l.lot_id)
        """), {"id": card_id}).scalars().all()
        foreign = conn.execute(text("""
            SELECT e.entry_id FROM gift_card_ledger_entries e
            JOIN gift_card_funding_lots l USING (lot_id)
            JOIN gift_card_redemptions r ON r.redemption_id::text = e.source_ref
            WHERE l.beneficiary_user_ref IS NOT NULL AND r.user_ref IS DISTINCT FROM l.beneficiary_user_ref
        """)).scalars().all()
    assert row["e"] <= row["b"] + row["h"], row               # A: exposure bound
    assert not over_reserved                                 # B: lot reservations
    assert row["risk"] + max(0, -row["b"]) <= row["h"], row  # C: overspend reservation
    assert not foreign                                       # E: customer-bound value


# M6.1: issuance, funding lots and eligibility

def test_settled_purchase_is_redeemable_online_and_offline():
    card(0, (5000, "PURCHASE", None))
    s = summary()
    assert (s["balance_minor"], s["online_available_minor"], s["offline_eligible_minor"]) == (5000, 5000, 5000)


def test_pending_or_held_funding_backs_nothing_until_it_settles():
    card(0, (5000, "PURCHASE", None, "PENDING", None))
    assert summary()["balance_minor"] == 0
    with pytest.raises(GiftCardError, match="cannot back"):
        permit(1000)
    lot_id = lots()[0]["lot_id"]
    with engine.begin() as conn:
        gift_cards.change_lot_status(conn, "GC-1", lot_id, "AVAILABLE")
    assert summary()["offline_eligible_minor"] == 5000
    with engine.begin() as conn:
        gift_cards.change_lot_status(conn, "GC-1", lot_id, "HELD")
    assert (summary()["balance_minor"], summary()["offline_eligible_minor"]) == (5000, 0)
    with pytest.raises(GiftCardError, match="cannot back"):
        permit(1000)
    assert redeem(1000)["decline_reason"] == "INSUFFICIENT_FUNDS"


def test_promotional_credit_is_only_for_its_customer():
    """Scenario A: ₹800 bearer value and a ₹200 promotion for customer A."""
    card(0, (80000, "PURCHASE", None), (20000, "PROMOTION", "cust-A"))
    assert summary(user_ref="cust-A")["online_available_minor"] == 100000
    assert summary(user_ref="cust-B")["online_available_minor"] == 80000
    assert summary()["online_available_minor"] == 80000

    assert redeem(90000, "cust-B")["decline_reason"] == "INSUFFICIENT_FUNDS"
    spent = redeem(80000, "cust-B")
    purchase, promotion = lots()
    assert spent["allocations"] == [{"lot_id": purchase["lot_id"], "amount_minor": 80000}]
    assert summary(user_ref="cust-B")["online_available_minor"] == 0
    assert summary(user_ref="cust-A")["online_available_minor"] == 20000
    assert redeem(20000, "cust-A")["allocations"] == [{"lot_id": promotion["lot_id"], "amount_minor": 20000}]
    assert_invariants()


def test_a_promotion_without_a_customer_is_refused():
    card(0)
    with engine.begin() as conn, pytest.raises(GiftCardError, match="must name the customer"):
        gift_cards.issue_lot(conn, "GC-1", "PROMO-1", "PROMOTION", 1000, "INR", "AVAILABLE")


def test_expired_promotion_is_not_redeemable():
    past = datetime.now(timezone.utc) - timedelta(minutes=1)
    card(0, (20000, "PROMOTION", "cust-A", "AVAILABLE", past), (5000, "PURCHASE", None))
    assert summary(user_ref="cust-A")["online_available_minor"] == 5000
    assert redeem(6000, "cust-A")["decline_reason"] == "INSUFFICIENT_FUNDS"


def test_customers_spend_the_earliest_expiring_value_first():
    soon, later = (datetime.now(timezone.utc) + timedelta(days=d) for d in (1, 30))
    card(0, (1000, "PURCHASE", None), (1000, "PROMOTION", "cust-A", "AVAILABLE", later),
         (1000, "PROMOTION", "cust-A", "AVAILABLE", soon))
    purchase, later_promo, soon_promo = lots()
    assert [a["lot_id"] for a in redeem(2500, "cust-A")["allocations"]] == [
        soon_promo["lot_id"], later_promo["lot_id"], purchase["lot_id"]]


def test_a_reversal_keeps_the_funding_history():
    card(0, (5000, "PURCHASE", None))
    redeem(1500)
    lot_id = lots()[0]["lot_id"]
    with engine.begin() as conn:
        gift_cards.change_lot_status(conn, "GC-1", lot_id, "REVERSED")
    with engine.connect() as conn:
        entries = conn.execute(text("""
            SELECT entry_type, amount_minor FROM gift_card_ledger_entries ORDER BY entry_id
        """)).all()
        events = conn.execute(text("SELECT event_type FROM gift_card_control_events ORDER BY seq")).scalars().all()
    assert entries == [("FUNDING", 5000), ("ONLINE_REDEMPTION", -1500), ("FUNDING_REVERSAL", -3500)]
    assert events == ["CARD_CREATED", "LOT_ISSUED", "ONLINE_REDEMPTION", "LOT_STATUS_CHANGED"]
    assert lots()[0]["status"] == "REVERSED"
    for statement in ("UPDATE gift_card_ledger_entries SET amount_minor = 0", "DELETE FROM gift_card_control_events"):
        with pytest.raises(DBAPIError, match="append-only"), engine.begin() as conn:
            conn.execute(text(statement))


# M6.2: escrow and permit allocation

def test_two_offline_stores_share_a_bounded_overspend():
    """Scenario C: $30 balance, $20 overspend limit, $25 permits at two stores."""
    card(2000, (3000, "PURCHASE", None))
    x = permit(2500, "STORE-001")
    y = permit(2500, "STORE-002")
    assert (x["claims"]["funded_minor"], x["claims"]["overspend_minor"]) == (2500, 0)
    assert (y["claims"]["funded_minor"], y["claims"]["overspend_minor"]) == (500, 2000)
    assert (x["claims"]["aud"], y["claims"]["aud"]) == ("STORE-001", "STORE-002")
    assert verify(SIGNING_KEY.public_key(), y["claims"], y["signature"])
    assert not verify(SIGNING_KEY.public_key(), {**y["claims"], "max_minor": 5000}, y["signature"])
    s = summary()
    assert s["funded_escrow_minor"] + s["risk_escrow_minor"] == 5000 == s["balance_minor"] + s["overspend_limit_minor"]
    with pytest.raises(GiftCardError, match="cannot back"):
        permit(1)
    assert summary()["online_available_minor"] == 0
    assert_invariants()


def test_customer_bound_value_is_reserved_only_for_its_customer():
    """Scenario B, Central's side: only a permit naming customer A carries A's promotion."""
    card(0, (80000, "PURCHASE", None), (20000, "PROMOTION", "cust-A"))
    bearer = permit(80000)
    assert bearer["claims"]["beneficiary_user_ref"] is None
    assert {a["beneficiary_user_ref"] for a in bearer["claims"]["allocations"]} == {None}
    with pytest.raises(GiftCardError, match="cannot back"):
        permit(10000, user_ref="cust-B")
    promo = permit(20000, user_ref="cust-A")
    assert promo["claims"]["beneficiary_user_ref"] == "cust-A"
    assert promo["claims"]["allocations"] == [
        {"lot_id": str(lots()[1]["lot_id"]), "amount_minor": 20000, "beneficiary_user_ref": "cust-A"}]
    assert_invariants()


def test_concurrent_permit_requests_never_oversubscribe():
    card(2000, (10000, "PURCHASE", None))
    results = run_together(*[lambda i=i: permit(1500, f"STORE-{i % 2 + 1:03}") for i in range(20)])
    granted = [r for r in results if isinstance(r, dict)]
    assert all(isinstance(r, (dict, GiftCardError)) for r in results), results
    assert len(granted) == 8  # 8 x 1500 = 12000 = B + H
    assert len({r["claims"]["permit_id"] for r in granted}) == 8
    assert_invariants()


def test_the_database_refuses_escrow_beyond_the_bound():
    """The trigger catches a write that skips the application's checks."""
    card(0, (3000, "PURCHASE", None))
    with pytest.raises(DBAPIError, match="exceeds balance"), engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO gift_card_permits (permit_id, gift_card_id, currency, store_id, funded_minor, overspend_minor,
                                           state, policy_version, issued_at, expires_at, claims, key_id, signature)
            VALUES (gen_random_uuid(), 'GC-1', 'INR', 'STORE-001', 0, 4000, 'ALLOCATED', 1, now(), now(), '{}', 'k', 's')
        """))


def test_a_reversal_after_allocation_keeps_the_permit_and_blocks_new_ones():
    """Scenario H: the store holding the permit may be offline, so the reservation stays counted."""
    card(500, (3000, "PURCHASE", None))
    permit(2500)
    with engine.begin() as conn:
        gift_cards.change_lot_status(conn, "GC-1", lots()[0]["lot_id"], "REVERSED")
    s = summary()
    assert (s["balance_minor"], s["funded_escrow_minor"]) == (0, 2500)
    assert s["exposure_shortfall_minor"] == 2000  # 2500 promised, 0 left, 500 allowance
    with pytest.raises(GiftCardError, match="cannot back"):
        permit(100)


def test_allocation_racing_a_reversal_is_serialised():
    card(0, (3000, "PURCHASE", None))
    lot_id = lots()[0]["lot_id"]

    def reverse():
        with engine.begin() as conn:
            return gift_cards.change_lot_status(conn, "GC-1", lot_id, "REVERSED")
    allocated, reversed_ = run_together(lambda: permit(3000), reverse)
    s = summary()
    assert s["balance_minor"] == 0
    # Either the permit came first and is still counted, or the reversal did and the permit was refused.
    assert (isinstance(allocated, dict), s["funded_escrow_minor"]) in ((True, 3000), (False, 0))


# M6.4: exact online redemption

def test_online_redemption_never_spends_offline_escrow():
    """Scenario D: ₹1,000 balance with ₹700 reserved offline; ₹400 online is declined, ₹300 is not."""
    card(0, (100000, "PURCHASE", None))
    permit(70000)
    assert summary()["online_available_minor"] == 30000
    assert redeem(40000)["decline_reason"] == "INSUFFICIENT_FUNDS"
    assert redeem(30000)["status"] == "APPROVED"
    assert summary()["balance_minor"] == 70000
    assert_invariants()


def test_concurrent_online_redemptions_spend_the_balance_once():
    card(0, (3000, "PURCHASE", None))
    results = run_together(lambda: redeem(2000), lambda: redeem(2000))
    assert sorted(r["status"] for r in results) == ["APPROVED", "DECLINED"]
    assert summary()["balance_minor"] == 1000


def test_online_redemption_racing_a_permit():
    card(0, (3000, "PURCHASE", None))
    online, offline = run_together(lambda: redeem(2000), lambda: permit(2000))
    assert (online["status"] == "APPROVED") != isinstance(offline, dict)
    assert_invariants()


def test_online_redemption_mixing_lots_and_retries():
    card(0, (1000, "PURCHASE", None), (500, "PROMOTION", "cust-A"))
    redemption_id = uuid.uuid4()
    first = redeem(1200, "cust-A", bill=2000, redemption_id=redemption_id)
    assert sum(a["amount_minor"] for a in first["allocations"]) == 1200
    assert redeem(1200, "cust-A", bill=2000, redemption_id=redemption_id) == first
    with pytest.raises(GiftCardError, match="another request"):
        redeem(1300, "cust-A", bill=2000, redemption_id=redemption_id)
    with pytest.raises(GiftCardError, match="more than the bill"):
        redeem(300, "cust-A", bill=200)
    assert summary()["balance_minor"] == 300


def test_gift_card_api(client):
    assert client.post("/api/v1/gift-cards", headers=STORE_1,
                       json={"gift_card_id": "GC-1", "currency": "INR", "overspend_limit_minor": 0}).status_code == 401
    assert client.post("/api/v1/gift-cards", headers=OPERATOR,
                       json={"gift_card_id": "GC-1", "currency": "INR", "overspend_limit_minor": 0}).status_code == 201
    lot = client.post("/api/v1/gift-cards/GC-1/funding-lots", headers=OPERATOR,
                      json={"source_ref": "PAY-1", "source": "PURCHASE", "amount_minor": 3000, "currency": "INR"})
    assert lot.status_code == 201
    assert client.post("/api/v1/gift-cards/GC-1/funding-lots", headers=OPERATOR,
                       json={"source_ref": "PAY-2", "source": "PURCHASE", "amount_minor": 12.5,
                             "currency": "INR"}).status_code == 422
    granted = client.post("/api/v1/gift-cards/GC-1/permits", headers=STORE_2, json={"amount_minor": 1000})
    assert granted.status_code == 201 and granted.json()["claims"]["store_id"] == "STORE-002"
    assert client.post("/api/v1/gift-cards/GC-1/permits", headers=STORE_1,
                       json={"amount_minor": 5000}).json()["error"] == "INSUFFICIENT_CAPACITY"
    paid = client.post("/api/v1/gift-cards/GC-1/redemptions", headers=STORE_1,
                       json={"redemption_id": str(uuid.uuid4()), "bill_id": "B-1", "bill_amount_minor": 2500,
                             "amount_minor": 2000, "currency": "INR"})
    assert paid.json()["status"] == "APPROVED"
    assert client.get("/api/v1/gift-cards/GC-9", headers=OPERATOR).status_code == 404
    assert client.get("/api/v1/gift-cards/GC-1", headers=OPERATOR).json()["balance_minor"] == 1000


# M6.5 and M6.6: offline redemption through the store sync, reconciled by Central

def offline_payment(granted: dict, amount: int, user_ref: str | None = None, bill: int | None = None,
                    at: datetime | None = None, trigger_id: str | None = None, store: str | None = None,
                    **changes) -> dict:
    """The giftcard_redeem event a store edge uploads after it accepted a customer's QR while offline."""
    claims = granted["claims"]
    store = store or claims["store_id"]
    issued = at or datetime.now(timezone.utc) - timedelta(minutes=2)
    evidence = {"iss": store, "aud": "central", "key_id": f"{store}-edge", "trigger_id": trigger_id or str(uuid.uuid4()),
                "permit_id": claims["permit_id"], "gift_card_id": claims["gift_card_id"], "store_id": store,
                "user_ref": user_ref, "bill_id": "BILL-7", "bill_amount_minor": bill or amount, "currency": "INR",
                "max_redeem_minor": min(bill or amount, claims["max_minor"]), "amount_minor": amount,
                "policy_version": 1, "issued_at": canonical_timestamp(issued),
                "expires_at": canonical_timestamp(issued + timedelta(minutes=5)),
                "consumed_at": canonical_timestamp(issued + timedelta(minutes=1))}
    signature = sign(EDGE_KEYS[store], evidence)
    evidence |= changes  # changed after signing: a forgery
    event = make_event("giftcard_redeem", permit=claims, permit_signature=granted["signature"], evidence=evidence,
                       evidence_signature=signature)
    return event | {"store_id": store, "occurred_at": evidence["consumed_at"]}


def upload(client, *events: dict) -> None:
    store = events[0]["store_id"]
    response = client.post("/api/v1/events/batch", json={"batch_id": str(uuid.uuid4()), "store_id": store,
                                                         "events": list(events)},
                           headers=STORE_1 if store == "STORE-001" else STORE_2)
    assert response.status_code == 201, response.text
    while gift_card_reconciliation.process_next_job(engine) not in ("idle", "failed"):
        pass


def outcome(event: dict) -> tuple:
    with engine.connect() as conn:
        return tuple(conn.execute(text("""
            SELECT status, error_code FROM financial_event_processing WHERE event_id = :id
        """), {"id": event["event_id"]}).one())


def debits(card_id: str = "GC-1") -> list[tuple]:
    with engine.connect() as conn:
        return conn.execute(text("""
            SELECT source_ref, lot_id IS NULL AS overspend, amount_minor FROM gift_card_ledger_entries
            WHERE gift_card_id = :id AND entry_type = 'OFFLINE_REDEMPTION' ORDER BY entry_id
        """), {"id": card_id}).all()


@pytest.mark.parametrize("order", ["x_first", "y_first"])
def test_two_offline_stores_overspend_no_more_than_the_limit(client, order):
    """Scenario C end to end: both $25 redemptions are accepted and the card ends at -$20, whichever arrives first."""
    card(2000, (3000, "PURCHASE", None))
    x = offline_payment(permit(2500, "STORE-001"), 2500)
    y = offline_payment(permit(2500, "STORE-002"), 2500)
    for event in ([x, y] if order == "x_first" else [y, x]):
        upload(client, event)
        assert outcome(event) == ("APPLIED", None)
    s = summary()
    assert (s["balance_minor"], s["funded_escrow_minor"], s["risk_escrow_minor"]) == (-2000, 0, 0)
    with engine.connect() as conn:
        incidents = conn.execute(text("""
            SELECT balance_after_minor, overspend_limit_minor, reason FROM gift_card_overspend_incidents
        """)).all()
        states = conn.execute(text("SELECT DISTINCT state FROM gift_card_permits")).scalars().all()
    assert incidents == [(-2000, 2000, "NEGATIVE_BALANCE")]
    assert states == ["CONSUMED"]
    assert_invariants()


def test_a_redemption_pays_once_however_often_it_arrives(client):
    card(0, (5000, "PURCHASE", None))
    granted = permit(2500)
    paid = offline_payment(granted, 1000, bill=1800)
    upload(client, paid)
    upload(client, paid)  # the same event in a new batch
    same_trigger = offline_payment(granted, 1000, bill=1800, trigger_id=paid["payload"]["evidence"]["trigger_id"])
    same_permit = offline_payment(granted, 500)
    upload(client, same_trigger, same_permit)
    assert outcome(paid) == ("APPLIED", None)
    assert outcome(same_trigger) == ("REJECTED", "TRIGGER_ALREADY_USED")
    assert outcome(same_permit) == ("REJECTED", "PERMIT_ALREADY_USED")
    assert debits() == [(paid["event_id"], False, -1000)]
    s = summary()  # 1000 paid, the other 1500 the permit reserved is released
    assert (s["balance_minor"], s["funded_escrow_minor"], s["online_available_minor"]) == (4000, 0, 4000)
    metrics = client.get("/metrics").json()["gift_cards"]
    assert metrics["offline_rejections_by_reason"] == {"TRIGGER_ALREADY_USED": 1, "PERMIT_ALREADY_USED": 1}
    assert metrics["permits_by_store"] == {"STORE-001": {"CONSUMED": 1}}
    assert metrics["by_currency"] == [{"currency": "INR", "balance_minor": 4000, "funded_escrow_minor": 0,
                                       "risk_escrow_minor": 0}]
    assert (metrics["offline_redemptions_waiting"], metrics["negative_balance_cards"]) == (0, 0)
    assert "GC-1" not in str(metrics)


def test_forged_or_misdirected_evidence_is_kept_and_rejected(client):
    card(0, (80000, "PURCHASE", None), (20000, "PROMOTION", "cust-A"))
    other_store = permit(1000, "STORE-002")
    promo = permit(20000, user_ref="cust-A")
    bearer = permit(1000)
    cases = {
        "WRONG_STORE": offline_payment(other_store, 1000, store="STORE-001"),
        "INVALID_EDGE_SIGNATURE": offline_payment(bearer, 500, amount_minor=900),
        "BENEFICIARY_MISMATCH": offline_payment(promo, 20000, user_ref="cust-B"),
        "TRIGGER_EXPIRED": offline_payment(bearer, 500, at=datetime.now(timezone.utc) - timedelta(minutes=10),
                                           consumed_at=canonical_timestamp(datetime.now(timezone.utc))),
        "AMOUNT_EXCEEDS_AUTHORIZATION": offline_payment(bearer, 1500),
    }
    cases["TRIGGER_EXPIRED"]["payload"]["evidence_signature"] = sign(  # validly signed, but used after expiry
        EDGE_KEYS["STORE-001"], cases["TRIGGER_EXPIRED"]["payload"]["evidence"])
    forged = offline_payment(bearer, 500)
    forged["payload"]["permit"] = {**forged["payload"]["permit"], "max_minor": 90000}
    cases["INVALID_PERMIT_SIGNATURE"] = forged
    upload(client, *cases.values())
    assert {code: outcome(event) for code, event in cases.items()} == {
        code: ("REJECTED", code) for code in cases}
    assert debits() == []
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM event_log")).scalar_one() == len(cases)
    assert summary()["funded_escrow_minor"] == 22000  # nothing was consumed


def test_customer_bound_permit_pays_its_customer(client):
    """Scenario B: A's promotion pays for A offline, after B was refused it."""
    card(0, (80000, "PURCHASE", None), (20000, "PROMOTION", "cust-A"))
    promo = permit(20000, user_ref="cust-A")
    upload(client, offline_payment(promo, 20000, user_ref="cust-B"))
    paid = offline_payment(promo, 15000, user_ref="cust-A", bill=15000)
    upload(client, paid)
    assert outcome(paid) == ("APPLIED", None)
    assert summary(user_ref="cust-A")["online_available_minor"] == 85000
    assert_invariants()


def test_one_offline_redemption_per_customer_card_store_and_day(client):
    card(0, (5000, "PURCHASE", None))
    first, second = offline_payment(permit(1000), 1000, "cust-A"), offline_payment(permit(1000), 1000, "cust-A")
    upload(client, first, second)
    assert sorted([outcome(first), outcome(second)]) == [("APPLIED", None), ("REJECTED", "OFFLINE_LIMIT_REACHED")]


def test_a_late_offline_redemption_adjusts_the_next_open_day(client, monkeypatch):
    """Scenario G: paid offline yesterday, uploaded after yesterday closed."""
    with engine.begin() as conn:
        versions = business_days.load_versions(conn, "STORE-001")
        today = business_days.business_date(business_days.database_now(conn), versions)
        yesterday = today - timedelta(days=1)
        business_days.lock_days(conn, "STORE-001", {yesterday, today}, versions)
    during_yesterday = business_days.opens_at(today, versions) - timedelta(hours=2)
    monkeypatch.setattr(gift_cards, "database_now", lambda conn: during_yesterday)
    card(0, (5000, "PURCHASE", None))
    granted = permit(2000)
    monkeypatch.undo()
    assert day_close.close_day(engine, "STORE-001", yesterday) == "CLOSED"

    late = offline_payment(granted, 2000, at=during_yesterday)
    upload(client, late)
    assert outcome(late) == ("APPLIED", None)
    with engine.connect() as conn:
        entry = conn.execute(text("""
            SELECT economic_business_date, posting_business_date, is_adjustment FROM gift_card_ledger_entries
            WHERE entry_type = 'OFFLINE_REDEMPTION'
        """)).one()
        totals = conn.execute(text("""
            SELECT business_date, offline_redeemed_minor, adjustment_count, adjustment_redeemed_minor
            FROM store_day_gift_card_totals
        """)).all()
        assert day_close.changed_closed_days(conn) == []
    assert tuple(entry) == (yesterday, today, True)
    assert totals == [(today, 2000, 1, 2000)]
    with pytest.raises(DBAPIError, match="is CLOSED"), engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO store_day_gift_card_totals VALUES ('STORE-001', :day, 'INR', 0, 1, 0, 0, now())
        """), {"day": yesterday})


def test_online_redemptions_post_on_the_open_business_day():
    card(0, (5000, "PURCHASE", None))
    redeem(1200)
    with engine.connect() as conn:
        today = business_days.business_date(business_days.database_now(conn),
                                            business_days.load_versions(conn, "STORE-001"))
        totals = conn.execute(text("""
            SELECT business_date, online_redeemed_minor, offline_redeemed_minor FROM store_day_gift_card_totals
        """)).all()
    assert totals == [(today, 1200, 0)]
