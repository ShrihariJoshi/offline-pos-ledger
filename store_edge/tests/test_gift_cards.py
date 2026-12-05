"""Offline gift-card payment at the store edge: permit import, the one-time QR, and single use."""
import threading
import uuid
from datetime import datetime, timedelta, timezone

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from sqlalchemy import text

from app import gift_cards
from app.db import engine
from conftest import CENTRAL_KEY, EDGE_KEY, auth
from event_contract.envelope import canonical_timestamp
from event_contract.signing import sign, verify


def central_permit(max_minor: int = 2500, store: str = "STORE-001", beneficiary: str | None = None,
                   key: Ed25519PrivateKey = CENTRAL_KEY, card: str = "GC-1") -> dict:
    """A permit as Central signs it."""
    now = datetime.now(timezone.utc)
    claims = {"iss": "central", "aud": store, "key_id": "central-1", "permit_id": str(uuid.uuid4()),
              "gift_card_id": card, "store_id": store, "currency": "INR", "funded_minor": max_minor,
              "overspend_minor": 0, "max_minor": max_minor, "beneficiary_user_ref": beneficiary,
              "allocations": [{"lot_id": str(uuid.uuid4()), "amount_minor": max_minor,
                               "beneficiary_user_ref": beneficiary}],
              "policy_version": 1, "issued_at": canonical_timestamp(now),
              "expires_at": canonical_timestamp(now + timedelta(days=1))}
    return {"claims": claims, "signature": sign(key, claims)}


def start_payment(client, bill: int = 1800, user_ref: str | None = None, card: str = "GC-1"):
    return client.post("/api/v1/gift-cards/triggers", headers=auth(),
                       json={"gift_card_id": card, "user_ref": user_ref, "bill_id": "BILL-1",
                             "bill_amount_minor": bill, "currency": "INR"})


def pay(client, qr: dict, amount: int, terminal: str = "POS-001", event_id: str | None = None, **changes):
    claims = qr["claims"]
    body = {"event_id": event_id or str(uuid.uuid4()), "terminal_sequence": 1, "trigger": qr,
            "user_ref": claims["user_ref"], "bill_id": claims["bill_id"],
            "bill_amount_minor": claims["bill_amount_minor"], "amount_minor": amount} | changes
    return client.post("/api/v1/gift-cards/redemptions", headers=auth(terminal), json=body)


def redemption_events() -> list[dict]:
    with engine.connect() as conn:
        return conn.execute(text("SELECT payload FROM events WHERE event_type = 'giftcard_redeem'")).scalars().all()


def test_only_permits_central_signed_for_this_store_are_imported(client):
    good = central_permit()
    assert client.post("/api/v1/gift-cards/permits", headers=auth(), json=good).status_code == 201
    assert client.post("/api/v1/gift-cards/permits", headers=auth(), json=good).status_code == 201  # idempotent
    forged = central_permit(key=Ed25519PrivateKey.generate())
    other_store = central_permit(store="STORE-002")
    assert client.post("/api/v1/gift-cards/permits", headers=auth(),
                       json=forged).json()["error"] == "INVALID_PERMIT_SIGNATURE"
    assert client.post("/api/v1/gift-cards/permits", headers=auth(), json=other_store).json()["error"] == "WRONG_STORE"
    assert client.get("/metrics").json()["gift_cards"]["permits_by_state"] == {"AVAILABLE": 1}


def test_a_qr_pays_once_and_its_redemption_is_durable_before_the_answer(client):
    client.post("/api/v1/gift-cards/permits", headers=auth(), json=central_permit(2500))
    qr = start_payment(client, bill=1800).json()
    assert qr["claims"]["max_redeem_minor"] == 1800
    expires = datetime.fromisoformat(qr["claims"]["expires_at"]) - datetime.fromisoformat(qr["claims"]["issued_at"])
    assert expires == timedelta(minutes=5)
    event_id = str(uuid.uuid4())
    first = pay(client, qr, 1500, event_id=event_id)
    assert first.status_code == 201 and first.json()["amount_minor"] == 1500
    assert pay(client, qr, 1500, event_id=event_id).status_code == 200  # the till retrying a lost answer
    assert pay(client, qr, 1500).json()["error"] == "TRIGGER_ALREADY_USED"
    [payload] = redemption_events()
    assert verify(EDGE_KEY.public_key(), payload["evidence"], payload["evidence_signature"])
    assert payload["evidence"]["amount_minor"] == 1500 and payload["evidence"]["aud"] == "central"
    assert start_payment(client).json()["error"] == "NO_PERMIT"  # the permit is used up


def test_a_qr_from_another_store_is_refused(client):
    client.post("/api/v1/gift-cards/permits", headers=auth(), json=central_permit())
    qr = start_payment(client).json()
    other = dict(qr["claims"], store_id="STORE-002", aud="STORE-002")
    response = pay(client, {"claims": other, "signature": sign(Ed25519PrivateKey.generate(), other)}, 1000)
    assert (response.status_code, response.json()["error"]) == (403, "WRONG_STORE")
    tampered = pay(client, {"claims": dict(qr["claims"], max_redeem_minor=9000), "signature": qr["signature"]}, 1000)
    assert tampered.json()["error"] == "INVALID_TRIGGER_SIGNATURE"


def test_a_changed_bill_or_too_large_amount_needs_a_new_qr(client):
    client.post("/api/v1/gift-cards/permits", headers=auth(), json=central_permit())
    qr = start_payment(client, bill=1800).json()
    assert pay(client, qr, 1000, bill_amount_minor=2400).json()["error"] == "BILL_CHANGED"
    assert pay(client, qr, 1900).json()["error"] == "AMOUNT_EXCEEDS_AUTHORIZATION"
    assert client.post(f"/api/v1/gift-cards/triggers/{qr['claims']['trigger_id']}/cancel",
                       headers=auth()).status_code == 204
    assert pay(client, qr, 1000).json()["error"] == "TRIGGER_ALREADY_USED"  # cancelled
    new_qr = start_payment(client, bill=2400).json()  # the same permit backs the new bill
    assert pay(client, new_qr, 2400).status_code == 201


def test_an_expired_qr_is_refused_and_frees_its_permit(client, monkeypatch):
    client.post("/api/v1/gift-cards/permits", headers=auth(), json=central_permit())
    real_now = gift_cards.edge_now
    monkeypatch.setattr(gift_cards, "edge_now", lambda conn: real_now(conn) - timedelta(minutes=6))
    qr = start_payment(client).json()
    monkeypatch.undo()
    assert pay(client, qr, 1000).json()["error"] == "TRIGGER_EXPIRED"
    assert start_payment(client).status_code == 201


def test_a_promotion_permit_pays_only_its_customer(client):
    client.post("/api/v1/gift-cards/permits", headers=auth(), json=central_permit(2000, beneficiary="cust-A"))
    assert start_payment(client, user_ref="cust-B").json()["error"] == "NO_PERMIT"
    assert start_payment(client).json()["error"] == "NO_PERMIT"  # no verified customer, no promotion
    qr = start_payment(client, user_ref="cust-A").json()
    assert pay(client, qr, 1800, user_ref="cust-B").json()["error"] == "BILL_CHANGED"
    assert pay(client, qr, 1800).status_code == 201


def test_one_offline_payment_per_customer_and_card(client):
    for _ in range(2):
        client.post("/api/v1/gift-cards/permits", headers=auth(), json=central_permit())
    first, second = start_payment(client, user_ref="cust-A").json(), start_payment(client, user_ref="cust-A").json()
    assert pay(client, first, 1000).status_code == 201
    assert pay(client, second, 1000).json()["error"] == "OFFLINE_LIMIT_REACHED"


def test_two_terminals_presenting_the_same_qr_pay_once(client):
    client.post("/api/v1/gift-cards/permits", headers=auth(), json=central_permit())
    qr = start_payment(client).json()
    start = threading.Barrier(2)
    codes = []

    def present(terminal):
        start.wait()
        codes.append(pay(client, qr, 1000, terminal=terminal).status_code)
    threads = [threading.Thread(target=present, args=(t,)) for t in ("POS-001", "POS-002")]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    assert sorted(codes) == [201, 409]
    assert len(redemption_events()) == 1
