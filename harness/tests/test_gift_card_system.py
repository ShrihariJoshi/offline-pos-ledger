"""Gift-card escrow through both Central replicas: whichever replica a request reaches, one database decides."""
import asyncio
import random
import time
import uuid

import httpx
import pytest
from sqlalchemy import create_engine, text

from harness.tests.stack import compose

CENTRAL_DB_URL = "postgresql+psycopg://central:central@localhost:5434/central"
REPLICAS = ["http://localhost:8001", "http://localhost:8002"]
OPERATOR = {"Authorization": "Bearer dev-operator-token"}
STORE = {"Authorization": "Bearer dev-store-token-001"}
OUTSTANDING = "('ALLOCATED', 'PROVISIONED', 'ACTIVATED')"


@pytest.fixture(scope="module")
def central():
    compose("up", "-d", "--build", "--wait", "central-api-1", "central-api-2")
    engine = create_engine(CENTRAL_DB_URL)
    yield engine
    engine.dispose()


def new_card(balance: int, limit: int) -> str:
    card_id = f"GC-{uuid.uuid4().hex[:10]}"
    created = httpx.post(f"{REPLICAS[0]}/api/v1/gift-cards", headers=OPERATOR,
                         json={"gift_card_id": card_id, "currency": "INR", "overspend_limit_minor": limit})
    assert created.status_code == 201, created.text
    funded = httpx.post(f"{REPLICAS[1]}/api/v1/gift-cards/{card_id}/funding-lots", headers=OPERATOR,
                        json={"source_ref": f"PAY-{card_id}", "source": "PURCHASE", "amount_minor": balance,
                              "currency": "INR"})
    assert funded.status_code == 201, funded.text
    return card_id


async def spread(requests: list[tuple[str, dict]]) -> list[httpx.Response]:
    """Sends every (path, body) at once, alternating between the replicas."""
    async with httpx.AsyncClient(timeout=30) as client:
        return await asyncio.gather(*[client.post(f"{REPLICAS[i % 2]}{path}", headers=STORE, json=body)
                                      for i, (path, body) in enumerate(requests)])


def card_state(central, card_id: str) -> dict:
    """Read straight from the tables, independently of the application's own calculation."""
    with central.connect() as conn:
        return dict(conn.execute(text(f"""
            SELECT c.overspend_limit_minor AS h,
                   (SELECT coalesce(sum(amount_minor), 0) FROM gift_card_ledger_entries
                    WHERE gift_card_id = c.gift_card_id)::bigint AS b,
                   (SELECT coalesce(sum(funded_minor + overspend_minor), 0) FROM gift_card_permits
                    WHERE gift_card_id = c.gift_card_id AND state IN {OUTSTANDING})::bigint AS e,
                   (SELECT coalesce(sum(overspend_minor), 0) FROM gift_card_permits
                    WHERE gift_card_id = c.gift_card_id AND state IN {OUTSTANDING})::bigint AS risk
            FROM gift_cards c WHERE c.gift_card_id = :id
        """), {"id": card_id}).mappings().one())


def test_permits_requested_through_both_replicas_never_exceed_the_bound(central):
    card_id = new_card(10000, 2000)
    responses = asyncio.run(spread([(f"/api/v1/gift-cards/{card_id}/permits", {"amount_minor": 1500})] * 20))
    assert sorted(r.status_code for r in responses) == [201] * 8 + [422] * 12  # 8 x 1500 = B + H
    assert {r.json()["error"] for r in responses if r.status_code == 422} == {"INSUFFICIENT_CAPACITY"}
    state = card_state(central, card_id)
    assert (state["b"], state["e"], state["risk"]) == (10000, 12000, 2000)


def test_online_redemptions_through_both_replicas_spend_the_balance_once(central):
    card_id = new_card(3000, 0)
    responses = asyncio.run(spread([(f"/api/v1/gift-cards/{card_id}/redemptions",
                                     {"redemption_id": str(uuid.uuid4()), "bill_id": f"BILL-{i}",
                                      "bill_amount_minor": 2000, "amount_minor": 2000, "currency": "INR"})
                                    for i in range(2)]))
    assert sorted(r.json()["status"] for r in responses) == ["APPROVED", "DECLINED"]
    assert card_state(central, card_id)["b"] == 1000


def test_forty_cards_under_mixed_load_keep_every_invariant(central):
    """Permits and online redemptions for 40 cards at once, through both replicas."""
    rng = random.Random(7)
    cards = [new_card(rng.randint(1, 20) * 500, rng.choice([0, 500, 2000])) for _ in range(40)]
    requests = []
    for card_id in cards:
        for _ in range(rng.randint(2, 5)):
            requests.append((f"/api/v1/gift-cards/{card_id}/permits", {"amount_minor": rng.randint(1, 8) * 500}))
        requests.append((f"/api/v1/gift-cards/{card_id}/redemptions",
                         {"redemption_id": str(uuid.uuid4()), "bill_id": "BILL", "bill_amount_minor": 4000,
                          "amount_minor": rng.randint(1, 8) * 500, "currency": "INR"}))
    rng.shuffle(requests)
    responses = asyncio.run(spread(requests))
    assert all(r.status_code in (200, 201, 422) for r in responses), [r.text for r in responses if r.status_code >= 500]
    for card_id in cards:
        state = card_state(central, card_id)
        assert state["e"] <= state["b"] + state["h"], (card_id, state)        # A
        assert state["risk"] + max(0, -state["b"]) <= state["h"], (card_id, state)  # C
        assert state["b"] >= 0, (card_id, state)  # nothing offline was redeemed, and online never overspends
    with central.connect() as conn:
        over_reserved = conn.execute(text(f"""
            SELECT l.lot_id FROM gift_card_funding_lots l
            WHERE l.gift_card_id = ANY(:cards)
              AND (SELECT coalesce(sum(a.amount_minor), 0) FROM gift_card_permit_allocations a
                   JOIN gift_card_permits p USING (permit_id) WHERE a.lot_id = l.lot_id AND p.state IN {OUTSTANDING})
                > (SELECT coalesce(sum(amount_minor), 0) FROM gift_card_ledger_entries WHERE lot_id = l.lot_id)
        """), {"cards": cards}).scalars().all()
    assert not over_reserved  # B


EDGE = "http://localhost:8000"
TERMINAL = {"Authorization": "Bearer dev-token-001"}


@pytest.fixture(scope="module")
def whole_stack(central):
    compose("up", "-d", "--build", "--wait", "central-lb", "gift-card-worker", "store-edge", "store-sync-worker")
    yield central


def wait_for(condition, timeout: float = 60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := condition():
            return result
        time.sleep(0.5)
    raise TimeoutError(condition.__doc__)


def test_an_offline_payment_survives_a_store_restart_and_reconciles_once(whole_stack):
    """Permit from Central, QR and payment at the store while sync is down, store restart, then reconciliation."""
    card_id = new_card(3000, 2000)
    permit = httpx.post(f"{REPLICAS[0]}/api/v1/gift-cards/{card_id}/permits", headers=STORE, json={"amount_minor": 2500})
    assert permit.status_code == 201, permit.text
    assert httpx.post(f"{EDGE}/api/v1/gift-cards/permits", headers=TERMINAL, json=permit.json()).status_code == 201

    compose("stop", "store-sync-worker")  # the WAN is down: nothing reaches Central
    qr = httpx.post(f"{EDGE}/api/v1/gift-cards/triggers", headers=TERMINAL,
                    json={"gift_card_id": card_id, "bill_id": "BILL-E2E", "bill_amount_minor": 2000, "currency": "INR"})
    assert qr.status_code == 201, qr.text
    event_id = str(uuid.uuid4())
    body = {"event_id": event_id, "terminal_sequence": 1, "trigger": qr.json(), "user_ref": None,
            "bill_id": "BILL-E2E", "bill_amount_minor": 2000, "amount_minor": 2000}
    assert httpx.post(f"{EDGE}/api/v1/gift-cards/redemptions", headers=TERMINAL, json=body).status_code == 201

    compose("kill", "-s", "SIGKILL", "store-edge")
    compose("up", "-d", "--wait", "store-edge")
    assert httpx.post(f"{EDGE}/api/v1/gift-cards/redemptions", headers=TERMINAL, json=body).status_code == 200
    compose("up", "-d", "store-sync-worker")

    def reconciled():
        """the redemption to be reconciled at Central"""
        with whole_stack.connect() as conn:
            return conn.execute(text("""
                SELECT status, error_code FROM financial_event_processing WHERE event_id = :id
            """), {"id": event_id}).first()
    assert tuple(wait_for(reconciled)) == ("APPLIED", None)
    state = card_state(whole_stack, card_id)
    assert (state["b"], state["e"]) == (1000, 0)  # 2000 paid, the other 500 of the permit released
    with whole_stack.connect() as conn:
        assert conn.execute(text("""
            SELECT count(*) FROM gift_card_ledger_entries WHERE source_ref = :id
        """), {"id": event_id}).scalar_one() == 1
