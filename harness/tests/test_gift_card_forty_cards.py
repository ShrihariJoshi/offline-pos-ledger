"""P2 gift-card acceptance: 40 cards redeemed concurrently across 4 offline stores, overspend bounded and flagged.

Each offline store is played here as its edge would behave: it holds Central-signed permits, signs what it
consumed with its own edge key (registered in STORE_EDGE_KEYS), and keeps the events until the WAN returns.
Uploads then go through the normal batch API of both replicas, every batch twice, and the running
gift-card-worker reconciles them. Writes harness/reports/gift_card_40_card_report.json.
"""
import asyncio
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from sqlalchemy import text

from event_contract.envelope import canonical_timestamp
from event_contract.signing import private_key, sign
from harness.tests.stack import ROOT, compose
from harness.tests.test_gift_card_system import REPLICAS, card_state, central, new_card  # noqa: F401 (fixture)

# Development edge signing keys; their public halves are in docker-compose.yml STORE_EDGE_KEYS.
STORE_KEYS = {"STORE-001": "FVePIJM7USmyjNS5TuM2PGN+MyPV7JZab+b6geLcLSg=",
              "STORE-002": "6JydQC9MNvsxK5OKT1udDjtx2pBONiTwijfwCHYh+ao=",
              "STORE-003": "apLXluyIZlC/8yEcEoTGXRxhjV9MBhBCMuqkfMErIJQ=",
              "STORE-004": "m1V0Mi6K6ly+AVdIVEun7Xb6iLFzMovYANcis8ujZqY="}
TERMINALS = ["POS-001", "POS-002", "POS-003"]
REPORT = ROOT / "harness" / "reports" / "gift_card_40_card_report.json"


def auth(store_id: str) -> dict:
    return {"Authorization": f"Bearer dev-store-token-{store_id[-3:]}"}


async def post_all(requests: list[tuple[str, str, dict]]) -> list[httpx.Response]:
    """Sends every (store, path, body) at once, alternating between the replicas."""
    async with httpx.AsyncClient(timeout=60) as client:
        return await asyncio.gather(*[client.post(f"{REPLICAS[i % 2]}{path}", headers=auth(store), json=body)
                                      for i, (store, path, body) in enumerate(requests)])


def offline_redemption(permit: dict, terminal_id: str, sequence: int, amount: int) -> dict:
    """The giftcard_redeem event a store edge writes when a QR made from this permit is paid."""
    claims, store_id = permit["claims"], permit["claims"]["store_id"]
    now = datetime.now(timezone.utc)
    trigger = {"iss": store_id, "aud": store_id, "key_id": "edge-dev-1", "trigger_id": str(uuid.uuid4()),
               "permit_id": claims["permit_id"], "gift_card_id": claims["gift_card_id"], "store_id": store_id,
               "user_ref": None, "bill_id": f"BILL-{uuid.uuid4().hex[:8]}", "bill_amount_minor": claims["max_minor"],
               "currency": "INR", "max_redeem_minor": claims["max_minor"],
               "policy_version": claims["policy_version"], "issued_at": canonical_timestamp(now),
               "expires_at": canonical_timestamp(now + timedelta(minutes=5))}
    evidence = {**trigger, "aud": "central", "amount_minor": amount, "consumed_at": canonical_timestamp(now)}
    return {"event_id": str(uuid.uuid4()), "store_id": store_id, "terminal_id": terminal_id,
            "terminal_sequence": sequence, "event_type": "giftcard_redeem", "occurred_at": now.isoformat(),
            "schema_version": 1, "customer_id": None,
            "payload": {"permit": claims, "permit_signature": permit["signature"], "evidence": evidence,
                        "evidence_signature": sign(private_key(STORE_KEYS[store_id]), evidence)}}


def test_forty_cards_across_four_offline_stores_stay_within_their_overspend_limits(central):
    compose("up", "-d", "--build", "--wait", "central-lb", "gift-card-worker")
    rng = random.Random(40)
    stores = list(STORE_KEYS)
    cards = {new_card(rng.randint(2, 20) * 500, rng.choice([0, 500, 1000, 2000])): None for _ in range(40)}

    # 1-2. Every store asks for permits on every card at once; some are refused once E would pass B + H.
    asks = [(store, f"/api/v1/gift-cards/{card}/permits", {"amount_minor": rng.randint(2, 10) * 500})
            for card in cards for store in rng.sample(stores, rng.randint(2, 4))]
    rng.shuffle(asks)
    permits = [r.json() for r in asyncio.run(post_all(asks)) if r.status_code == 201]
    assert permits and all(p["claims"]["store_id"] in stores for p in permits)
    exposure = {card: card_state(central, card) for card in cards}  # E at its highest: nothing redeemed yet
    for card, state in exposure.items():
        assert state["e"] <= state["b"] + state["h"], (card, state)

    # 3. Online redemptions while those permits are still outstanding: only unreserved value may be spent.
    online = asyncio.run(post_all([
        (stores[0], f"/api/v1/gift-cards/{card}/redemptions",
         {"redemption_id": str(uuid.uuid4()), "bill_id": "BILL-ONLINE", "bill_amount_minor": 10000,
          "amount_minor": rng.randint(1, 6) * 500, "currency": "INR"}) for card in cards]))
    assert all(r.status_code == 200 for r in online), [r.text for r in online if r.status_code != 200]

    # 4-6. Central is unreachable: each store's terminals pay with every permit it holds, in full.
    sequences = {}
    held = {store: [] for store in stores}
    for permit in permits:
        store, terminal = permit["claims"]["store_id"], rng.choice(TERMINALS)
        sequences[store, terminal] = sequences.get((store, terminal), 0) + 1
        held[store].append(offline_redemption(permit, terminal, sequences[store, terminal],
                                              permit["claims"]["max_minor"]))

    # 7-8. The WAN is back: every store uploads in batches of 10. Each batch is retried under its own id
    # (a lost receipt) and its events are sent again in a second batch (a duplicate delivery), all at once.
    batches = [(store, events[i:i + 10]) for store, events in held.items() for i in range(0, len(events), 10)]
    deliveries = []
    for store, events in batches:
        first = {"batch_id": str(uuid.uuid4()), "store_id": store, "events": events}
        again = {"batch_id": str(uuid.uuid4()), "store_id": store, "events": events}
        deliveries += [(store, "/api/v1/events/batch", body) for body in (first, first, again)]
    uploads = asyncio.run(post_all(deliveries))
    assert all(r.status_code == 201 for r in uploads), [r.text for r in uploads if r.status_code != 201]
    event_ids = [e["event_id"] for events in held.values() for e in events]
    with central.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM event_log WHERE event_id::text = ANY(:ids)"),
                            {"ids": event_ids}).scalar_one() == len(event_ids)  # each stored once

    # 9. The gift-card-worker reconciles them.
    deadline = time.monotonic() + 180
    with central.connect() as conn:
        while True:
            outcomes = dict(conn.execute(text("""
                SELECT status, count(*) FROM financial_event_processing WHERE event_id::text = ANY(:ids) GROUP BY 1
            """), {"ids": event_ids}).all())
            if outcomes.get("APPLIED", 0) + outcomes.get("REJECTED", 0) == len(event_ids):
                break
            assert time.monotonic() < deadline, outcomes
            time.sleep(1)
            conn.rollback()
        entries = conn.execute(text("""
            SELECT count(*) FROM gift_card_ledger_entries WHERE source_ref = ANY(:ids)
        """), {"ids": event_ids}).scalar_one()
        incidents = dict(conn.execute(text("""
            SELECT event_id::text, balance_after_minor FROM gift_card_overspend_incidents WHERE event_id::text = ANY(:ids)
        """), {"ids": event_ids}).all())
        negative_after = conn.execute(text("""
            SELECT count(*) FROM gift_card_redemptions r WHERE r.redemption_id::text = ANY(:ids)
              AND (SELECT sum(amount_minor) FROM gift_card_ledger_entries e WHERE e.gift_card_id = r.gift_card_id
                   AND e.entry_id <= (SELECT max(entry_id) FROM gift_card_ledger_entries WHERE source_ref = r.redemption_id::text)) < 0
        """), {"ids": event_ids}).scalar_one()

    # 10. Every card: E <= B + H throughout, final balance >= -H, every negative balance flagged.
    final = {card: card_state(central, card) for card in cards}
    for card, state in final.items():
        assert state["b"] >= -state["h"], (card, state)
        assert state["e"] == 0, (card, state)  # every permit was consumed
    assert outcomes == {"APPLIED": len(event_ids)}
    assert entries >= len(event_ids)  # a payment may span several lots plus the overspend part
    assert len(incidents) == negative_after and all(after < 0 for after in incidents.values())

    report = {
        "cards": len(cards), "stores": len(stores), "terminals_per_store": len(TERMINALS),
        "permit_requests": len(asks), "permits_issued": len(permits), "permits_refused": len(asks) - len(permits),
        "online_redemptions_approved": sum(r.json()["status"] == "APPROVED" for r in online),
        "online_redemptions_declined": sum(r.json()["status"] == "DECLINED" for r in online),
        "offline_redemptions_successful": outcomes.get("APPLIED", 0),
        "offline_redemptions_rejected": outcomes.get("REJECTED", 0),
        "event_deliveries": 3 * len(event_ids), "duplicate_deliveries": 2 * len(event_ids),
        "overspend_incidents": len(incidents),
        "cards_ending_negative": sum(s["b"] < 0 for s in final.values()),
        "reconciliation_failures": len(event_ids) - outcomes.get("APPLIED", 0),
        "max_exposure_per_card": {c: {"E": s["e"], "B_plus_H": s["b"] + s["h"]} for c, s in exposure.items()},
        "max_overspend_per_card": {c: {"overspend": max(0, -s["b"]), "H": s["h"]} for c, s in final.items()},
        "invariants": {"E_le_B_plus_H": True, "final_balance_ge_minus_H": True, "every_negative_flagged": True},
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }
    REPORT.write_text(json.dumps(report, indent=2) + "\n")
