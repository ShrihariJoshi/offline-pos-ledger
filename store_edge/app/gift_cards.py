"""Offline gift-card payments: permits Central signed for this store, one-time QR triggers, single use.

A permit is imported while Central is reachable. At the till the customer starts payment: the edge turns one
available permit into a trigger bound to this store, the bill and the customer, valid five minutes, signed with
this edge's key. Accepting the trigger consumes it and its permit and writes a giftcard_redeem event into the
same transaction, so the redemption reaches Central through the ordinary sync.
"""
import json
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.engine import Connection, RowMapping

from app import config, repository
from event_contract.envelope import EventEnvelope, canonical_timestamp
from event_contract.fingerprint import fingerprint
from event_contract.signing import private_key, public_key, sign, verify

# The store cannot see Central's business day, so it is stricter than Central's one-per-day rule.
ONE_REDEMPTION_WINDOW = timedelta(hours=25)


class Refused(Exception):
    def __init__(self, code: str, detail: str, status: int = 422):
        super().__init__(detail)
        self.code = code
        self.detail = detail
        self.status = status


def edge_now(conn: Connection) -> datetime:
    return conn.execute(text("SELECT clock_timestamp()")).scalar_one()


def import_permit(conn: Connection, claims: dict, signature: str) -> RowMapping:
    """Keeps a permit only if Central signed it for this store. Importing it again changes nothing."""
    if not verify(public_key(config.CENTRAL_PUBLIC_KEY), claims, signature):
        raise Refused("INVALID_PERMIT_SIGNATURE", "the permit is not signed by Central")
    if claims.get("store_id") != config.STORE_ID or claims.get("aud") != config.STORE_ID:
        raise Refused("WRONG_STORE", f"the permit is for {claims.get('store_id')}, this is {config.STORE_ID}")
    expires_at = datetime.fromisoformat(claims["expires_at"])
    if expires_at <= edge_now(conn):
        raise Refused("PERMIT_EXPIRED", f"the permit expired at {expires_at}")
    conn.execute(text("""
        INSERT INTO gift_card_permits (permit_id, gift_card_id, beneficiary_user_ref, max_minor, expires_at, claims,
                                       signature)
        VALUES (:permit_id, :gift_card_id, :beneficiary_user_ref, :max_minor, :expires_at, CAST(:claims AS jsonb),
                :signature)
        ON CONFLICT (permit_id) DO NOTHING
    """), {**claims, "expires_at": expires_at, "claims": json.dumps(claims), "signature": signature})
    return conn.execute(text("SELECT permit_id, gift_card_id, max_minor, state FROM gift_card_permits "
                             "WHERE permit_id = :id"), {"id": claims["permit_id"]}).mappings().one()


def create_trigger(conn: Connection, gift_card_id: str, user_ref: str | None, bill_id: str, bill_amount_minor: int,
                   currency: str) -> dict:
    """Activates one permit this customer may use and returns the signed five-minute QR claims."""
    now = edge_now(conn)
    # A trigger that expired unused never paid anything, so its permit can back a new one.
    conn.execute(text("""
        WITH expired AS (
            UPDATE gift_card_triggers SET state = 'CANCELLED'
            WHERE gift_card_id = :card AND state = 'ISSUED' AND expires_at < :now
            RETURNING permit_id)
        UPDATE gift_card_permits SET state = 'AVAILABLE' WHERE permit_id IN (SELECT permit_id FROM expired)
    """), {"card": gift_card_id, "now": now})
    # A permit carrying another customer's promotion is never offered; this customer's own promotion goes first.
    permit = conn.execute(text("""
        SELECT * FROM gift_card_permits
        WHERE gift_card_id = :card AND state = 'AVAILABLE' AND expires_at > :until
          AND (beneficiary_user_ref IS NULL OR beneficiary_user_ref = :user)
        ORDER BY beneficiary_user_ref IS NULL, max_minor DESC, permit_id
        LIMIT 1
        FOR UPDATE SKIP LOCKED
    """), {"card": gift_card_id, "user": user_ref, "until": now + timedelta(seconds=config.TRIGGER_TTL_SECONDS)}
    ).mappings().first()
    if permit is None:
        raise Refused("NO_PERMIT", f"no offline authorization for gift card {gift_card_id} at this store")
    if currency != permit["claims"]["currency"]:
        raise Refused("CURRENCY_MISMATCH", f"{currency} bill for a {permit['claims']['currency']} card")
    expires = now + timedelta(seconds=config.TRIGGER_TTL_SECONDS)
    claims = {"iss": config.STORE_ID, "aud": config.STORE_ID, "key_id": config.EDGE_KEY_ID,
              "trigger_id": str(uuid4()), "permit_id": str(permit["permit_id"]), "gift_card_id": gift_card_id,
              "store_id": config.STORE_ID, "user_ref": user_ref, "bill_id": bill_id,
              "bill_amount_minor": bill_amount_minor, "currency": currency,
              "max_redeem_minor": min(bill_amount_minor, permit["max_minor"]),
              "policy_version": permit["claims"]["policy_version"],
              "issued_at": canonical_timestamp(now), "expires_at": canonical_timestamp(expires)}
    signature = sign(private_key(config.EDGE_SIGNING_KEY), claims)
    conn.execute(text("UPDATE gift_card_permits SET state = 'ACTIVATED' WHERE permit_id = :id"),
                 {"id": permit["permit_id"]})
    conn.execute(text("""
        INSERT INTO gift_card_triggers (trigger_id, permit_id, gift_card_id, user_ref, claims, signature, expires_at)
        VALUES (:trigger_id, :permit_id, :gift_card_id, :user_ref, CAST(:claims AS jsonb), :signature, :expires)
    """), {**claims, "claims": json.dumps(claims), "signature": signature, "expires": expires})
    return {"claims": claims, "signature": signature}


def cancel_trigger(conn: Connection, trigger_id: UUID) -> None:
    """The bill or the customer changed: the trigger is void and its permit can back a new one."""
    trigger = conn.execute(text("SELECT * FROM gift_card_triggers WHERE trigger_id = :id FOR UPDATE"),
                           {"id": trigger_id}).mappings().first()
    if trigger is None or trigger["state"] != "ISSUED":
        raise Refused("TRIGGER_NOT_ISSUED", f"trigger {trigger_id} cannot be cancelled", 409)
    conn.execute(text("UPDATE gift_card_triggers SET state = 'CANCELLED' WHERE trigger_id = :id"), {"id": trigger_id})
    conn.execute(text("UPDATE gift_card_permits SET state = 'AVAILABLE' WHERE permit_id = :id"),
                 {"id": trigger["permit_id"]})


def redeem(conn: Connection, terminal_id: str, event_id: UUID, terminal_sequence: int, claims: dict, signature: str,
           user_ref: str | None, bill_id: str, bill_amount_minor: int, amount_minor: int) -> tuple[RowMapping, bool]:
    """Accepts a presented QR once. Returns the stored redemption event and whether it was stored before."""
    stored = conn.execute(text(f"SELECT {repository.RECEIPT_COLUMNS}, payload FROM events WHERE event_id = :id"),
                          {"id": event_id}).mappings().first()
    if stored:  # the terminal retrying after a lost response
        return stored, True
    if claims.get("store_id") != config.STORE_ID or claims.get("aud") != config.STORE_ID:
        raise Refused("WRONG_STORE", f"this QR was issued by {claims.get('store_id')}", 403)
    if not verify(private_key(config.EDGE_SIGNING_KEY).public_key(), claims, signature):
        raise Refused("INVALID_TRIGGER_SIGNATURE", "this QR was not issued by this store")
    trigger = conn.execute(text("SELECT * FROM gift_card_triggers WHERE trigger_id = :id FOR UPDATE"),
                           {"id": claims["trigger_id"]}).mappings().first()
    if trigger is None or trigger["claims"] != claims:
        raise Refused("UNKNOWN_TRIGGER", "this store never issued that QR")
    if trigger["state"] != "ISSUED":
        raise Refused("TRIGGER_ALREADY_USED", f"this QR is {trigger['state']}", 409)
    now = edge_now(conn)
    if now > trigger["expires_at"]:
        raise Refused("TRIGGER_EXPIRED", f"this QR expired at {trigger['expires_at']}")
    if (bill_id, bill_amount_minor, user_ref) != (claims["bill_id"], claims["bill_amount_minor"], claims["user_ref"]):
        raise Refused("BILL_CHANGED", "the bill or customer changed since the QR was made: cancel it and start again")
    if amount_minor > claims["max_redeem_minor"]:
        raise Refused("AMOUNT_EXCEEDS_AUTHORIZATION", f"{amount_minor} is above {claims['max_redeem_minor']}")
    if user_ref:
        conn.execute(text("SELECT pg_advisory_xact_lock(hashtext(:card), hashtext(:user))"),
                     {"card": claims["gift_card_id"], "user": user_ref})
        if conn.execute(text("""
            SELECT 1 FROM gift_card_triggers WHERE gift_card_id = :card AND user_ref = :user AND state = 'CONSUMED'
              AND consumed_at > :since
        """), {"card": claims["gift_card_id"], "user": user_ref, "since": now - ONE_REDEMPTION_WINDOW}).first():
            raise Refused("OFFLINE_LIMIT_REACHED", "this customer already paid offline with this card today", 409)

    permit = conn.execute(text("SELECT claims, signature FROM gift_card_permits WHERE permit_id = :id"),
                          {"id": trigger["permit_id"]}).mappings().one()
    evidence = {**claims, "aud": "central", "amount_minor": amount_minor, "consumed_at": canonical_timestamp(now)}
    event = EventEnvelope(event_id=event_id, store_id=config.STORE_ID, terminal_id=terminal_id,
                          terminal_sequence=terminal_sequence, event_type="giftcard_redeem", occurred_at=now,
                          schema_version=1, customer_id=user_ref,
                          payload={"permit": permit["claims"], "permit_signature": permit["signature"],
                                   "evidence": evidence,
                                   "evidence_signature": sign(private_key(config.EDGE_SIGNING_KEY), evidence)})
    repository.insert_event(conn, event, fingerprint(event))
    conn.execute(text("""
        UPDATE gift_card_triggers SET state = 'CONSUMED', consumed_at = :now, event_id = :event_id
        WHERE trigger_id = :id
    """), {"now": now, "event_id": event_id, "id": trigger["trigger_id"]})
    conn.execute(text("UPDATE gift_card_permits SET state = 'CONSUMED' WHERE permit_id = :id"),
                 {"id": trigger["permit_id"]})
    return conn.execute(text(f"SELECT {repository.RECEIPT_COLUMNS}, payload FROM events WHERE event_id = :id"),
                        {"id": event_id}).mappings().one(), False


def inventory(conn: Connection) -> dict:
    permits = conn.execute(text("SELECT state, count(*) FROM gift_card_permits GROUP BY 1")).all()
    triggers = conn.execute(text("SELECT state, count(*) FROM gift_card_triggers GROUP BY 1")).all()
    waiting = conn.execute(text("""
        SELECT count(*) FROM events WHERE event_type = 'giftcard_redeem' AND delivery_status <> 'DELIVERED'
    """)).scalar_one()
    return {"permits_by_state": dict(permits), "triggers_by_state": dict(triggers),
            "redemptions_waiting_for_central": waiting}
