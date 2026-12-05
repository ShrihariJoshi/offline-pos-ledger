"""Gift cards: stored-value accounts funded by lots, offline permits backed by escrow, exact online redemption.

B is a card's ledger balance, H its overspend limit and E what its outstanding permits can still redeem.
Every operation locks the card row first, so these checks and the rows they protect commit together:
  E <= B + H                        permits never promise more than the card holds plus its allowance
  reserved(lot) <= remaining(lot)   no lot is promised twice
  online spend <= B - E             online never touches reserved value or the overspend allowance
A constraint trigger in migration 0005 repeats them at commit.
"""
import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.engine import Connection, RowMapping

from app import business_days, config
from app.business_days import database_now
from app.sales_projector import APPLIED, REJECTED, Outcome, Rejected, positive_int, reject_future
from event_contract.envelope import canonical_timestamp
from event_contract.signing import private_key, public_key, sign, verify

OUTSTANDING = ("ALLOCATED", "PROVISIONED", "ACTIVATED")
LOT_TRANSITIONS = {"PENDING": {"AVAILABLE", "REVERSED"}, "AVAILABLE": {"HELD", "DISPUTED", "REVERSED"},
                   "HELD": {"AVAILABLE", "REVERSED"}, "DISPUTED": {"AVAILABLE", "REVERSED"}, "REVERSED": set()}


class GiftCardError(Exception):
    def __init__(self, code: str, detail: str):
        super().__init__(detail)
        self.code = code
        self.detail = detail


@dataclass(frozen=True)
class Lot:
    lot_id: UUID
    beneficiary_user_ref: str | None
    online_eligible: bool
    offline_eligible: bool
    remaining_minor: int  # credited, less what was spent or reversed
    reserved_minor: int   # promised to outstanding permits

    def available_to(self, user_ref: str | None) -> int:
        """Customer-bound value goes to its beneficiary only, whoever presents the card."""
        if self.beneficiary_user_ref not in (None, user_ref):
            return 0
        return max(0, self.remaining_minor - self.reserved_minor)


@dataclass(frozen=True)
class Escrow:
    balance_minor: int    # B
    funded_minor: int     # outstanding permits' reservations on lots
    overspend_minor: int  # outstanding permits' share of the overspend allowance

    @property
    def exposure_minor(self) -> int:  # E
        return self.funded_minor + self.overspend_minor


@dataclass(frozen=True)
class Day:
    store_id: str
    economic: date  # when it happened
    posting: date   # the open day that receives it: the economic day, or a later one if that has closed


def take(lots: list[Lot], amount: int, user_ref: str | None) -> list[tuple[Lot, int]]:
    """Up to `amount` from the lots this customer may use, in the order given."""
    taken = []
    for lot in lots:
        part = min(amount, lot.available_to(user_ref))
        if part:
            taken.append((lot, part))
            amount -= part
    return taken


def online_available(lots: list[Lot], escrow: Escrow, user_ref: str | None) -> int:
    from_lots = sum(lot.available_to(user_ref) for lot in lots if lot.online_eligible)
    return min(from_lots, max(0, escrow.balance_minor - escrow.exposure_minor))


def lock_card(conn: Connection, gift_card_id: str) -> RowMapping:
    card = conn.execute(text("SELECT * FROM gift_cards WHERE gift_card_id = :id FOR UPDATE"),
                        {"id": gift_card_id}).mappings().first()
    if card is None:
        raise GiftCardError("CARD_NOT_FOUND", f"no gift card {gift_card_id}")
    return card


def policy(conn: Connection, version: int) -> RowMapping:
    return conn.execute(text("SELECT * FROM gift_card_policies WHERE policy_version = :v"), {"v": version}).mappings().one()


def usable_lots(conn: Connection, gift_card_id: str, now: datetime, until: datetime) -> list[Lot]:
    """AVAILABLE lots in effect now and not expiring before `until`, in allocation order: earliest expiry first
    (never-expiring last), customer-bound before bearer value (which anyone may use), then oldest, then lot_id."""
    rows = conn.execute(text(f"""
        SELECT l.lot_id, l.beneficiary_user_ref, l.online_eligible, l.offline_eligible,
               (SELECT coalesce(sum(e.amount_minor), 0)::bigint FROM gift_card_ledger_entries e
                WHERE e.lot_id = l.lot_id) AS remaining_minor,
               (SELECT coalesce(sum(a.amount_minor), 0)::bigint FROM gift_card_permit_allocations a
                JOIN gift_card_permits p USING (permit_id)
                WHERE a.lot_id = l.lot_id AND p.state IN {OUTSTANDING}) AS reserved_minor
        FROM gift_card_funding_lots l
        WHERE l.gift_card_id = :id AND l.status = 'AVAILABLE' AND l.effective_at <= :now
          AND (l.expires_at IS NULL OR l.expires_at > :until)
        ORDER BY l.expires_at NULLS LAST, l.beneficiary_user_ref IS NULL, l.created_at, l.lot_id
    """), {"id": gift_card_id, "now": now, "until": until}).mappings()
    return [Lot(**row) for row in rows]


def escrow(conn: Connection, gift_card_id: str) -> Escrow:
    row = conn.execute(text(f"""
        SELECT (SELECT coalesce(sum(amount_minor), 0)::bigint FROM gift_card_ledger_entries
                WHERE gift_card_id = :id) AS balance_minor,
               coalesce(sum(funded_minor), 0)::bigint AS funded_minor,
               coalesce(sum(overspend_minor), 0)::bigint AS overspend_minor
        FROM gift_card_permits WHERE gift_card_id = :id AND state IN {OUTSTANDING}
    """), {"id": gift_card_id}).mappings().one()
    return Escrow(**row)


def record(conn: Connection, gift_card_id: str, event_type: str, payload: dict) -> None:
    conn.execute(text("""
        INSERT INTO gift_card_control_events (gift_card_id, event_type, payload)
        VALUES (:id, :type, CAST(:payload AS jsonb))
    """), {"id": gift_card_id, "type": event_type, "payload": json.dumps(payload, default=str, sort_keys=True)})


def post_entry(conn: Connection, card: RowMapping, lot_id: UUID | None, entry_type: str, amount: int,
               source_ref: str, day: Day | None = None) -> None:
    """Funding has no store or day; a redemption posts on its day like every other financial entry."""
    conn.execute(text("""
        INSERT INTO gift_card_ledger_entries (gift_card_id, currency, lot_id, entry_type, amount_minor, source_ref,
                                              store_id, economic_business_date, posting_business_date, is_adjustment)
        VALUES (:card, :currency, :lot, :type, :amount, :ref, :store_id, :economic, :posting, :adjustment)
        ON CONFLICT DO NOTHING
    """), {"card": card["gift_card_id"], "currency": card["currency"], "lot": lot_id, "type": entry_type,
           "amount": amount, "ref": source_ref, "store_id": day and day.store_id, "economic": day and day.economic,
           "posting": day and day.posting, "adjustment": bool(day and day.economic != day.posting)})


def add_to_day_totals(conn: Connection, day: Day, currency: str, mode: str, amount: int) -> None:
    adjustment = day.economic != day.posting
    conn.execute(text("""
        INSERT INTO store_day_gift_card_totals AS t (store_id, business_date, currency, online_redeemed_minor,
                                                     offline_redeemed_minor, adjustment_count, adjustment_redeemed_minor)
        VALUES (:store_id, :day, :currency, :online, :offline, :count, :adjusted)
        ON CONFLICT (store_id, business_date, currency) DO UPDATE SET
            online_redeemed_minor = t.online_redeemed_minor + excluded.online_redeemed_minor,
            offline_redeemed_minor = t.offline_redeemed_minor + excluded.offline_redeemed_minor,
            adjustment_count = t.adjustment_count + excluded.adjustment_count,
            adjustment_redeemed_minor = t.adjustment_redeemed_minor + excluded.adjustment_redeemed_minor,
            updated_at = now()
    """), {"store_id": day.store_id, "day": day.posting, "currency": currency,
           "online": amount if mode == "ONLINE" else 0, "offline": amount if mode == "OFFLINE" else 0,
           "count": int(adjustment), "adjusted": amount if adjustment else 0})


def create_card(conn: Connection, gift_card_id: str, currency: str, overspend_limit_minor: int) -> dict:
    created = conn.execute(text("""
        INSERT INTO gift_cards (gift_card_id, currency, status, overspend_limit_minor, policy_version)
        SELECT :id, :currency, 'ACTIVE', :limit, max(policy_version) FROM gift_card_policies
        ON CONFLICT DO NOTHING RETURNING gift_card_id
    """), {"id": gift_card_id, "currency": currency, "limit": overspend_limit_minor}).first()
    card = lock_card(conn, gift_card_id)
    if (card["currency"], card["overspend_limit_minor"]) != (currency, overspend_limit_minor):
        raise GiftCardError("CARD_CONFLICT", f"gift card {gift_card_id} already exists with other terms")
    if created:
        record(conn, gift_card_id, "CARD_CREATED", dict(card))
    return dict(card)


def issue_lot(conn: Connection, gift_card_id: str, source_ref: str, source: str, amount_minor: int, currency: str,
              status: str, beneficiary_user_ref: str | None = None, effective_at: datetime | None = None,
              expires_at: datetime | None = None) -> dict:
    """Adds value to a card. A lot credits the balance once it is AVAILABLE; promotions are customer-bound."""
    card = lock_card(conn, gift_card_id)
    if currency != card["currency"]:
        raise GiftCardError("CURRENCY_MISMATCH", f"{currency} lot for a {card['currency']} card")
    if source == "PROMOTION" and beneficiary_user_ref is None:
        raise GiftCardError("BENEFICIARY_REQUIRED", "promotional credit must name the customer it belongs to")
    stored = conn.execute(text("SELECT * FROM gift_card_funding_lots WHERE source_ref = :ref"),
                          {"ref": source_ref}).mappings().first()
    if stored:
        if (stored["gift_card_id"], stored["source"], stored["amount_minor"], stored["beneficiary_user_ref"]) != (
                gift_card_id, source, amount_minor, beneficiary_user_ref):
            raise GiftCardError("LOT_CONFLICT", f"source_ref {source_ref} already funded something else")
        return dict(stored)

    now = database_now(conn)
    rules = policy(conn, card["policy_version"])
    lot = {"lot_id": uuid4(), "gift_card_id": gift_card_id, "currency": currency, "source_ref": source_ref,
           "source": source, "amount_minor": amount_minor, "status": status,
           "beneficiary_scope": "CUSTOMER_BOUND" if beneficiary_user_ref else "BEARER",
           "beneficiary_user_ref": beneficiary_user_ref, "transferable": beneficiary_user_ref is None,
           "online_eligible": True, "offline_eligible": source in rules["offline_sources"],
           "effective_at": effective_at or now, "expires_at": expires_at, "policy_version": rules["policy_version"]}
    conn.execute(text(f"INSERT INTO gift_card_funding_lots ({', '.join(lot)}) VALUES ({', '.join(':' + k for k in lot)})"),
                 lot)
    record(conn, gift_card_id, "LOT_ISSUED", lot)
    if status == "AVAILABLE":
        post_entry(conn, card, lot["lot_id"], "FUNDING", amount_minor, source_ref)
    return lot


def change_lot_status(conn: Connection, gift_card_id: str, lot_id: UUID, status: str) -> dict:
    """Settles, holds or reverses funding. A reversal takes back only what is left on the lot, and leaves
    outstanding permits alone: a disconnected store may still hold one. The shortfall stays visible."""
    card = lock_card(conn, gift_card_id)
    lot = conn.execute(text("SELECT * FROM gift_card_funding_lots WHERE lot_id = :lot AND gift_card_id = :card"),
                       {"lot": lot_id, "card": gift_card_id}).mappings().first()
    if lot is None:
        raise GiftCardError("LOT_NOT_FOUND", f"no lot {lot_id} on gift card {gift_card_id}")
    if status != lot["status"]:
        if status not in LOT_TRANSITIONS[lot["status"]]:
            raise GiftCardError("INVALID_TRANSITION", f"lot {lot_id} cannot go from {lot['status']} to {status}")
        conn.execute(text("UPDATE gift_card_funding_lots SET status = :status WHERE lot_id = :lot"),
                     {"status": status, "lot": lot_id})
        if status == "AVAILABLE":
            post_entry(conn, card, lot_id, "FUNDING", lot["amount_minor"], lot["source_ref"])
        if status == "REVERSED":
            remaining = conn.execute(text("""
                SELECT coalesce(sum(amount_minor), 0)::bigint FROM gift_card_ledger_entries WHERE lot_id = :lot
            """), {"lot": lot_id}).scalar_one()
            if remaining > 0:
                post_entry(conn, card, lot_id, "FUNDING_REVERSAL", -remaining, lot["source_ref"])
        record(conn, gift_card_id, "LOT_STATUS_CHANGED", {"lot_id": lot_id, "from": lot["status"], "to": status})
    return summary(conn, gift_card_id)


def summary(conn: Connection, gift_card_id: str, user_ref: str | None = None) -> dict:
    card = conn.execute(text("SELECT * FROM gift_cards WHERE gift_card_id = :id"), {"id": gift_card_id}).mappings().first()
    if card is None:
        raise GiftCardError("CARD_NOT_FOUND", f"no gift card {gift_card_id}")
    now = database_now(conn)
    lots = usable_lots(conn, gift_card_id, now, now)
    held = escrow(conn, gift_card_id)
    limit = card["overspend_limit_minor"]
    return {"gift_card_id": gift_card_id, "currency": card["currency"], "status": card["status"],
            "user_ref": user_ref, "balance_minor": held.balance_minor, "overspend_limit_minor": limit,
            "funded_escrow_minor": held.funded_minor, "risk_escrow_minor": held.overspend_minor,
            "online_available_minor": online_available(lots, held, user_ref),
            "offline_eligible_minor": sum(lot.available_to(user_ref) for lot in lots if lot.offline_eligible),
            # Reversed funding behind permits a store still holds: the loss the escrow can no longer cover.
            "exposure_shortfall_minor": max(0, held.exposure_minor - held.balance_minor - limit)}


def allocate_permit(conn: Connection, gift_card_id: str, store_id: str, amount_minor: int,
                    user_ref: str | None = None) -> dict:
    """Reserves up to `amount_minor` for one offline redemption at one store: lots first, then the
    overspend allowance. Customer-bound value is reserved only for a permit naming its beneficiary."""
    card = lock_card(conn, gift_card_id)
    if card["status"] != "ACTIVE":
        raise GiftCardError("CARD_NOT_ACTIVE", f"gift card {gift_card_id} is {card['status']}")
    rules = policy(conn, card["policy_version"])
    now = database_now(conn)
    expires = now + timedelta(seconds=rules["permit_ttl_seconds"])
    lots = [lot for lot in usable_lots(conn, gift_card_id, now, expires) if lot.offline_eligible]
    funded = take(lots, amount_minor, user_ref)
    overspend = amount_minor - sum(part for _, part in funded)
    held = escrow(conn, gift_card_id)
    limit = card["overspend_limit_minor"]
    risk_left = limit - held.overspend_minor - max(0, -held.balance_minor)
    if overspend > risk_left or held.exposure_minor + amount_minor > held.balance_minor + limit:
        raise GiftCardError("INSUFFICIENT_CAPACITY",
                            f"gift card {gift_card_id} cannot back {amount_minor} more offline: balance "
                            f"{held.balance_minor}, escrow {held.exposure_minor}, overspend limit {limit}")

    permit_id = uuid4()
    claims = {"iss": "central", "aud": store_id, "key_id": config.GIFT_CARD_KEY_ID, "permit_id": str(permit_id),
              "gift_card_id": gift_card_id, "store_id": store_id, "currency": card["currency"],
              "funded_minor": amount_minor - overspend, "overspend_minor": overspend, "max_minor": amount_minor,
              "beneficiary_user_ref": next((lot.beneficiary_user_ref for lot, _ in funded if lot.beneficiary_user_ref),
                                           None),
              "allocations": [{"lot_id": str(lot.lot_id), "amount_minor": part,
                               "beneficiary_user_ref": lot.beneficiary_user_ref} for lot, part in funded],
              "policy_version": card["policy_version"], "issued_at": canonical_timestamp(now),
              "expires_at": canonical_timestamp(expires)}
    signature = sign(private_key(config.GIFT_CARD_SIGNING_KEY), claims)
    conn.execute(text("""
        INSERT INTO gift_card_permits (permit_id, gift_card_id, currency, store_id, beneficiary_user_ref, funded_minor,
                                       overspend_minor, state, policy_version, issued_at, expires_at, claims, key_id,
                                       signature)
        VALUES (:permit_id, :gift_card_id, :currency, :store_id, :beneficiary_user_ref, :funded_minor,
                :overspend_minor, 'ALLOCATED', :policy_version, :issued_at, :expires_at, CAST(:claims AS jsonb),
                :key_id, :signature)
    """), {**claims, "issued_at": now, "expires_at": expires, "claims": json.dumps(claims), "signature": signature})
    if funded:
        conn.execute(text("""
            INSERT INTO gift_card_permit_allocations (permit_id, lot_id, amount_minor, beneficiary_user_ref)
            VALUES (:permit_id, :lot_id, :amount_minor, :beneficiary_user_ref)
        """), [{"permit_id": permit_id, **allocation} for allocation in claims["allocations"]])
    record(conn, gift_card_id, "PERMIT_ALLOCATED", {"claims": claims, "signature": signature})
    return {"claims": claims, "signature": signature}


def redeem_online(conn: Connection, gift_card_id: str, redemption_id: UUID, store_id: str, user_ref: str | None,
                  bill_id: str, bill_amount_minor: int, amount_minor: int, currency: str) -> dict:
    """Exact: approved only if this customer's unreserved value covers the whole amount, never on credit.
    Retrying a redemption_id returns its first decision."""
    card = lock_card(conn, gift_card_id)
    request = {"gift_card_id": gift_card_id, "mode": "ONLINE", "store_id": store_id, "user_ref": user_ref,
               "bill_id": bill_id, "bill_amount_minor": bill_amount_minor, "amount_minor": amount_minor,
               "currency": currency}
    stored = conn.execute(text("SELECT * FROM gift_card_redemptions WHERE redemption_id = :id"),
                          {"id": redemption_id}).mappings().first()
    if stored:
        if any(stored[key] != value for key, value in request.items()):
            raise GiftCardError("REDEMPTION_CONFLICT", f"redemption_id {redemption_id} was used for another request")
        return redemption(conn, stored)
    if currency != card["currency"]:
        raise GiftCardError("CURRENCY_MISMATCH", f"{currency} redemption on a {card['currency']} card")
    if amount_minor > bill_amount_minor:
        raise GiftCardError("AMOUNT_EXCEEDS_BILL", f"{amount_minor} is more than the bill of {bill_amount_minor}")

    receipt = business_days.accept(conn, store_id, [])  # locks today's business day until commit
    today = business_days.business_date(receipt.received_at, receipt.versions)
    day = Day(store_id, today, today)
    now = database_now(conn)
    lots = [lot for lot in usable_lots(conn, gift_card_id, now, now) if lot.online_eligible]
    available = online_available(lots, escrow(conn, gift_card_id), user_ref)
    reason = ("CARD_NOT_ACTIVE" if card["status"] != "ACTIVE"
              else "INSUFFICIENT_FUNDS" if amount_minor > available else None)
    stored = conn.execute(text("""
        INSERT INTO gift_card_redemptions (redemption_id, gift_card_id, mode, store_id, user_ref, bill_id,
                                           bill_amount_minor, currency, amount_minor, status, decline_reason,
                                           policy_version, economic_business_date)
        VALUES (:redemption_id, :gift_card_id, :mode, :store_id, :user_ref, :bill_id, :bill_amount_minor, :currency,
                :amount_minor, :status, :reason, :policy_version, :day)
        RETURNING *
    """), {**request, "redemption_id": redemption_id, "status": "DECLINED" if reason else "APPROVED",
           "reason": reason, "policy_version": card["policy_version"], "day": today}).mappings().one()
    if not reason:
        for lot, part in take(lots, amount_minor, user_ref):
            post_entry(conn, card, lot.lot_id, "ONLINE_REDEMPTION", -part, str(redemption_id), day)
        add_to_day_totals(conn, day, currency, "ONLINE", amount_minor)
    record(conn, gift_card_id, "ONLINE_REDEMPTION", dict(stored))
    return redemption(conn, stored)


def redemption(conn: Connection, stored: RowMapping) -> dict:
    allocations = conn.execute(text("""
        SELECT lot_id, -amount_minor AS amount_minor FROM gift_card_ledger_entries
        WHERE source_ref = :ref AND entry_type LIKE '%REDEMPTION' ORDER BY entry_id
    """), {"ref": str(stored["redemption_id"])}).mappings()
    return {"redemption_id": stored["redemption_id"], "status": stored["status"],
            "decline_reason": stored["decline_reason"], "amount_minor": stored["amount_minor"],
            "allocations": [dict(a) for a in allocations]}


def card_of(event: dict) -> str:
    """The gift card an uploaded redemption names, or '' if its permit is unreadable."""
    claims = event["payload"].get("permit")
    return str(claims.get("gift_card_id")) if isinstance(claims, dict) else ""


def reconcile_offline(conn: Connection, event: dict) -> Outcome:
    """Charges one uploaded offline redemption to its permit, or says why not. Applying it again changes nothing.

    A permit for X that paid Y is consumed: the Y is debited and the X - Y it reserved is released.
    """
    if conn.execute(text("SELECT 1 FROM gift_card_redemptions WHERE redemption_id = :id"),
                    {"id": event["event_id"]}).first():
        return Outcome(APPLIED)
    card = conn.execute(text("SELECT * FROM gift_cards WHERE gift_card_id = :id FOR UPDATE"),
                        {"id": card_of(event)}).mappings().first()
    try:
        if card is None:
            raise Rejected("UNKNOWN_GIFT_CARD", f"no gift card {card_of(event)!r}")
        permit, evidence = offline_evidence(conn, card, event)
    except Rejected as exc:
        if card:  # replays and forgeries stay on the card's record
            record(conn, card["gift_card_id"], "OFFLINE_REDEMPTION_REJECTED",
                   {"event_id": event["event_id"], "store_id": event["store_id"], "error_code": exc.code,
                    "detail": exc.detail})
        return Outcome(REJECTED, exc.code, exc.detail)

    amount, claims = evidence["amount_minor"], permit["claims"]
    charges, left = [], amount
    for allocation in claims["allocations"]:  # the permit's lots first, in the order they were reserved
        part = min(left, allocation["amount_minor"])
        if part:
            charges.append((UUID(allocation["lot_id"]), part))
            left -= part
    if left:
        charges.append((None, left))  # the permit's share of the overspend allowance
    day = Day(event["store_id"], event["business_date"], max(event["business_date"], event["received_business_date"]))
    before = escrow(conn, card["gift_card_id"]).balance_minor
    for lot_id, part in charges:
        post_entry(conn, card, lot_id, "OFFLINE_REDEMPTION", -part, str(event["event_id"]), day)
    conn.execute(text("UPDATE gift_card_permits SET state = 'CONSUMED' WHERE permit_id = :id"),
                 {"id": permit["permit_id"]})
    conn.execute(text("""
        INSERT INTO gift_card_redemptions (redemption_id, gift_card_id, mode, store_id, user_ref, bill_id,
                                           bill_amount_minor, currency, amount_minor, status, policy_version,
                                           permit_id, trigger_id, economic_business_date)
        VALUES (:event_id, :gift_card_id, 'OFFLINE', :store_id, :user_ref, :bill_id, :bill_amount_minor, :currency,
                :amount_minor, 'APPROVED', :policy_version, :permit_id, :trigger_id, :day)
    """), {"user_ref": None, **evidence, "event_id": event["event_id"], "policy_version": claims["policy_version"],
           "permit_id": permit["permit_id"], "day": day.economic})
    after = before - amount
    if after < 0:  # flagged even within the limit; beyond it only if funding behind a permit was reversed
        conn.execute(text("""
            INSERT INTO gift_card_overspend_incidents (gift_card_id, event_id, permit_id, trigger_id, store_id,
                amount_minor, balance_before_minor, balance_after_minor, overspend_limit_minor, economic_business_date,
                reason)
            VALUES (:card, :event_id, :permit_id, :trigger_id, :store_id, :amount, :before, :after, :limit, :day, :reason)
        """), {"card": card["gift_card_id"], "event_id": event["event_id"], "permit_id": permit["permit_id"],
               "trigger_id": evidence["trigger_id"], "store_id": day.store_id, "amount": amount, "before": before,
               "after": after, "limit": card["overspend_limit_minor"], "day": day.economic,
               "reason": "LIMIT_EXCEEDED" if after < -card["overspend_limit_minor"] else "NEGATIVE_BALANCE"})
    add_to_day_totals(conn, day, card["currency"], "OFFLINE", amount)
    record(conn, card["gift_card_id"], "OFFLINE_REDEMPTION_RECONCILED",
           {"event_id": event["event_id"], "permit_id": permit["permit_id"], "trigger_id": evidence["trigger_id"],
            "amount_minor": amount, "released_minor": claims["max_minor"] - amount, "charges": charges,
            "economic_business_date": day.economic, "posting_business_date": day.posting})
    return Outcome(APPLIED)


def instant(value) -> datetime:
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        raise Rejected("INVALID_EVIDENCE", f"{value!r} is not a timestamp") from None


def offline_evidence(conn: Connection, card: RowMapping, event: dict) -> tuple[RowMapping, dict]:
    """The permit Central signed and the consumption the store edge signed, checked against each other."""
    reject_future(event)
    payload = event["payload"]
    claims, evidence = payload["permit"], payload.get("evidence")
    if not isinstance(evidence, dict):
        raise Rejected("INVALID_EVIDENCE", "the store's signed consumption evidence is missing")
    permit = conn.execute(text("SELECT * FROM gift_card_permits WHERE permit_id::text = :id"),
                          {"id": str(claims.get("permit_id"))}).mappings().first()
    if permit is None:
        raise Rejected("UNKNOWN_PERMIT", f"Central never issued permit {claims.get('permit_id')!r}")
    central_key = private_key(config.GIFT_CARD_SIGNING_KEY).public_key()
    if claims != permit["claims"] or not verify(central_key, claims, str(payload.get("permit_signature"))):
        raise Rejected("INVALID_PERMIT_SIGNATURE", f"permit {permit['permit_id']} is not the one Central signed")
    edge_key = config.STORE_EDGE_KEYS.get(event["store_id"])
    if edge_key is None or not verify(public_key(edge_key), evidence, str(payload.get("evidence_signature"))):
        raise Rejected("INVALID_EDGE_SIGNATURE", f"evidence is not signed by {event['store_id']}'s registered key")
    if not all(isinstance(evidence.get(k), str) and evidence[k] for k in ("trigger_id", "bill_id")):
        raise Rejected("INVALID_EVIDENCE", "the evidence must name its trigger and bill")
    if not permit["store_id"] == evidence.get("store_id") == event["store_id"]:
        raise Rejected("WRONG_STORE", f"permit {permit['permit_id']} belongs to {permit['store_id']}")
    if (evidence.get("permit_id"), evidence.get("gift_card_id"), evidence.get("currency")) != (
            claims["permit_id"], claims["gift_card_id"], claims["currency"]):
        raise Rejected("EVIDENCE_MISMATCH", "the evidence names another permit, card or currency")
    amount, maximum, bill = (evidence.get(k) for k in ("amount_minor", "max_redeem_minor", "bill_amount_minor"))
    if not (positive_int(amount) and positive_int(maximum) and positive_int(bill)
            and amount <= maximum <= min(bill, claims["max_minor"])):
        raise Rejected("AMOUNT_EXCEEDS_AUTHORIZATION", f"{amount!r} against a maximum of {maximum!r}, "
                                                       f"a bill of {bill!r} and a permit for {claims['max_minor']}")
    if permit["beneficiary_user_ref"] and evidence.get("user_ref") != permit["beneficiary_user_ref"]:
        raise Rejected("BENEFICIARY_MISMATCH", "the permit's customer-bound value belongs to another customer")
    issued, expires, consumed = (instant(evidence.get(k)) for k in ("issued_at", "expires_at", "consumed_at"))
    rules = policy(conn, claims["policy_version"])
    if not issued <= consumed <= expires or expires - issued > timedelta(seconds=rules["trigger_ttl_seconds"]):
        raise Rejected("TRIGGER_EXPIRED", f"consumed at {consumed}, trigger valid {issued} to {expires}")
    skew = timedelta(seconds=config.FUTURE_EVENT_TOLERANCE_SECONDS)  # the store's clock against Central's
    if not permit["issued_at"] - skew <= consumed <= permit["expires_at"] + skew:
        raise Rejected("PERMIT_EXPIRED", f"consumed at {consumed}, permit valid {permit['issued_at']} "
                                         f"to {permit['expires_at']}")
    used = conn.execute(text("""
        SELECT trigger_id = :trigger AS same_trigger FROM gift_card_redemptions
        WHERE status = 'APPROVED' AND (permit_id = :permit OR trigger_id = :trigger)
    """), {"permit": permit["permit_id"], "trigger": str(evidence.get("trigger_id"))}).first()
    if used:
        raise Rejected("TRIGGER_ALREADY_USED" if used.same_trigger else "PERMIT_ALREADY_USED",
                       "a replay: this authorization already paid for another redemption")
    if permit["state"] not in OUTSTANDING:
        raise Rejected("PERMIT_NOT_USABLE", f"permit {permit['permit_id']} is {permit['state']}")
    if rules["one_offline_redemption_per_day"] and evidence.get("user_ref") and conn.execute(text("""
            SELECT 1 FROM gift_card_redemptions
            WHERE mode = 'OFFLINE' AND status = 'APPROVED' AND gift_card_id = :card AND user_ref = :user
              AND store_id = :store AND economic_business_date = :day
        """), {"card": card["gift_card_id"], "user": evidence["user_ref"], "store": event["store_id"],
               "day": event["business_date"]}).first():
        raise Rejected("OFFLINE_LIMIT_REACHED", "one offline redemption per customer, card, store and day")
    return permit, evidence
