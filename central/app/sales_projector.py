"""Turns the facts about one sale (the sale, its returns and voids) into ledger effects.

Pure functions only. The result depends on the set of facts, never on the order they arrived
in, so live processing and a rebuild from the event log produce the same totals.
"""
from dataclasses import dataclass
from datetime import date, datetime
from uuid import UUID

PENDING_REFERENCE, APPLIED, REJECTED, BLOCKED = "PENDING_REFERENCE", "APPLIED", "REJECTED", "BLOCKED"
CORRECTION = "_CORRECTION"


class Rejected(Exception):
    def __init__(self, code: str, detail: str):
        super().__init__(detail)
        self.code = code
        self.detail = detail


@dataclass(frozen=True)
class Sale:
    event_id: UUID
    store_id: str
    amount_minor: int
    currency: str
    occurred_at: datetime
    business_date: date


@dataclass(frozen=True)
class Action:
    event_id: UUID
    sale_event_id: UUID
    store_id: str
    action_type: str          # RETURN or VOID
    amount_minor: int | None  # None for a void
    currency: str | None      # None when the terminal did not send one
    occurred_at: datetime
    business_date: date


@dataclass(frozen=True)
class Effect:
    source_event_id: UUID
    sale_event_id: UUID
    store_id: str
    entry_type: str
    amount_minor: int  # signed: + adds to net sales
    currency: str
    occurred_at: datetime
    business_date: date  # economic: when it happened
    caused_by_event_id: UUID | None = None
    ledger_entry_id: int | None = None      # set once posted
    corrects_entry_id: int | None = None    # corrections only: the entry this one cancels
    correction_reason: str | None = None    # corrections only: why, e.g. RETURNS_EXCEED_SALE
    posting_business_date: date | None = None  # the day that receives it; decided by the ledger


@dataclass(frozen=True)
class Outcome:
    status: str
    error_code: str | None = None
    error_detail: str | None = None
    caused_by_event_id: UUID | None = None  # the other event behind this outcome, e.g. the void that wins


@dataclass
class Projection:
    case_status: str
    sale: Sale | None
    outcomes: dict[UUID, Outcome]  # for the sale event and every action
    effects: list[Effect]


def positive_int(value) -> bool:
    return type(value) is int and value > 0  # bool is a subclass of int; it is not money


def referenced_sale(event_type: str, payload: dict) -> UUID | None:
    """The sale a return or void names, if it names one that could exist."""
    try:
        return UUID(payload["sale_id"]) if event_type in ("return", "void") else None
    except (KeyError, TypeError, ValueError, AttributeError):
        return None


def reject_future(event: dict) -> None:
    if event.get("future_timestamp"):
        raise Rejected("FUTURE_EVENT_TIMESTAMP",
                       f"occurred_at {event['occurred_at']} is further ahead of Central's clock than allowed")


def parse_sale(event: dict) -> Sale:
    """`event` is an event_log row plus the currency, business_date and flags of its receipt context."""
    reject_future(event)
    payload = event["payload"]
    if not positive_int(payload.get("total_minor")):
        raise Rejected("INVALID_AMOUNT", f"total_minor must be a positive integer, got {payload.get('total_minor')!r}")
    if payload.get("currency") != event["currency"]:
        raise Rejected("CURRENCY_MISMATCH", f"sale currency {payload.get('currency')!r}, store uses {event['currency']}")
    return Sale(event["event_id"], event["store_id"], payload["total_minor"], payload["currency"], event["occurred_at"],
                event["business_date"])


def parse_action(event: dict) -> Action:
    reject_future(event)
    payload = event["payload"]
    sale_event_id = referenced_sale(event["event_type"], payload)
    if sale_event_id is None:
        raise Rejected("INVALID_REFERENCE", f"sale_id {payload.get('sale_id')!r} is not an event id")
    currency = payload.get("currency")
    if currency is not None and not isinstance(currency, str):
        raise Rejected("INVALID_CURRENCY", f"currency {currency!r}")
    amount = None
    if event["event_type"] == "return":
        amount = payload.get("amount_minor")
        if not positive_int(amount):
            raise Rejected("INVALID_AMOUNT", f"amount_minor must be a positive integer, got {amount!r}")
    return Action(event["event_id"], sale_event_id, event["store_id"], event["event_type"].upper(),
                  amount, currency, event["occurred_at"], event["business_date"])


def project(referenced: dict | None, actions: list[Action]) -> Projection:
    """Everything the ledger should hold for one sale, given every fact known about it.

    `referenced` is the event_log row whose event_id the actions name, or None if it has not arrived.
    """
    actions = sorted(actions, key=lambda a: (a.occurred_at, a.event_id))
    if referenced is None:
        return Projection("AWAITING_SALE", None, {a.event_id: Outcome(PENDING_REFERENCE) for a in actions}, [])
    if referenced["event_type"] != "sale":
        detail = f"{referenced['event_id']} is a {referenced['event_type']} event"
        return Projection("NOT_A_SALE", None, {a.event_id: Outcome(REJECTED, "NOT_A_SALE", detail) for a in actions}, [])
    try:
        sale = parse_sale(referenced)
    except Rejected as exc:
        outcomes = {referenced["event_id"]: Outcome(REJECTED, exc.code, exc.detail)}
        outcomes |= {a.event_id: Outcome(REJECTED, "SALE_REJECTED", exc.detail) for a in actions}
        return Projection("SALE_REJECTED", None, outcomes, [])

    outcomes = {sale.event_id: Outcome(APPLIED)}
    effects = [Effect(sale.event_id, sale.event_id, sale.store_id, "SALE", sale.amount_minor, sale.currency,
                      sale.occurred_at, sale.business_date)]

    eligible = []
    for action in actions:
        if action.store_id != sale.store_id:
            outcomes[action.event_id] = Outcome(REJECTED, "CROSS_STORE_REFERENCE",
                                                f"sale belongs to {sale.store_id}, not {action.store_id}")
        elif action.currency not in (None, sale.currency):
            outcomes[action.event_id] = Outcome(REJECTED, "CURRENCY_MISMATCH",
                                                f"{action.currency} against a {sale.currency} sale")
        else:
            eligible.append(action)

    # The earliest void (then lowest event_id) is the one that counts, whatever order they arrived in.
    voids = [a for a in eligible if a.action_type == "VOID"]
    void = voids[0] if voids else None
    for duplicate in voids[1:]:
        outcomes[duplicate.event_id] = Outcome(REJECTED, "DUPLICATE_VOID", f"sale already voided by {void.event_id}",
                                               caused_by_event_id=void.event_id)

    returns = [a for a in eligible if a.action_type == "RETURN"]
    returned = sum(r.amount_minor for r in returns)
    blocked = returned > sale.amount_minor
    for r in returns:
        if blocked:
            outcomes[r.event_id] = Outcome(BLOCKED, "RETURNS_EXCEED_SALE",
                                           f"returns total {returned}, sale is {sale.amount_minor}")
            continue
        outcomes[r.event_id] = Outcome(APPLIED)
        effects.append(Effect(r.event_id, sale.event_id, sale.store_id, "RETURN", -r.amount_minor, sale.currency,
                              r.occurred_at, r.business_date))
        if void:
            effects.append(Effect(r.event_id, sale.event_id, sale.store_id, "VOID_RETURN_REVERSAL", r.amount_minor,
                                  sale.currency, r.occurred_at, r.business_date,
                                  caused_by_event_id=void.event_id))
    if void:
        outcomes[void.event_id] = Outcome(APPLIED)
        effects.append(Effect(void.event_id, sale.event_id, sale.store_id, "VOID", -sale.amount_minor, sale.currency,
                              void.occurred_at, void.business_date))

    status = "VOIDED" if void else "RETURNS_BLOCKED" if blocked else "ACTIVE"
    return Projection(status, sale, outcomes, effects)


def correction(entry: Effect, reason: Outcome) -> Effect:
    """Cancels an entry the facts no longer support. It aims at the original's posting day; the original stays."""
    return Effect(entry.source_event_id, entry.sale_event_id, entry.store_id, entry.entry_type + CORRECTION,
                  -entry.amount_minor, entry.currency, entry.occurred_at, entry.business_date,
                  caused_by_event_id=reason.caused_by_event_id, corrects_entry_id=entry.ledger_entry_id,
                  correction_reason=reason.error_code, posting_business_date=entry.posting_business_date)


def missing_entries(projection: Projection, posted: list[Effect]) -> list[Effect]:
    """What to append so that the posted entries add up to the desired ones.

    Facts only accumulate, and once a return is blocked or a later void loses to an earlier one
    that never changes back, so every (source, type) is posted at most once and corrected at most once.
    """
    desired = projection.effects
    posted_keys = {(e.source_event_id, e.entry_type) for e in posted}
    desired_keys = {(e.source_event_id, e.entry_type) for e in desired}
    new = [e for e in desired if (e.source_event_id, e.entry_type) not in posted_keys]
    stale = [e for e in posted if not e.entry_type.endswith(CORRECTION)
             and (e.source_event_id, e.entry_type) not in desired_keys
             and (e.source_event_id, e.entry_type + CORRECTION) not in posted_keys]
    return new + [correction(e, projection.outcomes[e.source_event_id]) for e in stale]


TOTAL_COLUMNS = {"SALE": ("gross_sales_minor", 1), "RETURN": ("returns_minor", -1), "VOID": ("voids_minor", -1),
                 "VOID_RETURN_REVERSAL": ("void_return_reversals_minor", 1)}


def add_to_totals(totals: dict, entry: Effect) -> None:
    """Adds one ledger entry to {(store_id, business_date, currency): {column: minor units}}.

    Columns hold positive magnitudes; a correction subtracts from the column of the entry it corrects.
    """
    column, sign = TOTAL_COLUMNS[entry.entry_type.removesuffix(CORRECTION)]
    posting = entry.posting_business_date or entry.business_date
    day = totals.setdefault((entry.store_id, posting, entry.currency),
                            {c: 0 for c, _ in TOTAL_COLUMNS.values()}
                            | {"net_sales_minor": 0, "adjustment_count": 0, "adjustment_net_minor": 0})
    day[column] += sign * entry.amount_minor
    day["net_sales_minor"] += entry.amount_minor
    if posting != entry.business_date:  # already inside net: reported, never added again
        day["adjustment_count"] += 1
        day["adjustment_net_minor"] += entry.amount_minor
