# Gift cards: funding lots, escrow, offline permits and reconciliation

Gift cards are stored-value accounts inside Central (`central/app/gift_cards.py`, migrations 0005 and 0006).
Stores pay offline with permits Central signed for them (`store_edge/app/gift_cards.py`, edge migration 0004).
Offline redemptions travel as `giftcard_redeem` events through the existing store sync and batch ingestion,
and are reconciled by `python -m app.gift_card_reconciliation` (the `gift-card-worker` service).

Built: M6.1 to M6.6 as listed in the milestone. Not built yet: permit provisioning acknowledgements, unused
permit release and revocation, and a drop-and-rebuild of the gift-card projections (see Limitations).

## Model

| Table | Holds | Mutable? |
|---|---|---|
| `gift_card_policies` | versioned rules: sources that may back permits, permit and trigger lifetimes, one offline redemption per customer, card, store and day | append |
| `gift_cards` | currency, `ACTIVE`/`FROZEN`, overspend limit H, policy version | status only |
| `gift_card_funding_lots` | one credit: source, amount, `PENDING`/`AVAILABLE`/`HELD`/`DISPUTED`/`REVERSED`, beneficiary scope and `beneficiary_user_ref`, transferability, online and offline eligibility, effective and expiry times | status only |
| `gift_card_ledger_entries` | `FUNDING`, `FUNDING_REVERSAL`, `ONLINE_REDEMPTION`, `OFFLINE_REDEMPTION`, each against a lot (or none for the overspend part of an offline redemption) | append-only (trigger) |
| `gift_card_permits` | one store-bound offline authorization: funded part, overspend part, state, signed claims | state only |
| `gift_card_permit_allocations` | which lots a permit reserves, how much, and for which customer | append-only |
| `gift_card_redemptions` | every online decision and every reconciled offline redemption, with its policy version | append |
| `gift_card_overspend_incidents` | every redemption that left a card negative | resolution only |
| `gift_card_control_events` | journal of every change above, in commit order per card | append-only |
| `store_day_gift_card_totals` | redeemed per store, business day and currency, with adjustments | closed days frozen (trigger) |

The card's balance B is the sum of its ledger entries; nothing stores it separately. A lot is credited
when it becomes `AVAILABLE` (at issuance, or later when it settles); a reversal debits what is left on it.

## Customer-bound value

A lot is `BEARER` (no `beneficiary_user_ref`, transferable) or `CUSTOMER_BOUND` (a non-null opaque
`beneficiary_user_ref`, never transferable). Promotions must be customer-bound; the database enforces all three
rules with check constraints. A card with ₹800 bearer value and a ₹200 promotion for customer A shows ₹1,000;
A may spend ₹1,000, anyone else ₹800. The card itself is never marked customer-bound.

The repository has no customer or loyalty identity service: the envelope carries only `customer_id`. The
`user_ref` that a store sends to Central is therefore taken as verified by the checkout before it arrives, and
the rule above is applied against the lot's own `beneficiary_user_ref`, never against a client-supplied scope.

## Eligibility and allocation order

A lot is usable when it is `AVAILABLE`, already effective, not expired, and the customer may use it.
`PENDING`, `HELD`, `DISPUTED` and `REVERSED` lots give no online value and no offline capacity. A lot backs
offline permits only if its source is in the policy's `offline_sources` (version 1: purchases and promotions,
not refunds), and only if it does not expire before the permit does.

Every redemption, permit and reconciliation takes value in one order (`usable_lots`):

1. earliest `expires_at` first, never-expiring last;
2. customer-bound before bearer value, so value that only one person can use goes first;
3. older lots first, then the lower `lot_id`.

## Escrow

For a card, E is what its outstanding permits (`ALLOCATED`, `PROVISIONED`, `ACTIVATED`) can still redeem:
their funded parts plus their overspend parts.

| Rule | Where it is enforced |
|---|---|
| A. `E <= B + H` | permit allocation, under the card row lock; repeated by a constraint trigger at commit |
| B. reserved(lot) <= remaining(lot), for lots not reversed | allocation takes only unreserved value; trigger |
| C. overspend reserved + max(0, -B) <= H | allocation; trigger |
| D. online spend <= min(customer's unreserved value, B - E) | online redemption; trigger (`E <= B` after an online debit) |
| E. customer-bound value only for its beneficiary | `Lot.available_to`; reconciliation checks the permit's beneficiary |
| F. one redemption per permit and per trigger | unique indexes on approved redemptions; reconciliation |

Every operation locks the card row (`SELECT ... FOR UPDATE`) before reading anything it decides on, so two
Central replicas serialise on the database. The trigger (`check_gift_card_escrow`) repeats A to C at commit
for any permit insert, even one written outside the application.

Worked example (problem statement): balance $30, H = $20.

| Step | Funded | Overspend | E | B + H |
|---|---:|---:|---:|---:|
| Store X asks for $25 | 25 | 0 | 25 | 50 |
| Store Y asks for $25 | 5 | 20 | 50 | 50 |
| Any further permit | refused | | | |
| Both redeem $25 offline | | | 0 | B = -20 |

The card ends at -$20, never lower, whichever upload arrives first. An overspend incident is recorded.

Online with offline escrow: balance ₹1,000 and ₹700 reserved for permits leaves ₹300 online; ₹400 is declined.

## Online redemption

```mermaid
sequenceDiagram
    participant S as Store / checkout
    participant C as Central (either replica)
    participant DB as PostgreSQL
    S->>C: POST /gift-cards/{id}/redemptions (redemption_id, user_ref, bill, amount)
    C->>DB: lock card row; same redemption_id? return its first decision
    C->>DB: receipt lock + today's business day FOR SHARE (M5)
    C->>DB: usable lots, escrow; available = min(customer's unreserved lots, B - E)
    alt amount <= available
        C->>DB: debit lots in allocation order, add to today's totals, journal
    else
        C->>DB: record DECLINED (no debit), journal
    end
    C-->>S: decision and the lots it used
```

`redemption_id` is the caller's idempotency key: a retry returns the first decision; a different request
under the same id is a 409.

## Offline permit provisioning

```mermaid
sequenceDiagram
    participant E as Store Edge (online)
    participant C as Central
    participant DB as PostgreSQL
    E->>C: POST /gift-cards/{id}/permits (amount, optional user_ref), store token
    C->>DB: lock card row, policy, usable offline lots, escrow
    C->>C: take lots in order, the rest from the overspend allowance; check A and C
    C->>C: sign claims with Central's Ed25519 key (permit id, card, store = audience, amounts, lot allocations, beneficiary, expiry, policy, key id)
    C->>DB: permit ALLOCATED + allocations + journal, one transaction
    C-->>E: claims and signature
```

A permit is bound to the store whose token requested it. It names a beneficiary only when it reserves that
customer's value; a permit without one carries bearer value only, so a store with no beneficiary evidence
cannot pay with a promotion. A disconnected store cannot obtain permits: allocation needs Central.

## Offline redemption and reconciliation

At the store (`store_edge/app/gift_cards.py`):

1. `POST /api/v1/gift-cards/permits` imports a permit bundle; only one Central signed for this store is kept.
2. `POST /api/v1/gift-cards/triggers`: the checkout starts payment with the card, the verified customer (if any),
   the bill and its amount. The edge activates one available permit this customer may use (their own
   promotion first, never another customer's), and returns the QR: claims signed with the edge's own key,
   bound to this store, the bill and the customer, valid five minutes, with
   `max_redeem_minor = min(bill, permit maximum)`. A new bill or customer means
   `POST /triggers/{id}/cancel` and a new QR; a trigger that expired unused frees its permit.
3. `POST /api/v1/gift-cards/redemptions`: the till presents the QR with its own `event_id`. In one transaction
   the edge locks the trigger row, checks store, signature, state, expiry on its own clock, bill, customer and
   amount, enforces one offline payment per customer and card in 25 hours (stricter than Central's one per
   business day, since the edge cannot see Central's day), marks the trigger and permit consumed, and writes
   the signed `giftcard_redeem` event into its existing `events` table. It answers only after commit; a retry
   with the same `event_id` returns the stored result. Two terminals presenting one QR: one wins, the other
   gets 409.

The event then rides the M3 batch sync unchanged. Central reconciles what it receives. The event payload is:

```json
{"permit": {...Central's claims...}, "permit_signature": "...",
 "evidence": {"trigger_id": "...", "permit_id": "...", "gift_card_id": "...", "store_id": "...", "user_ref": "...",
              "bill_id": "...", "bill_amount_minor": 1800, "currency": "INR", "max_redeem_minor": 1800,
              "amount_minor": 1000, "issued_at": "...", "expires_at": "...", "consumed_at": "...",
              "policy_version": 1, "iss": "...", "aud": "central", "key_id": "..."},
 "evidence_signature": "..."}
```

```mermaid
sequenceDiagram
    participant E as Store Edge
    participant C as Central ingestion
    participant W as gift-card-worker
    participant DB as PostgreSQL
    E->>C: batch with giftcard_redeem (existing batch id, event ids, fingerprints)
    C->>DB: events + financial_event_context (M5 receipt) + gift_cards job, one transaction
    W->>DB: claim job (SKIP LOCKED), events sorted by card
    W->>DB: lock card; already reconciled? done
    W->>W: verify permit = Central's signed copy, edge signature with the store's registered key, store, card, currency, amounts, beneficiary, trigger window, permit validity, single use, one per customer/card/store/day
    alt valid
        W->>DB: debit the permit's lots then its overspend part, permit CONSUMED (releases X - Y), redemption, incident if negative, day totals, journal
    else
        W->>DB: event kept, outcome REJECTED with the reason, journal entry on the card
    end
```

Rejection reasons are explicit: `UNKNOWN_GIFT_CARD`, `UNKNOWN_PERMIT`, `INVALID_PERMIT_SIGNATURE`,
`INVALID_EDGE_SIGNATURE`, `INVALID_EVIDENCE`, `WRONG_STORE`, `EVIDENCE_MISMATCH`, `AMOUNT_EXCEEDS_AUTHORIZATION`,
`BENEFICIARY_MISMATCH`, `TRIGGER_EXPIRED`, `PERMIT_EXPIRED`, `TRIGGER_ALREADY_USED`, `PERMIT_ALREADY_USED`,
`PERMIT_NOT_USABLE`, `OFFLINE_LIMIT_REACHED`, `FUTURE_EVENT_TIMESTAMP`.

Exactly once: a repeated event id never reaches the worker twice (ingestion idempotency), and the worker
skips an event it already reconciled. A new event id carrying a used trigger or permit is rejected as a replay.
The trigger window is checked on the Store Edge's signed times, so a redemption uploaded 6 or 48 hours later is
still accepted if it was consumed in time.

## Business days (M5)

Every redemption entry has a store, an `economic_business_date` and a `posting_business_date`:

- online: both are the store's current business day, locked `FOR SHARE` through `business_days.accept`;
- offline: economic from the event's receipt context, posting = max(economic, the day open when the batch was
  accepted). A redemption whose day had closed posts to the open day as an adjustment (`is_adjustment`), and
  `store_day_gift_card_totals` counts it in `adjustment_count` and `adjustment_redeemed_minor`.

The M5 trigger `reject_closed_day_write` guards both the ledger entries and the daily totals, so a closed day
cannot change. The close worker already waits for every pending job of batches accepted before the cutoff,
gift-card jobs included. Permit allocation is a control-plane action and posts nothing.

## Funding risk and reversals

Only `AVAILABLE` lots create capacity. `HELD` and `DISPUTED` lots stay in the balance but back nothing new.
A reversal debits what is left on the lot and keeps the history. It does not touch outstanding permits,
because the store holding one may be offline: the reservation stays counted, new permits are refused while
`E > B + H`, and the card's summary and metrics report the `exposure_shortfall_minor`. Should that permit be
redeemed, the card goes below -H and the incident is recorded as `LIMIT_EXCEEDED`. This is the company's
loss budget for funding that is reversed after allocation; holding new funding until it settles is the
control that keeps it small.

## Permit lifecycle

`ALLOCATED -> PROVISIONED -> ACTIVATED -> CONSUMED`, with terminal `EXPIRED_UNUSED`, `RELEASED`, `REVOKED`
and `RECONCILIATION_EXCEPTION`. At the store a permit is `AVAILABLE`, `ACTIVATED` (a live QR) or `CONSUMED`.
At Central, built so far: `ALLOCATED` at issue and `CONSUMED` at reconciliation, which
releases the unused X - Y in the same transaction. Central never releases a permit because its own clock
passed `expires_at`; release of an unused permit needs the store's confirmation, which is part of M6.3.

## Keys and threat model

- Central signs permits with Ed25519 (`GIFT_CARD_SIGNING_KEY`, `GIFT_CARD_KEY_ID`); stores verify with the
  public key. Each store edge has its own key; Central holds the public keys in `STORE_EDGE_KEYS`. No shared secret.
- Back-office calls need `OPERATOR_TOKEN`; store tokens can only request permits and redeem.
- The compose file carries development keys and tokens, like the existing development store tokens.
- A compromised store edge or a badly wrong store clock cannot be made trustworthy by a signature. Its loss is
  bounded by the permits it holds (at most B + H per card across all stores), and every redemption, rejection
  and incident is in the journal and in `/metrics` for anomaly detection.
- Metrics carry no card ids, customer references or key material.

## Metrics

`/metrics` → `gift_cards`: balances and funded and risk escrow by currency, permits by store and state,
negative-balance cards, cards at 80% or more of their overspend limit, cards with an exposure shortfall,
offline redemptions waiting and the oldest wait, offline rejections by reason (replays, wrong store,
beneficiary mismatches), online declines by reason, overspend incidents by resolution state.

## Tests

    (cd central && ../.venv/bin/pytest tests/test_gift_cards.py)        # escrow, races, reconciliation, M5
    (cd store_edge && ../.venv/bin/pytest tests/test_gift_cards.py)     # import, QR, single use, two terminals
    .venv/bin/python -m pytest harness/tests/test_gift_card_system.py  # both replicas, 40 cards, store to Central

The last harness test takes a permit from Central to the store, pays offline with the sync worker stopped,
SIGKILLs the store edge, retries the payment (200, same event), restarts sync, and checks that Central debited
exactly once and released the unused part of the permit.

## Limitations

- Permits reach the store through its import endpoint; the sync worker does not fetch them from Central yet.
- Permit provisioning, unused-permit release and revocation states exist in the schema but have no API yet, so
  an unused permit keeps its escrow until it is used (never released early, which is the safe direction).
- The edge's one-payment rule is 25 hours per customer and card; Central's is one per store business day.
- Permit allocation failures are returned to the caller and logged, not counted in metrics.
- The control-event journal records every change, but there is no command yet that drops and rebuilds the
  gift-card projections from it; the harness checks the invariants from the tables instead.
- The close hash covers sales totals only; gift-card day totals are frozen by the trigger but not hashed.
