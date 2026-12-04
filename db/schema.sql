-- Offline-first POS ledger: schema v0 (draft, will change as we build).
-- All money is BIGINT minor units. No floating point anywhere.
--
-- Source of truth: event_log. Every other table is a projection that
-- `python -m app.rebuild` can truncate and recompute from event_log.

-- ---------------------------------------------------------------------------
-- Reference data
-- ---------------------------------------------------------------------------
CREATE TABLE stores (
    store_id    TEXT PRIMARY KEY,
    timezone    TEXT NOT NULL DEFAULT 'Asia/Kolkata'   -- day closes at 02:00 in this zone
);

-- ---------------------------------------------------------------------------
-- Source of truth: append-only event log
-- ---------------------------------------------------------------------------
-- Holds terminal events (sale, return, void, giftcard_redeem, loyalty_*)
-- and facts the central service decides (giftcard_issued, lease_granted,
-- lease_settled, day_closed), so a rebuild can reproduce every decision.
--
-- ingest_seq is the replay order. Writes for one store are serialized by a
-- per-store advisory lock, so per-store order is exact. Cross-store
-- interleaving does not change any store-scoped projection, and gift-card /
-- loyalty balances are sums of recorded decisions, so they are order-free.
CREATE TABLE event_log (
    ingest_seq      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id        UUID        NOT NULL UNIQUE,         -- exactly-once anchor
    event_type      TEXT        NOT NULL CHECK (event_type IN (
                        'sale', 'return', 'void', 'giftcard_redeem',
                        'loyalty_earn', 'loyalty_burn',
                        'giftcard_issued', 'lease_granted', 'lease_settled',
                        'day_closed')),
    store_id        TEXT,
    terminal_id     TEXT,
    terminal_seq    BIGINT,                              -- gap detection only
    occurred_at     TIMESTAMPTZ,                         -- terminal clock
    business_date   DATE,                                -- derived from occurred_at + store tz
    payload         JSONB       NOT NULL,
    payload_hash    TEXT        NOT NULL,                -- same id + different hash = conflict
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now()   -- informational, never used for logic
);
CREATE INDEX event_log_store_seq ON event_log (store_id, ingest_seq);
CREATE UNIQUE INDEX event_log_terminal_seq ON event_log (terminal_id, terminal_seq)
    WHERE terminal_id IS NOT NULL;

-- Nothing is silently dropped: invalid or conflicting events land here.
CREATE TABLE rejected_events (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id    TEXT,
    reason      TEXT        NOT NULL,
    raw         JSONB       NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Projections: sales ledger and store-day accounting
-- ---------------------------------------------------------------------------
CREATE TABLE sales (
    sale_id         UUID PRIMARY KEY,                    -- = event_id of the sale
    store_id        TEXT    NOT NULL,
    business_date   DATE    NOT NULL,
    amount_minor    BIGINT  NOT NULL CHECK (amount_minor >= 0),
    voided          BOOLEAN NOT NULL DEFAULT FALSE,
    returned_minor  BIGINT  NOT NULL DEFAULT 0 CHECK (returned_minor >= 0)
);

-- Voids and returns whose sale has not arrived yet ("parked").
CREATE TABLE pending_dependents (
    event_id    UUID PRIMARY KEY REFERENCES event_log (event_id),
    sale_id     UUID   NOT NULL,
    ingest_seq  BIGINT NOT NULL                          -- resolve in arrival order
);
CREATE INDEX pending_by_sale ON pending_dependents (sale_id);

CREATE TABLE business_days (
    store_id        TEXT NOT NULL,
    business_date   DATE NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('open', 'closed')),
    closed_total_minor BIGINT,                           -- frozen at close, never updated
    PRIMARY KEY (store_id, business_date)
);

-- Read model hashed by DoD5. Booked amounts per store-day.
CREATE TABLE store_day_totals (
    store_id            TEXT   NOT NULL,
    business_date       DATE   NOT NULL,
    sales_minor         BIGINT NOT NULL DEFAULT 0,
    returns_minor       BIGINT NOT NULL DEFAULT 0,
    voids_minor         BIGINT NOT NULL DEFAULT 0,
    adjustments_minor   BIGINT NOT NULL DEFAULT 0,
    net_minor           BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (store_id, business_date)
);

-- A late event's effect, booked into the day that was open when it arrived.
CREATE TABLE adjustments (
    adjustment_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_event_id UUID   NOT NULL UNIQUE REFERENCES event_log (event_id),
    store_id        TEXT   NOT NULL,
    target_date     DATE   NOT NULL,                     -- open day it is booked to
    original_date   DATE   NOT NULL,                     -- closed day it belongs to
    amount_minor    BIGINT NOT NULL
);

-- ---------------------------------------------------------------------------
-- Projections: gift cards
-- Invariant kept on every write: leased_outstanding_minor <= balance_minor + H
-- ---------------------------------------------------------------------------
CREATE TABLE giftcards (
    card_id                 TEXT PRIMARY KEY,
    balance_minor           BIGINT NOT NULL,             -- may go negative only via offline spend
    leased_outstanding_minor BIGINT NOT NULL DEFAULT 0,
    overspend_minor         BIGINT NOT NULL DEFAULT 0,   -- > 0 means flagged
    overspend_cap_minor     BIGINT NOT NULL              -- H (configurable)
);

CREATE TABLE giftcard_leases (
    lease_id        UUID PRIMARY KEY,
    card_id         TEXT        NOT NULL REFERENCES giftcards (card_id),
    terminal_id     TEXT        NOT NULL,
    amount_minor    BIGINT      NOT NULL CHECK (amount_minor > 0),
    spent_minor     BIGINT      NOT NULL DEFAULT 0,
    expires_at      TIMESTAMPTZ NOT NULL,
    status          TEXT        NOT NULL CHECK (status IN ('active', 'settled'))
);
-- At most one active lease per card per terminal.
CREATE UNIQUE INDEX one_active_lease ON giftcard_leases (card_id, terminal_id)
    WHERE status = 'active';

-- ---------------------------------------------------------------------------
-- Projections: loyalty
-- balance = sum(earn) - sum(burn) over distinct events -> order-independent
-- ---------------------------------------------------------------------------
CREATE TABLE loyalty_accounts (
    account_id      TEXT PRIMARY KEY,
    balance_points  BIGINT  NOT NULL DEFAULT 0,
    is_negative     BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE loyalty_policy_log (
    id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id      TEXT   NOT NULL,
    trigger_event_id UUID  NOT NULL REFERENCES event_log (event_id),
    balance_after   BIGINT NOT NULL,
    action          TEXT   NOT NULL                      -- e.g. 'went_negative'
);
