-- All money is BIGINT minor units. event_log is the source of truth;
-- every other table is a projection rebuilt from it.

CREATE TABLE event_log (
    ingest_seq      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id        UUID        NOT NULL UNIQUE,
    event_type      TEXT        NOT NULL,
    store_id        TEXT,
    terminal_id     TEXT,
    terminal_seq    BIGINT,
    occurred_at     TIMESTAMPTZ,
    business_date   DATE,
    payload         JSONB       NOT NULL,
    payload_hash    TEXT        NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX event_log_store_seq ON event_log (store_id, ingest_seq);
CREATE INDEX event_log_terminal_seq ON event_log (terminal_id, terminal_seq);

CREATE TABLE rejected_events (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id    TEXT,
    reason      TEXT        NOT NULL,
    raw         JSONB       NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE sales (
    sale_id         UUID PRIMARY KEY,
    store_id        TEXT    NOT NULL,
    business_date   DATE    NOT NULL,
    amount_minor    BIGINT  NOT NULL CHECK (amount_minor > 0),
    voided          BOOLEAN NOT NULL DEFAULT FALSE,
    returned_minor  BIGINT  NOT NULL DEFAULT 0 CHECK (returned_minor >= 0)
);

CREATE TABLE pending_dependents (
    event_id    UUID   PRIMARY KEY REFERENCES event_log (event_id),
    sale_id     UUID   NOT NULL,
    store_id    TEXT   NOT NULL,
    ingest_seq  BIGINT NOT NULL
);
CREATE INDEX pending_by_sale ON pending_dependents (sale_id, store_id);

CREATE TABLE store_day_totals (
    store_id            TEXT   NOT NULL,
    business_date       DATE   NOT NULL,
    sales_minor         BIGINT NOT NULL DEFAULT 0,
    returns_minor       BIGINT NOT NULL DEFAULT 0,
    voids_minor         BIGINT NOT NULL DEFAULT 0,
    adjustments_minor   BIGINT NOT NULL DEFAULT 0,
    net_minor           BIGINT GENERATED ALWAYS AS
                        (sales_minor - returns_minor - voids_minor + adjustments_minor) STORED,
    PRIMARY KEY (store_id, business_date)
);

CREATE TABLE business_days (
    store_id            TEXT NOT NULL,
    business_date       DATE NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('open', 'closed')),
    closed_total_minor  BIGINT,
    PRIMARY KEY (store_id, business_date)
);

CREATE TABLE adjustments (
    adjustment_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_event_id UUID   NOT NULL UNIQUE REFERENCES event_log (event_id),
    store_id        TEXT   NOT NULL,
    target_date     DATE   NOT NULL,
    original_date   DATE   NOT NULL,
    amount_minor    BIGINT NOT NULL
);

-- Kept true on every write: leased_outstanding_minor <= balance_minor + overspend_cap_minor
CREATE TABLE giftcards (
    card_id                  TEXT PRIMARY KEY,
    balance_minor            BIGINT NOT NULL,
    leased_outstanding_minor BIGINT NOT NULL DEFAULT 0,
    overspend_minor          BIGINT NOT NULL DEFAULT 0,
    overspend_cap_minor      BIGINT NOT NULL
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
CREATE UNIQUE INDEX one_active_lease ON giftcard_leases (card_id, terminal_id)
    WHERE status = 'active';

CREATE TABLE loyalty_accounts (
    account_id      TEXT PRIMARY KEY,
    balance_points  BIGINT  NOT NULL DEFAULT 0,
    is_negative     BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE loyalty_policy_log (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id       TEXT   NOT NULL,
    trigger_event_id UUID   NOT NULL REFERENCES event_log (event_id),
    balance_after    BIGINT NOT NULL,
    action           TEXT   NOT NULL
);
