"""Gift cards: funding lots, an append-only ledger, offline permits backed by escrow, and redemptions.

Revision ID: 0005
Revises: 0004
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None

NOW = sa.text("now()")
TIMESTAMP = sa.TIMESTAMP(timezone=True)
OUTSTANDING = "('ALLOCATED', 'PROVISIONED', 'ACTIVATED')"
APPEND_ONLY = ("gift_card_ledger_entries", "gift_card_permit_allocations", "gift_card_control_events")


def card_reference() -> sa.ForeignKeyConstraint:
    # Every row of a card carries the card's currency, so the database refuses a mismatch.
    return sa.ForeignKeyConstraint(["gift_card_id", "currency"], ["gift_cards.gift_card_id", "gift_cards.currency"])


def upgrade() -> None:
    policies = op.create_table(
        "gift_card_policies",
        sa.Column("policy_version", sa.Integer, primary_key=True),
        sa.Column("offline_sources", ARRAY(sa.Text), nullable=False),  # sources whose lots may back permits
        sa.Column("permit_ttl_seconds", sa.Integer, nullable=False),
        sa.Column("trigger_ttl_seconds", sa.Integer, nullable=False),
        sa.Column("created_at", TIMESTAMP, nullable=False, server_default=NOW),
    )
    op.bulk_insert(policies, [{"policy_version": 1, "offline_sources": ["PURCHASE", "PROMOTION"],
                               "permit_ttl_seconds": 86400, "trigger_ttl_seconds": 300}])

    op.create_table(
        "gift_cards",
        sa.Column("gift_card_id", sa.Text, primary_key=True),
        sa.Column("currency", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("overspend_limit_minor", sa.BigInteger, nullable=False),  # H: the most it may go negative
        sa.Column("policy_version", sa.Integer, sa.ForeignKey("gift_card_policies.policy_version"), nullable=False),
        sa.Column("created_at", TIMESTAMP, nullable=False, server_default=NOW),
        sa.UniqueConstraint("gift_card_id", "currency"),
        sa.CheckConstraint("status IN ('ACTIVE', 'FROZEN')", name="gift_cards_status"),
        sa.CheckConstraint("overspend_limit_minor >= 0", name="gift_cards_overspend_limit"),
    )

    op.create_table(
        "gift_card_funding_lots",
        sa.Column("lot_id", UUID(as_uuid=True), primary_key=True),
        sa.Column("gift_card_id", sa.Text, nullable=False),
        sa.Column("currency", sa.Text, nullable=False),
        sa.Column("source_ref", sa.Text, nullable=False, unique=True),  # the payment or promotion behind it
        sa.Column("source", sa.Text, nullable=False),
        sa.Column("amount_minor", sa.BigInteger, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("beneficiary_scope", sa.Text, nullable=False),
        sa.Column("beneficiary_user_ref", sa.Text),
        sa.Column("transferable", sa.Boolean, nullable=False),
        sa.Column("online_eligible", sa.Boolean, nullable=False),
        sa.Column("offline_eligible", sa.Boolean, nullable=False),
        sa.Column("effective_at", TIMESTAMP, nullable=False),
        sa.Column("expires_at", TIMESTAMP),
        sa.Column("policy_version", sa.Integer, sa.ForeignKey("gift_card_policies.policy_version"), nullable=False),
        sa.Column("created_at", TIMESTAMP, nullable=False, server_default=NOW),
        card_reference(),
        sa.CheckConstraint("amount_minor > 0", name="gift_card_funding_lots_amount"),
        sa.CheckConstraint("source IN ('PURCHASE', 'PROMOTION', 'REFUND')", name="gift_card_funding_lots_source"),
        sa.CheckConstraint("status IN ('PENDING', 'AVAILABLE', 'HELD', 'DISPUTED', 'REVERSED')",
                           name="gift_card_funding_lots_status"),
        sa.CheckConstraint("beneficiary_scope IN ('BEARER', 'CUSTOMER_BOUND')", name="gift_card_funding_lots_scope"),
        sa.CheckConstraint("(beneficiary_scope = 'CUSTOMER_BOUND') = (beneficiary_user_ref IS NOT NULL)",
                           name="gift_card_funding_lots_beneficiary"),
        sa.CheckConstraint("beneficiary_scope = 'BEARER' OR NOT transferable", name="gift_card_funding_lots_transfer"),
        sa.CheckConstraint("source <> 'PROMOTION' OR beneficiary_scope = 'CUSTOMER_BOUND'",
                           name="gift_card_funding_lots_promotion"),
    )

    op.create_table(
        "gift_card_ledger_entries",
        sa.Column("entry_id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("gift_card_id", sa.Text, nullable=False),
        sa.Column("currency", sa.Text, nullable=False),
        sa.Column("lot_id", UUID(as_uuid=True), sa.ForeignKey("gift_card_funding_lots.lot_id")),
        sa.Column("entry_type", sa.Text, nullable=False),
        sa.Column("amount_minor", sa.BigInteger, nullable=False),  # signed: + adds to the card's balance
        sa.Column("source_ref", sa.Text, nullable=False),  # the funding source_ref or the redemption id
        sa.Column("created_at", TIMESTAMP, nullable=False, server_default=NOW),
        card_reference(),
        sa.CheckConstraint("entry_type IN ('FUNDING', 'FUNDING_REVERSAL', 'ONLINE_REDEMPTION', 'OFFLINE_REDEMPTION')",
                           name="gift_card_ledger_entries_type"),
        sa.CheckConstraint("(entry_type = 'FUNDING') = (amount_minor > 0) AND amount_minor <> 0",
                           name="gift_card_ledger_entries_sign"),
        # Only an offline redemption may spend beyond the lots, from the overspend allowance.
        sa.CheckConstraint("lot_id IS NOT NULL OR entry_type = 'OFFLINE_REDEMPTION'",
                           name="gift_card_ledger_entries_lot"),
    )
    op.execute("""
        CREATE UNIQUE INDEX gift_card_ledger_entries_once ON gift_card_ledger_entries (source_ref, entry_type, lot_id)
        NULLS NOT DISTINCT
    """)
    op.create_index("gift_card_ledger_entries_lot", "gift_card_ledger_entries", ["lot_id"])
    op.create_index("gift_card_ledger_entries_card", "gift_card_ledger_entries", ["gift_card_id"])

    op.create_table(
        "gift_card_permits",
        sa.Column("permit_id", UUID(as_uuid=True), primary_key=True),
        sa.Column("gift_card_id", sa.Text, nullable=False),
        sa.Column("currency", sa.Text, nullable=False),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("beneficiary_user_ref", sa.Text),  # set when it reserves customer-bound value
        sa.Column("funded_minor", sa.BigInteger, nullable=False),
        sa.Column("overspend_minor", sa.BigInteger, nullable=False),
        sa.Column("state", sa.Text, nullable=False),
        sa.Column("policy_version", sa.Integer, sa.ForeignKey("gift_card_policies.policy_version"), nullable=False),
        sa.Column("issued_at", TIMESTAMP, nullable=False),
        sa.Column("expires_at", TIMESTAMP, nullable=False),
        sa.Column("claims", JSONB, nullable=False),
        sa.Column("key_id", sa.Text, nullable=False),
        sa.Column("signature", sa.Text, nullable=False),
        card_reference(),
        sa.CheckConstraint("funded_minor >= 0 AND overspend_minor >= 0 AND funded_minor + overspend_minor > 0",
                           name="gift_card_permits_amounts"),
        sa.CheckConstraint("state IN ('ALLOCATED', 'PROVISIONED', 'ACTIVATED', 'CONSUMED', 'EXPIRED_UNUSED', "
                           "'RELEASED', 'REVOKED', 'RECONCILIATION_EXCEPTION')", name="gift_card_permits_state"),
    )
    op.create_index("gift_card_permits_outstanding", "gift_card_permits", ["gift_card_id"],
                    postgresql_where=sa.text(f"state IN {OUTSTANDING}"))

    op.create_table(
        "gift_card_permit_allocations",
        sa.Column("permit_id", UUID(as_uuid=True), sa.ForeignKey("gift_card_permits.permit_id"), primary_key=True),
        sa.Column("lot_id", UUID(as_uuid=True), sa.ForeignKey("gift_card_funding_lots.lot_id"), primary_key=True),
        sa.Column("amount_minor", sa.BigInteger, nullable=False),
        sa.Column("beneficiary_user_ref", sa.Text),
        sa.CheckConstraint("amount_minor > 0", name="gift_card_permit_allocations_amount"),
    )
    op.create_index("gift_card_permit_allocations_lot", "gift_card_permit_allocations", ["lot_id"])

    op.create_table(
        "gift_card_redemptions",
        sa.Column("redemption_id", UUID(as_uuid=True), primary_key=True),  # the caller's idempotency key
        sa.Column("gift_card_id", sa.Text, nullable=False, index=True),
        sa.Column("mode", sa.Text, nullable=False),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("user_ref", sa.Text),
        sa.Column("bill_id", sa.Text, nullable=False),
        sa.Column("bill_amount_minor", sa.BigInteger, nullable=False),
        sa.Column("currency", sa.Text, nullable=False),
        sa.Column("amount_minor", sa.BigInteger, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("decline_reason", sa.Text),
        sa.Column("policy_version", sa.Integer, sa.ForeignKey("gift_card_policies.policy_version"), nullable=False),
        sa.Column("created_at", TIMESTAMP, nullable=False, server_default=NOW),
        card_reference(),
        sa.CheckConstraint("mode IN ('ONLINE', 'OFFLINE')", name="gift_card_redemptions_mode"),
        sa.CheckConstraint("status IN ('APPROVED', 'DECLINED')", name="gift_card_redemptions_status"),
        sa.CheckConstraint("(status = 'DECLINED') = (decline_reason IS NOT NULL)", name="gift_card_redemptions_reason"),
    )

    # The source a rebuild replays: every change to cards, lots, permits and redemptions, in commit order per card.
    op.create_table(
        "gift_card_control_events",
        sa.Column("seq", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("gift_card_id", sa.Text, sa.ForeignKey("gift_cards.gift_card_id"), nullable=False, index=True),
        sa.Column("event_type", sa.Text, nullable=False),
        sa.Column("payload", JSONB, nullable=False),
        sa.Column("recorded_at", TIMESTAMP, nullable=False, server_default=NOW),
    )

    op.execute("""
        CREATE FUNCTION reject_gift_card_history_change() RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION '% on % rejected: gift-card history is append-only', TG_OP, TG_TABLE_NAME;
        END
        $$ LANGUAGE plpgsql
    """)
    for table in APPEND_ONLY:
        op.execute(f"""
            CREATE TRIGGER {table}_append_only BEFORE UPDATE OR DELETE ON {table}
            FOR EACH ROW EXECUTE FUNCTION reject_gift_card_history_change()
        """)

    # Repeats the application's escrow checks at commit. Argument: how far below the reservations the balance
    # may be: the overspend limit for a permit, nothing for an online redemption.
    op.execute(f"""
        CREATE FUNCTION check_gift_card_escrow() RETURNS trigger AS $$
        DECLARE
            limit_minor bigint;
            allowance bigint;
            balance bigint;
            funded bigint;
            risk bigint;
            short_lot uuid;
        BEGIN
            SELECT overspend_limit_minor INTO limit_minor FROM gift_cards WHERE gift_card_id = NEW.gift_card_id;
            SELECT coalesce(sum(amount_minor), 0) INTO balance
            FROM gift_card_ledger_entries WHERE gift_card_id = NEW.gift_card_id;
            SELECT coalesce(sum(funded_minor), 0), coalesce(sum(overspend_minor), 0) INTO funded, risk
            FROM gift_card_permits WHERE gift_card_id = NEW.gift_card_id AND state IN {OUTSTANDING};
            allowance := CASE TG_ARGV[0] WHEN 'online' THEN 0 ELSE limit_minor END;
            IF funded + risk > balance + allowance OR risk + greatest(0, -balance) > limit_minor THEN
                RAISE EXCEPTION 'gift card %: escrow % exceeds balance % plus allowance %',
                    NEW.gift_card_id, funded + risk, balance, allowance;
            END IF;
            SELECT l.lot_id INTO short_lot FROM gift_card_funding_lots l
            WHERE l.gift_card_id = NEW.gift_card_id AND l.status <> 'REVERSED'
              AND (SELECT coalesce(sum(a.amount_minor), 0) FROM gift_card_permit_allocations a
                   JOIN gift_card_permits p USING (permit_id) WHERE a.lot_id = l.lot_id AND p.state IN {OUTSTANDING})
                > (SELECT coalesce(sum(e.amount_minor), 0) FROM gift_card_ledger_entries e WHERE e.lot_id = l.lot_id)
            LIMIT 1;
            IF short_lot IS NOT NULL THEN
                RAISE EXCEPTION 'gift card %: lot % is reserved beyond what is left on it', NEW.gift_card_id, short_lot;
            END IF;
            RETURN NULL;
        END
        $$ LANGUAGE plpgsql
    """)
    op.execute("""
        CREATE CONSTRAINT TRIGGER gift_card_permits_escrow AFTER INSERT ON gift_card_permits
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_gift_card_escrow('offline')
    """)
    op.execute("""
        CREATE CONSTRAINT TRIGGER gift_card_online_redemption_escrow AFTER INSERT ON gift_card_ledger_entries
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.entry_type = 'ONLINE_REDEMPTION')
        EXECUTE FUNCTION check_gift_card_escrow('online')
    """)


def downgrade() -> None:
    for table in ("gift_card_control_events", "gift_card_redemptions", "gift_card_permit_allocations",
                  "gift_card_permits", "gift_card_ledger_entries", "gift_card_funding_lots", "gift_cards",
                  "gift_card_policies"):
        op.drop_table(table)
    op.execute("DROP FUNCTION check_gift_card_escrow()")
    op.execute("DROP FUNCTION reject_gift_card_history_change()")
