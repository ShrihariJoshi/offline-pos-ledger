"""Gift-card reconciliation: business-dated redemptions, one-time permits and triggers, overspend incidents.

Revision ID: 0006
Revises: 0005
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None

TIMESTAMP = sa.TIMESTAMP(timezone=True)


def upgrade() -> None:
    op.add_column("gift_card_policies", sa.Column("one_offline_redemption_per_day", sa.Boolean, nullable=False,
                                                  server_default=sa.true()))

    # A redemption posts like any other M5 financial entry: its economic day, and the open day that receives it.
    for column in (sa.Column("store_id", sa.Text), sa.Column("economic_business_date", sa.Date),
                   sa.Column("posting_business_date", sa.Date),
                   sa.Column("is_adjustment", sa.Boolean, nullable=False, server_default=sa.false())):
        op.add_column("gift_card_ledger_entries", column)
    op.create_check_constraint("gift_card_ledger_entries_business_day", "gift_card_ledger_entries",
                               "store_id IS NULL OR (economic_business_date IS NOT NULL "
                               "AND posting_business_date >= economic_business_date "
                               "AND is_adjustment = (posting_business_date <> economic_business_date))")
    op.execute("""
        CREATE TRIGGER gift_card_ledger_entries_open_day BEFORE INSERT ON gift_card_ledger_entries
        FOR EACH ROW WHEN (NEW.store_id IS NOT NULL) EXECUTE FUNCTION reject_closed_day_write('posting_business_date')
    """)

    op.add_column("gift_card_redemptions", sa.Column("permit_id", UUID(as_uuid=True),
                                                     sa.ForeignKey("gift_card_permits.permit_id")))
    op.add_column("gift_card_redemptions", sa.Column("trigger_id", sa.Text))
    op.add_column("gift_card_redemptions", sa.Column("economic_business_date", sa.Date))
    # Each permit and each trigger pays for one redemption at most, whatever the store uploads.
    for column in ("permit_id", "trigger_id"):
        op.create_index(f"gift_card_redemptions_one_{column}", "gift_card_redemptions", [column], unique=True,
                        postgresql_where=sa.text("status = 'APPROVED'"))

    op.create_table(
        "gift_card_overspend_incidents",
        sa.Column("incident_id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("gift_card_id", sa.Text, sa.ForeignKey("gift_cards.gift_card_id"), nullable=False),
        sa.Column("event_id", UUID(as_uuid=True), nullable=False, unique=True),  # the redemption that caused it
        sa.Column("permit_id", UUID(as_uuid=True), nullable=False),
        sa.Column("trigger_id", sa.Text, nullable=False),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("amount_minor", sa.BigInteger, nullable=False),
        sa.Column("balance_before_minor", sa.BigInteger, nullable=False),
        sa.Column("balance_after_minor", sa.BigInteger, nullable=False),
        sa.Column("overspend_limit_minor", sa.BigInteger, nullable=False),
        sa.Column("economic_business_date", sa.Date, nullable=False),
        sa.Column("reason", sa.Text, nullable=False),
        sa.Column("resolution_state", sa.Text, nullable=False, server_default="OPEN"),
        sa.Column("detected_at", TIMESTAMP, nullable=False, server_default=sa.text("now()")),
        sa.CheckConstraint("reason IN ('NEGATIVE_BALANCE', 'LIMIT_EXCEEDED')", name="gift_card_overspend_reason"),
        sa.CheckConstraint("resolution_state IN ('OPEN', 'RESOLVED')", name="gift_card_overspend_resolution"),
    )

    op.create_table(
        "store_day_gift_card_totals",
        sa.Column("store_id", sa.Text, primary_key=True),
        sa.Column("business_date", sa.Date, primary_key=True),
        sa.Column("currency", sa.Text, primary_key=True),
        sa.Column("online_redeemed_minor", sa.BigInteger, nullable=False),
        sa.Column("offline_redeemed_minor", sa.BigInteger, nullable=False),
        sa.Column("adjustment_count", sa.Integer, nullable=False),
        sa.Column("adjustment_redeemed_minor", sa.BigInteger, nullable=False),
        sa.Column("updated_at", TIMESTAMP, nullable=False, server_default=sa.text("now()")),
    )
    op.execute("""
        CREATE TRIGGER store_day_gift_card_totals_open_day BEFORE INSERT OR UPDATE OR DELETE ON store_day_gift_card_totals
        FOR EACH ROW EXECUTE FUNCTION reject_closed_day_write('business_date')
    """)


def downgrade() -> None:
    op.drop_table("store_day_gift_card_totals")
    op.drop_table("gift_card_overspend_incidents")
    for column in ("permit_id", "trigger_id"):
        op.drop_index(f"gift_card_redemptions_one_{column}", "gift_card_redemptions")
    for column in ("economic_business_date", "trigger_id", "permit_id"):
        op.drop_column("gift_card_redemptions", column)
    op.execute("DROP TRIGGER gift_card_ledger_entries_open_day ON gift_card_ledger_entries")
    op.drop_constraint("gift_card_ledger_entries_business_day", "gift_card_ledger_entries")
    for column in ("is_adjustment", "posting_business_date", "economic_business_date", "store_id"):
        op.drop_column("gift_card_ledger_entries", column)
    op.drop_column("gift_card_policies", "one_offline_redemption_per_day")
