"""Gift-card permits from Central, the one-time QR triggers made from them, and their single use.

Revision ID: 0004
Revises: 0003
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None

TIMESTAMP = sa.TIMESTAMP(timezone=True)


def upgrade() -> None:
    op.create_table(
        "gift_card_permits",
        sa.Column("permit_id", UUID(as_uuid=True), primary_key=True),
        sa.Column("gift_card_id", sa.Text, nullable=False),
        sa.Column("beneficiary_user_ref", sa.Text),  # set when it carries one customer's promotional value
        sa.Column("max_minor", sa.BigInteger, nullable=False),
        sa.Column("expires_at", TIMESTAMP, nullable=False),
        sa.Column("claims", JSONB, nullable=False),  # exactly as Central signed them
        sa.Column("signature", sa.Text, nullable=False),
        sa.Column("state", sa.Text, nullable=False, server_default="AVAILABLE"),
        sa.Column("imported_at", TIMESTAMP, nullable=False, server_default=sa.text("clock_timestamp()")),
        sa.CheckConstraint("state IN ('AVAILABLE', 'ACTIVATED', 'CONSUMED')", name="gift_card_permits_state"),
    )
    op.create_index("gift_card_permits_available", "gift_card_permits", ["gift_card_id"],
                    postgresql_where=sa.text("state = 'AVAILABLE'"))

    op.create_table(
        "gift_card_triggers",
        sa.Column("trigger_id", UUID(as_uuid=True), primary_key=True),
        sa.Column("permit_id", UUID(as_uuid=True), sa.ForeignKey("gift_card_permits.permit_id"), nullable=False),
        sa.Column("gift_card_id", sa.Text, nullable=False),
        sa.Column("user_ref", sa.Text),
        sa.Column("claims", JSONB, nullable=False),
        sa.Column("signature", sa.Text, nullable=False),
        sa.Column("state", sa.Text, nullable=False, server_default="ISSUED"),
        sa.Column("expires_at", TIMESTAMP, nullable=False),
        sa.Column("consumed_at", TIMESTAMP),
        sa.Column("event_id", UUID(as_uuid=True), sa.ForeignKey("events.event_id"), unique=True),
        sa.CheckConstraint("state IN ('ISSUED', 'CONSUMED', 'CANCELLED')", name="gift_card_triggers_state"),
        sa.CheckConstraint("(state = 'CONSUMED') = (event_id IS NOT NULL AND consumed_at IS NOT NULL)",
                           name="gift_card_triggers_consumed"),
    )
    # A permit backs one live trigger at a time and is paid out once.
    op.create_index("gift_card_triggers_one_per_permit", "gift_card_triggers", ["permit_id"], unique=True,
                    postgresql_where=sa.text("state <> 'CANCELLED'"))
    op.create_index("gift_card_triggers_customer", "gift_card_triggers", ["gift_card_id", "user_ref", "consumed_at"],
                    postgresql_where=sa.text("state = 'CONSUMED'"))


def downgrade() -> None:
    op.drop_table("gift_card_triggers")
    op.drop_table("gift_card_permits")
