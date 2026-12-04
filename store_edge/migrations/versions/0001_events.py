"""Append-only record of every event a terminal has handed to this store.

received_seq is arrival order at this server, used later to upload in order.

Revision ID: 0001
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "events",
        sa.Column("received_seq", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("event_id", UUID(as_uuid=True), nullable=False, unique=True),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("terminal_id", sa.Text, nullable=False),
        sa.Column("terminal_sequence", sa.BigInteger, nullable=False),
        sa.Column("event_type", sa.Text, nullable=False),
        sa.Column("occurred_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("schema_version", sa.Integer, nullable=False),
        sa.Column("customer_id", sa.Text),
        sa.Column("payload", JSONB, nullable=False),
        sa.Column("fingerprint", sa.Text, nullable=False),
        sa.Column("received_at", sa.TIMESTAMP(timezone=True), nullable=False,
                  server_default=sa.text("clock_timestamp()")),
        sa.Column("delivery_status", sa.Text, nullable=False, server_default="PENDING_CENTRAL"),
        sa.CheckConstraint("delivery_status IN ('PENDING_CENTRAL')", name="events_delivery_status"),
    )
    op.create_index("events_pending_central", "events", ["received_seq"],
                    postgresql_where=sa.text("delivery_status = 'PENDING_CENTRAL'"))
    op.create_index("events_terminal_sequence", "events", ["terminal_id", "terminal_sequence"])


def downgrade() -> None:
    op.drop_table("events")
