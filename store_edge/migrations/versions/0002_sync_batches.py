"""Batches of events uploaded to central, and which events each batch holds.

A batch is written once, before its first upload, and never changed afterwards:
every retry sends exactly the same batch_id and events.

Revision ID: 0002
Revises: 0001
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint("events_delivery_status", "events")
    op.create_check_constraint("events_delivery_status", "events",
                               "delivery_status IN ('PENDING_CENTRAL', 'DELIVERED')")

    op.create_table(
        "sync_batches",
        sa.Column("batch_id", UUID(as_uuid=True), primary_key=True),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("fingerprint", sa.Text, nullable=False),
        sa.Column("event_count", sa.Integer, nullable=False),
        sa.Column("attempt_count", sa.Integer, nullable=False, server_default="0"),
        sa.Column("created_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("last_attempt_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("next_attempt_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=sa.text("now()")),
        sa.Column("acknowledged_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("last_error", sa.Text),
        sa.Column("last_upload_ms", sa.Integer),
        sa.Column("lease_owner", sa.Text),
        sa.Column("lease_expires_at", sa.TIMESTAMP(timezone=True)),
        sa.CheckConstraint("status IN ('READY', 'IN_FLIGHT', 'ACKNOWLEDGED', 'BLOCKED')", name="sync_batches_status"),
    )
    op.create_index("sync_batches_unacknowledged", "sync_batches", ["created_at"],
                    postgresql_where=sa.text("status IN ('READY', 'IN_FLIGHT')"))

    op.create_table(
        "sync_batch_events",
        sa.Column("batch_id", UUID(as_uuid=True), sa.ForeignKey("sync_batches.batch_id"), primary_key=True),
        sa.Column("event_id", UUID(as_uuid=True), sa.ForeignKey("events.event_id"), primary_key=True),
        sa.Column("position", sa.Integer, nullable=False),
        sa.UniqueConstraint("batch_id", "position"),
        # An event is assigned to exactly one batch, so it can never be uploaded under two batch ids.
        sa.UniqueConstraint("event_id"),
    )


def downgrade() -> None:
    op.drop_table("sync_batch_events")
    op.drop_table("sync_batches")
    op.drop_constraint("events_delivery_status", "events")
    op.create_check_constraint("events_delivery_status", "events", "delivery_status IN ('PENDING_CENTRAL')")
