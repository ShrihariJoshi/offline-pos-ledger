"""Central event log and the batches that delivered it.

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
        "event_log",
        sa.Column("ingest_seq", sa.BigInteger, sa.Identity(always=True), primary_key=True),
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
        sa.Column("central_received_at", sa.TIMESTAMP(timezone=True), nullable=False,
                  server_default=sa.text("clock_timestamp()")),
        sa.Column("batch_id", UUID(as_uuid=True), nullable=False),
    )
    op.create_index("event_log_store_occurred", "event_log", ["store_id", "occurred_at"])
    op.create_index("event_log_event_type", "event_log", ["event_type"])
    op.create_index("event_log_batch", "event_log", ["batch_id"])

    op.create_table(
        "ingestion_batches",
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("batch_id", UUID(as_uuid=True), nullable=False),
        sa.Column("fingerprint", sa.Text, nullable=False),
        sa.Column("received_at", sa.TIMESTAMP(timezone=True), nullable=False,
                  server_default=sa.text("clock_timestamp()")),
        sa.Column("event_count", sa.Integer, nullable=False),
        sa.Column("new_events", sa.Integer, nullable=False),
        sa.Column("duplicate_events", sa.Integer, nullable=False),
        sa.PrimaryKeyConstraint("store_id", "batch_id"),
    )


def downgrade() -> None:
    op.drop_table("ingestion_batches")
    op.drop_table("event_log")
