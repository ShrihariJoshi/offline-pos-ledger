import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, UUID

from app.config import DATABASE_URL

engine = sa.create_engine(DATABASE_URL, pool_size=10, max_overflow=10, pool_pre_ping=True)

# Mirrors the migrations; used to build statements, never to create tables.
metadata = sa.MetaData()

event_log = sa.Table(
    "event_log", metadata,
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

ingestion_batches = sa.Table(
    "ingestion_batches", metadata,
    sa.Column("store_id", sa.Text, primary_key=True),
    sa.Column("batch_id", UUID(as_uuid=True), primary_key=True),
    sa.Column("fingerprint", sa.Text, nullable=False),
    sa.Column("received_at", sa.TIMESTAMP(timezone=True), nullable=False,
              server_default=sa.text("clock_timestamp()")),
    sa.Column("event_count", sa.Integer, nullable=False),
    sa.Column("new_events", sa.Integer, nullable=False),
    sa.Column("duplicate_events", sa.Integer, nullable=False),
)

financial_ledger_entries = sa.Table(
    "financial_ledger_entries", metadata,
    sa.Column("ledger_entry_id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
    sa.Column("source_event_id", UUID(as_uuid=True), nullable=False),
    sa.Column("sale_event_id", UUID(as_uuid=True), nullable=False),
    sa.Column("store_id", sa.Text, nullable=False),
    sa.Column("entry_type", sa.Text, nullable=False),
    sa.Column("amount_minor", sa.BigInteger, nullable=False),
    sa.Column("currency", sa.Text, nullable=False),
    sa.Column("occurred_at", sa.TIMESTAMP(timezone=True), nullable=False),
    sa.Column("economic_business_date", sa.Date, nullable=False),
    sa.Column("posting_business_date", sa.Date, nullable=False),
    sa.Column("caused_by_event_id", UUID(as_uuid=True)),
    sa.Column("corrects_entry_id", sa.BigInteger),
    sa.Column("correction_reason", sa.Text),
    sa.Column("is_adjustment", sa.Boolean, nullable=False),
    sa.Column("adjustment_for_business_date", sa.Date),
    sa.Column("adjusts_ledger_entry_id", sa.BigInteger),
    sa.Column("decision_event_id", UUID(as_uuid=True)),
    sa.UniqueConstraint("source_event_id", "entry_type"),
)

financial_event_context = sa.Table(
    "financial_event_context", metadata,
    sa.Column("event_id", UUID(as_uuid=True), primary_key=True),
    sa.Column("store_id", sa.Text, nullable=False),
    sa.Column("first_batch_id", UUID(as_uuid=True), nullable=False),
    sa.Column("first_received_at", sa.TIMESTAMP(timezone=True), nullable=False),
    sa.Column("settings_version", sa.Integer, nullable=False),
    sa.Column("economic_business_date", sa.Date, nullable=False),
    sa.Column("received_business_date", sa.Date, nullable=False),
    sa.Column("referenced_event_id", UUID(as_uuid=True)),
    sa.Column("receipt_seq", sa.BigInteger, nullable=False),
    sa.Column("future_timestamp", sa.Boolean, nullable=False),
)
