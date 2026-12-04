import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, UUID

from app.config import DATABASE_URL

engine = sa.create_engine(DATABASE_URL, pool_size=10, max_overflow=10, pool_pre_ping=True)

# Mirrors migrations/versions/0001_event_log.py; used to build statements, never to create tables.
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
