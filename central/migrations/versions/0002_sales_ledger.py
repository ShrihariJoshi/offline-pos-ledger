"""Sales ledger: processing jobs, sale cases and actions, the append-only ledger and daily totals.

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

NOW = sa.text("now()")
ENTRY_TYPES = ("SALE", "RETURN", "VOID", "VOID_RETURN_REVERSAL",
               "RETURN_CORRECTION", "VOID_CORRECTION", "VOID_RETURN_REVERSAL_CORRECTION")


def upgrade() -> None:
    op.create_table(
        "processing_jobs",
        sa.Column("job_id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("batch_id", UUID(as_uuid=True), nullable=False),
        sa.Column("processor_name", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False, server_default="PENDING"),
        sa.Column("created_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=NOW),
        sa.Column("processed_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("processing_ms", sa.Integer),
        sa.Column("error_count", sa.Integer, nullable=False, server_default="0"),  # technical failures, retried
        sa.Column("last_error", sa.Text),
        sa.Column("next_attempt_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=NOW),
        sa.UniqueConstraint("store_id", "batch_id", "processor_name"),
        sa.ForeignKeyConstraint(["store_id", "batch_id"], ["ingestion_batches.store_id", "ingestion_batches.batch_id"]),
        sa.CheckConstraint("status IN ('PENDING', 'PROCESSED', 'PROCESSED_WITH_ERRORS')", name="processing_jobs_status"),
    )
    op.create_index("processing_jobs_pending", "processing_jobs", ["next_attempt_at"],
                    postgresql_where=sa.text("status = 'PENDING'"))

    op.create_table(
        "financial_event_processing",
        sa.Column("event_id", UUID(as_uuid=True), sa.ForeignKey("event_log.event_id"), primary_key=True),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("error_code", sa.Text),
        sa.Column("error_detail", sa.Text),
        sa.Column("processed_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=NOW),
        sa.CheckConstraint("status IN ('PENDING_REFERENCE', 'APPLIED', 'REJECTED', 'BLOCKED')",
                           name="financial_event_processing_status"),
    )
    op.create_index("financial_event_processing_store_status", "financial_event_processing", ["store_id", "status"])

    # No foreign key to event_log: a return or void can name a sale that has not arrived yet.
    op.create_table(
        "sale_cases",
        sa.Column("sale_event_id", UUID(as_uuid=True), primary_key=True),
        sa.Column("store_id", sa.Text),  # set only by the sale itself, never by a return or void
        sa.Column("sale_present", sa.Boolean, nullable=False, server_default=sa.false()),
        sa.Column("amount_minor", sa.BigInteger),
        sa.Column("currency", sa.Text),
        sa.Column("sale_occurred_at", sa.TIMESTAMP(timezone=True)),
        sa.Column("status", sa.Text, nullable=False, server_default="AWAITING_SALE"),
        sa.Column("created_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=NOW),
        sa.Column("updated_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=NOW),
        sa.CheckConstraint("status IN ('AWAITING_SALE', 'ACTIVE', 'RETURNS_BLOCKED', 'VOIDED', "
                           "'SALE_REJECTED', 'NOT_A_SALE')", name="sale_cases_status"),
    )

    op.create_index("sale_cases_awaiting_sale", "sale_cases", ["sale_event_id"],
                    postgresql_where=sa.text("status = 'AWAITING_SALE'"))

    op.create_table(
        "sale_actions",
        sa.Column("action_event_id", UUID(as_uuid=True), sa.ForeignKey("event_log.event_id"), primary_key=True),
        sa.Column("sale_event_id", UUID(as_uuid=True), sa.ForeignKey("sale_cases.sale_event_id"), nullable=False),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("action_type", sa.Text, nullable=False),
        sa.Column("amount_minor", sa.BigInteger),  # null for a void: it cancels the whole sale
        sa.Column("currency", sa.Text),            # null when the terminal did not send one
        sa.Column("occurred_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("resolution_status", sa.Text, nullable=False),
        sa.Column("error_code", sa.Text),
        sa.CheckConstraint("action_type IN ('RETURN', 'VOID')", name="sale_actions_type"),
        sa.CheckConstraint("action_type = 'VOID' OR amount_minor > 0", name="sale_actions_return_amount"),
    )
    op.create_index("sale_actions_by_sale", "sale_actions", ["sale_event_id", "occurred_at", "action_event_id"])

    op.create_table(
        "financial_ledger_entries",
        sa.Column("ledger_entry_id", sa.BigInteger, sa.Identity(always=True), primary_key=True),
        sa.Column("source_event_id", UUID(as_uuid=True), nullable=False),
        sa.Column("sale_event_id", UUID(as_uuid=True), nullable=False),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("entry_type", sa.Text, nullable=False),
        sa.Column("amount_minor", sa.BigInteger, nullable=False),  # signed: + adds to net sales, - takes away
        sa.Column("currency", sa.Text, nullable=False),
        sa.Column("occurred_at", sa.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("economic_business_date", sa.Date, nullable=False),
        sa.Column("posting_business_date", sa.Date, nullable=False),
        sa.Column("caused_by_event_id", UUID(as_uuid=True)),
        # A correction names the entry it cancels and why; nothing else is a correction.
        sa.Column("corrects_entry_id", sa.BigInteger,
                  sa.ForeignKey("financial_ledger_entries.ledger_entry_id"), unique=True),
        sa.Column("correction_reason", sa.Text),
        sa.Column("created_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=NOW),
        sa.UniqueConstraint("source_event_id", "entry_type"),
        sa.CheckConstraint(f"entry_type IN {ENTRY_TYPES}", name="financial_ledger_entries_type"),
        sa.CheckConstraint("(entry_type LIKE '%_CORRECTION') = (corrects_entry_id IS NOT NULL AND "
                           "correction_reason IS NOT NULL)", name="financial_ledger_entries_correction"),
    )
    op.create_index("financial_ledger_entries_by_sale", "financial_ledger_entries", ["sale_event_id"])
    op.execute("""
        CREATE FUNCTION reject_ledger_change() RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION 'financial_ledger_entries is append-only';
        END
        $$ LANGUAGE plpgsql
    """)
    op.execute("""
        CREATE TRIGGER financial_ledger_entries_append_only BEFORE UPDATE OR DELETE ON financial_ledger_entries
        FOR EACH ROW EXECUTE FUNCTION reject_ledger_change()
    """)

    op.create_table(
        "store_day_sales_totals",
        sa.Column("store_id", sa.Text, primary_key=True),
        sa.Column("business_date", sa.Date, primary_key=True),
        sa.Column("currency", sa.Text, primary_key=True),
        sa.Column("gross_sales_minor", sa.BigInteger, nullable=False),
        sa.Column("returns_minor", sa.BigInteger, nullable=False),
        sa.Column("voids_minor", sa.BigInteger, nullable=False),
        sa.Column("void_return_reversals_minor", sa.BigInteger, nullable=False),
        sa.Column("net_sales_minor", sa.BigInteger, nullable=False),
        sa.Column("updated_at", sa.TIMESTAMP(timezone=True), nullable=False, server_default=NOW),
    )

    # Batches ingested before this migration get their job too, so their sales are processed.
    op.execute("""
        INSERT INTO processing_jobs (store_id, batch_id, processor_name)
        SELECT DISTINCT store_id, batch_id, 'sales_ledger' FROM event_log
        WHERE event_type IN ('sale', 'return', 'void')
    """)


def downgrade() -> None:
    op.drop_table("store_day_sales_totals")
    op.drop_table("financial_ledger_entries")
    op.execute("DROP FUNCTION reject_ledger_change()")
    op.drop_table("sale_actions")
    op.drop_table("sale_cases")
    op.drop_table("financial_event_processing")
    op.drop_table("processing_jobs")
