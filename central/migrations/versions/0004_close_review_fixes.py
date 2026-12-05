"""Business-day close review fixes: receipt order, future-dated events and correction lineage.

Revision ID: 0004
Revises: 0003
"""
import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # One number per accepted batch. Ingestion holds a per-store lock from taking it until commit, so within
    # a store this is also the order in which batches became visible, even when receipt times are equal.
    op.execute("CREATE SEQUENCE financial_receipt_seq")
    op.add_column("financial_event_context", sa.Column("receipt_seq", sa.BigInteger))
    # Dated further ahead of Central's clock than the tolerance allows: kept, but never posted.
    op.add_column("financial_event_context",
                  sa.Column("future_timestamp", sa.Boolean, nullable=False, server_default=sa.false()))
    op.execute("ALTER TABLE financial_event_context DISABLE TRIGGER financial_event_context_guard")
    op.execute("""
        UPDATE financial_event_context c SET receipt_seq = b.seq
        FROM (SELECT store_id, first_batch_id,
                     row_number() OVER (ORDER BY min(first_received_at), store_id, first_batch_id) AS seq
              FROM financial_event_context GROUP BY store_id, first_batch_id) b
        WHERE b.store_id = c.store_id AND b.first_batch_id = c.first_batch_id
    """)
    op.execute("ALTER TABLE financial_event_context ENABLE TRIGGER financial_event_context_guard")
    op.execute("SELECT setval('financial_receipt_seq', coalesce(max(receipt_seq), 0) + 1, false) "
               "FROM financial_event_context")
    op.alter_column("financial_event_context", "receipt_seq", nullable=False)

    # A correction may post on a later day than the entry it cancels (that day may have closed), but it must
    # still mirror it exactly and, when it is an adjustment, point at it.
    op.execute("""
        CREATE FUNCTION check_correction_lineage() RETURNS trigger AS $$
        DECLARE
            original financial_ledger_entries;
        BEGIN
            SELECT * INTO original FROM financial_ledger_entries WHERE ledger_entry_id = NEW.corrects_entry_id;
            IF NEW.entry_type <> original.entry_type || '_CORRECTION'
               OR NEW.source_event_id <> original.source_event_id OR NEW.sale_event_id <> original.sale_event_id
               OR NEW.amount_minor <> -original.amount_minor OR NEW.currency <> original.currency
               OR NEW.economic_business_date <> original.economic_business_date
               OR NEW.posting_business_date < original.posting_business_date
               OR (NEW.is_adjustment AND NEW.adjusts_ledger_entry_id IS DISTINCT FROM original.ledger_entry_id) THEN
                RAISE EXCEPTION 'correction % does not match the entry % it corrects',
                    NEW.entry_type, NEW.corrects_entry_id;
            END IF;
            RETURN NEW;
        END
        $$ LANGUAGE plpgsql
    """)
    op.execute("""
        CREATE TRIGGER financial_ledger_entries_lineage BEFORE INSERT ON financial_ledger_entries
        FOR EACH ROW WHEN (NEW.corrects_entry_id IS NOT NULL) EXECUTE FUNCTION check_correction_lineage()
    """)


def downgrade() -> None:
    op.execute("DROP TRIGGER financial_ledger_entries_lineage ON financial_ledger_entries")
    op.execute("DROP FUNCTION check_correction_lineage()")
    op.drop_column("financial_event_context", "future_timestamp")
    op.drop_column("financial_event_context", "receipt_seq")
    op.execute("DROP SEQUENCE financial_receipt_seq")
