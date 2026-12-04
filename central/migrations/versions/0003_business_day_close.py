"""Business-day closing: versioned store settings, business days, receipt context and ledger adjustments.

Revision ID: 0003
Revises: 0002
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

from app import config

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

NOW = sa.text("now()")
TIMESTAMP = sa.TIMESTAMP(timezone=True)
TOTALS = ("gross_sales_minor", "returns_minor", "voids_minor", "void_return_reversals_minor", "net_sales_minor",
          "adjustment_net_minor")


def upgrade() -> None:
    versions = op.create_table(
        "store_settings_versions",
        sa.Column("store_id", sa.Text, primary_key=True),
        sa.Column("version", sa.Integer, primary_key=True),
        sa.Column("timezone", sa.Text, nullable=False),
        sa.Column("currency", sa.Text, nullable=False),
        sa.Column("business_day_start", sa.Time, nullable=False),
        # The first business date this version governs: it takes over when the previous date closes.
        sa.Column("effective_from", sa.Date, nullable=False),
        sa.Column("created_at", TIMESTAMP, nullable=False, server_default=NOW),
        sa.UniqueConstraint("store_id", "effective_from"),
    )
    op.bulk_insert(versions, [
        {"store_id": store_id, "version": 1, "timezone": s.timezone, "currency": s.currency,
         "business_day_start": s.business_day_start, "effective_from": sa.func.make_date(1, 1, 1)}
        for store_id, s in config.STORE_SETTINGS.items()
    ], multiinsert=False)

    op.create_table(
        "store_business_days",
        sa.Column("store_id", sa.Text, primary_key=True),
        sa.Column("business_date", sa.Date, primary_key=True),
        sa.Column("settings_version", sa.Integer, nullable=False),
        sa.Column("opens_at", TIMESTAMP, nullable=False),
        sa.Column("scheduled_close_at", TIMESTAMP, nullable=False),
        sa.Column("status", sa.Text, nullable=False, server_default="OPEN"),
        sa.Column("closing_started_at", TIMESTAMP),
        sa.Column("closed_at", TIMESTAMP),
        sa.Column("close_event_watermark", sa.BigInteger),  # highest ingest_seq accepted before the cutoff
        *(sa.Column(name, sa.BigInteger) for name in TOTALS),
        sa.Column("adjustment_count", sa.Integer),
        sa.Column("close_hash", sa.Text),
        sa.Column("close_attempts", sa.Integer, nullable=False, server_default="0"),
        sa.Column("close_failures", sa.Integer, nullable=False, server_default="0"),
        sa.Column("last_close_error", sa.Text),
        sa.ForeignKeyConstraint(["store_id", "settings_version"],
                                ["store_settings_versions.store_id", "store_settings_versions.version"]),
        sa.CheckConstraint("status IN ('OPEN', 'CLOSING', 'CLOSED')", name="store_business_days_status"),
        sa.CheckConstraint("(status = 'CLOSED') = (closed_at IS NOT NULL AND close_hash IS NOT NULL)",
                           name="store_business_days_snapshot"),
    )
    op.create_index("store_business_days_not_closed", "store_business_days", ["scheduled_close_at"],
                    postgresql_where=sa.text("status <> 'CLOSED'"))

    op.create_table(
        "financial_event_context",
        sa.Column("event_id", UUID(as_uuid=True), sa.ForeignKey("event_log.event_id"), primary_key=True),
        sa.Column("store_id", sa.Text, nullable=False),
        sa.Column("first_batch_id", UUID(as_uuid=True), nullable=False),
        sa.Column("first_received_at", TIMESTAMP, nullable=False),
        sa.Column("settings_version", sa.Integer, nullable=False),
        sa.Column("economic_business_date", sa.Date, nullable=False),
        sa.Column("received_business_date", sa.Date, nullable=False),
        sa.Column("referenced_event_id", UUID(as_uuid=True)),  # the sale a return or void names
        sa.Column("reference_pending_at_close", sa.Boolean),
        sa.ForeignKeyConstraint(["store_id", "settings_version"],
                                ["store_settings_versions.store_id", "store_settings_versions.version"]),
    )
    op.create_index("financial_event_context_reference", "financial_event_context", ["referenced_event_id"])
    op.create_index("financial_event_context_batch", "financial_event_context", ["store_id", "first_batch_id"])
    op.create_index("financial_event_context_date", "financial_event_context", ["store_id", "economic_business_date"])

    op.add_column("financial_ledger_entries",
                  sa.Column("is_adjustment", sa.Boolean, nullable=False, server_default=sa.false()))
    op.add_column("financial_ledger_entries", sa.Column("adjustment_for_business_date", sa.Date))
    op.add_column("financial_ledger_entries", sa.Column(
        "adjusts_ledger_entry_id", sa.BigInteger, sa.ForeignKey("financial_ledger_entries.ledger_entry_id")))
    op.add_column("financial_ledger_entries", sa.Column("decision_event_id", UUID(as_uuid=True)))  # null before 0003
    op.create_check_constraint(
        "financial_ledger_entries_adjustment", "financial_ledger_entries",
        "is_adjustment = (posting_business_date <> economic_business_date) "
        "AND is_adjustment = (adjustment_for_business_date IS NOT NULL)")

    op.add_column("store_day_sales_totals",
                  sa.Column("adjustment_count", sa.Integer, nullable=False, server_default="0"))
    op.add_column("store_day_sales_totals",
                  sa.Column("adjustment_net_minor", sa.BigInteger, nullable=False, server_default="0"))

    backfill()
    protect()


def backfill() -> None:
    """Events and ledger entries stored before this migration get their context and business days."""
    op.execute(r"""
        INSERT INTO financial_event_context (event_id, store_id, first_batch_id, first_received_at, settings_version,
            economic_business_date, received_business_date, referenced_event_id)
        SELECT e.event_id, e.store_id, e.batch_id, b.received_at, s.version,
               ((e.occurred_at AT TIME ZONE s.timezone) - s.business_day_start::interval)::date,
               ((b.received_at AT TIME ZONE s.timezone) - s.business_day_start::interval)::date,
               CASE WHEN e.event_type <> 'sale' AND e.payload->>'sale_id' ~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
                    THEN (e.payload->>'sale_id')::uuid END
        FROM event_log e
        JOIN ingestion_batches b ON b.store_id = e.store_id AND b.batch_id = e.batch_id
        LEFT JOIN store_settings_versions s ON s.store_id = e.store_id  -- an unconfigured store fails the migration
        WHERE e.event_type IN ('sale', 'return', 'void')
    """)
    op.execute("""
        INSERT INTO store_business_days (store_id, business_date, settings_version, opens_at, scheduled_close_at)
        SELECT d.store_id, d.business_date, s.version,
               (d.business_date + s.business_day_start) AT TIME ZONE s.timezone,
               (d.business_date + 1 + s.business_day_start) AT TIME ZONE s.timezone
        FROM (SELECT store_id, economic_business_date AS business_date FROM financial_event_context
              UNION SELECT store_id, received_business_date FROM financial_event_context
              UNION SELECT store_id, posting_business_date FROM financial_ledger_entries) d
        JOIN store_settings_versions s ON s.store_id = d.store_id
    """)


def protect() -> None:
    """The database is the last line of defence; the application checks the same rules first."""
    op.execute("CREATE SEQUENCE closed_day_write_rejections")  # sequences survive the rollback of the write
    op.execute("""
        CREATE FUNCTION reject_closed_day_write() RETURNS trigger AS $$
        DECLARE
            changed jsonb;
            day_status text;
        BEGIN
            FOREACH changed IN ARRAY CASE TG_OP
                WHEN 'INSERT' THEN ARRAY[to_jsonb(NEW)]
                WHEN 'DELETE' THEN ARRAY[to_jsonb(OLD)]
                ELSE ARRAY[to_jsonb(OLD), to_jsonb(NEW)] END
            LOOP
                -- The share lock makes this write and the final close wait for each other.
                SELECT status INTO day_status FROM store_business_days
                WHERE store_id = changed->>'store_id' AND business_date = (changed->>TG_ARGV[0])::date
                FOR SHARE;
                IF day_status IS NULL OR day_status = 'CLOSED' THEN
                    PERFORM nextval('closed_day_write_rejections');
                    RAISE EXCEPTION '% on % rejected: business day % of % is %', TG_OP, TG_TABLE_NAME,
                        changed->>TG_ARGV[0], changed->>'store_id', coalesce(day_status, 'missing');
                END IF;
            END LOOP;
            RETURN coalesce(NEW, OLD);
        END
        $$ LANGUAGE plpgsql
    """)
    op.execute("""
        CREATE TRIGGER financial_ledger_entries_open_day BEFORE INSERT ON financial_ledger_entries
        FOR EACH ROW EXECUTE FUNCTION reject_closed_day_write('posting_business_date')
    """)
    op.execute("""
        CREATE TRIGGER store_day_sales_totals_open_day BEFORE INSERT OR UPDATE OR DELETE ON store_day_sales_totals
        FOR EACH ROW EXECUTE FUNCTION reject_closed_day_write('business_date')
    """)
    op.execute("""
        CREATE FUNCTION guard_business_day() RETURNS trigger AS $$
        BEGIN
            IF TG_OP = 'INSERT' AND NEW.status = 'OPEN' THEN
                RETURN NEW;
            END IF;
            IF TG_OP = 'UPDATE' AND OLD.status <> 'CLOSED'
               AND (OLD.status, NEW.status) IN (('OPEN', 'OPEN'), ('OPEN', 'CLOSING'),
                                                ('CLOSING', 'CLOSING'), ('CLOSING', 'CLOSED'))
               AND (OLD.store_id, OLD.business_date, OLD.settings_version, OLD.opens_at, OLD.scheduled_close_at)
                 = (NEW.store_id, NEW.business_date, NEW.settings_version, NEW.opens_at, NEW.scheduled_close_at) THEN
                RETURN NEW;
            END IF;
            RAISE EXCEPTION '% on store_business_days rejected: a day opens, closes once and is then frozen', TG_OP;
        END
        $$ LANGUAGE plpgsql
    """)
    op.execute("""
        CREATE TRIGGER store_business_days_guard BEFORE INSERT OR UPDATE OR DELETE ON store_business_days
        FOR EACH ROW EXECUTE FUNCTION guard_business_day()
    """)
    op.execute("""
        CREATE FUNCTION guard_settings_version() RETURNS trigger AS $$
        BEGIN
            IF TG_OP <> 'INSERT' THEN
                RAISE EXCEPTION 'store_settings_versions is append-only';
            END IF;
            IF EXISTS (SELECT 1 FROM store_settings_versions s WHERE s.store_id = NEW.store_id
                       AND (s.version >= NEW.version OR s.effective_from >= NEW.effective_from
                            OR s.currency <> NEW.currency)) THEN
                RAISE EXCEPTION 'a new settings version needs a higher number, a later effective_from and the same currency';
            END IF;
            RETURN NEW;
        END
        $$ LANGUAGE plpgsql
    """)
    op.execute("""
        CREATE TRIGGER store_settings_versions_guard BEFORE INSERT OR UPDATE OR DELETE ON store_settings_versions
        FOR EACH ROW EXECUTE FUNCTION guard_settings_version()
    """)
    op.execute("""
        CREATE FUNCTION guard_event_context() RETURNS trigger AS $$
        BEGIN
            -- The only change allowed is the close noting, once, that a reference was still pending.
            IF TG_OP = 'UPDATE' AND OLD.reference_pending_at_close IS NULL
               AND to_jsonb(OLD) - 'reference_pending_at_close' = to_jsonb(NEW) - 'reference_pending_at_close' THEN
                RETURN NEW;
            END IF;
            RAISE EXCEPTION 'financial_event_context is immutable';
        END
        $$ LANGUAGE plpgsql
    """)
    op.execute("""
        CREATE TRIGGER financial_event_context_guard BEFORE UPDATE OR DELETE ON financial_event_context
        FOR EACH ROW EXECUTE FUNCTION guard_event_context()
    """)


def downgrade() -> None:
    """Refused once adjustments exist: without these columns their history could not be restored."""
    if op.get_bind().scalar(sa.text("SELECT EXISTS (SELECT 1 FROM financial_ledger_entries WHERE is_adjustment)")):
        raise RuntimeError("cannot downgrade: the ledger holds late adjustments")
    for trigger, table in (("financial_ledger_entries_open_day", "financial_ledger_entries"),
                           ("store_day_sales_totals_open_day", "store_day_sales_totals")):
        op.execute(f"DROP TRIGGER {trigger} ON {table}")
    op.drop_column("store_day_sales_totals", "adjustment_net_minor")
    op.drop_column("store_day_sales_totals", "adjustment_count")
    op.drop_constraint("financial_ledger_entries_adjustment", "financial_ledger_entries")
    for column in ("decision_event_id", "adjusts_ledger_entry_id", "adjustment_for_business_date", "is_adjustment"):
        op.drop_column("financial_ledger_entries", column)
    op.drop_table("financial_event_context")
    op.drop_table("store_business_days")
    op.drop_table("store_settings_versions")
    for function in ("reject_closed_day_write", "guard_business_day", "guard_settings_version", "guard_event_context"):
        op.execute(f"DROP FUNCTION {function}()")
    op.execute("DROP SEQUENCE closed_day_write_rejections")
