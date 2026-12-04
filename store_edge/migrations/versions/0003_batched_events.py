"""Events assigned to a batch become BATCHED; batch membership cannot be changed once written.

Revision ID: 0003
Revises: 0002
"""
import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint("events_delivery_status", "events")
    op.create_check_constraint("events_delivery_status", "events",
                               "delivery_status IN ('PENDING_CENTRAL', 'BATCHED', 'DELIVERED')")
    op.execute("""
        UPDATE events SET delivery_status = 'BATCHED'
        WHERE delivery_status = 'PENDING_CENTRAL'
          AND event_id IN (SELECT event_id FROM sync_batch_events)
    """)

    op.create_check_constraint("sync_batch_events_position", "sync_batch_events", "position >= 0")
    op.execute("""
        CREATE FUNCTION reject_batch_membership_change() RETURNS trigger AS $$
        BEGIN
            RAISE EXCEPTION 'sync_batch_events rows are immutable';
        END
        $$ LANGUAGE plpgsql
    """)
    op.execute("""
        CREATE TRIGGER sync_batch_events_immutable BEFORE UPDATE OR DELETE ON sync_batch_events
        FOR EACH ROW EXECUTE FUNCTION reject_batch_membership_change()
    """)

    op.create_index("sync_batches_expiring_leases", "sync_batches", ["lease_expires_at"],
                    postgresql_where=sa.text("status = 'IN_FLIGHT'"))


def downgrade() -> None:
    op.drop_index("sync_batches_expiring_leases", "sync_batches")
    op.execute("DROP TRIGGER sync_batch_events_immutable ON sync_batch_events")
    op.execute("DROP FUNCTION reject_batch_membership_change()")
    op.drop_constraint("sync_batch_events_position", "sync_batch_events")
    op.execute("UPDATE events SET delivery_status = 'PENDING_CENTRAL' WHERE delivery_status = 'BATCHED'")
    op.drop_constraint("events_delivery_status", "events")
    op.create_check_constraint("events_delivery_status", "events",
                               "delivery_status IN ('PENDING_CENTRAL', 'DELIVERED')")
