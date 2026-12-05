from uuid import UUID

from sqlalchemy.engine import Engine, Row

from app import business_days, repository
from app.config import REPLICA_ID
from app.gift_card_reconciliation import EVENT_TYPES as GIFT_CARD_EVENT_TYPES, PROCESSOR as GIFT_CARDS
from app.sales_ledger import FINANCIAL_EVENT_TYPES, PROCESSOR as SALES_LEDGER
from app.sales_projector import referenced_sale
from app.schemas import BatchReceipt, EventBatch
from event_contract.envelope import EventEnvelope
from event_contract.fingerprint import batch_fingerprint, fingerprint


class EventConflict(Exception):
    def __init__(self, event_ids):
        self.event_ids = sorted(str(event_id) for event_id in event_ids)
        super().__init__(f"event_id reused with different contents: {self.event_ids}")


class BatchConflict(Exception):
    pass


def ingest_batch(engine: Engine, batch: EventBatch) -> BatchReceipt:
    """All-or-nothing: either every event of the batch is stored (or already was), or nothing is."""
    fingerprints = [fingerprint(event) for event in batch.events]
    unique = unique_events(batch.events, fingerprints)
    content_fingerprint = batch_fingerprint(batch.store_id, fingerprints)

    with engine.begin() as conn:
        stored_batch = repository.claim_batch(conn, batch, content_fingerprint)
        if stored_batch is not None:
            if stored_batch.fingerprint != content_fingerprint:
                raise BatchConflict(f"batch_id {batch.batch_id} was already used for different events")
            return receipt(stored_batch, batch_retry=True)

        # Inserting in event_id order means two batches sharing events always lock rows in
        # the same order, so they wait for each other instead of deadlocking.
        ordered = [unique[event_id] for event_id in sorted(unique)]
        financial = [event for event, _ in ordered if event.event_type in FINANCIAL_EVENT_TYPES + GIFT_CARD_EVENT_TYPES]
        # Before storing: locks the business days involved and takes the receipt time.
        accepted = financial and business_days.accept(conn, batch.store_id, [e.occurred_at for e in financial])
        inserted = repository.insert_new_events(conn, batch.batch_id, ordered)
        already_stored = repository.stored_fingerprints(conn, [i for i in unique if i not in inserted])
        conflicts = [i for i, stored in already_stored.items() if stored != unique[i][1]]
        if conflicts:
            raise EventConflict(conflicts)  # leaving the block rolls back the whole batch

        # Committed with the events, so a new sale, return, void or gift-card redemption can never be stored
        # without its receipt context and job. Duplicates keep the context of their first delivery.
        new_financial = [event for event in financial if event.event_id in inserted]
        if new_financial:
            business_days.record_context(conn, batch.store_id, batch.batch_id, accepted,
                                         [(e, referenced_sale(e.event_type, e.payload)) for e in new_financial])
            for processor, types in ((SALES_LEDGER, FINANCIAL_EVENT_TYPES), (GIFT_CARDS, GIFT_CARD_EVENT_TYPES)):
                if any(e.event_type in types for e in new_financial):
                    repository.create_processing_job(conn, batch.store_id, batch.batch_id, processor)

        row = repository.record_counts(conn, batch, new_events=len(inserted),
                                       duplicate_events=len(batch.events) - len(inserted))
    return receipt(row, batch_retry=False)


def unique_events(events: list[EventEnvelope], fingerprints: list[str]) -> dict[UUID, tuple[EventEnvelope, str]]:
    """Collapses identical repeats inside one batch; a repeat with different contents is a conflict."""
    unique = {}
    for event, event_fingerprint in zip(events, fingerprints):
        seen = unique.setdefault(event.event_id, (event, event_fingerprint))
        if seen[1] != event_fingerprint:
            raise EventConflict([event.event_id])
    return unique


def receipt(row: Row, batch_retry: bool) -> BatchReceipt:
    return BatchReceipt(batch_id=row.batch_id, store_id=row.store_id, event_count=row.event_count,
                        batch_fingerprint=row.fingerprint,
                        new_events=row.new_events, duplicate_events=row.duplicate_events,
                        received_at=row.received_at, batch_retry=batch_retry, replica=REPLICA_ID)
