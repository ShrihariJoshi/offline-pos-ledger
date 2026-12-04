from uuid import UUID

from sqlalchemy import select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import Connection, Row

from app.db import event_log, ingestion_batches
from app.schemas import EventBatch
from event_contract.envelope import EventEnvelope


def claim_batch(conn: Connection, batch: EventBatch, fingerprint: str) -> Row | None:
    """Records the batch. Returns None if it is new, or the stored batch if this is a retry."""
    claimed = conn.execute(
        insert(ingestion_batches)
        .values(store_id=batch.store_id, batch_id=batch.batch_id, fingerprint=fingerprint,
                event_count=len(batch.events), new_events=0, duplicate_events=0)
        .on_conflict_do_nothing()
        .returning(ingestion_batches.c.batch_id)
    ).first()
    if claimed:
        return None
    return conn.execute(
        select(ingestion_batches).where(ingestion_batches.c.store_id == batch.store_id,
                                        ingestion_batches.c.batch_id == batch.batch_id)
    ).one()


def insert_new_events(conn: Connection, batch_id: UUID, events: list[tuple[EventEnvelope, str]]) -> set[UUID]:
    """Inserts the events whose event_id is not stored yet and returns those ids."""
    rows = [{**event.model_dump(), "fingerprint": fingerprint, "batch_id": batch_id}
            for event, fingerprint in events]
    inserted = conn.execute(
        insert(event_log).on_conflict_do_nothing(index_elements=["event_id"]).returning(event_log.c.event_id),
        rows,
    )
    return set(inserted.scalars())


def stored_fingerprints(conn: Connection, event_ids: list[UUID]) -> dict[UUID, str]:
    rows = conn.execute(
        select(event_log.c.event_id, event_log.c.fingerprint).where(event_log.c.event_id.in_(event_ids))
    )
    return dict(rows.all())


def record_counts(conn: Connection, batch: EventBatch, new_events: int, duplicate_events: int) -> Row:
    return conn.execute(
        update(ingestion_batches)
        .where(ingestion_batches.c.store_id == batch.store_id, ingestion_batches.c.batch_id == batch.batch_id)
        .values(new_events=new_events, duplicate_events=duplicate_events)
        .returning(*ingestion_batches.c)
    ).one()


def create_processing_job(conn: Connection, store_id: str, batch_id: UUID, processor_name: str) -> None:
    conn.execute(
        text("INSERT INTO processing_jobs (store_id, batch_id, processor_name) VALUES (:store_id, :batch_id, :processor)"),
        {"store_id": store_id, "batch_id": batch_id, "processor": processor_name},
    )
