"""SQL for the synchronization worker. Every function runs inside the caller's transaction."""
from uuid import UUID, uuid4

from sqlalchemy import text
from sqlalchemy.engine import Connection, Row

from event_contract.envelope import EventEnvelope
from event_contract.fingerprint import batch_fingerprint, canonical_json

ENVELOPE_COLUMNS = """e.event_id, e.store_id, e.terminal_id, e.terminal_sequence, e.event_type,
                      e.occurred_at, e.schema_version, e.customer_id, e.payload"""


def oldest_eligible_batch(conn: Connection) -> Row | None:
    """Locks the oldest batch that is due for upload or whose lease expired. Other workers skip it."""
    return conn.execute(text("""
        SELECT batch_id FROM sync_batches
        WHERE (status = 'READY' AND next_attempt_at <= now())
           OR (status = 'IN_FLIGHT' AND lease_expires_at < now())
        ORDER BY created_at
        LIMIT 1
        FOR UPDATE SKIP LOCKED
    """)).first()


def has_unacknowledged_batch(conn: Connection) -> bool:
    """True while a batch is uploading, backing off or locked by another worker: no new batch is built then."""
    return conn.execute(text("SELECT EXISTS (SELECT 1 FROM sync_batches WHERE status IN ('READY', 'IN_FLIGHT'))")).scalar()


def create_batch(conn: Connection, store_id: str, max_events: int, max_bytes: int) -> UUID | None:
    """Freezes the oldest pending events into a new READY batch, or returns None if there are none."""
    rows = conn.execute(text(f"""
        SELECT {ENVELOPE_COLUMNS}, e.fingerprint
        FROM events e
        WHERE e.store_id = :store_id AND e.delivery_status = 'PENDING_CENTRAL'
        ORDER BY e.received_seq, e.event_id
        LIMIT :max_events
        FOR UPDATE SKIP LOCKED
    """), {"store_id": store_id, "max_events": max_events}).mappings().all()

    batch_id = uuid4()
    # Exact size of the request body: the empty batch, plus each event and the comma before it.
    size = len(request_body(batch_id, store_id, []))
    members = []
    for row in rows:
        size += len(canonical_json(envelope(row)).encode()) + (1 if members else 0)
        if members and size > max_bytes:
            break
        members.append(row)
    if not members:
        return None

    conn.execute(text("""
        INSERT INTO sync_batches (batch_id, store_id, status, fingerprint, event_count)
        VALUES (:batch_id, :store_id, 'READY', :fingerprint, :event_count)
    """), {"batch_id": batch_id, "store_id": store_id, "event_count": len(members),
           "fingerprint": batch_fingerprint(store_id, [row["fingerprint"] for row in members])})
    conn.execute(
        text("INSERT INTO sync_batch_events (batch_id, event_id, position) VALUES (:batch_id, :event_id, :position)"),
        [{"batch_id": batch_id, "event_id": row["event_id"], "position": position}
         for position, row in enumerate(members)],
    )
    conn.execute(text("UPDATE events SET delivery_status = 'BATCHED' WHERE event_id = ANY(:event_ids)"),
                 {"event_ids": [row["event_id"] for row in members]})
    return batch_id


def request_body(batch_id: UUID, store_id: str, events: list[dict]) -> bytes:
    """The upload body, in the same canonical JSON as the fingerprints."""
    return canonical_json({"batch_id": str(batch_id), "store_id": store_id, "events": events}).encode()


def lease_batch(conn: Connection, batch_id: UUID, worker_id: str, lease_seconds: float) -> Row:
    return conn.execute(text("""
        UPDATE sync_batches
        SET status = 'IN_FLIGHT', lease_owner = :worker_id,
            lease_expires_at = now() + make_interval(secs => :lease_seconds),
            attempt_count = attempt_count + 1, last_attempt_at = now()
        WHERE batch_id = :batch_id
        RETURNING batch_id, store_id, fingerprint, event_count, attempt_count
    """), {"batch_id": batch_id, "worker_id": worker_id, "lease_seconds": lease_seconds}).one()


def batch_events(conn: Connection, batch_id: UUID) -> list[dict]:
    rows = conn.execute(text(f"""
        SELECT {ENVELOPE_COLUMNS}
        FROM sync_batch_events m JOIN events e USING (event_id)
        WHERE m.batch_id = :batch_id
        ORDER BY m.position
    """), {"batch_id": batch_id}).mappings().all()
    return [envelope(row) for row in rows]


def envelope(row) -> dict:
    """The envelope exactly as the terminal sent it, in canonical JSON form."""
    fields = {key: row[key] for key in EventEnvelope.model_fields}
    return EventEnvelope.model_validate(fields).model_dump(mode="json")


def mark_acknowledged(conn: Connection, batch_id: UUID, upload_ms: int) -> bool:
    """Marks the batch and all its events delivered together. False if it already was."""
    status = conn.execute(text("SELECT status FROM sync_batches WHERE batch_id = :batch_id FOR UPDATE"),
                          {"batch_id": batch_id}).scalar_one()
    if status == "ACKNOWLEDGED":
        return False
    conn.execute(text("""
        UPDATE events SET delivery_status = 'DELIVERED'
        WHERE event_id IN (SELECT event_id FROM sync_batch_events WHERE batch_id = :batch_id)
    """), {"batch_id": batch_id})
    conn.execute(text("""
        UPDATE sync_batches
        SET status = 'ACKNOWLEDGED', acknowledged_at = now(), last_error = NULL, last_upload_ms = :upload_ms,
            lease_owner = NULL, lease_expires_at = NULL
        WHERE batch_id = :batch_id
    """), {"batch_id": batch_id, "upload_ms": upload_ms})
    return True


def release_own_leases(conn: Connection, worker_id: str) -> int:
    """On start: batches this worker held when it stopped are due again now, without waiting for the lease."""
    return conn.execute(text("""
        UPDATE sync_batches
        SET status = 'READY', next_attempt_at = now(), lease_owner = NULL, lease_expires_at = NULL
        WHERE status = 'IN_FLIGHT' AND lease_owner = :worker_id
    """), {"worker_id": worker_id}).rowcount


def release_batch(conn: Connection, batch_id: UUID, worker_id: str, status: str, error: str,
                  retry_in_seconds: float, upload_ms: int) -> None:
    """Gives up this worker's lease after a failed attempt. A worker that lost its lease changes nothing."""
    conn.execute(text("""
        UPDATE sync_batches
        SET status = :status, last_error = :error, last_upload_ms = :upload_ms,
            next_attempt_at = now() + make_interval(secs => :retry_in_seconds),
            lease_owner = NULL, lease_expires_at = NULL
        WHERE batch_id = :batch_id AND status = 'IN_FLIGHT' AND lease_owner = :worker_id
    """), {"batch_id": batch_id, "worker_id": worker_id, "status": status, "error": error,
           "retry_in_seconds": retry_in_seconds, "upload_ms": upload_ms})


def sync_stats(conn: Connection) -> dict:
    """The pending count is in repository.event_stats."""
    events = conn.execute(text("""
        SELECT count(*) FILTER (WHERE delivery_status = 'BATCHED') AS batched_events,
               count(*) FILTER (WHERE delivery_status = 'DELIVERED') AS delivered_events,
               extract(epoch FROM now() - min(received_at) FILTER (WHERE delivery_status <> 'DELIVERED'))::int
                   AS oldest_undelivered_age_seconds
        FROM events
    """)).one()
    batches = conn.execute(text("""
        SELECT count(*) FILTER (WHERE status = 'READY') AS ready_batches,
               count(*) FILTER (WHERE status = 'IN_FLIGHT') AS in_flight_batches,
               count(*) FILTER (WHERE status = 'BLOCKED') AS blocked_batches,
               count(*) FILTER (WHERE status = 'ACKNOWLEDGED') AS acknowledged_batches,
               coalesce(sum(attempt_count), 0) AS upload_attempts,
               coalesce(sum(attempt_count), 0) - count(*) FILTER (WHERE status IN ('ACKNOWLEDGED', 'IN_FLIGHT'))
                   AS failed_upload_attempts,
               max(acknowledged_at) AS last_successful_sync_at,
               avg(last_upload_ms) FILTER (WHERE status = 'ACKNOWLEDGED')::int AS mean_upload_ms
        FROM sync_batches
    """)).one()
    # Why the oldest unfinished batch is not delivered yet (e.g. "auth: 401"), and every blocked batch.
    errors = conn.execute(text("""
        SELECT batch_id::text, status, last_error FROM sync_batches
        WHERE last_error IS NOT NULL AND status <> 'ACKNOWLEDGED'
        ORDER BY created_at LIMIT 20
    """)).mappings().all()
    return {**events._asdict(), **batches._asdict(), "batch_errors": [dict(e) for e in errors]}
