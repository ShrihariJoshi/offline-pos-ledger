# Central ingestion

Store edges upload events in batches. Two identical replicas behind a load
balancer store them in one shared PostgreSQL. This milestone records durable
arrival only: no sales, returns, gift-card, loyalty or business-day processing.

```
 store-edge ──wan──► central-lb (nginx, round robin) ──► central-api-1 ─┐
                                                     └─► central-api-2 ─┴─► central-db
```

`central-migrate` runs `alembic upgrade head` once and exits; both replicas start
only after it succeeds, so they never race to migrate. nginx resolves the replica names once
at start, so `central-lb` declares `restart: true` on both replicas: when compose recreates one
(new address), it restarts nginx too.

## Shared event contract (`event_contract/`)

Store edge and central import the same code, so there is one definition of event identity.

- `EventEnvelope`: the typed envelope. `occurred_at` must carry an offset and is
  converted to UTC; floats are rejected anywhere in the payload.
- `canonical_timestamp`: UTC, microseconds, `Z` (`2026-12-04T12:00:00.000000Z`).
  `2026-12-04T12:00:00Z` and `2026-12-04T17:30:00+05:30` give the same text.
- `canonical_json`: keys sorted at every level, no whitespace. With floats excluded,
  every number has one text form.
- `fingerprint`: SHA-256 of the canonical JSON of every envelope field and the
  payload. Transport data (batch ID, upload time, retry count) is not part of it.
- `event_id` alone is the identity. `terminal_sequence` is diagnostic: gaps and
  resets are accepted, and it is never a deduplication key.

## API

`POST /api/v1/events/batch` with `Authorization: Bearer <store token>`.

```json
{"batch_id": "uuid", "store_id": "STORE-001", "events": [ <EventEnvelope>, ... ]}
```

| Outcome | Status |
|---|---|
| Batch committed | 201, receipt with `batch_id`, `store_id`, `status: COMMITTED`, `event_count`, `batch_fingerprint`, `new_events`, `duplicate_events`, `received_at`, `batch_retry: false` |
| Same batch again (same ID, same content) | 201, the original receipt with `batch_retry: true` |
| An event ID already stored with other content, or two different copies in one batch | 409 `event_id_conflict` with the IDs; nothing from the batch is stored |
| Batch ID reused for other events | 409 `batch_id_conflict` |
| Event from another store, malformed event, float money, over 1,000 events | 422 |
| Token for another store / unknown token | 403 / 401 |
| Database error | 503, nothing stored |

## Transaction (`central/app/batch_ingestion.py`)

1. Fingerprint every event; collapse identical repeats; different repeats → 409 before any SQL.
2. One transaction:
   1. `INSERT INTO ingestion_batches … ON CONFLICT DO NOTHING`. If the batch already
      exists, compare batch fingerprints: equal → return the stored receipt; different → 409.
   2. `INSERT INTO event_log … ON CONFLICT (event_id) DO NOTHING RETURNING event_id`,
      one multi-row statement, in event_id order.
   3. For IDs not inserted, compare stored and incoming fingerprints. Any mismatch raises,
      which rolls back the batch row and every event inserted in step 2.
   4. Record `new_events` / `duplicate_events` on the batch row.
3. Commit, then build the receipt.

Why it is safe across replicas:
- The unique constraints decide, not the application. If both replicas insert the
  same `event_id`, Postgres makes the second wait for the first to commit, then
  reports a conflict, so the second sees a committed row and counts a duplicate.
  The same holds for the batch row.
- Inserting in `event_id` order means two batches that share events lock rows in the
  same order: they wait for each other instead of deadlocking. `ingest_seq` therefore
  follows `event_id` order within a batch; it is a diagnostic arrival counter, not
  business order (the edge's `received_seq` keeps terminal arrival order).
- Readers see a batch all at once or not at all: every row is written in one
  transaction and Postgres never shows uncommitted rows.

Ingestion deduplication is not exactly-once business effects. The processing
milestone must apply each stored event's effect exactly once on top of this log.

## Tables (`central/migrations/versions/0001_event_log.py`)

- `event_log`: `ingest_seq`, `event_id` (unique), envelope fields, `payload` (JSONB),
  `fingerprint`, `central_received_at` (database clock), `batch_id` (the batch that first
  delivered it). Indexes on `(store_id, occurred_at)`, `event_type`, `batch_id`; `ingest_seq`
  is the primary key.
- `ingestion_batches`: primary key `(store_id, batch_id)`, `fingerprint`, `received_at`,
  `event_count`, `new_events`, `duplicate_events`.

## Tests

`central/tests` (15, against a fresh `central_test` database):
single batch, batch retry, event in a new batch, conflicting reuse, conflict rolls back
the whole batch, repeats inside a batch, batch ID reuse, equivalent timestamps, sequence
gaps and resets, foreign-store events, store authorization, database failure, floats, UTC storage.

`harness/tests/test_central_system.py` (7, against the compose stack):

| Test | What it shows |
|---|---|
| `test_same_event_on_both_replicas_at_once_is_stored_once` | 20 events, each sent to both replicas simultaneously: 20 rows, 20 new + 20 duplicates |
| `test_same_batch_on_both_replicas_gives_one_receipt` | identical receipts, one marked as the retry |
| `test_both_replicas_reject_the_same_invalid_batch_identically` | same 422 from each replica |
| `test_readers_never_see_part_of_a_batch` | a reader polling during a 1,000-event upload only ever sees 0 or 1,000 rows |
| `test_lost_response_then_retry_adds_no_rows` | a proxy drops the response after commit; the retry returns the stored receipt |
| `test_committed_events_survive_restart_of_replicas_and_database` | |
| `test_events_stored_by_the_edge_keep_their_fingerprint_centrally` | envelopes rebuilt from the edge database get the same fingerprint centrally |

## Limits

- Store tokens come from an environment variable (`STORE_TOKENS`); no rotation.
- No read API yet; tests read `event_log` directly.
- Batch size is capped at 1,000 events.
- The store edge does not upload yet; the synchronization worker is the next milestone.
