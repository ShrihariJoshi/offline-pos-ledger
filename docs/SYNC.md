# Store edge → central synchronization

`store-sync-worker` is a separate process built from the store edge code. It shares
the store database, is the only store component on the `wan` network, and moves
`PENDING_CENTRAL` events to central with `POST /api/v1/events/batch`. An event
becomes `DELIVERED` only after central has acknowledged the batch that holds it.

```
 POS ──lan──► store-edge ──► store-postgres ◄── store-sync-worker ──wan──► central-lb ──► replicas ──► central-db
```

## Tables

`store_edge/migrations/versions/0002_sync_batches.py` and `0003_batched_events.py`:

- `sync_batches`: `batch_id`, `store_id`, `status` (`READY`, `IN_FLIGHT`, `ACKNOWLEDGED`,
  `BLOCKED`), `fingerprint`, `event_count`, `attempt_count`, `created_at`, `last_attempt_at`,
  `next_attempt_at`, `acknowledged_at`, `last_error`, `last_upload_ms`, `lease_owner`,
  `lease_expires_at`. Partial indexes on unfinished batches and on `IN_FLIGHT` leases.
- `sync_batch_events`: `(batch_id, event_id)` primary key, unique `(batch_id, position)`,
  `position >= 0`, unique `event_id` (an event is in at most one batch), foreign keys to both
  tables. A trigger rejects every `UPDATE` and `DELETE`, so membership cannot change.
- `events.delivery_status`: `PENDING_CENTRAL` → `BATCHED` (frozen into a batch) → `DELIVERED`.

A batch's ID and membership are written once and never changed. Every retry sends
the same `batch_id` and the same envelopes in the same order, so central's batch
idempotency always recognises it.

## One worker step (`store_edge/app/sync_worker.py`)

0. **On start** (`recover()`): batches still `IN_FLIGHT` under this `SYNC_WORKER_ID` are made
   due again at once, so a restarted worker does not wait for its own lease.
1. **Claim, in one short transaction** (`claim()`):
   - lock the oldest batch that is `READY` and due, or `IN_FLIGHT` with an expired lease
     (`FOR UPDATE SKIP LOCKED`);
   - if there is none but some batch is still unfinished (uploading elsewhere or backing off),
     do nothing: one batch at a time per store;
   - otherwise build a new batch: this store's `PENDING_CENTRAL` events in `received_seq`,
     `event_id` order (`FOR UPDATE SKIP LOCKED`), up to `SYNC_BATCH_MAX_EVENTS` and
     `SYNC_BATCH_MAX_BYTES` (the exact size of the canonical request body); insert the batch and
     its members, set the events to `BATCHED`;
   - lease it (`IN_FLIGHT`, `lease_owner`, `lease_expires_at`, `attempt_count + 1`) and **commit**.
2. Read the envelopes back in `position` order and upload them as canonical JSON (the same
   serialization as the fingerprints, from `event_contract/`). No transaction or lock is open
   during the HTTP request.
3. Record the result in one transaction:

| Central answer | Action | Batch afterwards |
|---|---|---|
| 200/201 with a valid receipt | lock the batch; unless already acknowledged, mark its events `DELIVERED` and it `ACKNOWLEDGED`, clear the lease | done |
| timeout, network error, 5xx | retry the same batch | `READY`, backoff 2, 4, 8, 16 … s with jitter, capped at `SYNC_MAX_BACKOFF_SECONDS` |
| 429 | retry after `Retry-After` | `READY` |
| 401 / 403 | pause; error log, `batch_errors` in `/metrics` | `READY`, retried every `SYNC_MAX_BACKOFF_SECONDS` |
| 409, 422, 413, invalid receipt | stop; error log | `BLOCKED`; its events stay `BATCHED`; later events keep flowing |

A receipt is valid only when `batch_id`, `store_id` and `batch_fingerprint` match the batch,
`status` is `COMMITTED`, `event_count` equals the batch size, and `new_events +
duplicate_events` equals it too. An HTTP 200 with any other receipt is never acknowledged.

Transient failures are retried forever. Nothing is deleted or skipped: a blocked batch
stays visible in `/metrics` and in `sync_batches.last_error`.

## Failure cases

- **Central commits, the response is lost.** The batch goes back to `READY`; the retry sends
  the same batch, central returns its stored receipt, the events become `DELIVERED`. No
  replacement batch is ever built for a timeout.
- **Worker dies before, during or after uploading.** The batch stays `IN_FLIGHT` with a lease.
  The same worker resumes it on restart; any other worker resumes it once the lease expires
  (`SYNC_LEASE_SECONDS`, longer than the HTTP timeout). Central's idempotency, not the lease,
  prevents duplicates.
- **Two workers at once.** `SKIP LOCKED` means a batch is claimed by one of them; the unique
  `event_id` in `sync_batch_events` makes double assignment impossible. Compose runs one worker.
- **Store database down.** The step logs and returns; the loop retries after
  `SYNC_POLL_INTERVAL_SECONDS`.
- **WAN down.** POS ingestion is untouched (the worker is the only WAN client); events
  accumulate as `PENDING_CENTRAL`, plus one `BATCHED` batch being retried.
- **413.** Central rejects an oversized body before committing, but the worker does not split
  automatically: the 1 MB byte limit is below central's 2 MB limit, so a 413 means a
  configuration problem. Splitting would need new batch IDs and is left to an operator.

## Ordering

Batches follow edge arrival order (`received_seq`), and `position` keeps that order inside
a batch. Gaps in `terminal_sequence` never hold anything back, and `occurred_at` is sent
unchanged for central processing to use.

## Observability

`GET /metrics` on store-edge has `pending_central_events` and a `sync` section:
`batched_events`, `delivered_events`, `oldest_undelivered_age_seconds`, `ready_batches`,
`in_flight_batches`, `blocked_batches`, `acknowledged_batches`, `upload_attempts`,
`failed_upload_attempts`, `last_successful_sync_at`, `mean_upload_ms`, and `batch_errors`
(the last error of each unfinished or blocked batch). All are read from the database, so
they survive worker restarts, and none is labelled by event or customer. Worker logs are
JSON with `store_id`, `batch_id`, `event_count`, `attempt_count`, `worker_id`, `duration_ms`,
`outcome` and `error_category`; never tokens or payloads. Store edge readiness only checks the
store database, so central being down never makes POS ingestion unhealthy.

## Configuration

| Variable | Default | Compose |
|---|---|---|
| `CENTRAL_BASE_URL` | `http://localhost:8080` | `http://central-lb` |
| `CENTRAL_API_TOKEN` | empty | `dev-store-token-001` (must match central's `STORE_TOKENS`) |
| `SYNC_ENABLED` | `true` | |
| `SYNC_WORKER_ID` | hostname | `store-sync-worker-1` |
| `SYNC_POLL_INTERVAL_SECONDS` | 1 | |
| `SYNC_BATCH_MAX_EVENTS` | 500 (central accepts up to 1,000) | |
| `SYNC_BATCH_MAX_BYTES` | 1 MiB (nginx accepts 2 MB) | |
| `SYNC_HTTP_TIMEOUT_SECONDS` | 30 | |
| `SYNC_LEASE_SECONDS` | 60 | 40 |
| `SYNC_MAX_BACKOFF_SECONDS` | 300 | 30, so the outage tests drain quickly |

## Tests

`store_edge/tests/test_sync.py` (real store Postgres, real central through `central-lb`;
failures are injected by an httpx transport wrapped around the real one):
nothing pending, one event, count limit with arrival order, exact byte limit, central down,
timeout before commit, 500, 429 with `Retry-After`, **lost acknowledgement**, worker crash
before, during and after upload, restart recovery by worker id, expired lease, 401 pause,
422 block with later events still flowing, real 409 conflict from central, six kinds of wrong
receipt, an event in two batches, membership update/delete, store database down, two workers
claiming at once, four concurrent workers, POS ingestion while central is down, events arriving
during an upload.

`harness/tests/test_sync_system.py` (whole compose stack):

- **Six-hour WAN outage**: the worker is disconnected from `wan`; 5,760 events (8 terminals ×
  6 simulated hours) are all accepted over the LAN and stay undelivered; the worker is
  restarted while still offline and acknowledges nothing; after reconnecting, every edge event
  is in central exactly once with the same fingerprint.
- **Worker SIGKILLed mid-sync**: the restarted worker resumes its batch; full reconciliation.
- **Central replicas, central database, store database, edge and worker restarted** during
  ingestion and sync; full reconciliation.
