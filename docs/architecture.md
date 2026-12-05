# Architecture

This is the detailed reference. [design.md](design.md) is the short official design document, and
[data_model.md](data_model.md) lists the tables. Component deep dives: [STORE_EDGE.md](STORE_EDGE.md),
[SYNC.md](SYNC.md), [CENTRAL_INGESTION.md](CENTRAL_INGESTION.md), [SALES_LEDGER.md](SALES_LEDGER.md),
[BUSINESS_DAY_CLOSE.md](BUSINESS_DAY_CLOSE.md), [GIFT_CARDS.md](GIFT_CARDS.md).

## System context

300 stores with 8 terminals each (2,400 terminals). Each store has a LAN that stays up, and a WAN link to head
office that can fail for hours. Terminals must keep selling during a WAN or central outage. Central must report
exact per-store, per-business-day totals in the store's timezone, with the day closing at 02:00 local time.
Delivery is at least once at every hop; financial effects must happen exactly once.

The compose stack runs one store (STORE-001) with a real edge and simulator, and central provisions 300 dev
stores so the harness can play the others.

## Components

| Component | Process | Why it exists |
|---|---|---|
| POS terminals | `terminal-simulator` (8 terminals) | Create events with their own `event_id`; retry until acknowledged |
| Store edge | `store-edge` (FastAPI) + `store-postgres` | Durable local acceptance so a sale never depends on the WAN; offline gift-card checks |
| Sync worker | `store-sync-worker` (same image, separate process) | The only store process on the WAN; batches and uploads; marks delivered only on a valid receipt |
| Load balancer | `central-lb` (nginx, port 8080) | One entry point for stores, round-robin over replicas |
| Central API | `central-api-1`, `central-api-2` (FastAPI, stateless) | Batch ingestion, totals and business-day reads, gift-card API |
| Central database | `central-db` (PostgreSQL 16) | Single source of truth; constraints and triggers enforce the invariants |
| Migrations + seed | `central-migrate` (one shot) | Schema, then store settings; replicas and workers wait for it to succeed |
| Sales ledger worker | `sales-ledger-worker` | Turns sale/return/void into ledger entries and daily totals |
| Gift-card worker | `gift-card-worker` | Reconciles uploaded offline redemptions, records overspend incidents |
| Day-close worker | `business-day-close-worker` | Closes each store's day after its cutoff and freezes the totals |

The shared `event_contract/` package defines the envelope (six event types, integer-only payloads, canonical
UTC timestamps), the SHA-256 fingerprint over canonical JSON, and Ed25519 sign/verify helpers.

## Event lifecycle

1. The terminal creates an envelope with a fresh `event_id` and `POST /api/v1/events` to the edge.
2. The edge validates it (schema, terminal token matches `terminal_id`, `store_id` is this store) and
   computes its fingerprint.
3. It inserts the event in one transaction; on commit it answers `201 DURABLY_STORED`. A retry with the same
   id and fingerprint gets `200` with `duplicate: true`; the same id with another fingerprint gets `409`.
4. The sync worker claims the store's `PENDING_CENTRAL` events into a new `sync_batches` row in one short
   transaction. Batch membership is immutable (trigger), so a retry re-sends the identical batch.
5. It uploads `POST /api/v1/events/batch` through `central-lb`, with no transaction open during the request.
6. Central, in **one transaction**: checks the batch id (`ingestion_batches`, same fingerprint → same receipt,
   different → 409), inserts each event into `event_log` (unique `event_id`; existing id with a different
   fingerprint → 409 for the whole batch), records each new event's `financial_event_context`, and creates the
   `processing_jobs` row. It returns `COMMITTED` with new and duplicate counts.
7. The sales ledger worker claims a job and, in **one transaction**, resolves references, appends ledger
   entries and updates `store_day_sales_totals`. A failure rolls everything back and the job stays pending.
8. The edge checks the receipt (batch id, store, fingerprint, counts) and only then marks the events
   `DELIVERED`. Anything else is retried (transient) or blocked for an operator (409/422/413).

## Consistency boundaries

| Decision | Authoritative component |
|---|---|
| Was the event accepted? | Store edge (`events`), at commit |
| Is it delivered? | Central's `COMMITTED` receipt, recorded by the edge |
| Financial effect and daily totals | Central (`financial_ledger_entries`, then `store_day_sales_totals`) |
| Business day of an event, closed or open | Central (`financial_event_context`, `store_business_days`) |
| Gift-card balance, escrow, online redemption | Central |
| An offline gift-card payment at the till | Store edge, within the signed permit Central issued |

## Transaction boundaries (from the code)

| Operation | Transaction |
|---|---|
| Edge event persistence | `ingest()`: one insert, committed before the HTTP answer |
| Edge batch claim | `sync_worker.claim()`: create/lease batch and mark events `BATCHED`, one commit |
| Edge acknowledgement | separate transaction after the HTTP response |
| Central batch ingestion | `ingest_batch()`: one `engine.begin()` for batch, events, contexts and job; store receipt advisory lock held to commit |
| Ledger posting and totals | `process_next_job()`: one transaction per job (claim, entries, totals, outcomes) |
| Late reference settlement | `settle_arrived_references()`: one transaction per pass |
| Gift-card permit allocation | `allocate_permit()` under `engine.begin()`, card row `FOR UPDATE`; DB trigger rechecks escrow at commit |
| Online redemption | `redeem_online()` in one transaction, card row `FOR UPDATE` |
| Offline consumption at the edge | `redeem()`: trigger consumed, permit decremented and redemption event stored in one transaction before the 201 |
| Central reconciliation | gift-card worker: one transaction per batch job (`process_next_job`), all redemptions of the batch |
| Business-day close | two transactions per day (`OPEN→CLOSING`, then `CLOSING→CLOSED` with totals and hash), row `FOR UPDATE` |

## Ordering and reference resolution

- **Duplicates**: unique `event_id` at the edge and at central, plus the fingerprint check. A duplicate is
  counted and ignored; it never posts twice (`financial_event_processing`, unique `(source_event_id, entry_type)`).
- **Out of order**: the result is independent of arrival order. Each sale has a `sale_cases` row; returns and
  voids are `sale_actions`. The worker replays a sale's accepted facts in `receipt_seq` order.
- **Return before sale**: parked as `PENDING_REFERENCE`, resolved when the sale arrives.
- **Void before sale**: also parked; when both arrive the void cancels the sale (winning void by
  `(occurred_at, event_id)`).
- **Late arrival**: `occurred_at` is the economic time; `central_received_at`/`first_received_at` is the receipt
  time. Posting date = `max(economic date, business date open when the deciding event was accepted)`.
- **Clock skew**: events more than `FUTURE_EVENT_TOLERANCE_SECONDS` ahead of central are stored but rejected
  `FUTURE_EVENT_TIMESTAMP` and never post.

## Business-day closing

- Cutoff per store from `store_settings_versions` (default 02:00, Asia/Kolkata in dev).
- `OPEN → CLOSING → CLOSED`. CLOSING waits (no timeout) until earlier days are closed and every ledger job
  of a batch accepted before the cutoff has run; stalls are logged and shown in `/metrics`.
- Ingestion holds the day rows `FOR SHARE` while storing a batch; close takes them `FOR UPDATE`, so a batch is
  either before or after the cut, never half.
- Closing copies the totals into the day row and stores a SHA-256 over gross, returns, voids, void-return
  reversals, net, adjustment count and adjustment net. Gift-card tender totals are **not** in this hash.
- Triggers refuse any ledger insert or totals change on a closed day. A late event posts to the open day as an
  adjustment linked by `adjusts_ledger_entry_id` and `adjustment_for_business_date`.

## Failure and recovery

| Failure | Protection | Recovery |
|---|---|---|
| Terminal retries after a timeout | `event_id` + fingerprint at the edge | same receipt (`200`, duplicate) |
| Store edge SIGKILL / power cut | ack only after commit; `restart: unless-stopped` | events are on disk; sync resumes; edge waits for its DB |
| Sync worker killed mid-upload | lease with expiry; stable `SYNC_WORKER_ID` | `recover()` makes its own in-flight batches due at once |
| WAN or central outage | events stay `PENDING_CENTRAL`/`BATCHED` | backoff up to `SYNC_MAX_BACKOFF_SECONDS`, then drain in order |
| Central replica failure | stateless replicas, shared DB | nginx uses the other; retry is idempotent |
| Central DB error during a batch | single transaction | `503`, nothing stored; edge retries |
| Duplicate batch | `ingestion_batches` key + fingerprint | same receipt, `batch_retry: true` |
| Conflicting event id or batch id | fingerprint comparison | `409`; edge marks the batch `BLOCKED` for an operator |
| Ledger/close worker crash | durable `processing_jobs`; per-job transaction | job stays pending; any worker resumes; several can run |
| Late event after close | closed-day triggers | adjustment on the open day |
| Duplicate QR trigger / replayed permit | single-use rows; store- and bill-bound signed claims | rejected at the edge; at central one approved redemption per permit and per trigger (unique partial indexes) |
| Store overspends offline | escrow E ≤ B + H, checked in code and by trigger | card may reach −H at worst; incident recorded |

## Known gaps

See the README "Known limitations". In short: no physical drop-and-rebuild, no gift-card totals rebuild, no
permit release/revocation API, permits are imported through an edge endpoint rather than fetched by the sync
worker, and loyalty balances (M7) and 10M snapshots (M8) are deferred.
