# Design overview

A one-to-two page summary of how the system works and why. Component detail lives in the linked docs;
full detail is in [architecture.md](architecture.md) and [data_model.md](data_model.md); test evidence lives in [P2_ACCEPTANCE_MATRIX.md](P2_ACCEPTANCE_MATRIX.md) and [test_results.md](test_results.md).

## Problem

A grocery chain's stores must keep selling when the WAN to head office is down, and head office must end up
with exactly-once, correct daily totals per store, whatever order or how many times events arrive.

## Shape of the system

```
 8 POS terminals ──LAN──> Store Edge (FastAPI + Postgres) ──> sync worker ──WAN──> central-lb (nginx)
                                                                                   ├─ central-api-1 ┐
                                                                                   └─ central-api-2 ┴─> central-db
                                                       sales-ledger / gift-card / day-close workers ─┘
```

- **Event contract** (`event_contract/`): one envelope, canonical timestamps and a payload fingerprint shared
  by edge and central, so an event has the same identity everywhere. Same id with a different payload is a
  conflict (409), never a silent overwrite.
- **Store edge** ([STORE_EDGE.md](STORE_EDGE.md)): terminals POST events over the store LAN. The edge commits
  each one durably before acknowledging, and keeps accepting while the WAN is down.
- **Sync worker** ([SYNC.md](SYNC.md)): a separate process, the only store component on the WAN. It leases
  pending events into batches, uploads them, and marks them delivered only after central confirms the commit.
  A crash mid-upload just re-sends the same batch id; central deduplicates.
- **Central ingestion** ([CENTRAL_INGESTION.md](CENTRAL_INGESTION.md)): two stateless replicas behind nginx,
  one PostgreSQL. A batch is stored in one transaction with a unique `event_id`, so concurrent duplicates on
  both replicas store each event once and a reader never sees half a batch.
- **Sales ledger** ([SALES_LEDGER.md](SALES_LEDGER.md)): a worker turns sales, returns and voids into an
  append-only ledger and per-store-day totals. Posting is order-independent: a return before its sale is
  parked (`PENDING_REFERENCE`) and resolved when the sale arrives; a void cancels whichever it meets.
- **Business-day close** ([BUSINESS_DAY_CLOSE.md](BUSINESS_DAY_CLOSE.md)): each store's day closes at its local
  cutoff (Asia/Kolkata, 02:00 by default); totals are hashed and frozen by a database trigger. Late events post
  to the current open day as adjustments, never rewriting a closed day.
- **Gift cards** ([GIFT_CARDS.md](GIFT_CARDS.md)): balances live at central as a sum of ledger entries. Online
  redemption is exact. Offline redemption uses store-bound, Ed25519-signed permits that put money in escrow, so
  the total a card can go negative while stores are disconnected is bounded by a configurable overspend limit H
  (invariant E ≤ B + H). Overspends are reconciled once and flagged as incidents.

## Data model (authoritative vs derived)

| Side | Authoritative, append-only | Derived / control |
|---|---|---|
| Store edge | `events` (unique event id + fingerprint) | `sync_batches`, `sync_batch_events` (upload state), `gift_card_permits`, `gift_card_triggers` (single-use) |
| Central | `event_log` (unique `event_id`), `ingestion_batches`, `financial_ledger_entries`, `gift_card_ledger_entries` | `store_day_sales_totals`, `store_day_gift_card_totals` (projections), `processing_jobs`, `sale_cases`/`sale_actions` (reference resolution), `store_business_days` (close status + hash), `store_settings_versions`, `gift_card_permits`, `gift_card_overspend_incidents` |

All money is `BIGINT` minor units. Totals are rebuildable from `financial_ledger_entries`; the ledger is what
`event_log` implies (`sales_ledger verify`).

## Failure handling

| Failure | Protection | Recovery |
|---|---|---|
| Terminal retries after a timeout | event id + fingerprint at the edge | same result returned; different payload → 409 |
| Store edge SIGKILL / power cut | ack only after Postgres commit | restart; sync resumes its own leased batches |
| WAN or central outage | events stay pending at the edge | sync worker backs off and drains on reconnect |
| One central replica dies | stateless replicas, shared DB | nginx routes to the other; batch retry is idempotent |
| Duplicate batch / event | unique batch id and `event_id` | same acknowledgement, stored once |
| Ledger or close worker crash | durable `processing_jobs`, one transaction per batch | worker resumes; safe to run several |
| Late event after close | trigger freezes closed days | posted as an adjustment to the open day |
| Replayed QR trigger / permit | single-use rows, store- and bill-bound signatures | rejected at the edge |

## Key decisions

| Decision | Why |
|---|---|
| Edge acknowledges only after a local durable commit | A terminal never loses a sale to a WAN or central outage. |
| Idempotency by event id + fingerprint at every hop | Retries are always safe; duplicates are cheap and expected (12% in the replay). |
| One transaction per central batch | No partial-batch visibility for readers (proved at 50 rps). |
| Append-only ledger, totals as a projection | Totals can be rebuilt and compared by SHA-256; history is never edited. |
| Posting date = max(economic time, received time) | Late events cannot change a closed day; they become adjustments. |
| Closed days frozen by a trigger, not by app code | Enforced even against a buggy worker or a manual query. |
| Migrations and seeding as a one-shot `central-migrate` service | Replicas start only after the schema and the stores exist; re-running the seed adds nothing. |
| Workers are separate processes, safe to run more than once | Each can restart or scale independently of the API. |

## Running it

`cp .env.example .env && docker compose up --build`. `central-migrate` runs `alembic upgrade head` and
`python -m app.seed_stores` and must finish successfully before the replicas and workers start; the store edge
applies its own migrations on start and the sync worker waits for it to be healthy. Every variable has a
development default in `docker-compose.yml`, so `.env` only overrides.

## What is not done

- Physical drop-and-rebuild of the totals in a disposable database: NOT BUILT (the shadow-table rebuild with an
  identical SHA-256 is the evidence instead). Gift-card totals projection has no rebuild command.
- Loyalty balances / PN-counter convergence (M7) and the 10M-event snapshot benchmark (M8): deferred.
- 100k replay used 20 stores, not 300, and simulated outages in the uploader rather than cutting the real WAN.
- Fresh-volume clean start was not run on submission day (disk space and a concurrent test run).
- Auth is static bearer tokens from the environment; all keys and tokens in the repo are development values.
