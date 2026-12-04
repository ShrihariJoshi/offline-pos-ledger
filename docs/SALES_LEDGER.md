# Sales ledger and daily totals

`sales-ledger-worker` (central image, `python -m app.sales_ledger`) turns `sale`, `return` and
`void` events from `event_log` into append-only ledger entries and per-store daily totals.
The event log stays the source of truth: totals can be rebuilt from it at any time.

## Payload mapping (from `terminal_simulator/event_generator.py`)

| Event | Payload | Used as |
|---|---|---|
| sale | `total_minor`, `currency`, `lines` | `amount_minor` = `total_minor` (positive integer); `currency` must equal the store's |
| return | `sale_id`, `amount_minor`, `reason`, optional `currency` | `sale_event_id` = `sale_id`; positive integer `amount_minor` |
| void | `sale_id`, `reason`, optional `currency` | `sale_event_id` = `sale_id`; cancels the whole sale |

No payload field was renamed. Returns and voids carry no currency today; if one is sent it must
match the sale's.

## Flow

1. **Ingestion** (`central/app/batch_ingestion.py`): when a batch stores at least one new sale, return or
   void, a `processing_jobs` row (`sales_ledger`) is inserted in the same transaction. A batch retry or a
   batch of duplicates creates none. `event_log.batch_id` is the first batch that delivered an event, so a
   job's events are exactly the new ones of its batch. Migration 0002 also creates jobs for batches stored
   before it.
2. **Worker** (`central/app/sales_ledger.py`), one transaction per job:
   claim the oldest due job (`FOR UPDATE SKIP LOCKED`) → load its batch's financial events → reject
   malformed returns/voids → create missing `sale_cases` placeholders and lock the affected cases in
   sale-id order → re-project each affected case from **all** its accepted facts, in receipt order → append
   missing ledger entries → add only the inserted entries to `store_day_sales_totals` (in key order) →
   record each event's outcome → mark the job `PROCESSED` or `PROCESSED_WITH_ERRORS` → commit.
   After each job (or idle poll) the worker settles waiting references: `settle_arrived_references()`
   locks up to 100 `AWAITING_SALE` cases whose event now exists in `event_log` (`SKIP LOCKED`, sale-id
   order) and resolves them the same way. This covers a referenced event that arrives in a batch with no
   sale, return or void (no job is created), or that commits while the job parking the reference is still
   open. Both facts are durable rows, so a later pass of any worker finds them; resolving twice adds nothing.
3. **Read** (`GET /api/v1/stores/{store_id}/daily-totals?from=&to=`): store token must match the path;
   reads the projection only, plus `freshness` (pending and failing jobs, oldest pending job, last
   processed time, events not applied by status).

## Rules (`central/app/sales_projector.py`, pure functions)

`project()` takes the referenced event (or nothing yet) and every action naming it, and returns the
case status, each event's outcome and the ledger entries that should exist. It sorts by
`(occurred_at, event_id)` and never looks at arrival, `ingest_seq`, batch, replica or worker.

| Situation | Outcome |
|---|---|
| Sale not arrived | actions `PENDING_REFERENCE`, no entries |
| Named event is not a sale | actions `REJECTED NOT_A_SALE` |
| Sale invalid (amount, currency) | sale `REJECTED`, its actions `REJECTED SALE_REJECTED` |
| Action from another store | `REJECTED CROSS_STORE_REFERENCE` (the case's store comes only from the sale) |
| Action currency differs from the sale | `REJECTED CURRENCY_MISMATCH` |
| Returns sum > sale | every return `BLOCKED RETURNS_EXCEED_SALE`, no return effect |
| Several voids | earliest `(occurred_at, event_id)` applies, others `REJECTED DUPLICATE_VOID` |

Entries (signed, + adds to net sales): `SALE +S`; `RETURN −R` per applied return; `VOID −S`;
`VOID_RETURN_REVERSAL +R` per applied return of a voided sale (source = the return, `caused_by` = the
void). Each entry is dated by its source event: a return and its reversal share the return's
business date. When an effect posts to a later day than it happened, see
[BUSINESS_DAY_CLOSE.md](BUSINESS_DAY_CLOSE.md).

**Returns against a voided sale.** A void cancels the sale. Every valid return against it is applied
and then neutralised (`RETURN −R`, `VOID_RETURN_REVERSAL +R`, both on the return's date), whether the
return occurred before or after the void, so the case nets to zero and the return day nets to zero.
The `returns_minor` column still shows the goods that came back. The same result comes out for every
arrival order and batch grouping.

**Corrections.** The ledger is append-only (unique `(source_event_id, entry_type)`, and a trigger rejects
`UPDATE`/`DELETE`). If a later fact withdraws an entry already posted (a return that becomes blocked
when another return pushes the total over the sale, or a void superseded by an earlier one), the worker
appends `<TYPE>_CORRECTION` with the opposite amount on the same date. A correction names the entry it
cancels (`corrects_entry_id`, unique) and why (`correction_reason` = the event's error code,
`RETURNS_EXCEED_SALE` or `DUPLICATE_VOID`; for a superseded void `caused_by_event_id` is the void that
won). A check constraint makes these two columns present exactly on `*_CORRECTION` rows. Facts only accumulate and these
changes never reverse, so each entry is posted at most once and corrected at most once. Daily
columns subtract corrections from the column they correct, so every column, not just net, is
independent of arrival order.

## Business date

Local time before `business_day_start` (02:00) belongs to the previous day: 01:59 is still yesterday.
Settings are versioned in the database, see [BUSINESS_DAY_CLOSE.md](BUSINESS_DAY_CLOSE.md).

## Concurrency and failures

- Several workers can run (`--scale sales-ledger-worker=2` in the stack test): jobs are claimed with
  `SKIP LOCKED`; jobs touching the same sale serialize on the sale case lock, taken in sale-id order.
- A crash before commit rolls everything back; the job is still `PENDING`. After commit the job is
  `PROCESSED` and is not claimed again; running it again anyway adds nothing (unique keys, totals only
  for inserted rows).
- Business errors are event outcomes, never retries. Technical errors roll back; the job keeps
  `error_count`, `last_error` and a backoff `next_attempt_at` (up to 5 min) and shows as failing in
  `freshness`.

## Rebuild

`rebuild_totals()` reads every financial event, runs the same `project()` per sale and sums the entries
from scratch. `python -m app.sales_ledger verify` compares it with `store_day_sales_totals` and exits 1
on any difference. It holds the whole event set in memory: fine here, not for the 10-million-event
case (snapshots are a later milestone).

## Observability

- Worker logs are JSON: `job_id`, `store_id`, `batch_id`, `outcome`, `events`, `entries_inserted`,
  `duration_ms`, `error_category`. Never payloads, customer ids or tokens.
- `GET /metrics` on a replica (`localhost:8001`, `localhost:8002`; `central-lb` returns 404 so store edges
  cannot read other stores' numbers): pending, processed, with-errors and failing jobs, oldest pending job
  age, mean and max processing time, events by status (pending references, rejected, blocked), ledger
  entries by type, and when the daily totals were last updated.
- Per store, the daily totals response carries the same lag information in `freshness`.

## Tests

`central/tests/test_sales_ledger.py` (real PostgreSQL): job creation rules; sale ×3, duplicate return and
void; second distinct void; earlier void arriving later; return/void before sale; all 6 orders of
sale/return/void (totals, entries, event outcomes and case status); partial returns; excess returns (both
orders, and with a void); non-sale reference (existing, arriving later in a batch with a financial event,
and arriving later in a batch with none); a non-sale event committed while the job parking the return is
open; 8 concurrent settling passes; a return against a voided sale, occurring before and after the void,
over 11 arrival orders and batch groupings (identical entries, outcomes, case status and every total
column); correction lineage; a correction without lineage refused; cross-store orphan arriving first; currency mismatch; malformed returns; several batches per sale; 4 concurrent workers over 20
interleaved batches; crash before commit; the database dropping the session mid-job; re-running a committed
job; duplicate job insert and a job claimed by two workers; totals read while a batch is being applied;
technical failure with backoff and visibility; append-only trigger; 02:00 boundary; return and reversal
dates; API scoping, lag and metrics; after every scenario, rebuild equals live totals in every column and
every correction points to an entry with the same source, base type, date and opposite amount; a second delivery of the same
simulated events in another order and batching gives the same totals.

`harness/tests/test_sales_ledger_system.py`: 8 terminals → edge → sync → central → two ledger workers;
`verify` matches and the API totals add up.

## Not in this milestone

Gift cards and loyalty. Day close and adjustments are in [BUSINESS_DAY_CLOSE.md](BUSINESS_DAY_CLOSE.md).

Known limitations:
- A return or void whose sale never arrives stays `PENDING_REFERENCE` forever; there is no timeout or alert
  beyond the `freshness` and `/metrics` counts.
- The settling pass checks `event_log` on every loop, so its cost grows with the number of waiting cases
  (indexed by `sale_cases_awaiting_sale`, at most 100 per pass).
- `rebuild_totals()` and `verify` hold every financial event in memory.

