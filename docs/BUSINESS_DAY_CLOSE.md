# Business-day closing and late-event adjustments

Once a store business day is `CLOSED`, nothing changes its ledger postings, totals or frozen snapshot.
A later financial effect is posted to an open day and linked to the day it belongs to.

## Dates and settings

Business date D opens at `business_day_start` (02:00) local time on D and closes when D+1 opens
(`central/app/business_days.py`).

- `occurred_at`: when the terminal recorded it. `economic_business_date` is derived from it.
- `first_received_at`: PostgreSQL's clock when Central first accepted the event.
- `posting_business_date`: the day that receives the effect.

Settings live in `store_settings_versions` (append-only). Migration 0003 copies the `STORE_SETTINGS`
environment values in as version 1; the variable is not read afterwards. A change is added with

    docker compose exec central-api-1 python -m app.business_days STORE-001 Asia/Dubai INR 02:00 2027-01-01

It takes effect when that business date opens under the old settings, so days stay contiguous. The date must
be after today and after every business day already in use. The currency cannot change. Each event keeps the
`settings_version` it was classified with, so replay never reinterprets history.

## Receipt context and the close barrier

In the ingestion transaction, for a batch with sales, returns or voids:

1. share-lock the settings, then create and `FOR SHARE` lock the `store_business_days` rows for every
   economic date in the batch and for the current date, in date order;
2. read the database clock (locking one more day if it passed 02:00 while waiting);
3. store the events, one immutable `financial_event_context` row per **new** event, and the ledger job.

The close worker (`central/app/day_close.py`) takes the same row `FOR UPDATE`, so it waits for any batch
still being stored. Lateness is decided by `first_received_at` against the cutoff, never by worker or
scheduler timing: an event accepted at or after the cutoff is late even if nothing has run yet.

## Posting rule

    posting date = max(target, business date on which the deciding event was accepted)

`target` is the economic date for a new effect, and the original entry's posting date for a correction. So
a day that was still open when the deciding event arrived gets the effect, and otherwise the day open at that
moment does (never a closed day in between).

The **deciding event** is found by replaying a sale's accepted facts in receipt order: a parked return or
void is decided by the sale that makes it resolvable; a later action, or the fact that forces a correction,
decides its own effects. The ledger worker therefore reads every accepted fact for a sale
(`financial_event_context.referenced_event_id`), not only those whose jobs have run, so the result does not
depend on which job a worker takes first.

An entry is an adjustment when posting and economic dates differ: `is_adjustment`,
`adjustment_for_business_date` (the economic date), `adjusts_ledger_entry_id` (the corrected entry; else the
sale's entry for a late return or void, the return's for a late reversal; null for a late sale),
`decision_event_id`. `adjustment_count` and `adjustment_net_minor` in the totals are a **subset** of net sales.

Consequence: a day's columns can be negative. A return blocked after its day closed leaves a positive
`RETURN_CORRECTION` on the open day, which shows there as negative `returns_minor`.

## Closing

    OPEN --(cutoff reached)--> CLOSING --(drained)--> CLOSED

- Transaction 1: lock the day, set `CLOSING`, `closing_started_at` and `close_event_watermark` (highest
  `ingest_seq` among events accepted before the cutoff).
- Transaction 2: lock it again. Stay `CLOSING` while an earlier day of the store is not closed, or a ledger
  job of a batch accepted before the cutoff is pending. There is no timeout. Otherwise flag still-unresolved
  references (`reference_pending_at_close`), copy the totals into the day row, store the hash, set `CLOSED`.

A crash leaves the day `OPEN` or `CLOSING` and the next pass resumes it. Closing a `CLOSED` day returns the
stored record. Several close workers serialise on the row lock.

**Close hash:** SHA-256 of compact JSON pairs in fixed order: `store_id`, `business_date`, `currency`, gross,
returns, voids, void return reversals, net, adjustment count, adjustment net. No timestamps or database ids.

## Database protection

- Ledger inserts and totals insert/update/delete on a `CLOSED` or missing day are rejected (the trigger
  share-locks the day row, so a write and the final close serialise).
- Ledger entries stay append-only. Day rows only move forward, their window never changes, a `CLOSED` row is
  frozen, and none can be deleted. Settings versions and event context are immutable.
- Rejections are counted in the sequence `closed_day_write_rejections`, which survives the rollback.
- The application checks the day before inserting and fails the job with the event, store, day and status.

## API

`GET /api/v1/stores/{store_id}/daily-totals` adds per day `business_day_status`, `closed_at`, `is_final`,
`adjustment_count`, `adjustment_net_minor`.

`GET /api/v1/stores/{store_id}/business-days/{business_date}`:

```json
{"store_id": "STORE-001", "business_date": "2026-11-30", "status": "CLOSED", "currency": "INR",
 "timezone": "Asia/Kolkata", "settings_version": 1,
 "opens_at": "2026-11-29T20:30:00Z", "scheduled_close_at": "2026-11-30T20:30:00Z",
 "closing_started_at": "...", "closed_at": "...",
 "frozen_totals": {"gross_sales_minor": 1000, "returns_minor": 0, "voids_minor": 0,
                   "void_return_reversals_minor": 0, "net_sales_minor": 1000,
                   "adjustment_count": 0, "adjustment_net_minor": 0},
 "close_hash": "...", "pending_eligible_jobs": 0, "unresolved_references": 0}
```

There is no manual close endpoint. `GET /metrics` (replica ports only) adds `business_days`: days by status,
closing days waiting for jobs, oldest closing age, close attempts and failures, successful closes, late
adjustment count and net, closed-day write rejections, last successful close.

## Verify

`python -m app.sales_ledger verify` checks that the event log explains the ledger (by economic date), the
ledger explains the totals (by posting date), and every closed day still matches its totals and hash.

## Known limitations

- `TRUNCATE`, disabling triggers and dropping tables are not blocked: they need the database owner, and the
  services connect as the owner. A separate restricted role is not set up.
- A job that keeps failing keeps its day, and every later day of that store, in `CLOSING`. It shows in
  `/metrics` and in `last_error`; nothing alerts.
- A day is closed only if it has a row, which any financial batch accepted that day (or dated to it) creates.
  A day with no traffic has no record and no hash.
- A sale dated in the future (wrong terminal clock) posts to that future day; there is no skew limit.
- Two events whose acceptance times straddle 02:00 by less than their own transaction time, with two
  competing voids, could be replayed slightly differently; totals over both days are unaffected.
- Entries written before migration 0003 stay on their economic date and have no `decision_event_id`.
- A settings change cannot change the currency.
- The close hash is stored beside the data it covers: it detects accidental change, not a malicious owner.
- Rebuild and verify hold every financial event in memory.
