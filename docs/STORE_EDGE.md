# Store Edge Server

One per store. Eight POS terminals send every event to it over the store LAN; it
stores each event durably in its own PostgreSQL and holds it as `PENDING_CENTRAL`
for a later synchronization module. It does no business processing: no totals,
no ledger, no gift-card or loyalty rules.

```
 pos-01 … pos-08 ──HTTP/JSON──► store-edge (FastAPI) ──► store-postgres
   (store-lan)                        │
                                      └── wan ──► central backend (not built yet;
                                                  central-placeholder stands in)
```

## Modules

| Path | Responsibility |
|---|---|
| `store_edge/app/main.py` | Routes only: auth, store/terminal check, call ingestion, map outcomes to status codes |
| `store_edge/app/schemas.py` | Typed event envelope and receipt; rejects unknown fields and floats anywhere in the payload |
| `store_edge/app/auth.py` | Bearer token → terminal ID (one token per terminal) |
| `store_edge/app/ingestion.py` | Fingerprint, insert-or-find, conflict detection; returns a receipt only after commit |
| `store_edge/app/repository.py` | All SQL for events |
| `store_edge/app/db.py` | Engine and a small ordered-SQL-file migration runner |
| `store_edge/app/observability.py` | JSON logs (store, terminal, event ID, outcome; never payloads or tokens) and request counters |
| `store_edge/migrations/` | `001_events.sql`: the append-only `events` table |
| `terminal_simulator/` | Eight independent terminals: generator, delivery scenarios, HTTP client with retries |
| `harness/` | System tests against the compose stack, load script, saved reports |

## Event contract

`POST /api/v1/events`, one event per request, `Authorization: Bearer <terminal token>`.

| Field | Type | Notes |
|---|---|---|
| `event_id` | UUID | Created once by the terminal; a retry reuses it |
| `store_id` | string | Must equal the server's `STORE_ID` |
| `terminal_id` | string | Must equal the terminal the token belongs to |
| `terminal_sequence` | int ≥ 1 | Stored for gap detection; never used to reject or reorder |
| `event_type` | enum | `sale`, `return`, `void`, `giftcard_redeem`, `loyalty_earn`, `loyalty_burn` |
| `occurred_at` | timestamp with offset | When it happened at the till; stored as given |
| `schema_version` | `1` | |
| `customer_id` | string or null | |
| `payload` | object | Stored unchanged (as a JSON value). Money is integer minor units; any float is rejected |

| Outcome | Status | Body |
|---|---|---|
| New event committed | 201 | receipt, `duplicate: false` |
| Same `event_id`, same contents | 200 | the original receipt, `duplicate: true` |
| Same `event_id`, different contents | 409 | error; stored event untouched |
| Malformed envelope or float money | 422 | validation error |
| Unknown token / wrong terminal or store | 401 / 403 | |
| Database error | 503 | never a receipt; the terminal retries |

The receipt says `status: DURABLY_STORED`, `delivery_status: PENDING_CENTRAL`. It
confirms local storage only, never central acceptance.

## Design decisions

- **Ack after commit.** `ingest()` runs one transaction and builds the receipt after
  it closes, so an exception in commit becomes a 503, not a receipt.
- **Dedup in one statement.** `INSERT … ON CONFLICT (event_id) DO NOTHING RETURNING`.
  If two requests carry the same new event, Postgres makes the second wait until the
  first commits, so it then finds the stored row. No lock or read-before-write.
- **Conflict = fingerprint mismatch.** SHA-256 of the envelope as canonical JSON
  (sorted keys). A retry sends identical bytes, so a different fingerprint means a
  different event wearing a reused ID. The same instant written with another UTC
  offset also counts as different; terminals never re-serialise a stored event.
- **No ordering assumptions.** `received_seq` records arrival order at this server
  (for in-order upload later); `occurred_at` and `terminal_sequence` are data only.
  Returns and voids are stored whether or not their sale has arrived.
- **No broker.** The `events` table is the queue: a partial index on
  `delivery_status = 'PENDING_CENTRAL'` keeps the future sync reads cheap.
- **Plain SQL migrations** instead of Alembic: one table does not need autogeneration.
- **HTTP on the LAN.** TLS is a deployment step (terminate at the edge with a
  store certificate); left out to keep the build small.

## Run

```bash
docker compose up --build
curl localhost:8000/health/ready
curl localhost:8000/metrics
```

The `terminal-simulator` service runs 100 events per terminal at 2/s with retries,
late events, local reordering and returns/voids delivered before their sale, then
prints a JSON report. Run it with other options:

```bash
docker compose run --rm terminal-simulator \
  python -m terminal_simulator.main --seed 7 --events-per-terminal 500 --rate 0 --dependents-first
```

The same seed and `--start` regenerate the same events.

## Tests

```bash
python -m venv .venv && .venv/bin/pip install -r store_edge/requirements.txt
docker compose up -d --wait store-postgres
(cd store_edge && ../.venv/bin/pytest)                # API and ingestion, own test database
.venv/bin/python -m pytest terminal_simulator/tests   # generator and scenarios
.venv/bin/python -m pytest harness/tests              # whole stack: restarts, kill, WAN outage
```

| Plan item | Test |
|---|---|
| A. Communication | `test_every_acknowledgement_from_eight_terminals_is_stored` |
| B. Duplicates | `test_retries_return_the_original_receipt`, `test_same_event_id_with_different_contents_is_a_conflict` |
| C. Ordering | `test_return_and_void_are_stored_before_their_sale` |
| D. Late events | `test_late_event_keeps_its_occurrence_time` |
| E. Concurrency | `test_concurrent_copies_of_one_event_store_it_once` (16 parallel copies → one 201, fifteen 200) |
| F. Persistence/crash | `test_events_survive_restart_of_edge_and_database`, `test_killing_the_server_mid_stream_loses_and_duplicates_nothing`, `test_crash_before_commit_leaves_nothing_and_retry_stores`, `test_database_failure_is_never_acknowledged` |
| G. WAN outage | `test_six_hour_wan_outage_keeps_local_ingestion_running` |
| H. Load | `harness/load_test.sh` |

The kill test SIGKILLs `store-edge` while one terminal streams 2,000 events, then
retries all of them: every acked event comes back as a duplicate, events committed
just before the kill (scenario 4) also come back as duplicates, and every event is
stored exactly once.

The WAN test disconnects `store-edge` from the `wan` network, checks it can no longer
reach `central-placeholder`, and runs 6 simulated hours (8 terminals × 720 events,
one per 30 simulated seconds) from a simulator container on the store LAN. All
5,760 events are acknowledged, the pending count rises by exactly 5,760, and the
events are still pending after the WAN is reconnected.

## Measured load

MacBook Air, Docker Desktop, one uvicorn worker, pool of 10 connections, 8
terminals unthrottled, 16,838 requests (16,000 events + 838 retries):

| Throughput | p50 | p95 | p99 | edge CPU | Postgres CPU | DB connections |
|---|---|---|---|---|---|---|
| 445 req/s | 13 ms | 39 ms | 81 ms | 134 % | 53 % | 10 |

Report: `harness/reports/load-*.json`. A busy till produces roughly one event every
few seconds, so 8 terminals need a few requests per second. This is one laptop run,
not a production capacity claim.

## Assumptions

- During a WAN outage the edge server, its database and the store LAN stay up and powered.
- Terminal clocks are roughly correct; `occurred_at` is trusted as sent.
- A terminal keeps an unacknowledged event and retries it with the same `event_id`
  (terminal-side storage is not part of this stage).
- Six hours of events fit easily on local disk (≈5,760 events at the simulated rate).

## Known limitations

- Development tokens in an environment variable; no rotation or per-terminal TLS.
- Rejected requests (422/409) are logged and returned to the terminal, not stored.
- One store per database by design; multi-store setups run one stack per store.
- `store-lan` is an ordinary Docker bridge, so the WAN outage is modelled as losing the
  route to the central backend, not as losing all internet access.

## Next modules

The synchronization manager reads `PENDING_CENTRAL` rows in `received_seq` order,
uploads batches, and adds delivery statuses (a new migration widens the CHECK).
Central processing (ledger, gift cards, loyalty, business days) stays in the central
backend.
