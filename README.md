# offline-pos-ledger

Offline-first POS ledger for a grocery chain. Each store runs a **Store Edge
Server** that its eight POS terminals send every event to over the store LAN.
The edge stores events durably and keeps accepting them while the WAN to the
central backend is down. **Central ingestion** (two replicas, one database)
accepts event batches from store edges and stores each event exactly once. A
**sync worker** at each store uploads pending events to central and marks them
delivered only after central confirms the commit. A **sales ledger worker** at
central turns sales, returns and voids into an append-only ledger and per-store daily
totals, with the same result whatever order the events arrive in. **Gift cards** are stored-value
accounts at central: online redemption is exact, and offline redemption runs on store-bound signed permits
whose escrow bounds how far a card can go negative while stores are disconnected.
Both sides share one event contract, so an event has the same identity everywhere.

- Store edge: [docs/STORE_EDGE.md](docs/STORE_EDGE.md)
- Central ingestion: [docs/CENTRAL_INGESTION.md](docs/CENTRAL_INGESTION.md)
- Store to central sync: [docs/SYNC.md](docs/SYNC.md)
- Sales ledger and daily totals: [docs/SALES_LEDGER.md](docs/SALES_LEDGER.md)
- Business-day closing and late adjustments: [docs/BUSINESS_DAY_CLOSE.md](docs/BUSINESS_DAY_CLOSE.md)
- Gift cards, escrow and offline reconciliation: [docs/GIFT_CARDS.md](docs/GIFT_CARDS.md)
- Earlier design notes (v0, superseded): [central/docs/DESIGN.md](central/docs/DESIGN.md)

Start here: [docs/design.md](docs/design.md) (two-page overview), [docs/architecture.md](docs/architecture.md),
[docs/data_model.md](docs/data_model.md), [docs/P2_ACCEPTANCE_MATRIX.md](docs/P2_ACCEPTANCE_MATRIX.md)
(what is proved and how), [docs/FINAL_ACCEPTANCE_REPORT.md](docs/FINAL_ACCEPTANCE_REPORT.md).

## Reading order for a new reader

1. This README: what it is, how to run it, the API, the limitations.
2. [docs/design.md](docs/design.md): the two-page design (assumptions, components, data model, consistency, failures).
3. [docs/architecture.md](docs/architecture.md) and [docs/data_model.md](docs/data_model.md): event lifecycle, transactions, tables.
4. Per component: STORE_EDGE, SYNC, CENTRAL_INGESTION, SALES_LEDGER, BUSINESS_DAY_CLOSE, GIFT_CARDS (all in `docs/`).
5. Evidence: [docs/P2_ACCEPTANCE_MATRIX.md](docs/P2_ACCEPTANCE_MATRIX.md), [docs/test_results.md](docs/test_results.md),
   [docs/FINAL_ACCEPTANCE_REPORT.md](docs/FINAL_ACCEPTANCE_REPORT.md), and [harness/README.md](harness/README.md).

## Run

```bash
cp .env.example .env          # optional: every variable has a development default in docker-compose.yml
docker compose up --build
curl localhost:8000/health/ready
curl localhost:8000/metrics
```

This starts the store (`store-postgres`, `store-edge`, `store-sync-worker`, and a
`terminal-simulator` that runs eight terminals and prints a report) and the central side (`central-db`,
`central-migrate`, `central-api-1`, `central-api-2`, `sales-ledger-worker`, `gift-card-worker`, `business-day-close-worker`,
and `central-lb` on port 8080).

```bash
curl -H "Authorization: Bearer dev-store-token-001" \
  "localhost:8080/api/v1/stores/STORE-001/daily-totals?from=2026-12-01&to=2026-12-31"
docker compose exec sales-ledger-worker python -m app.sales_ledger verify   # rebuild from the event log and compare

# A gift card with ₹30 and a ₹20 overspend limit, a permit for an offline store, and an exact online payment.
curl -H "Authorization: Bearer dev-operator-token" -H "Content-Type: application/json" localhost:8001/api/v1/gift-cards \
  -d '{"gift_card_id": "GC-DEMO", "currency": "INR", "overspend_limit_minor": 2000}'
curl -H "Authorization: Bearer dev-operator-token" -H "Content-Type: application/json" \
  localhost:8001/api/v1/gift-cards/GC-DEMO/funding-lots \
  -d '{"source_ref": "PAY-DEMO", "source": "PURCHASE", "amount_minor": 3000, "currency": "INR"}'
curl -H "Authorization: Bearer dev-store-token-001" -H "Content-Type: application/json" \
  localhost:8080/api/v1/gift-cards/GC-DEMO/permits -d '{"amount_minor": 2500}'
curl -H "Authorization: Bearer dev-operator-token" localhost:8001/api/v1/gift-cards/GC-DEMO
```

## Configuration

`docker-compose.yml` passes each variable to its service explicitly as `${VAR:-default}`, so the stack starts
with or without `.env`; `cp .env.example .env` lets you override. All defaults are development-only values.

| Variable | Used by | Compose default | Notes |
|---|---|---|---|
| `STORE_ID` | store-edge, sync worker, simulator | `STORE-001` | |
| `TERMINAL_TOKENS` | store-edge | `POS-001:dev-token-001`..`POS-008` | terminal bearer tokens |
| `CENTRAL_API_TOKEN` | sync worker | `dev-store-token-001` | must match a central store token |
| `STORE_TOKENS` | central (all services) | `STORE-001:dev-store-token-001` | real stores |
| `DEV_STORE_COUNT` | central-migrate, central | `300` | adds STORE-001..N with `dev-store-token-NNN`; 0 outside dev |
| `OPERATOR_TOKEN` | central | `dev-operator-token` | gift-card issue/fund |
| `GIFT_CARD_SIGNING_KEY` | central | dev key | Ed25519 seed (base64, 32 bytes) that signs permits |
| `CENTRAL_PUBLIC_KEY` | store-edge | dev key | public half of the key above |
| `EDGE_SIGNING_KEY` | store-edge | dev key | the edge's own Ed25519 seed |
| `STORE_EDGE_KEYS` | central | dev keys STORE-001..004 | `STORE-ID:<public key>` per edge |

Fixed in compose (not in `.env`): `DATABASE_URL`, `STORE_SETTINGS`, `REPLICA_ID`, `CENTRAL_BASE_URL`, and the
sync timings `SYNC_WORKER_ID`, `SYNC_LEASE_SECONDS`, `SYNC_MAX_BACKOFF_SECONDS`. Code-level tunables with safe
defaults (see `central/app/config.py`, `store_edge/app/config.py`): poll intervals, `FUTURE_EVENT_TOLERANCE_SECONDS`,
`CLOSE_STALL_WARNING_SECONDS`, `GIFT_CARD_KEY_ID`, `EDGE_KEY_ID`, `SYNC_*` batch limits. Without a signing key,
permit issuance and verification fail; they are never skipped.

New keys, if you replace the defaults (the public key is what central and the edge expect):

```bash
python -c "import base64;from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey as K;\
from cryptography.hazmat.primitives import serialization as s;k=K.generate();\
print(base64.b64encode(k.private_bytes_raw()).decode(), base64.b64encode(k.public_key().public_bytes_raw()).decode())"
```

## API reference

Routes as declared in `store_edge/app/main.py` and `central/app/main.py`; request fields from the Pydantic
schemas (`extra` fields are refused with 422). All money is integer minor units; floats are refused.

### Store edge (port 8000), bearer = terminal token (`dev-token-001` is POS-001)

| Method and path | Purpose | Body | Answers |
|---|---|---|---|
| `POST /api/v1/events` | accept one terminal event | event envelope (below) | `201` stored, `200` duplicate (same id and content), `409` same id with other content, `403` wrong terminal/store, `503` database down |
| `POST /api/v1/gift-cards/permits` | import a permit Central signed | `{"claims": {...}, "signature": "..."}` | `201`; refused when the signature, store or expiry does not match |
| `POST /api/v1/gift-cards/triggers` | five-minute QR for one bill | `gift_card_id`, `user_ref?`, `bill_id`, `bill_amount_minor`, `currency` | `201` `{"claims", "signature"}` |
| `POST /api/v1/gift-cards/triggers/{trigger_id}/cancel` | cancel an unused QR | none | `204` |
| `POST /api/v1/gift-cards/redemptions` | offline payment | `event_id`, `terminal_sequence`, `trigger`, `user_ref?`, `bill_id`, `bill_amount_minor`, `amount_minor` | `201` `{"event_id", "status": "DURABLY_STORED", "duplicate", "amount_minor"}`, `200` on retry; refusals carry `{"error", "detail"}` |
| `GET /health/live`, `/health/ready`, `/metrics` | no auth | | ready checks the database |

Event envelope (`event_contract/envelope.py`):

```json
{"event_id": "1b4e28ba-2fa1-11d2-883f-0016d3cca427", "store_id": "STORE-001", "terminal_id": "POS-001",
 "terminal_sequence": 1, "event_type": "sale", "occurred_at": "2026-12-05T10:15:00+05:30",
 "schema_version": 1, "customer_id": null, "payload": {"...": "integer minor units only"}}
```

`event_type` is one of `sale`, `return`, `void`, `giftcard_redeem`, `loyalty_earn`, `loyalty_burn`. The payload
fields each type needs are in [docs/SALES_LEDGER.md](docs/SALES_LEDGER.md) and [docs/GIFT_CARDS.md](docs/GIFT_CARDS.md).
A `201` receipt: `{"event_id", "store_id", "status": "DURABLY_STORED", "delivery_status", "received_at", "duplicate"}`.

### Central (through `central-lb` on 8080, or a replica on 8001/8002)

Store routes take a store token (`dev-store-token-001` is STORE-001); operator routes take `OPERATOR_TOKEN`.

| Method and path | Auth | Purpose | Body / query | Answers |
|---|---|---|---|---|
| `POST /api/v1/events/batch` | store | upload a batch (the sync worker uses this) | `{"batch_id", "store_id", "events": [envelope, ...]}`, 1 to 1,000 events, all of that store | `201` `BatchReceipt`: `batch_id`, `store_id`, `status: COMMITTED`, `event_count`, `batch_fingerprint`, `new_events`, `duplicate_events`, `received_at`, `batch_retry`, `replica`. `409` `event_id_conflict` / `batch_id_conflict`, `403` other store, `503` not stored |
| `GET /api/v1/stores/{store_id}/daily-totals?from=YYYY-MM-DD&to=YYYY-MM-DD` | store (own) | per business day totals | | `200`; `403` other store; `422` from after to |
| `GET /api/v1/stores/{store_id}/business-days/{date}` | store (own) | day status, frozen totals, close hash | | `200`; `404` unknown day |
| `POST /api/v1/gift-cards` | operator | create a card | `gift_card_id`, `currency`, `overspend_limit_minor` (H) | `201` |
| `POST /api/v1/gift-cards/{id}/funding-lots` | operator | fund it | `source_ref`, `source` (`PURCHASE`/`PROMOTION`/`REFUND`), `amount_minor`, `currency`, optional `status`, `beneficiary_user_ref`, `effective_at`, `expires_at` | `201` |
| `POST /api/v1/gift-cards/{id}/funding-lots/{lot_id}/status` | operator | hold, dispute or reverse a lot | `{"status": "AVAILABLE"/"HELD"/"DISPUTED"/"REVERSED"}` | `200` |
| `GET /api/v1/gift-cards/{id}?user_ref=` | operator | balance, escrow, permits, incidents | | `200`; `404` |
| `POST /api/v1/gift-cards/{id}/permits` | store | reserve escrow for offline use at this store | `amount_minor`, `user_ref?` | `201` signed permit; `422` when E ≤ B + H would break |
| `POST /api/v1/gift-cards/{id}/redemptions` | store | exact online payment | `redemption_id`, `user_ref?`, `bill_id`, `bill_amount_minor`, `amount_minor`, `currency` | `200` with the decision (approved or declined, never on credit); a retried `redemption_id` returns its first decision |
| `GET /health/live`, `/health/ready`, `/metrics` | none | `metrics` is not routed by `central-lb` (operators only, use 8001/8002) | | |

Gift-card refusals answer `{"error": CODE, "detail": ...}` with `404` (`..._NOT_FOUND`), `409` (`..._CONFLICT`) or `422`.

## Stores, rebuild and smoke replay

`central-migrate` runs `alembic upgrade head` and then `python -m app.seed_stores`. The seed adds settings
version 1 for every configured store that has none, so a second run adds nothing. Migrations only change the
schema; stores are data. `DEV_STORE_COUNT=300` (the compose default) provisions STORE-001..STORE-300 in
Asia/Kolkata and INR, with the development-only tokens `dev-store-token-001`..`300`. Set it to 0 outside a dev
machine. Central has no terminal registry: the eight terminals per store are the store edge's own concern.

```bash
docker compose run --rm central-migrate                                     # idempotent: {'stores_added': 0, ...}
docker compose exec sales-ledger-worker python -m app.sales_ledger rebuild  # SHA-256 of live vs rebuilt totals
SMOKE_STORES="STORE-001:dev-store-token-001,STORE-020:dev-store-token-020,STORE-300:dev-store-token-300" \
  SMOKE_EVENTS=3000 .venv/bin/python harness/smoke_replay.py                # smoke, not the 100k DoD run
```

`rebuild` builds a second, temporary totals table from the append-only ledger with the same posting code the
worker uses. It then hashes both tables row by row in key order, with `updated_at` left out, and exits 1 if
they differ. The live table, the ledger and the closed-day triggers are never modified.
`verify` separately proves that the ledger is what the event log implies.

## Known limitations

- **Physical drop-and-rebuild** of the totals in a disposable database is not built. The closed-day trigger
  refuses to rewrite closed days, so `rebuild` builds a shadow table from the ledger and compares SHA-256
  hashes instead. A production swap (shadow table, then rename) is future work. The gift-card totals
  projection (`store_day_gift_card_totals`) has no rebuild command.
- **100k replay limits**: 20 stores rather than 300, outages simulated in the uploader rather than by cutting
  the real WAN, all events received on one day (no day close crossed), and sales/returns/voids only.
- **40-card gift-card run**: four stores are played by the test with their dev signing keys; only STORE-001 is
  a real Store Edge container.
- **Loyalty**: earn/burn events are ingested and deduplicated, but balances and PN-counter convergence (M7)
  and the 10M-event snapshot benchmark (M8) are not built.
- **Gift-card permits**: no release/revocation API; an unused permit's escrow stays reserved at central even
  after it expires, because release needs the store's confirmation (conservative). The edge imports permits through `POST /api/v1/gift-cards/permits`; the sync
  worker does not fetch them. Gift-card tender totals are not in the day-close hash (by design: not revenue).
- **Flaky harness test**: `test_killing_the_server_mid_stream_loses_and_duplicates_nothing` failed once in the
  full harness run (EINTR in the client's SSL setup, not an assertion) and passed alone.
- **Fresh-volume clean start** was not re-run on submission day (low disk and a concurrent test run).
- **Security**: store and terminal auth are static bearer tokens from the environment. Every token and key in
  `docker-compose.yml`, `.env.example` and the harness is a development value, predictable on purpose; set
  `DEV_STORE_COUNT=0` and inject real secrets outside a dev machine.

## Tests

```bash
python -m venv .venv && .venv/bin/pip install -r store_edge/requirements.txt -r central/requirements.txt
docker compose up -d --wait store-postgres central-lb   # store_edge sync tests talk to real central
(cd store_edge && ../.venv/bin/pytest)
(cd central && ../.venv/bin/pytest)
.venv/bin/python -m pytest event_contract/tests
.venv/bin/python -m pytest terminal_simulator/tests
.venv/bin/python -m pytest harness/tests
.venv/bin/python harness/smoke_replay.py   # needs the stack up
./harness/load_test.sh
```

## Layout

```
event_contract/      envelope, canonical timestamps and fingerprints shared by edge and central
store_edge/          FastAPI edge server, Alembic migrations, API tests
terminal_simulator/  eight simulated POS terminals
harness/             whole-stack tests (restart, kill, WAN outage), load script, reports
central/             central ingestion service, Alembic migrations, nginx config, API tests
docs/                store edge and central ingestion design
```
