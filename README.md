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
- Earlier design notes (v0): [central/docs/DESIGN.md](central/docs/DESIGN.md)

## Run

```bash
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

- The 100,000-event DoD replay, 50 rps reads during ingestion and the 40-card gift-card stress run are not
  built yet. `harness/smoke_replay.py` is a smaller replay with its own expected totals. See
  [docs/test_results.md](docs/test_results.md) for what has actually been executed.
- The smoke replay checks each store's total net change, not every store-day row. Its expected totals come
  from the generator, not from central code.
- The rebuild compares a rebuilt copy with the live table instead of truncating the live table, because the
  closed-day trigger correctly refuses to rewrite closed days. A production swap (shadow table, then rename)
  is future work.
- Store tokens are static bearer tokens from the environment; the 300 dev tokens are predictable on purpose.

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
