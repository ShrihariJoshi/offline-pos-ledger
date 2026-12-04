# offline-pos-ledger

Offline-first POS ledger for a grocery chain. Each store runs a **Store Edge
Server** that its eight POS terminals send every event to over the store LAN.
The edge stores events durably and keeps accepting them while the WAN to the
central backend is down. **Central ingestion** (two replicas, one database)
accepts event batches from store edges and stores each event exactly once. A
**sync worker** at each store uploads pending events to central and marks them
delivered only after central confirms the commit. A **sales ledger worker** at
central turns sales, returns and voids into an append-only ledger and per-store daily
totals, with the same result whatever order the events arrive in.
Both sides share one event contract, so an event has the same identity everywhere.

- Store edge: [docs/STORE_EDGE.md](docs/STORE_EDGE.md)
- Central ingestion: [docs/CENTRAL_INGESTION.md](docs/CENTRAL_INGESTION.md)
- Store to central sync: [docs/SYNC.md](docs/SYNC.md)
- Sales ledger and daily totals: [docs/SALES_LEDGER.md](docs/SALES_LEDGER.md)
- Business-day closing and late adjustments: [docs/BUSINESS_DAY_CLOSE.md](docs/BUSINESS_DAY_CLOSE.md)
- Earlier design notes (v0): [central/docs/DESIGN.md](central/docs/DESIGN.md)

## Run

```bash
docker compose up --build
curl localhost:8000/health/ready
curl localhost:8000/metrics
```

This starts the store (`store-postgres`, `store-edge`, `store-sync-worker`, and a
`terminal-simulator` that runs eight terminals and prints a report) and the central side (`central-db`,
`central-migrate`, `central-api-1`, `central-api-2`, `sales-ledger-worker`, `business-day-close-worker`, and `central-lb` on port 8080).

```bash
curl -H "Authorization: Bearer dev-store-token-001" \
  "localhost:8080/api/v1/stores/STORE-001/daily-totals?from=2026-12-01&to=2026-12-31"
docker compose exec sales-ledger-worker python -m app.sales_ledger verify   # rebuild from the event log and compare
```

## Tests

```bash
python -m venv .venv && .venv/bin/pip install -r store_edge/requirements.txt
docker compose up -d --wait store-postgres central-lb   # store_edge sync tests talk to real central
(cd store_edge && ../.venv/bin/pytest)
(cd central && ../.venv/bin/pytest)
.venv/bin/python -m pytest event_contract/tests
.venv/bin/python -m pytest terminal_simulator/tests
.venv/bin/python -m pytest harness/tests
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
