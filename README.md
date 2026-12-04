# offline-pos-ledger

Offline-first POS ledger for a grocery chain. Each store runs a **Store Edge
Server** that its eight POS terminals send every event to over the store LAN.
The edge stores events durably and keeps accepting them while the WAN to the
central backend is down. A **central ledger** (separate, earlier work) turns
uploaded events into totals, gift-card and loyalty state.

Store edge design: [docs/STORE_EDGE.md](docs/STORE_EDGE.md)
Central ledger design: [central/docs/DESIGN.md](central/docs/DESIGN.md)

## Run the store

```bash
docker compose up --build
curl localhost:8000/health/ready
curl localhost:8000/metrics
```

This starts `store-postgres`, `store-edge`, a `terminal-simulator` that runs eight
terminals and prints a report, and `central-placeholder`, which stands in for the
central backend in WAN outage tests.

## Tests

```bash
python -m venv .venv && .venv/bin/pip install -r store_edge/requirements.txt
docker compose up -d --wait store-postgres
(cd store_edge && ../.venv/bin/pytest)
.venv/bin/python -m pytest terminal_simulator/tests
.venv/bin/python -m pytest harness/tests
./harness/load_test.sh
```

## Layout

```
store_edge/          FastAPI edge server, SQL migrations, API tests
terminal_simulator/  eight simulated POS terminals
harness/             whole-stack tests (restart, kill, WAN outage), load script, reports
central/             central ledger service (own compose file: cd central && docker compose up)
docs/                store edge design
```
