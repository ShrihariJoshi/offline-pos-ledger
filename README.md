# offline-pos-ledger

A central ledger for a chain of grocery stores whose POS terminals work offline
and upload their events later. It counts every sale, return and void exactly
once, keeps closed business days immutable, bounds offline gift-card overspend
by a configurable limit, and merges loyalty points regardless of upload order.

Design: [docs/DESIGN.md](docs/DESIGN.md)

## Run

```bash
docker compose up --build
curl localhost:8001/health   # replica app1
curl localhost:8002/health   # replica app2
```

After changing `db/schema.sql`, reset the database with `docker compose down -v`.

## Layout

```
app/        FastAPI service (ledger)
db/         schema.sql, applied by Postgres on first start
tests/      pytest suite against real Postgres
harness/    generator, terminal simulator, load script, invariant checker
docs/       design document
```

## Known limits

_To be written._

## With another week

_To be written._
