# harness/

Kept separate from the application code. Nothing in here imports from `app/`:
the checker computes expected totals with its own reference logic, so a bug
in the app cannot hide by also being in the checker.

Planned contents:

- `generate.py`: event generator (100k events, 12% duplicates, 48h shuffle,
  3% orphan returns, 20 store outages, harness-controlled clock)
- `terminal_sim.py`: terminal outbox and offline gift-card lease rules
- `replay.py`: uploads batches round-robin across both replicas
- `query_load.py`: totals queried at 50 rps during ingest
- `giftcard_stress.py`: 40 cards at 2-5 offline stores
- `check.py`: invariant checker and SHA-256 rebuild comparison

## Store edge (built)

- `tests/`: whole-stack tests against `docker compose`: eight concurrent terminals,
  concurrent duplicates, restarts, SIGKILL mid-stream, six-hour WAN outage.
- `load_test.sh`: unthrottled eight-terminal run; writes `reports/load-*.json`
  (throughput, p50/p95/p99) and `reports/load-*.stats.txt` (CPU, memory, DB connections).

## Smoke replay (built)

- `smoke_replay.py`: **smoke test, not the DoD run.** It sends a few thousand events per run to central-lb
  for any provisioned stores. Sales, returns and voids are dated over the last 47 hours and shuffled. About 3%
  are orphan returns, sent before their sale, and 12% are sent again in later batches. It computes the expected
  net change per store itself and waits until central's totals moved by exactly that much.
