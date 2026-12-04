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
