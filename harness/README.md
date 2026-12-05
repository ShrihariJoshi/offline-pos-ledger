# harness/

Kept separate from the application code. Nothing in here imports from `app/`:
the checker computes expected totals with its own reference logic, so a bug
in the app cannot hide by also being in the checker.

Original plan (not built under these names; the P2 runs at the end of this file cover generate, replay, query_load and giftcard_stress):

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

## P2 acceptance runs (built 2026-12-05)

Against the running stack (`docker compose up -d --wait`), one at a time. Results: `docs/P2_ACCEPTANCE_MATRIX.md`.

- `.venv/bin/python harness/replay_100k.py`: 100,000 delivered events (duplicates included, 12%), 3% orphan
  returns, 20 uploader-side outages, 20 stores (`REPLAY_STORES`), seed `REPLAY_SEED` (default 2026). An oracle
  written from the docs compares every changed store/date/currency row on all seven total columns.
  Writes `reports/replay_100k_report.json`. Takes about 4 minutes.
- `.venv/bin/python harness/concurrent_query.py`: reads daily totals at 50 rps for 60 s (`QUERY_RPS`,
  `QUERY_SECONDS`) while batches of 10 x 1,000 are ingested, and counts any partial-batch read.
  Writes `reports/concurrent_query_report.json`.
- `.venv/bin/python -m pytest harness/tests/test_gift_card_forty_cards.py`: 40 cards, 4 offline stores,
  3 terminals each, duplicated uploads, reconciliation by gift-card-worker. Writes
  `reports/gift_card_40_card_report.json`.
