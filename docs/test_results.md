# Test results

Only runs that were actually executed are listed as Pass. Each one has the date and the command.
Code that exists but has not been run under the stated conditions is listed as Not run.

Machine: MacBook Air (Apple silicon), Docker Desktop, PostgreSQL 16 in containers. Date: 2026-12-05 (IST).

| Requirement | Status | Evidence |
|---|---|---|
| Two-replica idempotent ingestion | Pass | `central/tests/test_batch_ingestion.py` (concurrent duplicates on two threads, real PostgreSQL) |
| Net store-day totals, duplicates, out-of-order voids | Pass | `central/tests/test_sales_ledger.py` |
| Orphan returns parked and resolved | Pass | `central/tests/test_sales_ledger.py` |
| Day close, late events only as adjustments | Pass | `central/tests/test_business_day_close.py` |
| Late event at two stores (only its own store's Tuesday is adjusted, Monday close hash unchanged) | Pass | `test_rebuild_and_stores.py::test_a_late_event_adjusts_only_its_own_store` |
| Multi-store provisioning, seed run twice | Pass | `test_seeding_adds_each_new_store_once`; live stack: first run added 299 stores (STORE-001 came from migration 0003), second run added 0 |
| 20 seeded stores each ingest, unknown token refused | Pass | `test_twenty_seeded_stores_each_ingest_and_an_unknown_token_is_refused` |
| Read-model rebuild, identical SHA-256 | Pass | `test_rebuilding_the_totals_table_from_the_ledger_gives_the_same_sha256` (with a closed day and a late adjustment; ledger and close hashes unchanged); live stack `rebuild`, below |
| Rebuild detects a tampered totals row | Pass | `test_a_rebuild_detects_a_totals_row_that_does_not_match_the_ledger` |
| Smoke replay (3 stores, ~3.3k deliveries) | Pass | below |
| 100,000-event DoD replay with 20 outages | Pass | `harness/replay_100k.py`, 20 stores, 0 mismatches over every changed store-day row; limits in [P2_ACCEPTANCE_MATRIX.md](P2_ACCEPTANCE_MATRIX.md) |
| 50 rps totals queries during ingestion | Pass | `harness/concurrent_query.py`: 3,000 reads in 60 s, 0 failed, 0 partial batches |
| Gift cards: exact $30/$25/$25 example and 40-card stress | See [GIFT_CARDS.md](GIFT_CARDS.md) | Built in a separate workstream; its results are recorded there |
| Gift cards: 40 cards across 4 offline stores, overspend bounded and flagged | Pass | `harness/tests/test_gift_card_forty_cards.py`; report `harness/reports/gift_card_40_card_report.json` |
| Loyalty convergence, 10M-event snapshots (Level 3) | Not built | |

## Harness suite (final tree)

Harness suite on the final tree, 09:21 to 09:35 IST, `.venv/bin/python -m pytest harness/tests -q`: **28 passed,
1 failed in 783 s** (exit code 1). The failure, `test_store_system.py::test_killing_the_server_mid_stream_loses_and_duplicates_nothing`,
was an `InterruptedError: [Errno 4]` in the test's own HTTP client during SSL setup, not an assertion. Re-run alone
straight after: 1 passed in 32.3 s. Treated as flaky until it passes in a full run.

## Central suite

`(cd central && ../.venv/bin/pytest)`, run alone on `central_test`: **156 passed in 44.1 s** at 09:00 IST,
after the gift-card changes. The gift-card workstream's harness run just before that: 27 passed.

## Live stack: smoke replay

```
SMOKE_SEED=42 SMOKE_EVENTS=3000 \
SMOKE_STORES="STORE-001:dev-store-token-001,STORE-020:dev-store-token-020,STORE-300:dev-store-token-300" \
.venv/bin/python harness/smoke_replay.py
```

| Store | Deliveries | Orphan returns | Batches | Expected net change | Actual net change |
|---|---:|---:|---:|---:|---:|
| STORE-001 | 1,117 | 22 | 11 | 1,823,600 | 1,823,600 |
| STORE-020 | 1,116 | 32 | 12 | 1,916,633 | 1,916,633 |
| STORE-300 | 1,116 | 35 | 12 | 1,823,216 | 1,823,216 |

The run passed in 9.8 s, through central-lb and both replicas. Deliveries include the 12% resent copies.
The check compares each store's total net change. It does not compare each store-day row.

## Live stack: rebuild

```
docker compose exec sales-ledger-worker python -m app.sales_ledger rebuild
{"live_sha256": "cf2a33ac73a4210e0453fb4c2aa2b26f1544e4dd0c27528fc43a54ba35496489",
 "rebuilt_sha256": "cf2a33ac73a4210e0453fb4c2aa2b26f1544e4dd0c27528fc43a54ba35496489", "rows": 12, "identical": true}
```

The JSON is saved in `harness/reports/rebuild-20261205T084958.json`. `python -m app.sales_ledger verify` also
reported `"matches": true` on the same database.
