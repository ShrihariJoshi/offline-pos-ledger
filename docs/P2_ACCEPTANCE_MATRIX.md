# P2 acceptance matrix

Baseline commit: `8cba104` (M1 to M6 and the readiness work). Date: 2026-12-05 (IST).
PASS means the named test or command was executed on this machine and passed. NOT RUN means it was not
executed; NOT BUILT means no code exists for it; DEFERRED is out of the Level 1 + 2 scope.

Suite counts last run on the baseline tree (before this matrix): central 156, store edge 57,
event contract and simulator 19, harness 27, all passing.

Harness re-run on the final tree (09:21 to 09:35 IST, `.venv/bin/python -m pytest harness/tests -q`):
**28 passed, 1 failed in 783 s**. The failure was `test_store_system.py::test_killing_the_server_mid_stream_loses_and_duplicates_nothing`,
an `InterruptedError: [Errno 4]` while the test's own HTTP client was setting up SSL, not an assertion. Run alone
straight after, it passed (1 passed in 32.3 s). Treat it as flaky until it passes in a full run. Central, store edge
and event contract/simulator suites were not re-run (no code in them changed).

| Requirement | Implemented in | Proved by | Latest result |
|---|---|---|---|
| Two-replica idempotent ingestion | `central/app/batch_ingestion.py`, nginx `central-lb` | `central/tests/test_batch_ingestion.py`; `harness/tests/test_central_system.py` | PASS (baseline run) |
| Correct daily totals (sales, returns, voids) | `central/app/sales_projector.py`, `sales_ledger.py` | `central/tests/test_sales_ledger.py` | PASS (baseline run) |
| Orphan returns parked and resolved | `central/app/sales_ledger.py` (`PENDING_REFERENCE`) | `central/tests/test_sales_ledger.py` | PASS (baseline run) |
| Multi-store support (300 dev stores) | `central/app/seed_stores.py`, `config.DEV_STORE_COUNT` | `central/tests/test_rebuild_and_stores.py` | PASS (baseline run) |
| Day close and late adjustments | `central/app/business_days.py` | `central/tests/test_business_day_close.py`, `test_rebuild_and_stores.py` | PASS (baseline run) |
| Gift cards: E <= B + H under concurrent permits, both replicas | `central/app/gift_cards.py`, migration 0005 trigger | `harness/tests/test_gift_card_system.py` (40 cards, one store, online only) | PASS (baseline run) |
| **40-card scenario across 2 to 5 offline stores, overspend bounded and flagged** | as above, plus `gift_card_reconciliation.py` | `harness/tests/test_gift_card_forty_cards.py` (new) | PASS, 1 passed in 23.5 s, and 5 passed in 56.9 s together with `test_gift_card_system.py`; report `harness/reports/gift_card_40_card_report.json` |
| Configurable overspend limit H | `gift_cards.overspend_limit_minor` | `central/tests/test_gift_cards.py`; 40-card test uses H in {0, 500, 1000, 2000} | PASS |
| Offline redemption survives store SIGKILL and reconciles once | edge `gift_cards.py`, sync worker | `test_gift_card_system.py::test_an_offline_payment_survives_a_store_restart_and_reconciles_once` | PASS (baseline run) |
| 100k-event replay, 12% duplicates, 3% orphans, 20 outages, per store-day oracle | `harness/replay_100k.py` (new; oracle written from the docs, no central code) | `.venv/bin/python harness/replay_100k.py` | PASS: 100,000 delivered (88,000 unique + 12,000 duplicates), 3,000 orphan returns, 20 outages, 20 stores, 0 mismatched values over 7 columns; `harness/reports/replay_100k_report.json`. Limits below |
| 50 RPS concurrent queries, no partial-batch visibility | atomic batch ingestion + one ledger transaction per batch | `.venv/bin/python harness/concurrent_query.py` (new) | PASS: 3,000 reads in 60.0 s (50.0 rps), 0 failed, p95 23.2 ms, 484 batches written meanwhile, 0 partial-batch observations, final totals equal to what was sent; `harness/reports/concurrent_query_report.json` |
| Identical SHA-256 sales totals rebuild (shadow table) | `python -m app.sales_ledger rebuild` | `test_rebuild_and_stores.py`; `harness/reports/rebuild-20261205T084958.json` | PASS (baseline run) |
| Physical drop-and-rebuild in a disposable database | none | none | NOT BUILT. The totals of a closed day cannot be deleted without disabling the closed-day trigger, which the plan rules out; the existing shadow-table rebuild is the evidence for parity |
| Gift-card projection rebuild | none (documented limitation in `GIFT_CARDS.md`) | none | NOT BUILT. Inspected: balance B is never stored (always the sum of `gift_card_ledger_entries`), escrow E is computed from `gift_card_permits`, so neither needs a rebuild. `store_day_gift_card_totals` is the one stored projection and has no rebuild command |
| Loyalty earn/burn ingestion and dedup | event contract, edge `POST /api/v1/events`, central batch ingestion | `store_edge/tests/test_events.py::test_every_event_type_is_stored` (baseline); `harness/tests/test_loyalty_ingestion.py` (new: each type delivered 3 times at once through both replicas, stored once; same id with another payload refused with 409) | PASS, 1 passed in 19.6 s. Not tested: a loyalty event through the real edge sync worker (the sync path is type-agnostic). Central `event_log` has a unique `event_id` but no append-only trigger. Balances: DEFERRED (M7) |
| Gift-card totals in the day-close hash | `store_day_gift_card_totals` (separate tender table, closed days frozen by trigger) | inspection only | Kept out of net sales and out of the M5 close hash on purpose: gift-card redemption is a payment method, not revenue |
| Fresh-database startup, 300 stores, all services healthy | compose, `central-migrate` | none run from an empty volume today | NOT RUN |
| Loyalty PN-counter convergence | none | none | DEFERRED (M7) |
| 10M-event snapshot benchmark | none | none | DEFERRED (M8) |

## 40-card run (harness/tests/test_gift_card_forty_cards.py)

`.venv/bin/python -m pytest harness/tests/test_gift_card_forty_cards.py -q` → 1 passed in 23.5 s.

4 stores (STORE-001..004), 3 terminals each, 40 cards with balances ₹10 to ₹100 and H in {0, 5, 10, 20} (minor
units 0 to 2000). 118 concurrent permit requests through both replicas: 82 issued, 36 refused. 40 online
redemptions while permits were outstanding: 11 approved, 29 declined. The 82 offline redemptions were then
uploaded in batches, each batch retried under its own id and its events re-sent in a second batch
(246 deliveries, 164 duplicates), stored once each, and reconciled by the running `gift-card-worker`:
82 applied, 0 rejected, 14 overspend incidents on 13 cards. Asserted for every card: E <= B + H after
allocation, final balance >= -H, no permit left outstanding, and an incident for every redemption that left
the card negative.

What it does not cover: the four stores are played by the test (it signs evidence with each store's dev key,
exactly as `store_edge/app/gift_cards.py` does); only STORE-001 runs a real Store Edge container. Real-edge
offline payment with SIGKILL is covered by the single-card test above.

## 100k replay (harness/replay_100k.py)

Seed 2026. 100,000 delivered events, duplicates included: 88,000 unique sales, returns and voids plus 12,000
re-deliveries of existing events (same id, payload and timestamp). Events are dated over the last 47 hours and
shuffled. 3,000 returns are delivered before their sale. 20 outages: a store's next 5 batches are held back in
the uploader, then sent in order. 1,011 batches through central-lb to both replicas; upload took 33.2 s, the
ledger caught up after 218.9 s in all. Result: the 20 changed store-day rows match the oracle on gross,
returns, voids, void-return reversals, net, adjustment count and adjustment net. No other row changed.

Limits, stated plainly:
- Every event is received today, so by the posting rule (`max(economic, received)`) all of them post to
  today's row, and events from earlier days count as adjustments. The run does not cross a day close.
- 20 stores, not 300. `REPLAY_STORES` can raise it; the 300-store run was not executed.
- Outages are simulated in the uploader, not by cutting the real Store Edge's WAN link.
- Only sales, returns and voids are generated: no gift-card or loyalty events in this replay.

## 50 RPS run (harness/concurrent_query.py)

One store (STORE-250). The writer sends batches of 10 sales of exactly 1,000 through central-lb every 0.1 s;
the reader requests `daily-totals` every 20 ms without waiting for the previous answer. A read whose gross
change is not a multiple of 10,000, or whose net moved differently from gross, counts as a partial batch.
Result: 3,000 reads, 0 failed, 0 partial, p50 6.5 ms, p95 23.2 ms, max 416.8 ms; writer 80.7 events/s.

## Changes since the baseline commit

- `docker-compose.yml`: `STORE_EDGE_KEYS` default adds dev public keys for STORE-002..004.
- `harness/tests/test_gift_card_forty_cards.py`: new.
- `harness/reports/gift_card_40_card_report.json`: generated by the test.
- `harness/replay_100k.py`, `harness/concurrent_query.py`: new, with their reports in `harness/reports/`.
- `harness/tests/test_loyalty_ingestion.py`: new.
- `docs/P2_ACCEPTANCE_MATRIX.md`: this file.
