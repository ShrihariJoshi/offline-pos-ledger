# Final acceptance report

Date: 2026-12-05 (IST). Baseline commit `8cba104` plus the uncommitted harness and docs changes listed in
[P2_ACCEPTANCE_MATRIX.md](P2_ACCEPTANCE_MATRIX.md#changes-since-the-baseline-commit). The matrix is the source
of truth for each requirement; this page summarises it and adds the submission-day checks.

## Result summary

| Requirement | Status | Evidence / gap |
|---|---|---|
| Two-replica idempotent ingestion | IMPLEMENTED AND VERIFIED | concurrent duplicate tests on real Postgres, both replicas |
| Correct daily totals, duplicates, out-of-order voids | IMPLEMENTED AND VERIFIED | `test_sales_ledger.py`; 100k independent oracle |
| Orphan returns parked and resolved | IMPLEMENTED AND VERIFIED | `test_sales_ledger.py`; 3,000 orphans in the 100k run |
| Multi-store (300 dev stores) | IMPLEMENTED AND VERIFIED | idempotent seed test; 3-store smoke incl. STORE-300 |
| Day close, closed-day immutability | IMPLEMENTED AND VERIFIED | `test_business_day_close.py` (trigger refuses writes) |
| Late events as adjustments | IMPLEMENTED AND VERIFIED | two-store late-event test; the 100k run does not cross a day close |
| Gift-card bounded overspend, online exactness | IMPLEMENTED AND VERIFIED | `test_gift_card_system.py`, `test_gift_cards.py` |
| 40 cards across 2-5 offline stores | IMPLEMENTED AND VERIFIED | 4 stores, 14 incidents all flagged; three of the stores are played by the test |
| Offline reconciliation after edge SIGKILL | IMPLEMENTED AND VERIFIED | harness single-card test |
| 100k replay, every store-day vs independent checksum | IMPLEMENTED BUT NOT FULLY VERIFIED | 0 mismatches, but 20 stores (not 300) and outages simulated in the uploader |
| 50 rps reads, no partial batches visible | IMPLEMENTED AND VERIFIED | 3,000 reads, 0 partial, p95 23.2 ms |
| Sales totals rebuild, identical SHA-256 | PARTIALLY IMPLEMENTED | shadow-table rebuild matches; physical drop-and-rebuild not built |
| Gift-card read-model rebuild | NOT IMPLEMENTED | balance/escrow are computed, `store_day_gift_card_totals` has no rebuild |
| Loyalty earn/burn ingestion and dedup | IMPLEMENTED AND VERIFIED | `test_loyalty_ingestion.py` |
| Loyalty convergence (M7), 10M snapshots (M8) | DEFERRED | out of Level 1+2 scope |

Verdict: **READY TO PACKAGE WITH DOCUMENTED LIMITATIONS**. The main gaps are the physical rebuild, the 300-store
100k run and an unexecuted fresh-volume start.

## Submission-day checks

| Check | Result |
|---|---|
| `docker compose --env-file .env.example config -q` | PASS: compose file valid with the example env |
| Migrate + seed run automatically | PASS by inspection: `central-migrate` runs `alembic upgrade head && python -m app.seed_stores`; replicas and workers depend on it with `service_completed_successfully`; store edge runs its own `alembic upgrade head` before uvicorn; sync worker and simulator wait for store-edge to be healthy |
| Fresh `cp .env.example .env && docker compose up --build` on empty volumes | NOT RUN: ~1.6 GB disk free and the harness suite was using the stack and `central_test` at the same time |
| Secrets scan | PASS, see below |
| Harness suite on the final tree | 28 passed, 1 failed (EINTR in client SSL setup, not an assertion); the failed test passed alone in 32.3 s. Flaky, see [test_results.md](test_results.md) |
| Central, store edge, contract/simulator suites re-run | NOT RUN (no code in them changed); baseline 156 / 57 / 19 passed |

## Secrets scan

Searched tracked and untracked files (excluding `.venv`) for AWS/GitHub/OpenAI key patterns, PEM private
keys, tracked `.env`/`.pem`/`.key` files, and 32-byte base64 keys. Findings:

- No real credentials, no PEM files, no tracked `.env` (`.env` is in `.gitignore`).
- 32-byte base64 keys appear in `docker-compose.yml` (7) and `harness/tests/test_gift_card_forty_cards.py` (4).
  All are labelled development keys (gift-card signing key, edge signing keys and public keys for
  STORE-001..004). They must be replaced from a secret store outside development.
- Bearer tokens (`dev-token-*`, `dev-store-token-*`, `dev-operator-token`) and Postgres passwords
  (`edge`/`central`) are development defaults, documented as such in the README.

No secret was removed or rotated; nothing in the history needed it.

## Not run before submission

Written in this pass: `design.md`, `architecture.md`, `data_model.md`, README API reference and configuration
table. Not run, by decision, before the deadline: the central, store edge and contract/simulator suites (no code in them
changed; baseline counts 156, 57 and 19 passed) and the fresh-volume start under a separate project name. The
harness suite did run on the final tree: 28 passed, 1 flaky failure that passed alone. Commands to run later:

```bash
docker compose stop && docker compose -p p2-fresh up --build -d --wait   # host ports are shared with the main stack
docker compose -p p2-fresh down -v && docker compose start               # removes only the p2-fresh volumes
(cd central && ../.venv/bin/pytest -q); (cd store_edge && ../.venv/bin/pytest -q)
.venv/bin/python -m pytest event_contract/tests terminal_simulator/tests -q
.venv/bin/python -m pytest harness/tests -q
```
