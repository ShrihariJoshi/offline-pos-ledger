# Submission checklist

| Item | Status |
|---|---|
| `cp .env.example .env && docker compose up --build` starts every service; migrate and seed are one-shot dependencies | Done in config (`central-migrate`, store-edge entrypoint). Validated with `docker compose config`. Fresh-volume run NOT RUN |
| Secrets scan | Done: development keys and tokens only, see [FINAL_ACCEPTANCE_REPORT.md](FINAL_ACCEPTANCE_REPORT.md#secrets-scan) |
| Design document (1-2 pages) | Done: [design.md](design.md); detail in [architecture.md](architecture.md), [data_model.md](data_model.md) |
| README: run steps, configuration, API reference, known limitations | Done |
| Harness suite on final tree | 28 passed, 1 flaky (passed alone); other suites NOT RUN, no code changed |
| Acceptance matrix with evidence | Done: [P2_ACCEPTANCE_MATRIX.md](P2_ACCEPTANCE_MATRIX.md) |
| Final acceptance report | Done: [FINAL_ACCEPTANCE_REPORT.md](FINAL_ACCEPTANCE_REPORT.md) |
| Test results with commands | Done: [test_results.md](test_results.md) |
| Harness reports committed | Pending: `harness/reports/*.json` are untracked until the author commits |
| Physical drop-and-rebuild | NOT BUILT (documented) |
| Loyalty convergence, 10M snapshots | DEFERRED (documented) |
| Commit and push | Author to do |

## Package manifest

Recommended folder name: `offline-pos-ledger`. Git commit at packaging time: run `git rev-parse --short HEAD`
(base for this checklist: `8cba104`, plus uncommitted harness and docs changes).

Include: `central/`, `store_edge/`, `event_contract/`, `terminal_simulator/`, `harness/` (with
`harness/reports/*.json`), `docs/`, `docker-compose.yml`, `.env.example`, `.gitignore`, `.dockerignore`, `README.md`, `LICENSE`. With the zip command below that is 121 files, about 0.9 MB.

Exclude: `.git/`, `.venv/`, `.env`, `__pycache__/`, `.pytest_cache/` (also inside `central/` and
`store_edge/`), `.DS_Store`, Docker volume data. For example:

```bash
cd .. && zip -r offline-pos-ledger.zip offline-pos-ledger \
  -x '*/.git/*' '*/.venv/*' '*/__pycache__/*' '*/.pytest_cache/*' '*/.DS_Store' 'offline-pos-ledger/.env'
```

Evaluator workflow: `cp .env.example .env && docker compose up --build`. Tests: see README, Tests (suites
share `central_test`, so run them one after another).
