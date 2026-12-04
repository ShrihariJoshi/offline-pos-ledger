#!/usr/bin/env bash
# Eight terminals submitting unthrottled; records latency, throughput, container CPU/memory and DB connections.
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE="docker compose"
EVENTS=${EVENTS:-2000}
REPORT=harness/reports/load-$(date +%Y%m%dT%H%M%S)

$COMPOSE up -d --build --wait store-postgres store-edge
$COMPOSE run --rm --no-deps terminal-simulator python -m terminal_simulator.main \
  --seed "$(date +%s)" --events-per-terminal "$EVENTS" --rate 0 > "$REPORT.json" &
SIM=$!
sleep 5
docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' > "$REPORT.stats.txt"
$COMPOSE exec -T store-postgres psql -U edge -d store_edge -Atc \
  "SELECT 'db_connections=' || count(*) FROM pg_stat_activity WHERE datname = 'store_edge'" >> "$REPORT.stats.txt"
wait $SIM
cat "$REPORT.json" "$REPORT.stats.txt"
