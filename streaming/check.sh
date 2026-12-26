#!/bin/sh
# Starts a throwaway copy of the whole stack with a fake provider, sends calls
# through NEXUS and checks Flink's per-minute totals against Postgres.
# No API keys needed and your normal data is untouched. Takes a few minutes.
cd "$(dirname "$0")/.." || exit 1
export FLINK_PORT="${FLINK_PORT:-8081}"
dc="docker compose -p nexus-stream -f docker-compose.bench.yml -f docker-compose.streaming.yml"
$dc down -v >/dev/null 2>&1
$dc up -d --build nexus flink-taskmanager &&
  $dc run --build --rm flink-submit &&
  $dc run --build --rm bench python loadtest/stream_check.py
result=$?
if [ $result -ne 0 ]; then
  echo
  echo "===== LOGS ====="
  $dc logs --no-color --tail 40 nexus kafka-topics flink-jobmanager flink-taskmanager
fi
$dc down -v >/dev/null 2>&1
echo "Test stack removed."
exit $result
