#!/bin/sh
# Runs the load test with 1 worker, then 4. Shows NEXUS logs if it fails and
# removes the test stack at the end. Pick your own: WORKERS="1 2 8" sh loadtest/run.sh
cd "$(dirname "$0")/.." || exit 1
dc="docker compose -p nexus-bench -f docker-compose.bench.yml"
for BENCH_WORKERS in ${WORKERS:-1 4}; do
  export BENCH_WORKERS
  $dc down -v >/dev/null 2>&1
  if ! $dc run --quiet-pull --build --rm bench; then
    echo
    echo "===== NEXUS LOG ====="
    $dc logs --no-color --no-log-prefix --tail 80 nexus
    echo "===== END ====="
    break
  fi
done
$dc down -v >/dev/null 2>&1
echo "Test stack removed."
