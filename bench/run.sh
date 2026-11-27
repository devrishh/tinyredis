#!/usr/bin/env bash
# Benchmarks tinyredis against real redis-server with redis-benchmark, same machine, same settings.
# Usage: bench/run.sh [requests] [clients] [runs]     (needs redis-server + redis-benchmark on PATH)
set -euo pipefail
N=${1:-200000}; C=${2:-50}; RUNS=${3:-3}
TESTS=set,get,incr,lpush,lpop
cd "$(dirname "$0")/.."
go build -o bin/tinyredis ./cmd/tinyredis
WORK=$(mktemp -d); trap 'kill $(jobs -p) 2>/dev/null; rm -rf "$WORK"' EXIT

start_redis()  { redis-server --port 6390 --save "" --appendonly "$1" --appendfsync everysec --dir "$WORK" --daemonize no >/dev/null & sleep 0.5; }
start_tiny()   { ./bin/tinyredis -addr 127.0.0.1:6391 -appendonly="$1" -appendfsync everysec -dir "$WORK" 2>/dev/null & sleep 0.5; }
stop()         { kill "$!" 2>/dev/null; wait "$!" 2>/dev/null || true; rm -f "$WORK"/*.aof; rm -rf "$WORK"/appendonlydir; }

# median requests/sec per test over $RUNS runs
bench() { # port pipeline
  for r in $(seq "$RUNS"); do
    redis-benchmark -p "$1" -n "$N" -c "$C" -P "$2" -t "$TESTS" --csv 2>/dev/null | tail -n +2
    redis-cli -p "$1" flushall >/dev/null
  done | tr -d '"' | python3 -c '
import sys, statistics, collections
v = collections.defaultdict(list)
for line in sys.stdin:
    t, rps = line.strip().split(",")[:2]
    v[t].append(float(rps))
for t in sorted(v):
    print(f"{t},{statistics.median(v[t]):.0f}")'
}

echo "| test | pipeline | AOF | redis 7 (req/s) | tinyredis (req/s) | tinyredis / redis |"
echo "|---|---|---|---|---|---|"
for aof in no yes; do
  for P in 1 16; do
    start_redis $aof; R=$(bench 6390 $P); stop
    if [ $aof = yes ]; then start_tiny true; else start_tiny false; fi; T=$(bench 6391 $P); stop
    join -t, <(echo "$R") <(echo "$T") | while IFS=, read -r test r t; do
      printf "| %s | %s | %s | %'.0f | %'.0f | %.2fx |\n" "$test" "$P" "$aof" "$r" "$t" "$(echo "$t / $r" | bc -l)"
    done
  done
done
