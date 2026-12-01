#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.." || exit 1
cargo build --release -p mitrdb-server --example perf_bench
for i in 1 2 3 4 5; do
  rm -rf "$HOME/bench_prof_data"
  mkdir -p "$HOME/bench_prof_data"
  echo "=== run $i ==="
  ./target/release/examples/perf_bench "$HOME/bench_prof_data/bench.db" "$HOME/bench_prof_data/bench.wal" 100000 10 batch 1 4096 > "$HOME/bench_run_$i.log" 2>&1 || { cat "$HOME/bench_run_$i.log"; exit 1; }
  grep -E "^error|raw insert|full-scan" "$HOME/bench_run_$i.log" || { cat "$HOME/bench_run_$i.log"; exit 1; }
done
