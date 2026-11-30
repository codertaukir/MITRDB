#!/usr/bin/env bash
# Linux soak & RSS memory-leak check for MITRDB.
# Usage:
#   ./scripts/soak_test.sh                           # default 300s (5 minutes)
#   SOAK_DURATION_SECS=21600 ./scripts/soak_test.sh  # 6-hour soak
set -euo pipefail

cd "$(dirname "$0")/.."

DURATION_SECS="${SOAK_DURATION_SECS:-300}"
SAMPLE_INTERVAL_SECS="${SOAK_SAMPLE_INTERVAL_SECS:-15}"
MAX_RSS_GROWTH_MB="${SOAK_MAX_RSS_GROWTH_MB:-256}"
WORK_DIR="$(mktemp -d /tmp/mitrdb_soak.XXXXXX)"

cleanup() {
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

echo "[soak] Building release benchmark binary..."
cargo build --release -p mitrdb-server --example perf_bench >/dev/null

BIN="target/release/examples/perf_bench"
START_TS="$(date +%s)"
END_TS=$((START_TS + DURATION_SECS))
ROUND=0
BASELINE_RSS_KB=0
PEAK_RSS_KB=0

echo "[soak] Starting ${DURATION_SECS}s soak run in ${WORK_DIR} (max allowed RSS growth: ${MAX_RSS_GROWTH_MB} MB)"

while [ "$(date +%s)" -lt "$END_TS" ]; do
  ROUND=$((ROUND + 1))
  DB_PATH="${WORK_DIR}/soak-${ROUND}.db"
  WAL_PATH="${WORK_DIR}/soak-${ROUND}.wal"

  "$BIN" "$DB_PATH" "$WAL_PATH" 25000 50 batch 4 2048 >"${WORK_DIR}/round.log" 2>&1 &
  PID=$!

  while kill -0 "$PID" 2>/dev/null; do
    if [ -r "/proc/${PID}/status" ]; then
      RSS_KB=$(awk '/^VmRSS:/ {print $2}' "/proc/${PID}/status" 2>/dev/null || echo 0)
      if [ "${RSS_KB:-0}" -gt 0 ]; then
        if [ "$BASELINE_RSS_KB" -eq 0 ]; then
          BASELINE_RSS_KB="$RSS_KB"
        fi
        if [ "$RSS_KB" -gt "$PEAK_RSS_KB" ]; then
          PEAK_RSS_KB="$RSS_KB"
        fi
      fi
    fi
    sleep 1
  done

  if ! wait "$PID"; then
    echo "[soak] ERROR: round ${ROUND} failed!"
    cat "${WORK_DIR}/round.log"
    exit 1
  fi

  if grep -E "^error" "${WORK_DIR}/round.log" >/dev/null 2>&1; then
    echo "[soak] ERROR: engine error reported in round ${ROUND}!"
    cat "${WORK_DIR}/round.log"
    exit 1
  fi

  if [ "$ROUND" -eq 1 ]; then
    BASELINE_RSS_KB="$PEAK_RSS_KB"
  fi
  GROWTH_MB=$(( (PEAK_RSS_KB - BASELINE_RSS_KB) / 1024 ))
  ELAPSED=$(( $(date +%s) - START_TS ))
  echo "[soak] round=${ROUND} elapsed=${ELAPSED}s/${DURATION_SECS}s baseline_rss=$((BASELINE_RSS_KB/1024))MB peak_rss=$((PEAK_RSS_KB/1024))MB growth=${GROWTH_MB}MB"

  if [ "$GROWTH_MB" -gt "$MAX_RSS_GROWTH_MB" ]; then
    echo "[soak] FAIL: RSS growth ${GROWTH_MB}MB exceeded cap ${MAX_RSS_GROWTH_MB}MB"
    exit 1
  fi

  if [ $((ROUND % 20)) -eq 0 ]; then
    rm -f "${WORK_DIR}"/soak-*.db* "${WORK_DIR}"/soak-*.wal*
  fi

  if [ "$(date +%s)" -lt "$END_TS" ] && [ "$SAMPLE_INTERVAL_SECS" -gt 0 ]; then
    sleep 1
  fi
done

echo "[soak] PASS: completed ${ROUND} rounds in ${DURATION_SECS}s with peak RSS $((PEAK_RSS_KB/1024))MB (growth $(( (PEAK_RSS_KB - BASELINE_RSS_KB) / 1024 ))MB)"
