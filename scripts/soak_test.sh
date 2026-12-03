#!/usr/bin/env bash
# Persistent 6h soak: ek hi process, mixed I/U/D, RSS slope, kill + verify
# Usage: SOAK_DURATION_SECS=21600 ./scripts/soak_test.sh
set -euo pipefail
cd "$(dirname "$0")/.."
DURATION="${SOAK_DURATION_SECS:-21600}"
WORK_DIR="$(mktemp -d /var/tmp/mitrdb_psoak.XXXXXX)"
trap 'rm -rf "$WORK_DIR"' EXIT
echo "[psoak] Building soak example..."
cargo build --release -p mitrdb-server --example soak >/dev/null
BIN="target/release/examples/soak"
echo "[psoak] Starting ${DURATION}s persistent run in $WORK_DIR"
"$BIN" run "$WORK_DIR" "$DURATION" &
PID=$!
BASE=0; PEAK=0; SAMPLES=0
while kill -0 "$PID" 2>/dev/null; do
  RSS=$(awk '/^VmRSS:/{print $2}' /proc/$PID/status 2>/dev/null || echo 0)
  if [ "$RSS" -gt 0 ]; then
    [ "$BASE" -eq 0 ] && BASE=$RSS
    [ "$RSS" -gt "$PEAK" ] && PEAK=$RSS
    SAMPLES=$((SAMPLES+1))
    echo "[psoak] t=${SAMPLES}0s rss=$((RSS/1024))MB peak=$((PEAK/1024))MB growth=$(((PEAK-BASE)/1024))MB"
  fi
  sleep 10
done
wait "$PID" || { echo "[psoak] FAIL: soak run crashed"; exit 1; }
echo "[psoak] Run done, verifying lost/phantom..."
"$BIN" verify "$WORK_DIR" || { echo "[psoak] FAIL: lost/phantom > 0"; exit 1; }
echo "[psoak] PASS: persistent ${DURATION}s, peak $((PEAK/1024))MB growth $(((PEAK-BASE)/1024))MB"
