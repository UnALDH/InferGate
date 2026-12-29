#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"
mkdir -p reports bin

# Use dedicated ports so benchmarks never collide with interactive :8080/:18081 terminals.
GW_PORT=28080
MOCK_PORT=28081
GW_URL="http://127.0.0.1:${GW_PORT}"
MOCK_URL="http://127.0.0.1:${MOCK_PORT}"

for port in "$GW_PORT" "$MOCK_PORT"; do
  if ss -tln 2>/dev/null | grep -qE ":${port}\b"; then
    echo "ERROR: port ${port} is already in use; free it before running benchmarks" >&2
    exit 1
  fi
done

echo "Building binaries..."
GOTOOLCHAIN=local go build -o bin/mock-backend ./cmd/mock-backend
GOTOOLCHAIN=local go build -o bin/infergate ./cmd/infergate
GOTOOLCHAIN=local go build -o bin/inferbench ./cmd/inferbench

OUT_MD="reports/raw_summary.md"
rm -f "$OUT_MD"
TMP_DIR="$(mktemp -d)"

GW_PID=""
MOCK_PID=""
cleanup_procs() {
  if [ -n "$GW_PID" ]; then kill "$GW_PID" 2>/dev/null || true; wait "$GW_PID" 2>/dev/null || true; GW_PID=""; fi
  if [ -n "$MOCK_PID" ]; then kill "$MOCK_PID" 2>/dev/null || true; wait "$MOCK_PID" 2>/dev/null || true; MOCK_PID=""; fi
}
cleanup_all() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "--- mock.log ---" >&2
    cat "${TMP_DIR}/mock.log" >&2 || true
    echo "--- gw.log ---" >&2
    cat "${TMP_DIR}/gw.log" >&2 || true
  fi
  cleanup_procs
  rm -rf "$TMP_DIR"
}
trap cleanup_all EXIT

wait_ready() {
  local pid="$1" url="$2"
  for _ in $(seq 1 50); do
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "ERROR: process $pid exited prematurely while waiting for $url" >&2
      return 1
    fi
    if curl -sf "$url" >/dev/null 2>&1; then return 0; fi
    sleep 0.1
  done
  echo "ERROR: $url did not become ready" >&2
  return 1
}

start_stack() {
  local slots="$1" respect="$2" policy="$3" max_conc="$4" max_q="$5" q_to="$6" prop="$7"
  cleanup_procs
  ./bin/mock-backend -addr "127.0.0.1:${MOCK_PORT}" -max-slots "$slots" -respect-cancel="$respect" >"${TMP_DIR}/mock.log" 2>&1 &
  MOCK_PID=$!
  wait_ready "$MOCK_PID" "${MOCK_URL}/health"

  cat > "${TMP_DIR}/bench.yaml" <<EOF
server:
  listen_addr: "127.0.0.1:${GW_PORT}"
  shutdown_grace_ms: 2000
upstream:
  base_url: "${MOCK_URL}"
  health_path: "/health"
  health_interval_ms: 5000
  unhealthy_threshold: 3
  propagate_cancel: ${prop}
  forward_mock_headers: true
scheduler:
  policy: "${policy}"
  max_concurrency: ${max_conc}
  max_queue_size: ${max_q}
timeouts:
  queue_timeout_ms: ${q_to}
  ttft_timeout_ms: 15000
  stream_idle_timeout_ms: 15000
  max_request_timeout_ms: 60000
EOF
  ./bin/infergate -config "${TMP_DIR}/bench.yaml" >"${TMP_DIR}/gw.log" 2>&1 &
  GW_PID=$!
  wait_ready "$GW_PID" "${GW_URL}/readyz"
}

echo "=== Experiment 1a (Closed-Loop): Bounded Queue Overload (slots=4, conc=16, total=48, queue_timeout=800ms) ==="
echo "## Experiment 1a: Bounded Queue (Closed-Loop)" >> "$OUT_MD"
for Q in 0 4 8 32; do
  start_stack 4 true fifo 4 "$Q" 800 true
  ./bin/inferbench -url "${GW_URL}/v1/chat/completions" -mock-url "$MOCK_URL" \
    -label "exp1_q${Q}" \
    -concurrency 16 -total-requests 48 -seed 42 \
    -ttft-ms 100 -token-interval-ms 15 -tokens 25 \
    -out-csv "reports/exp1_q${Q}.csv" -out-md "$OUT_MD"
done

echo "=== Experiment 1b (Open-Loop): Steady-State Overload Knee (slots=4, rate=14 rps, total=120, queue_timeout=800ms) ==="
echo -e "\n## Experiment 1b: Bounded Queue (Open-Loop, rate=14 rps, n=120)" >> "$OUT_MD"
for Q in 0 4 8 32; do
  start_stack 4 true fifo 4 "$Q" 800 true
  ./bin/inferbench -url "${GW_URL}/v1/chat/completions" -mock-url "$MOCK_URL" \
    -label "exp1_open_q${Q}" \
    -rate 14 -arrival constant -total-requests 120 -seed 42 \
    -ttft-ms 100 -token-interval-ms 15 -tokens 25 \
    -out-csv "reports/exp1_open_q${Q}.csv" -out-md "$OUT_MD"
done

echo "=== Experiment 2: 2x2 Cancellation Matrix (slots=2, conc=8, cancel=30%, total=30) ==="
echo -e "\n## Experiment 2: 2x2 Cancel Matrix" >> "$OUT_MD"
for CELL in "A:true:true" "B:true:false" "C:false:true" "D:false:false"; do
  IFS=: read -r NAME PROP RESP <<< "$CELL"
  start_stack 2 "$RESP" fifo 2 32 15000 "$PROP"
  ./bin/inferbench -url "${GW_URL}/v1/chat/completions" -mock-url "$MOCK_URL" \
    -label "exp2_${NAME}_gw${PROP}_mock${RESP}" \
    -concurrency 8 -total-requests 30 -seed 42 \
    -cancel-rate 0.30 -cancel-after-chunks 6 \
    -ttft-ms 100 -token-interval-ms 20 -tokens 60 \
    -out-csv "reports/exp2_${NAME}.csv" -out-md "$OUT_MD"
done

echo "=== Experiment 3: Mixed Workload FIFO vs Virtual-Deadline (slots=2, conc=10, total=40) ==="
echo -e "\n## Experiment 3: FIFO vs Virtual-Deadline" >> "$OUT_MD"
for POL in fifo virtual_deadline; do
  start_stack 2 true "$POL" 2 64 20000 true
  ./bin/inferbench -url "${GW_URL}/v1/chat/completions" -mock-url "$MOCK_URL" \
    -label "exp3_${POL}" \
    -concurrency 10 -total-requests 40 -seed 42 \
    -workload mixed \
    -out-csv "reports/exp3_${POL}.csv" -out-md "$OUT_MD"
done

cleanup_procs
echo "=== DONE: raw summary written to $OUT_MD ==="
cat "$OUT_MD"
