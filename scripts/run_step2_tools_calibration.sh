#!/usr/bin/env bash
set -euo pipefail

# Step 2: Sanitized AI Coding Assistant Tool-Calling Calibration & Stop Replay
# Replays 3 non-streaming coding-assistant payloads (plain text, read-only tools,
# multi-turn tool_calls + role:tool history) through InferGate -> RTX 4060 llama-server,
# comparing Old Estimator vs New scheduler.EstimatePromptTokens vs real usage.prompt_tokens,
# plus a separate streaming Stop cancellation check on the multi-turn tool payload.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LLAMA_PORT="${LLAMA_PORT:-18080}"
GW_PORT="${GW_PORT:-8080}"
MODEL_ALIAS="${MODEL_ALIAS:-qwen2.5-7b-instruct}"
DEFAULT_MODEL_PATH="${REPO_ROOT}/models/qwen2.5-7b-instruct-q4_k_m.gguf"
MODEL_PATH="${1:-${DEFAULT_MODEL_PATH}}"
# Default: enforce calibration improvement assertions for the bundled Qwen2.5-7B model.
# Other models run in measurement-only mode unless ASSERT_CALIBRATION_GAIN=1 is explicitly set.
if [ -z "${ASSERT_CALIBRATION_GAIN:-}" ]; then
  if [ "$MODEL_ALIAS" = "qwen2.5-7b-instruct" ] && [ "$MODEL_PATH" = "$DEFAULT_MODEL_PATH" ]; then
    ASSERT_CALIBRATION_GAIN=1
  else
    ASSERT_CALIBRATION_GAIN=0
  fi
fi
NVIDIA_SMI="/usr/lib/wsl/lib/nvidia-smi"

TMP_DIR="$(mktemp -d /tmp/infergate_step2.XXXXXX)"
LLAMA_PID=""
GW_PID=""

cleanup() {
  local rc=$?
  set +e
  if [ "$rc" -ne 0 ]; then
    echo "=== ERROR (exit=$rc): dumping last 30 lines of logs ===" >&2
    [ -f "${TMP_DIR}/gw.log" ] && { echo "--- gw.log ---" >&2; tail -n 30 "${TMP_DIR}/gw.log" >&2; }
    [ -f "${TMP_DIR}/llama.log" ] && { echo "--- llama.log ---" >&2; tail -n 30 "${TMP_DIR}/llama.log" >&2; }
  fi
  if [ -n "$GW_PID" ] && kill -0 "$GW_PID" 2>/dev/null; then
    kill -TERM "$GW_PID" 2>/dev/null || true
    wait "$GW_PID" 2>/dev/null || true
  fi
  if [ -n "$LLAMA_PID" ] && kill -0 "$LLAMA_PID" 2>/dev/null; then
    kill -TERM "$LLAMA_PID" 2>/dev/null || true
    wait "$LLAMA_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_DIR"
  exit "$rc"
}
trap cleanup EXIT INT TERM

for port in "$LLAMA_PORT" "$GW_PORT"; do
  if ss -tln "( sport = :${port} )" 2>/dev/null | grep -q ":${port} "; then
    echo "ERROR: port ${port} is already in use; aborting to avoid collision" >&2
    exit 1
  fi
done

echo "=== [0/5] Pre-flight GPU VRAM & Build ==="
if [ -x "$NVIDIA_SMI" ]; then
  "$NVIDIA_SMI" --query-gpu=name,memory.used,memory.total,utilization.gpu,temperature.gpu --format=csv,noheader
fi

(
  cd "$REPO_ROOT"
  GOTOOLCHAIN=local go build -o "${TMP_DIR}/infergate" ./cmd/infergate
)

echo "=== [1/5] Starting llama-server (:${LLAMA_PORT}, --alias ${MODEL_ALIAS}) ==="
LLAMA_PORT="$LLAMA_PORT" MODEL_ALIAS="$MODEL_ALIAS" \
  bash "${REPO_ROOT}/scripts/start_llama_server.sh" "$MODEL_PATH" > "${TMP_DIR}/llama.log" 2>&1 &
LLAMA_PID=$!

LLAMA_READY=0
for _ in $(seq 1 60); do
  if curl -sf "http://127.0.0.1:${LLAMA_PORT}/health" > /dev/null 2>&1; then
    LLAMA_READY=1
    break
  fi
  sleep 0.5
done
if [ "$LLAMA_READY" -ne 1 ]; then
  echo "ERROR: llama-server failed to become healthy on :${LLAMA_PORT}" >&2
  exit 1
fi
echo "llama-server ready on 127.0.0.1:${LLAMA_PORT}"

echo "=== [2/5] Starting InferGate (127.0.0.1:${GW_PORT} -> 127.0.0.1:${LLAMA_PORT}) ==="
INFERGATE_LISTEN_ADDR="127.0.0.1:${GW_PORT}" \
INFERGATE_UPSTREAM_URL="http://127.0.0.1:${LLAMA_PORT}" \
  "${TMP_DIR}/infergate" -config "${REPO_ROOT}/configs/gateway-llama.yaml" > "${TMP_DIR}/gw.log" 2>&1 &
GW_PID=$!

GW_READY=0
for _ in $(seq 1 30); do
  if curl -sf "http://127.0.0.1:${GW_PORT}/readyz" > /dev/null 2>&1; then
    GW_READY=1
    break
  fi
  sleep 0.25
done
if [ "$GW_READY" -ne 1 ]; then
  echo "ERROR: infergate failed /readyz on 127.0.0.1:${GW_PORT}" >&2
  exit 1
fi
echo "infergate ready on 127.0.0.1:${GW_PORT}"

echo "=== [3/5] Calibration Replay (3 Non-Streaming Sanitized Coding Payloads) ==="
python3 - "$GW_PORT" "$LLAMA_PORT" "$MODEL_ALIAS" "${TMP_DIR}/gw.log" "$ASSERT_CALIBRATION_GAIN" <<'PYEOF'
import json
import re
import sys
import threading
import time
import urllib.request

gw_port, llama_port, model_alias, gw_log, assert_gain_raw = sys.argv[1:6]
assert_gain = assert_gain_raw == "1"
gw_url = f"http://127.0.0.1:{gw_port}/v1/chat/completions"
metrics_url = f"http://127.0.0.1:{gw_port}/metrics"
slots_url = f"http://127.0.0.1:{llama_port}/slots"

def old_estimate_prompt_tokens(payload):
    """Exact replica of pre-Step-2 EstimatePromptTokens (messages[].content only)."""
    msgs = payload.get("messages") or []
    ascii_cnt = 0
    non_ascii_cnt = 0
    for m in msgs:
        c = m.get("content")
        if c is None:
            continue
        if isinstance(c, str):
            for ch in c:
                if ord(ch) < 128:
                    ascii_cnt += 1
                else:
                    non_ascii_cnt += 1
        else:
            ascii_cnt += len(json.dumps(c, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    est = ascii_cnt // 4 + (non_ascii_cnt * 2 + 2) // 3
    return max(1, est)

def tier_of(tokens):
    if tokens <= 256:
        return "fast"
    if tokens <= 1024:
        return "normal"
    return "heavy"

def read_prompt_tokens_metric(require_present=False):
    with urllib.request.urlopen(metrics_url, timeout=5) as r:
        if r.status != 200:
            raise RuntimeError(f"/metrics returned unexpected HTTP {r.status}")
        text = r.read().decode("utf-8")
    m = re.search(r'^infergate_tokens_forwarded_total\{type="prompt"\}\s+([0-9.eE+-]+)$', text, re.MULTILINE)
    if not m:
        if require_present:
            raise RuntimeError('missing required Prometheus metric: infergate_tokens_forwarded_total{type="prompt"}')
        return 0
    return int(round(float(m.group(1))))

user_question = (
    "请结合已知上下文，简明解释这条 Go 测试失败的原因："
    "`expected terminal state completed on client disconnect after [DONE], got canceled_streaming`，"
    "并指出网关里最可能出问题的状态转换位置。"
)

coding_tools = [
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Read a UTF-8 Go source file from the repository by relative path and line range.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string", "description": "Relative file path in the Go repository"},
                    "start_line": {"type": "integer", "description": "1-indexed start line"},
                    "end_line": {"type": "integer", "description": "1-indexed end line inclusive"},
                },
                "required": ["path"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "grep_search",
            "description": "Search Go source files for a literal symbol or regex pattern.",
            "parameters": {
                "type": "object",
                "properties": {
                    "pattern": {"type": "string", "description": "Regex or symbol name"},
                    "directory": {"type": "string", "description": "Subdirectory to scope search"},
                },
                "required": ["pattern"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_go_test",
            "description": "Run go test with -race on a specific package and test regex.",
            "parameters": {
                "type": "object",
                "properties": {
                    "pkg": {"type": "string", "description": "Go package path such as ./internal/upstream"},
                    "run": {"type": "string", "description": "Test name regex"},
                },
                "required": ["pkg"],
            },
        },
    },
]

sanitized_test_output = (
    "=== RUN   TestStep1DoneBeforeEOFBoundary/client_disconnect_after_done_before_eof\n"
    "    invariant_test.go:350: expected terminal state completed on client disconnect after [DONE], got canceled_streaming\n"
    "--- FAIL: TestStep1DoneBeforeEOFBoundary/client_disconnect_after_done_before_eof (0.01s)\n"
)

sanitized_code_excerpt = (
    "1625: if headersCommitted && !clientGone { writeClientLine(msg.line) }\n"
    "1670: if msg.err == io.EOF { rc.Finalize(lifecycle.StateCompleted); return }\n"
    "1732: case <-watchClient:\n"
    "1740:     if d.propagateCancel { closeStream(cancelSource()); rc.Finalize(lifecycle.StateCanceledStreaming); return }\n"
)

samples = [
    (
        "1_plain_text",
        {
            "model": model_alias,
            "stream": False,
            "temperature": 0,
            "max_tokens": 128,
            "messages": [{"role": "user", "content": user_question}],
        },
    ),
    (
        "2_with_readonly_tools",
        {
            "model": model_alias,
            "stream": False,
            "temperature": 0,
            "max_tokens": 128,
            "messages": [{"role": "user", "content": user_question}],
            "tools": coding_tools,
            "tool_choice": "auto",
        },
    ),
    (
        "3_multi_turn_tool_history",
        {
            "model": model_alias,
            "stream": False,
            "temperature": 0,
            "max_tokens": 160,
            "messages": [
                {"role": "user", "content": user_question},
                {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_run_test_01",
                            "type": "function",
                            "function": {
                                "name": "run_go_test",
                                "arguments": json.dumps({"pkg": "./internal/upstream", "run": "TestStep1DoneBeforeEOFBoundary"}),
                            },
                        },
                        {
                            "id": "call_read_file_02",
                            "type": "function",
                            "function": {
                                "name": "read_file",
                                "arguments": json.dumps({"path": "internal/upstream/http_driver.go", "start_line": 1620, "end_line": 1750}),
                            },
                        },
                    ],
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_run_test_01",
                    "name": "run_go_test",
                    "content": sanitized_test_output,
                },
                {
                    "role": "tool",
                    "tool_call_id": "call_read_file_02",
                    "name": "read_file",
                    "content": sanitized_code_excerpt,
                },
            ],
            "tools": coding_tools,
            "tool_choice": "auto",
        },
    ),
]

print("| Sample | Old Est (Tier) | New Est (Tier) | Actual `prompt_tokens` | Old Abs Err | New Abs Err | Finish Reason | Comp Tokens |")
print("| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |")

results = {}
for idx, (name, payload) in enumerate(samples):
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    old_est = old_estimate_prompt_tokens(payload)
    old_tier = tier_of(old_est)
    before_prompt_metric = read_prompt_tokens_metric(require_present=(idx > 0))

    req = urllib.request.Request(
        gw_url,
        data=raw,
        headers={"Content-Type": "application/json", "X-Request-ID": f"req_step2_{name}"},
        method="POST",
    )
    t0 = time.monotonic()
    with urllib.request.urlopen(req, timeout=60) as resp:
        if resp.status != 200:
            raise RuntimeError(f"{name}: unexpected HTTP status {resp.status}")
        data = json.loads(resp.read().decode("utf-8"))
    elapsed_ms = (time.monotonic() - t0) * 1000.0

    # Read actual gateway-computed estimate straight from live Prometheus counter delta!
    after_prompt_metric = read_prompt_tokens_metric(require_present=True)
    new_est = after_prompt_metric - before_prompt_metric
    if new_est <= 0:
        raise RuntimeError(f"{name}: invalid gateway prompt token metric delta={new_est} (before={before_prompt_metric}, after={after_prompt_metric})")
    new_tier = tier_of(new_est)

    usage = data.get("usage")
    if not isinstance(usage, dict) or not isinstance(usage.get("prompt_tokens"), int) or usage["prompt_tokens"] <= 0:
        raise RuntimeError(f"{name}: missing or invalid usage.prompt_tokens in upstream response: {usage!r}")
    actual_prompt = usage["prompt_tokens"]
    actual_comp = int(usage.get("completion_tokens", 0))
    choice0 = (data.get("choices") or [{}])[0]
    finish_reason = choice0.get("finish_reason", "")
    old_err = abs(old_est - actual_prompt)
    new_err = abs(new_est - actual_prompt)
    results[name] = {
        "old_est": old_est,
        "new_est": new_est,
        "actual_prompt": actual_prompt,
        "old_err": old_err,
        "new_err": new_err,
    }
    print(
        f"| `{name}` | `{old_est}` (`{old_tier}`) | `{new_est}` (`{new_tier}`) | "
        f"`{actual_prompt}` | `{old_err}` | `{new_err}` | `{finish_reason}` | `{actual_comp}` ({elapsed_ms:.0f}ms) |"
    )

if assert_gain:
    failures = []
    plain = results["1_plain_text"]
    if plain["new_est"] != plain["old_est"]:
        failures.append(f"1_plain_text regression: new_est={plain['new_est']} != old_est={plain['old_est']}")
    for tool_sample in ("2_with_readonly_tools", "3_multi_turn_tool_history"):
        r = results[tool_sample]
        if r["new_est"] <= r["old_est"]:
            failures.append(f"{tool_sample}: expected new_est ({r['new_est']}) > old_est ({r['old_est']})")
        if r["new_err"] >= r["old_err"]:
            failures.append(f"{tool_sample}: expected new_abs_err ({r['new_err']}) < old_abs_err ({r['old_err']})")
    if failures:
        for msg in failures:
            print(f"CALIBRATION_ASSERT_FAIL: {msg}", file=sys.stderr)
        sys.exit(1)
    print("Calibration assertions PASSED (plain unchanged, both tool samples improved absolute error).")
else:
    print("Calibration measurement-only mode (ASSERT_CALIBRATION_GAIN=0); skipping model-specific error gain assertions.")

print("\n=== [4/5] Separate Streaming Multi-Turn Tool Payload + Explicit DELETE Stop Verification ===")
stream_payload = dict(samples[2][1])
stream_payload["stream"] = True
stream_payload["max_tokens"] = 512
stream_payload["messages"] = list(stream_payload["messages"]) + [
    {"role": "user", "content": "请把完整修复思路、状态机变化、边界测试代码以及为什么不在 EOF 前粗暴关闭连接详细展开说明。"}
]
stream_raw = json.dumps(stream_payload, ensure_ascii=False).encode("utf-8")
req_id = "req_step2_tool_stream_stop"

def read_slots():
    with urllib.request.urlopen(slots_url, timeout=5) as r:
        arr = json.loads(r.read().decode("utf-8"))
    return [s["id"] for s in arr if s.get("is_processing")]

stream_lines = []
got_chunks = threading.Event()
stream_done = threading.Event()

def run_stream():
    try:
        req = urllib.request.Request(
            gw_url,
            data=stream_raw,
            headers={"Content-Type": "application/json", "X-Request-ID": req_id},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=60) as resp:
            chunk_count = 0
            for raw_line in resp:
                line = raw_line.decode("utf-8", errors="replace")
                stream_lines.append(line)
                if line.startswith("data: {"):
                    chunk_count += 1
                    if chunk_count >= 10:
                        got_chunks.set()
    finally:
        stream_done.set()

t = threading.Thread(target=run_stream, daemon=True)
t.start()
if not got_chunks.wait(timeout=20):
    raise RuntimeError("streaming tool request did not emit 10 chunks within 20s")
busy_before = read_slots()
if len(busy_before) == 0:
    raise RuntimeError("expected at least one busy slot in /slots before sending DELETE, got []")

del_t0 = time.monotonic()
del_req = urllib.request.Request(f"http://127.0.0.1:{gw_port}/v1/requests/{req_id}", method="DELETE")
with urllib.request.urlopen(del_req, timeout=10) as dr:
    del_status = dr.status
    del_body = dr.read().decode("utf-8").strip()

try:
    del_json = json.loads(del_body)
except Exception as exc:
    raise RuntimeError(f"DELETE response is not valid JSON: status={del_status} body={del_body!r}") from exc

release_ms = None
for _ in range(100):
    if len(read_slots()) == 0:
        release_ms = (time.monotonic() - del_t0) * 1000.0
        break
    time.sleep(0.02)

if not stream_done.wait(timeout=10):
    raise RuntimeError("stream thread did not finish after DELETE within 10s")
slots_after = read_slots()
full_sse = "".join(stream_lines)
has_err_event = ("event: error" in full_sse) and ("request_cancelled" in full_sse)
has_done = "data: [DONE]" in full_sse
print(f"DELETE status={del_status} body={del_body}")
if release_ms is None:
    print(f"STOP_ASSERT_FAIL: timed out waiting for /slots to become empty (slots_before={busy_before}, slots_after={slots_after})", file=sys.stderr)
    sys.exit(1)
print(f"slots_before={busy_before} -> slots_after={slots_after} (release_ms={release_ms:.1f}ms)")
print(f"sse_has_error_event={has_err_event} sse_has_trailing_DONE={has_done}")

stop_failures = []
if del_status != 200:
    stop_failures.append(f"expected DELETE status=200, got {del_status}")
if del_json.get("cancelled") is not True:
    stop_failures.append(f"expected DELETE cancelled=true, got {del_json.get('cancelled')!r}")
if del_json.get("previous_state") != "running":
    stop_failures.append(f"expected DELETE previous_state='running', got {del_json.get('previous_state')!r}")
if len(slots_after) != 0:
    stop_failures.append(f"expected empty slots_after, got {slots_after}")
if not has_err_event:
    stop_failures.append("missing SSE event: error with request_cancelled")
if has_done:
    stop_failures.append("unexpected trailing data: [DONE] after explicit DELETE")
if stop_failures:
    for msg in stop_failures:
        print(f"STOP_ASSERT_FAIL: {msg}", file=sys.stderr)
    sys.exit(1)

with open(gw_log, "r", encoding="utf-8", errors="replace") as f:
    for line in f.readlines()[-10:]:
        if "req_step2_" in line:
            print("gw.log:", line.strip())
PYEOF

echo "=== [5/5] Graceful Teardown & Post-Stop VRAM Check ==="
kill -TERM "$GW_PID" 2>/dev/null || true
wait "$GW_PID" 2>/dev/null || true
GW_PID=""
kill -TERM "$LLAMA_PID" 2>/dev/null || true
wait "$LLAMA_PID" 2>/dev/null || true
LLAMA_PID=""
sleep 1
if [ -x "$NVIDIA_SMI" ]; then
  "$NVIDIA_SMI" --query-gpu=name,memory.used,memory.total,utilization.gpu,temperature.gpu --format=csv,noheader
fi
echo "STEP2_CALIBRATION_PASS"
