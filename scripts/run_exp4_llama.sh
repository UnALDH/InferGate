#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"
mkdir -p reports bin

LLAMA_PORT="${LLAMA_PORT:-18080}"
GW_PORT="${GW_PORT:-8080}"
MODEL_PATH="${1:-${REPO_ROOT}/models/qwen2.5-7b-instruct-q4_k_m.gguf}"
MODEL_ALIAS="${MODEL_ALIAS:-qwen2.5-7b-instruct}"
LLAMA_BIN="${LLAMA_SERVER_BIN:-/root/llama.cpp/build/bin/llama-server}"
LLAMA_URL="http://127.0.0.1:${LLAMA_PORT}"
GW_URL="http://127.0.0.1:${GW_PORT}"
LLAMA_LOG="reports/exp4_llama_server.log"
GW_LOG="reports/exp4_infergate.log"
SUMMARY_MD="reports/exp4_summary.md"
HEALTH_OUT="/tmp/exp4_health.out"

if [ ! -x "$LLAMA_BIN" ]; then
  echo "ERROR: llama-server not found at $LLAMA_BIN" >&2
  exit 1
fi
if [ ! -f "$MODEL_PATH" ]; then
  echo "ERROR: model file not found at $MODEL_PATH" >&2
  exit 1
fi

for port in "$LLAMA_PORT" "$GW_PORT"; do
  if ss -tln 2>/dev/null | grep -qE ":${port}\b"; then
    echo "ERROR: port ${port} is already in use; free it or override LLAMA_PORT/GW_PORT" >&2
    exit 1
  fi
done

echo "=== Building Go binaries (GOTOOLCHAIN=local) ==="
GOTOOLCHAIN=local go build -o bin/infergate ./cmd/infergate
GOTOOLCHAIN=local go build -o bin/inferbench ./cmd/inferbench

LLAMA_PID=""
GW_PID=""
cleanup() {
  if [ -n "$GW_PID" ]; then
    kill "$GW_PID" 2>/dev/null || true
    wait "$GW_PID" 2>/dev/null || true
    GW_PID=""
  fi
  if [ -n "$LLAMA_PID" ]; then
    kill "$LLAMA_PID" 2>/dev/null || true
    wait "$LLAMA_PID" 2>/dev/null || true
    LLAMA_PID=""
  fi
  rm -f "$HEALTH_OUT"
}
trap cleanup EXIT

rm -f "$LLAMA_LOG" "$GW_LOG" "$SUMMARY_MD"

echo "=== Environment & Baseline GPU ==="
"$LLAMA_BIN" --version
echo "Model: $MODEL_PATH ($(stat -c%s "$MODEL_PATH") bytes)"
echo "VRAM before llama-server:"
/usr/lib/wsl/lib/nvidia-smi --query-gpu=name,memory.used,memory.total,utilization.gpu --format=csv

echo "=== Starting llama-server on 127.0.0.1:${LLAMA_PORT} ==="
T_START=$(date +%s%3N)
"$LLAMA_BIN" \
  -m "$MODEL_PATH" \
  --alias "$MODEL_ALIAS" \
  --host 127.0.0.1 \
  --port "$LLAMA_PORT" \
  -ngl 99 \
  --parallel 2 \
  -c 8192 \
  --metrics \
  --slots \
  --jinja >"$LLAMA_LOG" 2>&1 &
LLAMA_PID=$!

READY=0
for _ in $(seq 1 240); do
  if ! kill -0 "$LLAMA_PID" 2>/dev/null; then
    echo "ERROR: llama-server exited prematurely" >&2
    tail -n 40 "$LLAMA_LOG" >&2 || true
    exit 1
  fi
  CODE=$(curl -s -o "$HEALTH_OUT" -w '%{http_code}' "${LLAMA_URL}/health" || true)
  if [ "$CODE" = "200" ]; then
    READY=1
    break
  fi
  sleep 0.5
done
if [ "$READY" != "1" ]; then
  echo "ERROR: llama-server did not become ready in time" >&2
  tail -n 40 "$LLAMA_LOG" >&2 || true
  exit 1
fi
T_READY=$(date +%s%3N)
echo "llama-server ready in $((T_READY - T_START)) ms (/health -> 200 $(cat "$HEALTH_OUT"))"
rm -f "$HEALTH_OUT"

echo "VRAM after llama-server loaded:"
/usr/lib/wsl/lib/nvidia-smi --query-gpu=name,memory.used,memory.total,utilization.gpu --format=csv
echo "Initial /slots:"
curl -s "${LLAMA_URL}/slots"
echo ""

echo "=== Starting infergate (configs/gateway-llama.yaml) on :${GW_PORT} ==="
INFERGATE_LISTEN_ADDR="127.0.0.1:${GW_PORT}" \
INFERGATE_UPSTREAM_URL="${LLAMA_URL}" \
  ./bin/infergate -config configs/gateway-llama.yaml >"$GW_LOG" 2>&1 &
GW_PID=$!

GW_READY=0
for _ in $(seq 1 50); do
  if ! kill -0 "$GW_PID" 2>/dev/null; then
    echo "ERROR: infergate exited prematurely" >&2
    cat "$GW_LOG" >&2 || true
    exit 1
  fi
  if curl -sf "${GW_URL}/readyz" >/dev/null 2>&1; then
    GW_READY=1
    break
  fi
  sleep 0.1
done
if [ "$GW_READY" != "1" ]; then
  echo "ERROR: infergate did not become ready in time" >&2
  cat "$GW_LOG" >&2 || true
  exit 1
fi
echo "infergate /healthz: $(curl -s "${GW_URL}/healthz")"
echo "infergate /readyz:  $(curl -s "${GW_URL}/readyz")"

echo ""
echo "=== Part A: End-to-End Compatibility & Wire Format Verification ==="
python3 - "$GW_URL" "$LLAMA_URL" "$MODEL_ALIAS" <<'PYEOF'
import json, sys, time, urllib.request

gw_url, llama_url, model_alias = sys.argv[1], sys.argv[2], sys.argv[3]

def req_json(url, payload=None, headers=None, timeout=60):
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, headers=hdrs, method="POST" if data else "GET")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, dict(r.headers), r.read().decode("utf-8")

# A1: /v1/models
st, _, body = req_json(f"{gw_url}/v1/models")
m = json.loads(body)
assert st == 200 and len(m.get("data", [])) >= 1, f"bad /v1/models: {st} {body}"
print(f"[A1] GET /v1/models HTTP {st}: id={m['data'][0]['id']} n_ctx={m['data'][0]['meta']['n_ctx']} n_params={m['data'][0]['meta']['n_params']}")

# A2: Chinese streaming code generation + raw SSE first-chunk timing (check role-only vs first content delta)
prompt_a2 = "请用 Go 语言写一个 15 行以内的线程安全计数器，并用一句简短中文注释说明 sync.Mutex 的作用。"
req = urllib.request.Request(
    f"{gw_url}/v1/chat/completions",
    data=json.dumps({
        "model": model_alias,
        "stream": True,
        "max_tokens": 160,
        "temperature": 0.2,
        "messages": [{"role": "user", "content": prompt_a2}],
    }).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="POST",
)
t0 = time.monotonic()
content_parts = []
role_ts_ms = None
first_content_ts_ms = None
saw_done = False
chunk_count = 0
with urllib.request.urlopen(req, timeout=60) as resp:
    assert resp.status == 200
    ct = resp.headers.get("Content-Type", "")
    assert "text/event-stream" in ct, f"unexpected Content-Type: {ct}"
    for raw in resp:
        dt_ms = (time.monotonic() - t0) * 1000.0
        line = raw.decode("utf-8").rstrip("\r\n")
        if not line.startswith("data:"):
            continue
        payload = line[5:].lstrip(" ")
        if payload == "[DONE]":
            saw_done = True
            continue
        obj = json.loads(payload)
        delta = obj["choices"][0].get("delta", {})
        if delta.get("role") == "assistant" and not delta.get("content") and role_ts_ms is None:
            role_ts_ms = dt_ms
        if delta.get("content"):
            if first_content_ts_ms is None:
                first_content_ts_ms = dt_ms
            content_parts.append(delta["content"])
            chunk_count += 1
full_text = "".join(content_parts)
e2e_ms = (time.monotonic() - t0) * 1000.0
has_cjk = any("\u4e00" <= ch <= "\u9fff" for ch in full_text)
has_mojibake = "\ufffd" in full_text
assert saw_done, "missing [DONE]"
assert has_cjk and not has_mojibake, f"UTF-8 check failed: has_cjk={has_cjk} has_mojibake={has_mojibake}"
gap_ms = (first_content_ts_ms - role_ts_ms) if (role_ts_ms is not None and first_content_ts_ms is not None) else None
role_str = f"{role_ts_ms:.1f}ms" if role_ts_ms is not None else "none"
first_str = f"{first_content_ts_ms:.1f}ms" if first_content_ts_ms is not None else "none"
gap_str = f"{gap_ms:.2f}ms" if gap_ms is not None else "n/a"
print(f"[A2] Chinese Streaming PASS: chunks={chunk_count} e2e={e2e_ms:.1f}ms role_chunk={role_str} first_content={first_str} role_to_content_gap={gap_str} mojibake={has_mojibake}")
print("     Sample output:", repr(full_text[:140]))

# A3: Non-streaming JSON
st, _, body = req_json(
    f"{gw_url}/v1/chat/completions",
    {
        "model": model_alias,
        "stream": False,
        "max_tokens": 96,
        "temperature": 0.2,
        "messages": [{"role": "user", "content": "请用两句中文说明为什么大模型推理网关需要有界队列。"}],
    },
)
obj = json.loads(body)
msg = obj["choices"][0]["message"]["content"]
usage = obj.get("usage", {})
assert st == 200 and any("\u4e00" <= c <= "\u9fff" for c in msg) and "\ufffd" not in msg
print(f"[A3] Non-Streaming JSON PASS: HTTP {st} prompt_tokens={usage.get('prompt_tokens')} completion_tokens={usage.get('completion_tokens')} mojibake=False")
print("     Sample output:", repr(msg[:120]))

# A4: OpenAI tools pass-through (non-stream + stream)
tools_spec = [{
    "type": "function",
    "function": {
        "name": "get_weather",
        "description": "Query current weather by city name",
        "parameters": {
            "type": "object",
            "properties": {
                "city": {"type": "string", "description": "City name, e.g. Shanghai"}
            },
            "required": ["city"]
        }
    }
}]
st, _, body = req_json(
    f"{gw_url}/v1/chat/completions",
    {
        "model": model_alias,
        "stream": False,
        "max_tokens": 128,
        "temperature": 0.0,
        "tools": tools_spec,
        "tool_choice": "auto",
        "messages": [{"role": "user", "content": "请调用工具查询上海今天的天气。"}],
    },
)
obj = json.loads(body)
tc = obj["choices"][0]["message"].get("tool_calls") or []
assert st == 200 and len(tc) >= 1 and tc[0]["function"]["name"] == "get_weather", f"tool_calls missing: {body}"
print(f"[A4a] Tools Non-Stream PASS: finish_reason={obj['choices'][0].get('finish_reason')} tool_calls={json.dumps(tc, ensure_ascii=False)}")

req_ts = urllib.request.Request(
    f"{gw_url}/v1/chat/completions",
    data=json.dumps({
        "model": model_alias,
        "stream": True,
        "max_tokens": 128,
        "temperature": 0.0,
        "tools": tools_spec,
        "tool_choice": "auto",
        "messages": [{"role": "user", "content": "请调用工具查询北京今天的天气。"}],
    }).encode("utf-8"),
    headers={"Content-Type": "application/json"},
    method="POST",
)
tc_chunks = 0
tc_args = []
tc_name = ""
with urllib.request.urlopen(req_ts, timeout=60) as resp:
    for raw in resp:
        line = raw.decode("utf-8").rstrip("\r\n")
        if not line.startswith("data:"):
            continue
        p = line[5:].lstrip(" ")
        if p == "[DONE]":
            continue
        o = json.loads(p)
        tcs = o["choices"][0].get("delta", {}).get("tool_calls")
        if tcs:
            tc_chunks += 1
            fn = tcs[0].get("function", {})
            if fn.get("name"):
                tc_name = fn["name"]
            if fn.get("arguments"):
                tc_args.append(fn["arguments"])
assert tc_chunks >= 1 and tc_name == "get_weather", f"streaming tool_calls failed: chunks={tc_chunks} name={tc_name}"
print(f"[A4b] Tools Streaming PASS: tool_call_chunks={tc_chunks} name={tc_name} args={''.join(tc_args)}")
PYEOF

echo ""
echo "=== Part B: Real RTX 4060 inferbench Benchmarks (max_tokens=128) ==="
BENCH_PROMPT="请用简洁的中文分三点解释 Go 语言 context.WithCancel 在高并发网络服务中的作用，并附一段简短核心代码。"

echo "--- B0: Cold-Prefill (Unique Nonce, c=1, n=3, max_tokens=64) ---"
python3 - "$GW_URL" "$MODEL_ALIAS" <<'PYEOF'
import json, sys, time, urllib.request, uuid
gw_url, model_alias = sys.argv[1], sys.argv[2]
ttfts, tpots, e2es = [], [], []
for i in range(3):
    nonce = uuid.uuid4().hex[:8]
    req = urllib.request.Request(
        f"{gw_url}/v1/chat/completions",
        data=json.dumps({
            "model": model_alias,
            "stream": True,
            "max_tokens": 64,
            "temperature": 0.2,
            "messages": [{"role": "user", "content": f"[req-{nonce}] 请用简洁的中文说明 Go 语言 channel 与 mutex 的核心区别，并给出简短建议。"}],
        }).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.monotonic()
    t_first = None
    chunks = 0
    with urllib.request.urlopen(req, timeout=60) as resp:
        for raw in resp:
            line = raw.decode("utf-8").rstrip("\r\n")
            if not line.startswith("data:"):
                continue
            p = line[5:].lstrip(" ")
            if p == "[DONE]":
                continue
            o = json.loads(p)
            c = o["choices"][0].get("delta", {}).get("content")
            if c:
                if t_first is None:
                    t_first = time.monotonic()
                chunks += 1
    t_end = time.monotonic()
    ttft = (t_first - t0) * 1000.0
    e2e = (t_end - t0) * 1000.0
    tpot = ((t_end - t_first) * 1000.0) / max(chunks - 1, 1)
    ttfts.append(ttft); tpots.append(tpot); e2es.append(e2e)
    print(f"  cold_trial_{i+1}: chunks={chunks} TTFT={ttft:.1f}ms TPOT={tpot:.2f}ms ({1000.0/tpot:.1f} tok/s) E2E={e2e:.1f}ms")
print(f"  cold_median: TTFT={sorted(ttfts)[1]:.1f}ms TPOT={sorted(tpots)[1]:.2f}ms ({1000.0/sorted(tpots)[1]:.1f} tok/s)")
PYEOF

echo "--- B1: inferbench c=1 baseline (4 reqs, max_tokens=128) ---"
./bin/inferbench \
  -url "${GW_URL}/v1/chat/completions" \
  -label "exp4_rtx4060_c1" \
  -model "$MODEL_ALIAS" \
  -prompt "$BENCH_PROMPT" \
  -max-tokens 128 \
  -concurrency 1 -total-requests 4 -seed 42 \
  -ttft-ms 0 -token-interval-ms 0 -tokens 0 \
  -out-csv "reports/exp4_c1.csv" -out-md "$SUMMARY_MD"

echo "--- B2: inferbench c=2 parallel slots (6 reqs, max_tokens=128) ---"
# Sample GPU utilization mid-run
(
  sleep 2
  echo "GPU during c=2 parallel load:"
  /usr/lib/wsl/lib/nvidia-smi --query-gpu=memory.used,memory.total,utilization.gpu,power.draw --format=csv,noheader
) &
SMI_PID=$!
./bin/inferbench \
  -url "${GW_URL}/v1/chat/completions" \
  -label "exp4_rtx4060_c2" \
  -model "$MODEL_ALIAS" \
  -prompt "$BENCH_PROMPT" \
  -max-tokens 128 \
  -concurrency 2 -total-requests 6 -seed 42 \
  -ttft-ms 0 -token-interval-ms 0 -tokens 0 \
  -out-csv "reports/exp4_c2.csv" -out-md "$SUMMARY_MD"
wait "$SMI_PID" || true

echo "--- B3: inferbench c=4 queued (8 reqs, max_tokens=128, max_concurrency=2) ---"
./bin/inferbench \
  -url "${GW_URL}/v1/chat/completions" \
  -label "exp4_rtx4060_c4" \
  -model "$MODEL_ALIAS" \
  -prompt "$BENCH_PROMPT" \
  -max-tokens 128 \
  -concurrency 4 -total-requests 8 -seed 42 \
  -ttft-ms 0 -token-interval-ms 0 -tokens 0 \
  -out-csv "reports/exp4_c4.csv" -out-md "$SUMMARY_MD"

echo ""
echo "=== Part C: Q8 Empirical Cancellation Verification (Streaming, Explicit DELETE, Non-Streaming) ==="
python3 - "$GW_URL" "$LLAMA_URL" "$LLAMA_LOG" "$GW_LOG" "$MODEL_ALIAS" <<'PYEOF'
import http.client, json, subprocess, sys, threading, time, urllib.parse, urllib.request, uuid

gw_url, llama_url, llama_log_path, gw_log_path, model_alias = sys.argv[1:6]
gw_parsed = urllib.parse.urlparse(gw_url)
llama_parsed = urllib.parse.urlparse(llama_url)

def get_slots():
    with urllib.request.urlopen(f"{llama_url}/slots", timeout=5) as r:
        return json.loads(r.read().decode("utf-8"))

def active_slots(slots):
    return [s["id"] for s in slots if s.get("is_processing")]

def smi_line():
    return subprocess.check_output(
        ["/usr/lib/wsl/lib/nvidia-smi", "--query-gpu=memory.used,utilization.gpu,power.draw", "--format=csv,noheader"],
        text=True,
    ).strip()

def wait_slots_idle(poll_sec=0.02, max_wait=25.0):
    t0 = time.monotonic()
    samples = []
    while True:
        dt_ms = (time.monotonic() - t0) * 1000.0
        slots = get_slots()
        act = active_slots(slots)
        if len(samples) < 5 or not act or dt_ms - samples[-1][0] >= 500:
            samples.append((round(dt_ms, 1), act))
        if not act:
            return dt_ms, samples
        if dt_ms / 1000.0 >= max_wait:
            return dt_ms, samples
        time.sleep(poll_sec)

def wait_all_idle_clean():
    wait_slots_idle(0.05, 20.0)
    time.sleep(0.3)

def log_tail(path, start_pos):
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        f.seek(start_pos)
        return f.read(), f.tell()

def log_size(path):
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        f.seek(0, 2)
        return f.tell()

# --- C1: Streaming TCP client disconnect (3 trials) ---
print("--- C1: Streaming TCP Client Disconnect (stream: true, max_tokens: 512, 3 trials) ---")
stream_release_ms = []
for trial in range(1, 4):
    wait_all_idle_clean()
    lpos = log_size(llama_log_path)
    gpos = log_size(gw_log_path)
    nonce = uuid.uuid4().hex[:8]
    body = json.dumps({
        "model": model_alias,
        "stream": True,
        "max_tokens": 512,
        "temperature": 0.3,
        "messages": [{"role": "user", "content": f"[stream-cancel-{nonce}] 请详细编写一份 800 字左右的 Go 高并发调度器技术文档，包含队列、取消传播、超时控制与完整代码实现。"}],
    }).encode("utf-8")

    conn = http.client.HTTPConnection(gw_parsed.hostname, gw_parsed.port, timeout=60)
    conn.request("POST", "/v1/chat/completions", body=body, headers={
        "Content-Type": "application/json",
        "X-Request-ID": f"req_q8_stream_{trial}",
    })
    resp = conn.getresponse()
    assert resp.status == 200, f"expected 200, got {resp.status}"

    chunks = 0
    while chunks < 12:
        raw = resp.readline()
        if not raw:
            break
        line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
        if line.startswith("data:"):
            p = line[5:].lstrip(" ")
            if p.startswith("{"):
                o = json.loads(p)
                if o["choices"][0].get("delta", {}).get("content"):
                    chunks += 1

    slots_before = get_slots()
    gpu_during = smi_line()
    t_disc = time.monotonic()
    conn.close()  # Abrupt client TCP FIN/RST
    rel_ms, samples = wait_slots_idle(poll_sec=0.02, max_wait=15.0)
    time.sleep(0.25)
    gpu_after = smi_line()
    ltail, _ = log_tail(llama_log_path, lpos)
    gtail, _ = log_tail(gw_log_path, gpos)
    stream_release_ms.append(rel_ms)
    print(f"  Trial {trial}: disconnected after {chunks} chunks | active_slots_before={active_slots(slots_before)} | slot_release_ms={rel_ms:.1f}ms | poll_trace={samples}")
    print(f"    GPU during -> after: [{gpu_during}] -> [{gpu_after}]")
    for ln in gtail.strip().splitlines():
        if f"req_q8_stream_{trial}" in ln:
            print(f"    infergate log: {ln}")
    for ln in ltail.strip().splitlines():
        if any(k in ln for k in ["release", "eval time", "cancel", "stop processing"]):
            print(f"    llama-server log: {ln}")
print(f"  Streaming TCP Disconnect median slot_release_ms = {sorted(stream_release_ms)[1]:.1f} ms (trials: {[round(x,1) for x in stream_release_ms]})")

# --- C2: Streaming explicit DELETE /v1/requests/{id} ---
print("\n--- C2: Streaming Explicit API Cancel (DELETE /v1/requests/{id}) ---")
wait_all_idle_clean()
lpos = log_size(llama_log_path)
gpos = log_size(gw_log_path)
nonce = uuid.uuid4().hex[:8]
req_id = "req_q8_explicit_del"
body = json.dumps({
    "model": model_alias,
    "stream": True,
    "max_tokens": 512,
    "temperature": 0.3,
    "messages": [{"role": "user", "content": f"[del-cancel-{nonce}] 请详细讲解 Linux epoll 与 Go netpoller 底层实现机制并附完整代码示例。"}],
}).encode("utf-8")
conn = http.client.HTTPConnection(gw_parsed.hostname, gw_parsed.port, timeout=60)
conn.request("POST", "/v1/chat/completions", body=body, headers={
    "Content-Type": "application/json",
    "X-Request-ID": req_id,
})
resp = conn.getresponse()
assert resp.status == 200
chunks = 0
while chunks < 10:
    raw = resp.readline()
    if not raw:
        break
    line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
    if line.startswith("data:"):
        p = line[5:].lstrip(" ")
        if p.startswith("{"):
            o = json.loads(p)
            if o["choices"][0].get("delta", {}).get("content"):
                chunks += 1
slots_before = get_slots()
t_del = time.monotonic()
del_req = urllib.request.Request(f"{gw_url}/v1/requests/{req_id}", method="DELETE")
with urllib.request.urlopen(del_req, timeout=10) as dr:
    del_status = dr.status
    del_body = dr.read().decode("utf-8").strip()
rel_ms, samples = wait_slots_idle(poll_sec=0.02, max_wait=15.0)
rest = resp.read().decode("utf-8", errors="replace")
conn.close()
time.sleep(0.2)
ltail, _ = log_tail(llama_log_path, lpos)
gtail, _ = log_tail(gw_log_path, gpos)
saw_sse_err = ("event: error" in rest) and ("request_cancelled" in rest)
saw_done_after_err = "[DONE]" in rest
print(f"  DELETE HTTP {del_status}: {del_body}")
print(f"  active_slots_before={active_slots(slots_before)} | slot_release_ms={rel_ms:.1f}ms | sse_error_emitted={saw_sse_err} | trailing_DONE={saw_done_after_err}")
for ln in gtail.strip().splitlines():
    if req_id in ln:
        print(f"    infergate log: {ln}")
for ln in ltail.strip().splitlines():
    if any(k in ln for k in ["release", "eval time", "stop processing"]):
        print(f"    llama-server log: {ln}")

# --- C3: Non-streaming TCP client disconnect (stream: false, 2 trials) ---
print("\n--- C3: Non-Streaming TCP Client Disconnect (stream: false, max_tokens: 512, 2 trials) ---")
for trial in range(1, 3):
    wait_all_idle_clean()
    lpos = log_size(llama_log_path)
    gpos = log_size(gw_log_path)
    nonce = uuid.uuid4().hex[:8]
    req_id = f"req_q8_nonstream_{trial}"
    body = json.dumps({
        "model": model_alias,
        "stream": False,
        "max_tokens": 512,
        "temperature": 0.3,
        "messages": [{"role": "user", "content": f"[nonstream-cancel-{nonce}] 请详细编写一份 800 字左右的 Go 并发调度器与令牌桶限流技术文档，并附带完整可运行代码。"}],
    }).encode("utf-8")

    conn = http.client.HTTPConnection(gw_parsed.hostname, gw_parsed.port, timeout=60)
    t_send = time.monotonic()
    conn.request("POST", "/v1/chat/completions", body=body, headers={
        "Content-Type": "application/json",
        "X-Request-ID": req_id,
    })

    # Wait until llama-server slot actually starts processing
    slot_active_at = None
    for _ in range(200):
        act = active_slots(get_slots())
        if act:
            slot_active_at = time.monotonic()
            break
        time.sleep(0.05)
    assert slot_active_at is not None, "slot never became active for non-stream request"

    # Let it decode for ~1.5s (~70 tokens) before client abruptly disconnects
    time.sleep(1.5)
    slots_before = get_slots()
    gpu_during = smi_line()
    t_disc = time.monotonic()
    conn.close()  # Abrupt client TCP FIN/RST before response headers/body arrive

    rel_ms, samples = wait_slots_idle(poll_sec=0.05, max_wait=25.0)
    total_active_ms = (time.monotonic() - slot_active_at) * 1000.0
    time.sleep(0.3)
    gpu_after = smi_line()
    ltail, _ = log_tail(llama_log_path, lpos)
    gtail, _ = log_tail(gw_log_path, gpos)
    print(f"  Trial {trial}: active_slots_before={active_slots(slots_before)} | slot_release_after_disconnect_ms={rel_ms:.1f}ms | total_slot_active_ms={total_active_ms:.1f}ms")
    print(f"    poll_trace={samples}")
    print(f"    GPU during -> after: [{gpu_during}] -> [{gpu_after}]")
    for ln in gtail.strip().splitlines():
        if req_id in ln:
            print(f"    infergate log: {ln}")
    for ln in ltail.strip().splitlines():
        if any(k in ln for k in ["release", "eval time", "stop processing", "task"]):
            print(f"    llama-server log: {ln}")
PYEOF

echo ""
echo "=== Part D: Prometheus /metrics Verification ==="
METRICS_OUT="$(curl -s "${GW_URL}/metrics")"
HELP_COUNT="$(printf '%s\n' "$METRICS_OUT" | grep -c '^# HELP infergate_')"
echo "Prometheus infergate_* HELP count: ${HELP_COUNT} (expected: 12)"
printf '%s\n' "$METRICS_OUT" | grep -E '^infergate_(requests_total|cancel_propagate_seconds_(count|sum)|ttft_seconds_(count|sum)|upstream_ttft_seconds_(count|sum)|tpot_seconds_(count|sum)|queue_wait_seconds_(count|sum)|tokens_forwarded_total|upstream_healthy|inflight_requests)'

echo ""
echo "=== Cleanup & Post-Stop GPU VRAM Check ==="
cleanup
sleep 1
/usr/lib/wsl/lib/nvidia-smi --query-gpu=name,memory.used,memory.total,utilization.gpu --format=csv
echo "=== Experiment 4 Complete ==="
