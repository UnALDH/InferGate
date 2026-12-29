#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODEL_PATH="${1:-${REPO_ROOT}/models/qwen2.5-7b-instruct-q4_k_m.gguf}"
MODEL_ALIAS="${MODEL_ALIAS:-qwen2.5-7b-instruct}"
LLAMA_PORT="${LLAMA_PORT:-18080}"
LLAMA_BIN="${LLAMA_SERVER_BIN:-/root/llama.cpp/build/bin/llama-server}"

if [ ! -x "$LLAMA_BIN" ]; then
  echo "ERROR: llama-server not found at $LLAMA_BIN" >&2
  exit 1
fi
if [ ! -f "$MODEL_PATH" ]; then
  echo "ERROR: model file not found at $MODEL_PATH" >&2
  exit 1
fi

exec "$LLAMA_BIN" \
  -m "$MODEL_PATH" \
  --alias "$MODEL_ALIAS" \
  --host 127.0.0.1 \
  --port "$LLAMA_PORT" \
  -ngl 99 \
  --parallel 2 \
  -c 8192 \
  --metrics \
  --slots \
  --jinja
