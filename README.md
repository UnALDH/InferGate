# InferGate

用 Go 编写的单机推理网关，为兼容 OpenAI Chat Completions 的模型服务提供有界排队、并发控制和 SSE 流式转发。可接入本地 `llama-server`，也可以用自带的模拟后端复现过载、超时和取消。

## 快速开始

在 Linux 或 WSL2 下使用 Go 1.22.2 和 curl。在仓库根目录分别打开三个终端。

**1. 启动模拟后端**

```bash
go mod download
go run ./cmd/mock-backend -addr 127.0.0.1:18081 -max-slots 2
```

**2. 启动网关**

```bash
go run ./cmd/infergate -config configs/gateway-mock.yaml
```

**3. 发送流式请求**

```bash
curl -fsS http://127.0.0.1:8080/readyz
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'X-Request-ID: demo-1' \
  -d '{"model":"mock-qwen2.5-7b","stream":true,"messages":[{"role":"user","content":"Hello"}]}'
```

在生成过程中按 `Ctrl+C` 断开连接，或在另一个终端执行以下命令取消请求。

```bash
curl -X DELETE http://127.0.0.1:8080/v1/requests/demo-1
```

打开 [本地看板](http://127.0.0.1:8080/ui) 查看占用和排队情况。`GET /metrics` 提供 Prometheus 指标，模拟后端的 `GET /stats` 可查看槽位占用与取消节省的 token 数。

## 请求处理

- **调度**　支持 FIFO 和虚拟截止时间调度。默认模拟配置允许 2 个并发请求和 16 个排队请求，队列满时返回 HTTP 429。
- **超时**　排队、首个 token、流中空闲和请求总时长分别配置。见 [模拟后端配置](configs/gateway-mock.yaml)。
- **取消**　客户端断开或主动取消时，默认向上游传播取消信号。每个请求只记录一个终态。
- **流式错误**　首个事件确认为上游错误时返回 HTTP 502。流已开始后用 SSE 报错，截断时不补发 `[DONE]`。

## 验证与压测

竞态测试需要启用 cgo 并安装 C 编译器。黑盒验收需要 Bash 和 Python 3.10+，会自行启动临时网关和模拟后端，无需 GPU。

```bash
go mod download
go vet ./...
go test -race -count=1 ./...
bash scripts/verify_acceptance.sh
```

验收覆盖过载、流式取消、截断、工具调用、超时及排空后的槽位复用。运行 `bash scripts/run_benchmarks.sh` 可用 `inferbench` 做模拟压测，结果写入 `reports/`。

## 接入本地模型

准备好 `llama-server` 和 GGUF 模型后，停止上面的模拟网关。在两个终端分别运行以下命令。

```bash
LLAMA_SERVER_BIN="$HOME/llama.cpp/build/bin/llama-server" bash scripts/start_llama_server.sh /path/to/model.gguf
```

```bash
go run ./cmd/infergate -config configs/gateway-llama.yaml
```

通过 `GET /v1/models` 查看模型 ID。真机压测与工具调用校准脚本面向 WSL2 和 NVIDIA GPU。
