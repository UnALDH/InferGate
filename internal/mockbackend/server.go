package mockbackend

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Options struct {
	MaxSlots      int
	TTFT          time.Duration
	TokenInterval time.Duration
	TotalTokens   int
	RespectCancel bool
	ModelID       string
}

func DefaultOptions() Options {
	return Options{
		MaxSlots:      2,
		TTFT:          200 * time.Millisecond,
		TokenInterval: 25 * time.Millisecond,
		TotalTokens:   100,
		RespectCancel: true,
		ModelID:       "mock-qwen2.5-7b",
	}
}

type Stats struct {
	ActiveSlots       int64 `json:"active_slots"`
	MaxSlots          int   `json:"max_slots"`
	CompletedRequests int64 `json:"completed_requests"`
	CanceledRequests  int64 `json:"canceled_requests"`
	FailedRequests    int64 `json:"failed_requests"`
	GeneratedTokens   int64 `json:"generated_tokens"`
	WastedTokens      int64 `json:"wasted_tokens"`
	SavedTokens       int64 `json:"saved_tokens"`
}

type Server struct {
	opts    Options
	slots   chan struct{}
	healthy atomic.Bool

	activeSlots       atomic.Int64
	completedRequests atomic.Int64
	canceledRequests  atomic.Int64
	failedRequests    atomic.Int64
	generatedTokens   atomic.Int64
	wastedTokens      atomic.Int64
	savedTokens       atomic.Int64

	mu          sync.Mutex
	lastRawBody []byte
}

func New(opts Options) *Server {
	if opts.MaxSlots < 1 {
		opts.MaxSlots = 1
	}
	if opts.ModelID == "" {
		opts.ModelID = "mock-qwen2.5-7b"
	}
	if opts.TotalTokens < 1 {
		opts.TotalTokens = 1
	}
	s := &Server{
		opts:  opts,
		slots: make(chan struct{}, opts.MaxSlots),
	}
	s.healthy.Store(true)
	return s
}

func (s *Server) Stats() Stats {
	return Stats{
		ActiveSlots:       s.activeSlots.Load(),
		MaxSlots:          s.opts.MaxSlots,
		CompletedRequests: s.completedRequests.Load(),
		CanceledRequests:  s.canceledRequests.Load(),
		FailedRequests:    s.failedRequests.Load(),
		GeneratedTokens:   s.generatedTokens.Load(),
		WastedTokens:      s.wastedTokens.Load(),
		SavedTokens:       s.savedTokens.Load(),
	}
}

func (s *Server) ResetStats() {
	s.completedRequests.Store(0)
	s.canceledRequests.Store(0)
	s.failedRequests.Store(0)
	s.generatedTokens.Store(0)
	s.wastedTokens.Store(0)
	s.savedTokens.Store(0)
}

func (s *Server) LastRawBody() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastRawBody == nil {
		return nil
	}
	cp := make([]byte, len(s.lastRawBody))
	copy(cp, s.lastRawBody)
	return cp
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("POST /admin/health", s.handleAdminHealth)
	mux.HandleFunc("GET /stats", s.handleStats)
	mux.HandleFunc("POST /stats/reset", s.handleStatsReset)
	mux.HandleFunc("GET /v1/models", s.handleModels)
	mux.HandleFunc("POST /v1/chat/completions", s.handleChatCompletions)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if !s.healthy.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"unhealthy"}`))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (s *Server) handleAdminHealth(w http.ResponseWriter, r *http.Request) {
	v := r.URL.Query().Get("healthy")
	if v == "false" || v == "0" {
		s.healthy.Store(false)
	} else {
		s.healthy.Store(true)
	}
	s.handleHealth(w, r)
}

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.Stats())
}

func (s *Server) handleStatsReset(w http.ResponseWriter, _ *http.Request) {
	s.ResetStats()
	s.handleStats(w, nil)
}

func (s *Server) handleModels(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data": []map[string]any{
			{
				"id":       s.opts.ModelID,
				"object":   "model",
				"created":  1735689600,
				"owned_by": "mock-backend",
			},
		},
	})
}

type chatReqMeta struct {
	Model         string `json:"model"`
	Stream        bool   `json:"stream"`
	MaxTokens     int    `json:"max_tokens"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	Tools []struct {
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
	} `json:"tools"`
}

func (s *Server) parseIntHeader(r *http.Request, name string, fallback int) int {
	v := strings.TrimSpace(r.Header.Get(name))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return fallback
	}
	return n
}

func (s *Server) parseBoolHeader(r *http.Request, name string, fallback bool) bool {
	v := strings.ToLower(strings.TrimSpace(r.Header.Get(name)))
	switch v {
	case "true", "1", "yes":
		return true
	case "false", "0", "no":
		return false
	default:
		return fallback
	}
}

func sleepWithCancel(ctxCancel <-chan struct{}, d time.Duration) bool {
	if d <= 0 {
		select {
		case <-ctxCancel:
			return false
		default:
			return true
		}
	}
	timer := time.NewTimer(d)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	select {
	case <-ctxCancel:
		return false
	case <-timer.C:
		return true
	}
}

func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	bodyBytes, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "failed to read body")
		return
	}
	s.mu.Lock()
	s.lastRawBody = append([]byte(nil), bodyBytes...)
	s.mu.Unlock()

	var meta chatReqMeta
	if err := json.Unmarshal(bodyBytes, &meta); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_request", "invalid JSON")
		return
	}

	respectCancel := s.parseBoolHeader(r, "X-Mock-Respect-Cancel", s.opts.RespectCancel)
	ttft := time.Duration(s.parseIntHeader(r, "X-Mock-TTFT-Ms", int(s.opts.TTFT/time.Millisecond))) * time.Millisecond
	interval := time.Duration(s.parseIntHeader(r, "X-Mock-Token-Interval-Ms", int(s.opts.TokenInterval/time.Millisecond))) * time.Millisecond
	totalTokens := s.parseIntHeader(r, "X-Mock-Tokens", s.opts.TotalTokens)
	if totalTokens <= 0 {
		totalTokens = 1
	}
	failStatus := s.parseIntHeader(r, "X-Mock-Fail-Status", 0)
	failAfter := s.parseIntHeader(r, "X-Mock-Fail-After-Tokens", 0)
	truncateAfter := s.parseIntHeader(r, "X-Mock-Truncate-After-Tokens", 0)
	toolCallMode := s.parseBoolHeader(r, "X-Mock-Tool-Call", false)
	toolName := "mock_tool"
	if len(meta.Tools) > 0 && strings.TrimSpace(meta.Tools[0].Function.Name) != "" {
		toolName = strings.TrimSpace(meta.Tools[0].Function.Name)
	}

	// Acquire simulated GPU slot.
	var cancelCh <-chan struct{}
	if respectCancel {
		cancelCh = r.Context().Done()
	}
	select {
	case s.slots <- struct{}{}:
		s.activeSlots.Add(1)
	case <-r.Context().Done():
		s.canceledRequests.Add(1)
		s.savedTokens.Add(int64(totalTokens))
		return
	}
	defer func() {
		s.activeSlots.Add(-1)
		<-s.slots
	}()

	if failStatus >= 400 && failStatus <= 599 {
		s.failedRequests.Add(1)
		writeJSONError(w, failStatus, "mock_upstream_error", fmt.Sprintf("simulated HTTP %d", failStatus))
		return
	}

	// Simulate prefill / TTFT.
	if !sleepWithCancel(cancelCh, ttft) {
		s.canceledRequests.Add(1)
		s.savedTokens.Add(int64(totalTokens))
		return
	}

	model := meta.Model
	if model == "" {
		model = s.opts.ModelID
	}
	promptTokens := len(bodyBytes)/4 + 1
	reqID := r.Header.Get("X-Request-ID")
	if reqID == "" {
		reqID = fmt.Sprintf("mock-%d", time.Now().UnixNano())
	}

	if !meta.Stream {
		disconnected := false
		for i := 0; i < totalTokens; i++ {
			if !sleepWithCancel(cancelCh, interval) {
				s.canceledRequests.Add(1)
				s.savedTokens.Add(int64(totalTokens - i))
				return
			}
			if !respectCancel && !disconnected {
				select {
				case <-r.Context().Done():
					disconnected = true
				default:
				}
			}
			s.generatedTokens.Add(1)
			if disconnected {
				s.wastedTokens.Add(1)
			}
		}
		if disconnected {
			s.canceledRequests.Add(1)
			return
		}
		s.completedRequests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		choiceMsg := map[string]any{"role": "assistant", "content": strings.Repeat("tok ", totalTokens)}
		finishReason := "stop"
		if toolCallMode {
			choiceMsg = map[string]any{
				"role":    "assistant",
				"content": nil,
				"tool_calls": []map[string]any{
					{
						"id":   "call_" + reqID,
						"type": "function",
						"function": map[string]string{
							"name":      toolName,
							"arguments": fmt.Sprintf(`{"tokens":%d}`, totalTokens),
						},
					},
				},
			}
			finishReason = "tool_calls"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":      "chatcmpl-" + reqID,
			"object":  "chat.completion",
			"created": time.Now().Unix(),
			"model":   model,
			"choices": []map[string]any{
				{
					"index":         0,
					"message":       choiceMsg,
					"finish_reason": finishReason,
				},
			},
			"usage": map[string]int{
				"prompt_tokens":     promptTokens,
				"completion_tokens": totalTokens,
				"total_tokens":      promptTokens + totalTokens,
			},
		})
		return
	}

	// Streaming SSE mode.
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}

	disconnected := false
	writeChunk := func(payload string) bool {
		if disconnected {
			return false
		}
		if _, werr := fmt.Fprintf(w, "data: %s\n\n", payload); werr != nil {
			disconnected = true
			return false
		}
		if flusher != nil {
			flusher.Flush()
		}
		return true
	}

	for i := 0; i < totalTokens; i++ {
		if failAfter > 0 && i == failAfter {
			s.failedRequests.Add(1)
			errJSON := `{"error":{"message":"simulated mid-stream failure","type":"server_error","code":"mock_mid_stream_error"}}`
			if !disconnected {
				_, _ = fmt.Fprintf(w, "event: error\ndata: %s\n\n", errJSON)
				if flusher != nil {
					flusher.Flush()
				}
			}
			return
		}
		if truncateAfter > 0 && i == truncateAfter {
			s.failedRequests.Add(1)
			return
		}

		var delta any = map[string]string{"content": fmt.Sprintf("t%d ", i)}
		if toolCallMode {
			if i == 0 {
				args := `{"trace":"`
				if totalTokens == 1 {
					args = `{"trace":"t0"}`
				}
				delta = map[string]any{
					"role":    "assistant",
					"content": nil,
					"tool_calls": []map[string]any{
						{
							"index": 0,
							"id":    "call_" + reqID,
							"type":  "function",
							"function": map[string]string{
								"name":      toolName,
								"arguments": args,
							},
						},
					},
				}
			} else {
				args := fmt.Sprintf("t%d ", i)
				if i == totalTokens-1 {
					args = fmt.Sprintf(`t%d"}`, i)
				}
				delta = map[string]any{
					"tool_calls": []map[string]any{
						{
							"index": 0,
							"function": map[string]string{
								"arguments": args,
							},
						},
					},
				}
			}
		}

		chunkObj := map[string]any{
			"id":      "chatcmpl-" + reqID,
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   model,
			"choices": []map[string]any{
				{
					"index":         0,
					"delta":         delta,
					"finish_reason": nil,
				},
			},
		}
		data, _ := json.Marshal(chunkObj)

		if respectCancel {
			if !writeChunk(string(data)) {
				s.canceledRequests.Add(1)
				s.savedTokens.Add(int64(totalTokens - i))
				return
			}
			s.generatedTokens.Add(1)
			if i < totalTokens-1 && !sleepWithCancel(cancelCh, interval) {
				s.canceledRequests.Add(1)
				s.savedTokens.Add(int64(totalTokens - i - 1))
				return
			}
		} else {
			// Baseline trap avoided: ignore write errors (broken pipe) and keep holding the slot!
			if !disconnected {
				if _, werr := fmt.Fprintf(w, "data: %s\n\n", string(data)); werr != nil {
					disconnected = true
				} else if flusher != nil {
					flusher.Flush()
				}
			}
			if !disconnected {
				select {
				case <-r.Context().Done():
					disconnected = true
				default:
				}
			}
			s.generatedTokens.Add(1)
			if disconnected {
				s.wastedTokens.Add(1)
			}
			if i < totalTokens-1 {
				time.Sleep(interval)
			}
		}
	}

	if disconnected {
		s.canceledRequests.Add(1)
		return
	}
	if truncateAfter > 0 {
		s.failedRequests.Add(1)
		return
	}

	finishReason := "stop"
	if toolCallMode {
		finishReason = "tool_calls"
	}
	stopObj, _ := json.Marshal(map[string]any{
		"id":      "chatcmpl-" + reqID,
		"object":  "chat.completion.chunk",
		"created": time.Now().Unix(),
		"model":   model,
		"choices": []map[string]any{
			{"index": 0, "delta": map[string]any{}, "finish_reason": finishReason},
		},
	})
	_ = writeChunk(string(stopObj))

	if meta.StreamOptions != nil && meta.StreamOptions.IncludeUsage {
		usageObj, _ := json.Marshal(map[string]any{
			"id":      "chatcmpl-" + reqID,
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   model,
			"choices": []any{},
			"usage": map[string]int{
				"prompt_tokens":     promptTokens,
				"completion_tokens": totalTokens,
				"total_tokens":      promptTokens + totalTokens,
			},
		})
		_ = writeChunk(string(usageObj))
	}

	if !disconnected {
		if _, werr := fmt.Fprint(w, "data: [DONE]\n\n"); werr != nil {
			disconnected = true
		} else if flusher != nil {
			flusher.Flush()
		}
	}
	if disconnected {
		s.canceledRequests.Add(1)
		return
	}
	s.completedRequests.Add(1)
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"message": msg,
			"type":    "server_error",
			"code":    code,
		},
	})
}
