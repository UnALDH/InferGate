package mockbackend

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type failAfterWritesWriter struct {
	header      http.Header
	statusCode  int
	writes      int
	failOnWrite int
	buf         bytes.Buffer
}

func newFailAfterWritesWriter(failOnWrite int) *failAfterWritesWriter {
	return &failAfterWritesWriter{
		header:      make(http.Header),
		failOnWrite: failOnWrite,
	}
}

func (w *failAfterWritesWriter) Header() http.Header { return w.header }

func (w *failAfterWritesWriter) WriteHeader(code int) { w.statusCode = code }

func (w *failAfterWritesWriter) Flush() {}

func (w *failAfterWritesWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes >= w.failOnWrite {
		return 0, errors.New("broken pipe")
	}
	return w.buf.Write(p)
}

func TestStreamDisconnectOnFinalStopOrDoneCountsAsCanceled(t *testing.T) {
	cases := []struct {
		name        string
		failOnWrite int // token 0 = write 1, token 1 = write 2, stopObj = write 3, [DONE] = write 4
	}{
		{name: "disconnect on stopObj write", failOnWrite: 3},
		{name: "disconnect on [DONE] write", failOnWrite: 4},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := New(Options{
				MaxSlots:      2,
				TTFT:          0,
				TokenInterval: 0,
				TotalTokens:   2,
				RespectCancel: true,
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			rw := newFailAfterWritesWriter(tc.failOnWrite)

			srv.Handler().ServeHTTP(rw, req)

			st := srv.Stats()
			if st.CanceledRequests != 1 {
				t.Fatalf("CanceledRequests = %d, want 1 (stats=%+v)", st.CanceledRequests, st)
			}
			if st.CompletedRequests != 0 {
				t.Fatalf("CompletedRequests = %d, want 0 when final frame fails (stats=%+v)", st.CompletedRequests, st)
			}
			if st.ActiveSlots != 0 {
				t.Fatalf("ActiveSlots = %d, want 0", st.ActiveSlots)
			}
		})
	}
}

func TestStreamNormalCompletionAndMidStreamCancelStats(t *testing.T) {
	t.Run("normal completion", func(t *testing.T) {
		srv := New(Options{
			MaxSlots:      2,
			TTFT:          0,
			TokenInterval: 0,
			TotalTokens:   3,
			RespectCancel: true,
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		rec := httptest.NewRecorder()

		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "data: [DONE]\n\n") {
			t.Fatalf("missing [DONE] in body: %q", rec.Body.String())
		}
		st := srv.Stats()
		if st.CompletedRequests != 1 || st.CanceledRequests != 0 || st.GeneratedTokens != 3 {
			t.Fatalf("unexpected stats: %+v", st)
		}
	})

	t.Run("respect_cancel saves remaining tokens on ctx cancel", func(t *testing.T) {
		srv := New(Options{
			MaxSlots:      2,
			TTFT:          0,
			TokenInterval: 15 * time.Millisecond,
			TotalTokens:   10,
			RespectCancel: true,
		})
		ctx, cancel := context.WithCancel(context.Background())
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
		rec := httptest.NewRecorder()

		go func() {
			time.Sleep(25 * time.Millisecond)
			cancel()
		}()
		srv.Handler().ServeHTTP(rec, req)

		st := srv.Stats()
		if st.CanceledRequests != 1 || st.CompletedRequests != 0 || st.SavedTokens <= 0 || st.WastedTokens != 0 {
			t.Fatalf("unexpected cancel stats: %+v", st)
		}
	})
}

func TestMockBackendTruncateAfterTokensHeader(t *testing.T) {
	t.Run("truncates mid-stream without DONE or error event", func(t *testing.T) {
		srv := New(Options{
			MaxSlots:      2,
			TTFT:          0,
			TokenInterval: 0,
			TotalTokens:   5,
			RespectCancel: true,
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("X-Mock-Tokens", "5")
		req.Header.Set("X-Mock-Truncate-After-Tokens", "2")
		rec := httptest.NewRecorder()

		srv.Handler().ServeHTTP(rec, req)

		body := rec.Body.String()
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d, want 200", rec.Code)
		}
		if !strings.Contains(body, `"t0 "`) || !strings.Contains(body, `"t1 "`) {
			t.Fatalf("expected 2 content chunks before truncation, got %q", body)
		}
		if strings.Contains(body, `"t2 "`) {
			t.Fatalf("unexpected 3rd chunk emitted after truncate_after=2: %q", body)
		}
		if strings.Contains(body, "data: [DONE]") || strings.Contains(body, `"finish_reason":"stop"`) {
			t.Fatalf("truncated stream must not emit stop chunk or [DONE]: %q", body)
		}
		if strings.Contains(body, "event: error") {
			t.Fatalf("silent truncation must not emit event: error: %q", body)
		}
		st := srv.Stats()
		if st.GeneratedTokens != 2 || st.FailedRequests != 1 || st.CompletedRequests != 0 || st.ActiveSlots != 0 {
			t.Fatalf("unexpected truncate stats: %+v", st)
		}
	})

	t.Run("truncates when equal to total tokens without DONE", func(t *testing.T) {
		srv := New(Options{MaxSlots: 1, TTFT: 0, TokenInterval: 0, TotalTokens: 2, RespectCancel: true})
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("X-Mock-Tokens", "2")
		req.Header.Set("X-Mock-Truncate-After-Tokens", "2")
		rec := httptest.NewRecorder()

		srv.Handler().ServeHTTP(rec, req)

		body := rec.Body.String()
		if !strings.Contains(body, `"t0 "`) || !strings.Contains(body, `"t1 "`) {
			t.Fatalf("expected 2 chunks, got %q", body)
		}
		if strings.Contains(body, "data: [DONE]") {
			t.Fatalf("truncate_after==total_tokens must omit [DONE], got %q", body)
		}
		st := srv.Stats()
		if st.GeneratedTokens != 2 || st.FailedRequests != 1 || st.CompletedRequests != 0 || st.ActiveSlots != 0 {
			t.Fatalf("unexpected stats: %+v", st)
		}
	})

	t.Run("fail_after takes precedence over truncate_after at same index", func(t *testing.T) {
		srv := New(Options{MaxSlots: 1, TTFT: 0, TokenInterval: 0, TotalTokens: 5, RespectCancel: true})
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("X-Mock-Fail-After-Tokens", "2")
		req.Header.Set("X-Mock-Truncate-After-Tokens", "2")
		rec := httptest.NewRecorder()

		srv.Handler().ServeHTTP(rec, req)

		body := rec.Body.String()
		if !strings.Contains(body, "event: error") || strings.Contains(body, "data: [DONE]") {
			t.Fatalf("expected explicit fail_after event: error without [DONE], got %q", body)
		}
		st := srv.Stats()
		if st.FailedRequests != 1 || st.CompletedRequests != 0 || st.ActiveSlots != 0 {
			t.Fatalf("unexpected stats: %+v", st)
		}
	})

	t.Run("zero or invalid truncate header preserves default normal completion", func(t *testing.T) {
		for _, val := range []string{"", "0", "-3", "bad"} {
			srv := New(Options{MaxSlots: 1, TTFT: 0, TokenInterval: 0, TotalTokens: 2, RespectCancel: true})
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			if val != "" {
				req.Header.Set("X-Mock-Truncate-After-Tokens", val)
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if !strings.Contains(rec.Body.String(), "data: [DONE]\n\n") {
				t.Fatalf("header %q unexpectedly suppressed [DONE]: %q", val, rec.Body.String())
			}
			st := srv.Stats()
			if st.CompletedRequests != 1 || st.FailedRequests != 0 || st.ActiveSlots != 0 {
				t.Fatalf("header %q unexpected stats: %+v", val, st)
			}
		}
	})
}

func TestMockBackendToolCallHeader(t *testing.T) {
	toolReqBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"read a.go"}],"tools":[{"type":"function","function":{"name":"read_file","parameters":{"type":"object"}}}]}`

	t.Run("streaming tool_call emits delta.tool_calls valid JSON args and finish_reason tool_calls", func(t *testing.T) {
		for _, tokCount := range []string{"1", "2", "4"} {
			srv := New(Options{MaxSlots: 2, TTFT: 0, TokenInterval: 0, TotalTokens: 4, RespectCancel: true})
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(toolReqBody))
			req.Header.Set("X-Request-ID", "req_tc_"+tokCount)
			req.Header.Set("X-Mock-Tokens", tokCount)
			req.Header.Set("X-Mock-Tool-Call", "true")
			rec := httptest.NewRecorder()

			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusOK {
				t.Fatalf("tokens=%s status=%d, want 200", tokCount, rec.Code)
			}
			body := rec.Body.String()
			if !strings.Contains(body, "data: [DONE]\n\n") {
				t.Fatalf("tokens=%s missing [DONE]: %q", tokCount, body)
			}

			var sawToolName string
			var sawCallID string
			var argsBuilder strings.Builder
			var finishReason string
			toolChunks := 0

			for _, line := range strings.Split(body, "\n") {
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				payload := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
				if payload == "[DONE]" {
					continue
				}
				var chunk struct {
					Choices []struct {
						Delta struct {
							Content   *string `json:"content"`
							ToolCalls []struct {
								Index    int    `json:"index"`
								ID       string `json:"id"`
								Type     string `json:"type"`
								Function struct {
									Name      string `json:"name"`
									Arguments string `json:"arguments"`
								} `json:"function"`
							} `json:"tool_calls"`
						} `json:"delta"`
						FinishReason *string `json:"finish_reason"`
					} `json:"choices"`
				}
				if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
					t.Fatalf("tokens=%s invalid SSE JSON %q: %v", tokCount, payload, err)
				}
				if len(chunk.Choices) == 0 {
					continue
				}
				ch := chunk.Choices[0]
				if ch.FinishReason != nil {
					finishReason = *ch.FinishReason
				}
				if len(ch.Delta.ToolCalls) > 0 {
					toolChunks++
					tc := ch.Delta.ToolCalls[0]
					if tc.ID != "" {
						sawCallID = tc.ID
					}
					if tc.Function.Name != "" {
						sawToolName = tc.Function.Name
					}
					argsBuilder.WriteString(tc.Function.Arguments)
				}
			}

			if sawToolName != "read_file" {
				t.Fatalf("tokens=%s tool name=%q, want read_file (body=%q)", tokCount, sawToolName, body)
			}
			if sawCallID == "" {
				t.Fatalf("tokens=%s expected non-empty tool_call id (body=%q)", tokCount, body)
			}
			if toolChunks == 0 {
				t.Fatalf("tokens=%s expected >=1 delta.tool_calls chunks", tokCount)
			}
			concatArgs := argsBuilder.String()
			if !json.Valid([]byte(concatArgs)) {
				t.Fatalf("tokens=%s concatenated tool arguments not valid JSON: %q", tokCount, concatArgs)
			}
			if finishReason != "tool_calls" {
				t.Fatalf("tokens=%s finish_reason=%q, want tool_calls", tokCount, finishReason)
			}
			st := srv.Stats()
			if st.CompletedRequests != 1 || st.ActiveSlots != 0 {
				t.Fatalf("tokens=%s unexpected stats: %+v", tokCount, st)
			}
		}
	})

	t.Run("non-streaming tool_call emits message.tool_calls and finish_reason tool_calls", func(t *testing.T) {
		nonStreamTool := strings.Replace(toolReqBody, `"stream":true`, `"stream":false`, 1)
		srv := New(Options{MaxSlots: 1, TTFT: 0, TokenInterval: 0, TotalTokens: 3, RespectCancel: true})
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(nonStreamTool))
		req.Header.Set("X-Mock-Tool-Call", "true")
		rec := httptest.NewRecorder()

		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d, want 200", rec.Code)
		}
		var resp struct {
			Choices []struct {
				Message struct {
					Role      string `json:"role"`
					ToolCalls []struct {
						ID       string `json:"id"`
						Type     string `json:"type"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"message"`
				FinishReason string `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response failed: %v", err)
		}
		if len(resp.Choices) != 1 || resp.Choices[0].FinishReason != "tool_calls" || len(resp.Choices[0].Message.ToolCalls) != 1 {
			t.Fatalf("expected non-stream tool_calls response, got %s", rec.Body.String())
		}
		tc := resp.Choices[0].Message.ToolCalls[0]
		if tc.Function.Name != "read_file" || !json.Valid([]byte(tc.Function.Arguments)) {
			t.Fatalf("unexpected tool_call payload: %+v", tc)
		}
	})

	t.Run("default false preserves plain content and finish_reason stop", func(t *testing.T) {
		srv := New(Options{MaxSlots: 1, TTFT: 0, TokenInterval: 0, TotalTokens: 2, RespectCancel: true})
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(toolReqBody))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		body := rec.Body.String()
		if strings.Contains(body, `"tool_calls"`) || !strings.Contains(body, `"finish_reason":"stop"`) {
			t.Fatalf("default without X-Mock-Tool-Call altered normal output: %q", body)
		}
	})
}

func TestMockBackendEndpointsFailStatusAndRespectCancelFalse(t *testing.T) {
	srv := New(Options{MaxSlots: 1, TTFT: 0, TokenInterval: 5 * time.Millisecond, TotalTokens: 3, RespectCancel: false})
	h := srv.Handler()

	// /health & /admin/health toggle
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/health expected 200, got %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/health?healthy=false", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/admin/health?healthy=false expected 503, got %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/health?healthy=true", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/admin/health?healthy=true expected 200, got %d", rec.Code)
	}

	// /v1/models
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/models", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"object":"list"`) {
		t.Fatalf("/v1/models unexpected response: %d %s", rec.Code, rec.Body.String())
	}

	// X-Mock-Fail-Status
	reqFail := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"fail"}]}`))
	reqFail.Header.Set("X-Mock-Fail-Status", "502")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqFail)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("X-Mock-Fail-Status=502 expected 502, got %d", rec.Code)
	}
	if !strings.Contains(string(srv.LastRawBody()), `"fail"`) {
		t.Fatalf("LastRawBody did not capture request body: %q", string(srv.LastRawBody()))
	}

	// Non-streaming normal completion + /stats + /stats/reset
	reqNS := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"mock","stream":false,"messages":[{"role":"user","content":"ns"}]}`))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqNS)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"finish_reason":"stop"`) {
		t.Fatalf("non-stream expected 200 stop, got %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/stats", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"completed_requests":1`) {
		t.Fatalf("/stats unexpected: %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/stats/reset", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"completed_requests":0`) {
		t.Fatalf("/stats/reset unexpected: %d %s", rec.Code, rec.Body.String())
	}

	// RespectCancel=false mid-stream broken pipe wastes remaining tokens
	reqWaste := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"waste"}]}`))
	rw := newFailAfterWritesWriter(2)
	h.ServeHTTP(rw, reqWaste)
	st := srv.Stats()
	if st.CanceledRequests != 1 || st.WastedTokens == 0 || st.ActiveSlots != 0 {
		t.Fatalf("expected wasted tokens under respect_cancel=false, got %+v", st)
	}
}
