package upstream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UnALDH/InferGate/internal/config"
	"github.com/UnALDH/InferGate/internal/lifecycle"
	"github.com/UnALDH/InferGate/internal/mockbackend"
	"github.com/UnALDH/InferGate/internal/ratelimit"
	"github.com/UnALDH/InferGate/internal/scheduler"
)

// bodyTrackingRoundTripper wraps an underlying http.RoundTripper and counts every
// returned response Body with per-instance sync.Once idempotent Close tracking.
// Double-closing one Body instance can never mask an unclosed sibling Body.
type bodyTrackingRoundTripper struct {
	base http.RoundTripper

	totalOpened atomic.Int64
	totalClosed atomic.Int64
	totalOpen   atomic.Int64

	chatOpened atomic.Int64
	chatClosed atomic.Int64
	chatOpen   atomic.Int64
}

func newBodyTrackingRoundTripper(base http.RoundTripper) *bodyTrackingRoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	return &bodyTrackingRoundTripper{base: base}
}

func (rt *bodyTrackingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(req)
	if err != nil || resp == nil || resp.Body == nil {
		return resp, err
	}
	isChat := req.URL != nil && strings.HasSuffix(req.URL.Path, "/chat/completions")
	rt.totalOpened.Add(1)
	rt.totalOpen.Add(1)
	if isChat {
		rt.chatOpened.Add(1)
		rt.chatOpen.Add(1)
	}
	resp.Body = &trackedReadCloser{
		ReadCloser: resp.Body,
		onClose: func() {
			rt.totalClosed.Add(1)
			rt.totalOpen.Add(-1)
			if isChat {
				rt.chatClosed.Add(1)
				rt.chatOpen.Add(-1)
			}
		},
	}
	return resp, nil
}

func (rt *bodyTrackingRoundTripper) checkChatDrained(minOpened int64) error {
	opened := rt.chatOpened.Load()
	closed := rt.chatClosed.Load()
	open := rt.chatOpen.Load()
	totalOpen := rt.totalOpen.Load()
	if opened < minOpened {
		return fmt.Errorf("chat upstream bodies opened=%d, want >= %d", opened, minOpened)
	}
	if closed != opened || open != 0 || totalOpen != 0 {
		return fmt.Errorf("upstream body leak detected: chat(opened=%d closed=%d open=%d) total(opened=%d closed=%d open=%d)",
			opened, closed, open, rt.totalOpened.Load(), rt.totalClosed.Load(), totalOpen)
	}
	return nil
}

func (rt *bodyTrackingRoundTripper) assertChatDrained(t *testing.T, stage string, minOpened int64) {
	t.Helper()
	if err := rt.checkChatDrained(minOpened); err != nil {
		t.Fatalf("%s: %v", stage, err)
	}
}

type trackedReadCloser struct {
	io.ReadCloser
	once    sync.Once
	onClose func()
}

func (rc *trackedReadCloser) Close() error {
	err := rc.ReadCloser.Close()
	rc.once.Do(rc.onClose)
	return err
}

// parseSSEBlocks splits a raw SSE stream into complete blank-line-terminated blocks,
// reporting whether any unterminated trailing fragment exists and counting error blocks.
type sseBlockSummary struct {
	blocks            []string
	unterminatedTail  string
	eventErrorBlocks  int
	jsonErrorBlocks   int
	totalErrorBlocks  int
	doneBlocks        int
	malformedErrBlock bool
}

func inspectSSEBlocks(raw string) sseBlockSummary {
	norm := strings.ReplaceAll(raw, "\r\n", "\n")
	if norm == "" {
		return sseBlockSummary{}
	}
	var sum sseBlockSummary
	parts := strings.Split(norm, "\n\n")
	if strings.HasSuffix(norm, "\n\n") {
		parts = parts[:len(parts)-1]
	} else {
		sum.unterminatedTail = parts[len(parts)-1]
		parts = parts[:len(parts)-1]
	}
	for _, blk := range parts {
		if strings.TrimSpace(blk) == "" {
			continue
		}
		sum.blocks = append(sum.blocks, blk)
		lines := strings.Split(blk, "\n")
		isEventErr := false
		hasNonEmptyData := false
		isJSONErr := false
		isDone := false
		for _, line := range lines {
			if strings.HasPrefix(line, "event:") {
				if strings.TrimSpace(line[len("event:"):]) == "error" {
					isEventErr = true
				}
			} else if p, ok := parseSSEDataPayload([]byte(line)); ok {
				tp := bytes.TrimSpace(p)
				if len(tp) > 0 {
					hasNonEmptyData = true
				}
				if bytes.Equal(tp, []byte("[DONE]")) {
					isDone = true
				} else if isErrorJSONPayload(tp) {
					isJSONErr = true
				}
			}
		}
		if isDone {
			sum.doneBlocks++
		}
		if isEventErr {
			sum.eventErrorBlocks++
			sum.totalErrorBlocks++
			if !hasNonEmptyData {
				sum.malformedErrBlock = true
			}
		} else if isJSONErr {
			sum.jsonErrorBlocks++
			sum.totalErrorBlocks++
		}
	}
	return sum
}

// TestBodyTrackingRoundTripperDetectsLeakAndIdempotentClose verifies that our upstream
// resp.Body tracker counts closures idempotently per Body instance and catches leaked bodies
// even when another Body instance is closed multiple times.
func TestBodyTrackingRoundTripperDetectsLeakAndIdempotentClose(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()

	baseTransport := &http.Transport{DisableKeepAlives: true}
	defer baseTransport.CloseIdleConnections()
	tracker := newBodyTrackingRoundTripper(baseTransport)
	client := &http.Client{Transport: tracker}

	r1, err := client.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	r2, err := client.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader("{}"))
	if err != nil {
		_ = r1.Body.Close()
		t.Fatal(err)
	}

	// Close r1.Body TWICE; idempotency must ensure r2's leaked body is STILL caught!
	_ = r1.Body.Close()
	_ = r1.Body.Close()

	if tracker.chatOpened.Load() != 2 || tracker.chatClosed.Load() != 1 || tracker.chatOpen.Load() != 1 {
		t.Fatalf("idempotent close failed: opened=%d closed=%d open=%d",
			tracker.chatOpened.Load(), tracker.chatClosed.Load(), tracker.chatOpen.Load())
	}
	if err := tracker.checkChatDrained(2); err == nil {
		t.Fatal("negative probe failed: expected checkChatDrained to detect leaked r2.Body")
	}

	// Now close r2.Body and verify clean zero count.
	_ = r2.Body.Close()
	tracker.assertChatDrained(t, "after closing r2", 2)
}

// TestMidStreamCompleteErrorLifecyclePrecedence verifies SSE upstream error framing,
// header-only vs payload-without-blank-line vs complete error events (LF/CRLF & JSON error),
// first-complete-terminal-event precedence against late DELETE/disconnect/EOF/timeouts,
// single complete error frame guarantee, body closure, joint drain, and slot reuse.
func TestMidStreamCompleteErrorLifecyclePrecedence(t *testing.T) {
	type subcase struct {
		name              string
		propagateCancel   bool
		timeouts          config.TimeoutsConfig
		writePrefix       string // written immediately when handler starts (empty = pre-header)
		writeErrorStage   string // error bytes written after prefix (or pre-header)
		holdAfterError    bool   // keep upstream TCP open after writeErrorStage until cancel/release
		appendAfterError  string // optional trailing bytes (e.g. data: [DONE]\n\n) before EOF
		clientAction      string // "", "delete_after_error", "disconnect_after_error", "delete_before_error", "disconnect_before_error"
		waitForSubstr     string // substring client waits for before clientAction
		waitRequireBlank  bool
		wantHTTPStatus    int
		wantState         lifecycle.State
		wantTotalBlocks   int           // if >0, exact total SSE blocks expected (detects split prefix/payload)
		wantErrorBlocks   int           // exact complete error SSE blocks expected (when HTTP 200)
		wantDoneBlocks    int           // exact [DONE] blocks expected (when HTTP 200)
		wantExactBody     string        // if non-empty, exact byte-for-byte expected response body
		wantBodySubstr    string        // expected substring in response body
		wantForbidSubstr  string        // forbidden substring in response body
		wantCRLFError     bool          // require literal \r\n\r\n preserved in response body
		wantDeleteStatus  int           // expected HTTP status of explicit DELETE if issued
		wantBreakerFailed bool          // verify recordUpstreamFailure fired (no prior content token)
		wantMaxElapsed    time.Duration // optional upper bound ensuring short-circuit exit without waiting for timeout
	}

	defaultTimeouts := config.TimeoutsConfig{
		QueueTimeoutMs:      1000,
		TTFTTimeoutMs:       90,
		StreamIdleTimeoutMs: 90,
		MaxRequestTimeoutMs: 2500,
	}

	contentChunkLF := "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n"
	contentChunkCRLF := "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\r\n\r\n"
	roleChunkLF := "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n"

	cases := []subcase{
		{
			name:             "content_then_complete_event_error_lf_stall",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"boom_lf\"}}\n\n",
			holdAfterError:   true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "boom_lf",
			wantForbidSubstr: "stream_idle_timeout",
		},
		{
			name:             "content_then_complete_event_error_crlf_stall",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkCRLF,
			writeErrorStage:  "event: error\r\ndata: {\"error\":{\"message\":\"boom_crlf\"}}\r\n\r\n",
			holdAfterError:   true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "boom_crlf",
			wantForbidSubstr: "stream_idle_timeout",
			wantCRLFError:    true,
		},
		{
			name:             "content_then_complete_json_error_stall",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF,
			writeErrorStage:  "data: {\"error\":{\"message\":\"boom_json\"}}\n\n",
			holdAfterError:   true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "boom_json",
			wantForbidSubstr: "stream_idle_timeout",
		},
		{
			name:              "role_only_then_complete_event_error_stall",
			propagateCancel:   true,
			timeouts:          defaultTimeouts,
			writePrefix:       roleChunkLF,
			writeErrorStage:   "event: error\ndata: {\"error\":{\"message\":\"role_prefill_err\"}}\n\n",
			holdAfterError:    true,
			wantHTTPStatus:    http.StatusOK,
			wantState:         lifecycle.StateUpstreamError,
			wantErrorBlocks:   1,
			wantDoneBlocks:    0,
			wantBodySubstr:    "role_prefill_err",
			wantForbidSubstr:  "ttft_timeout",
			wantBreakerFailed: true,
		},
		{
			name:             "complete_error_then_late_delete",
			propagateCancel:  true,
			timeouts:         config.TimeoutsConfig{QueueTimeoutMs: 1000, TTFTTimeoutMs: 1000, StreamIdleTimeoutMs: 1000, MaxRequestTimeoutMs: 3000},
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"err_before_delete\"}}\n\n",
			holdAfterError:   true,
			clientAction:     "delete_after_error",
			waitForSubstr:    "err_before_delete",
			waitRequireBlank: true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "err_before_delete",
			wantForbidSubstr: "request_cancelled",
			wantDeleteStatus: http.StatusNotFound,
		},
		{
			name:             "complete_error_then_client_disconnect",
			propagateCancel:  true,
			timeouts:         config.TimeoutsConfig{QueueTimeoutMs: 1000, TTFTTimeoutMs: 1000, StreamIdleTimeoutMs: 1000, MaxRequestTimeoutMs: 3000},
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"err_before_disc\"}}\n\n",
			holdAfterError:   true,
			clientAction:     "disconnect_after_error",
			waitForSubstr:    "err_before_disc",
			waitRequireBlank: true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "err_before_disc",
		},
		{
			name:             "complete_error_then_eof_and_trailing_done",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"err_then_done\"}}\n\n",
			appendAfterError: "data: [DONE]\n\n",
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "err_then_done",
			wantForbidSubstr: "[DONE]",
		},
		{
			name:             "complete_error_then_max_duration_timeout",
			propagateCancel:  true,
			timeouts:         config.TimeoutsConfig{QueueTimeoutMs: 1000, TTFTTimeoutMs: 2000, StreamIdleTimeoutMs: 2000, MaxRequestTimeoutMs: 450},
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"err_before_maxdur\"}}\n\n",
			holdAfterError:   true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "err_before_maxdur",
			wantForbidSubstr: "max_duration_timeout",
			wantMaxElapsed:   250 * time.Millisecond,
		},
		{
			name:            "header_only_event_error_after_content_stalls_to_idle_timeout",
			propagateCancel: true,
			timeouts:        defaultTimeouts,
			writePrefix:     contentChunkLF,
			writeErrorStage: "event: error\n",
			holdAfterError:  true,
			wantHTTPStatus:  http.StatusOK,
			wantState:       lifecycle.StateStreamIdleTimeout,
			wantErrorBlocks: 1,
			wantDoneBlocks:  0,
			wantBodySubstr:  "stream_idle_timeout",
		},
		{
			name:            "header_only_event_error_after_role_stalls_to_ttft_timeout",
			propagateCancel: true,
			timeouts:        defaultTimeouts,
			writePrefix:     roleChunkLF,
			writeErrorStage: "event: error\n",
			holdAfterError:  true,
			wantHTTPStatus:  http.StatusOK,
			wantState:       lifecycle.StateTTFTTimeout,
			wantErrorBlocks: 1,
			wantDoneBlocks:  0,
			wantBodySubstr:  "ttft_timeout",
		},
		{
			name:             "payload_without_blank_line_stalls_to_idle_timeout",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"unterminated_payload\"}}\n",
			holdAfterError:   true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateStreamIdleTimeout,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "stream_idle_timeout",
			wantForbidSubstr: "unterminated_payload",
		},
		{
			name:             "payload_without_blank_line_then_eof_completes_single_error_frame",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"eof_cut_payload\"}}",
			holdAfterError:   false,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "eof_cut_payload",
			wantForbidSubstr: "upstream_truncated_stream",
		},
		{
			name:              "pre_header_header_only_event_error_stalls_to_ttft_504",
			propagateCancel:   true,
			timeouts:          defaultTimeouts,
			writeErrorStage:   "event: error\n",
			holdAfterError:    true,
			wantHTTPStatus:    http.StatusGatewayTimeout,
			wantState:         lifecycle.StateTTFTTimeout,
			wantBodySubstr:    "ttft_timeout",
			wantBreakerFailed: true,
		},
		{
			name:              "pre_header_complete_error_crlf_returns_502",
			propagateCancel:   true,
			timeouts:          defaultTimeouts,
			writeErrorStage:   "event: error\r\ndata: {\"error\":{\"message\":\"pre_crlf\"}}\r\n\r\n",
			holdAfterError:    true,
			wantHTTPStatus:    http.StatusBadGateway,
			wantState:         lifecycle.StateUpstreamError,
			wantBodySubstr:    "upstream_stream_error",
			wantBreakerFailed: true,
		},
		{
			name:              "pre_header_data_then_event_error_returns_502",
			propagateCancel:   true,
			timeouts:          defaultTimeouts,
			writeErrorStage:   "data: {\"message\":\"overloaded\"}\nevent: error\n\n",
			holdAfterError:    true,
			wantHTTPStatus:    http.StatusBadGateway,
			wantState:         lifecycle.StateUpstreamError,
			wantBodySubstr:    "upstream_stream_error",
			wantBreakerFailed: true,
		},
		{
			name:              "pre_header_content_then_event_error_no_blank",
			propagateCancel:   false,
			timeouts:          defaultTimeouts,
			writeErrorStage:   "data: {\"choices\":[{\"delta\":{\"content\":\"oops\"}}]}\r\nid: 24\r\nevent: error\r\n",
			holdAfterError:    true,
			wantHTTPStatus:    http.StatusBadGateway,
			wantState:         lifecycle.StateUpstreamError,
			wantBodySubstr:    "upstream_stream_error",
			wantBreakerFailed: true,
		},
		{
			name:            "first_data_then_event_message_preserves_crlf",
			propagateCancel: true,
			timeouts:        defaultTimeouts,
			writeErrorStage: "data: {\"message\":\"hello\"}\r\nid: 24\r\nevent: message\r\n\r\ndata: [DONE]\r\n\r\n",
			wantHTTPStatus:  http.StatusOK,
			wantState:       lifecycle.StateCompleted,
			wantDoneBlocks:  1,
			wantTotalBlocks: 2,
			wantExactBody:   "data: {\"message\":\"hello\"}\r\nid: 24\r\nevent: message\r\n\r\ndata: [DONE]\r\n\r\n",
		},
		{
			name:              "first_event_aggregate_size_is_bounded",
			propagateCancel:   true,
			timeouts:          config.TimeoutsConfig{QueueTimeoutMs: 1000, TTFTTimeoutMs: 1000, StreamIdleTimeoutMs: 1000, MaxRequestTimeoutMs: 3000},
			writeErrorStage:   "data: {}\n" + strings.Repeat(":"+strings.Repeat("x", maxSSELineBytes/2)+"\n", 2),
			holdAfterError:    true,
			wantHTTPStatus:    http.StatusBadGateway,
			wantState:         lifecycle.StateUpstreamError,
			wantBodySubstr:    "event exceeds 1MiB",
			wantBreakerFailed: true,
		},
		{
			name:              "pre_header_json_error_crlf_returns_502",
			propagateCancel:   true,
			timeouts:          defaultTimeouts,
			writeErrorStage:   "data: {\"error\":{\"message\":\"pre_json_crlf\"}}\r\n\r\n",
			holdAfterError:    true,
			wantHTTPStatus:    http.StatusBadGateway,
			wantState:         lifecycle.StateUpstreamError,
			wantBodySubstr:    "upstream_stream_error",
			wantBreakerFailed: true,
		},
		{
			name:             "delete_before_complete_error_propagate_true_preserves_canceled",
			propagateCancel:  true,
			timeouts:         config.TimeoutsConfig{QueueTimeoutMs: 1000, TTFTTimeoutMs: 1000, StreamIdleTimeoutMs: 1000, MaxRequestTimeoutMs: 3000},
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"late_upstream_err\"}}\n\n",
			clientAction:     "delete_before_error",
			waitForSubstr:    `"tok1"`,
			waitRequireBlank: true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateCanceledStreaming,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "request_cancelled",
			wantForbidSubstr: "late_upstream_err",
			wantDeleteStatus: http.StatusOK,
		},
		{
			name:             "delete_before_complete_error_propagate_false_preserves_canceled",
			propagateCancel:  false,
			timeouts:         config.TimeoutsConfig{QueueTimeoutMs: 1000, TTFTTimeoutMs: 1000, StreamIdleTimeoutMs: 1000, MaxRequestTimeoutMs: 3000},
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"late_upstream_err\"}}\n\n",
			clientAction:     "delete_before_error",
			waitForSubstr:    `"tok1"`,
			waitRequireBlank: true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateCanceledStreaming,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantBodySubstr:   "request_cancelled",
			wantForbidSubstr: "late_upstream_err",
			wantDeleteStatus: http.StatusOK,
		},
		{
			name:             "done_before_late_error_and_stall_preserves_completed",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF + "data: [DONE]\n\n",
			writeErrorStage:  "event: error\ndata: {\"error\":{\"message\":\"after_done_err\"}}\n\n",
			holdAfterError:   true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateCompleted,
			wantErrorBlocks:  0,
			wantDoneBlocks:   1,
			wantForbidSubstr: "after_done_err",
		},
		{
			name:             "field_order_A_data_then_event_error_then_done",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF,
			writeErrorStage:  "data: {\"message\":\"overloaded\"}\nevent: error\n\n",
			appendAfterError: "data: [DONE]\n\n",
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantTotalBlocks:  2,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantExactBody:    contentChunkLF + "data: {\"message\":\"overloaded\"}\nevent: error\n\n",
			wantForbidSubstr: "[DONE]",
		},
		{
			name:             "field_order_B_json_error_then_event_message_then_done",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF,
			writeErrorStage:  "data: {\"error\":{\"message\":\"audit-failure\"}}\nevent: message\n\n",
			appendAfterError: "data: [DONE]\n\n",
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantTotalBlocks:  2,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantExactBody:    contentChunkLF + "data: {\"error\":{\"message\":\"audit-failure\"}}\nevent: message\n\n",
			wantForbidSubstr: "[DONE]",
		},
		{
			name:             "field_order_C_event_response_failed_then_json_error_then_done",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF,
			writeErrorStage:  "event: response.failed\ndata: {\"error\":{\"message\":\"audit-failure\"}}\n\n",
			appendAfterError: "data: [DONE]\n\n",
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantTotalBlocks:  2,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantExactBody:    contentChunkLF + "event: response.failed\ndata: {\"error\":{\"message\":\"audit-failure\"}}\n\n",
			wantForbidSubstr: "[DONE]",
		},
		{
			name:             "field_order_D_id_then_event_error_then_json_error_then_done",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkLF,
			writeErrorStage:  "id: 24\nevent: error\ndata: {\"error\":{\"message\":\"audit-failure\"}}\n\n",
			appendAfterError: "data: [DONE]\n\n",
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantTotalBlocks:  2,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantExactBody:    contentChunkLF + "id: 24\nevent: error\ndata: {\"error\":{\"message\":\"audit-failure\"}}\n\n",
			wantForbidSubstr: "[DONE]",
		},
		{
			name:             "field_order_D_crlf_id_then_event_error_then_json_error_stall",
			propagateCancel:  true,
			timeouts:         defaultTimeouts,
			writePrefix:      contentChunkCRLF,
			writeErrorStage:  "id: 24\r\nevent: error\r\ndata: {\"error\":{\"message\":\"audit-failure\"}}\r\n\r\n",
			holdAfterError:   true,
			wantHTTPStatus:   http.StatusOK,
			wantState:        lifecycle.StateUpstreamError,
			wantTotalBlocks:  2,
			wantErrorBlocks:  1,
			wantDoneBlocks:   0,
			wantCRLFError:    true,
			wantExactBody:    contentChunkCRLF + "id: 24\r\nevent: error\r\ndata: {\"error\":{\"message\":\"audit-failure\"}}\r\n\r\n",
			wantForbidSubstr: "stream_idle_timeout",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var reuseMode atomic.Bool
			var backendActive atomic.Int64
			releaseBeforeErr := make(chan struct{})
			var releaseBeforeOnce sync.Once
			releaseBefore := func() { releaseBeforeOnce.Do(func() { close(releaseBeforeErr) }) }
			defer releaseBefore()

			releaseHold := make(chan struct{})
			var releaseHoldOnce sync.Once
			releaseHoldFn := func() { releaseHoldOnce.Do(func() { close(releaseHold) }) }
			defer releaseHoldFn()

			upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					w.WriteHeader(http.StatusOK)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				backendActive.Add(1)
				defer backendActive.Add(-1)

				flusher := w.(http.Flusher)
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				flusher.Flush()

				if reuseMode.Load() {
					_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"reuse_ok\"}}]}\n\n")
					flusher.Flush()
					_, _ = io.WriteString(w, "data: [DONE]\n\n")
					flusher.Flush()
					return
				}

				if tc.writePrefix != "" {
					_, _ = io.WriteString(w, tc.writePrefix)
					flusher.Flush()
				}
				if tc.clientAction == "delete_before_error" || tc.clientAction == "disconnect_before_error" {
					select {
					case <-releaseBeforeErr:
					case <-r.Context().Done():
						return
					}
				}
				if tc.writeErrorStage != "" {
					_, _ = io.WriteString(w, tc.writeErrorStage)
					flusher.Flush()
				}
				if tc.appendAfterError != "" {
					_, _ = io.WriteString(w, tc.appendAfterError)
					flusher.Flush()
				}
				if tc.holdAfterError {
					select {
					case <-releaseHold:
					case <-r.Context().Done():
					}
				}
			}))
			defer upSrv.Close()

			var finMu sync.Mutex
			finCounts := map[string]int{}
			finStates := map[string]lifecycle.State{}

			gw := NewHTTPDriver(upSrv.URL, "/health", tc.propagateCancel,
				WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
				WithUnhealthyThreshold(1),
				WithHalfOpenAfter(5*time.Second),
				WithTimeouts(tc.timeouts),
				WithOnFinalize(func(rc *lifecycle.RequestContext) {
					finMu.Lock()
					finCounts[rc.ID]++
					finStates[rc.ID] = rc.TerminalState()
					finMu.Unlock()
				}),
			)
			tracker := newBodyTrackingRoundTripper(gw.client.Transport)
			gw.client.Transport = tracker
			defer gw.CloseIdleConnections()
			mustProbeHealthy(t, gw)

			var handlerWG sync.WaitGroup
			gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
			defer gwSrv.Close()

			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
			defer client.CloseIdleConnections()

			reqID := "req_sse_" + tc.name
			if len(reqID) > 64 {
				reqID = reqID[:64]
			}
			req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", reqID)

			startTime := time.Now()
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("POST failed: %v", err)
			}

			var fullBody string
			if tc.clientAction == "" {
				b, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if rerr != nil {
					t.Fatalf("read response body failed: %v", rerr)
				}
				fullBody = string(b)
			} else {
				br := bufio.NewReader(resp.Body)
				prefixRead := readSSEUntil(t, br, tc.waitForSubstr, tc.waitRequireBlank, 2*time.Second)

				switch tc.clientAction {
				case "delete_after_error":
					// Only strictly assert late DELETE == 404 after confirming unregistration.
					waitForCondition(t, 500*time.Millisecond, tc.name+" request unregistered before late DELETE", func() bool {
						return gw.Registry().ActiveCount() == 0
					})
					delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+reqID, nil)
					delResp, derr := client.Do(delReq)
					if derr != nil {
						_ = resp.Body.Close()
						t.Fatalf("DELETE failed: %v", derr)
					}
					delBody, _ := io.ReadAll(delResp.Body)
					_ = delResp.Body.Close()
					if delResp.StatusCode != tc.wantDeleteStatus {
						_ = resp.Body.Close()
						t.Fatalf("late DELETE status=%d, want %d (body=%s)", delResp.StatusCode, tc.wantDeleteStatus, string(delBody))
					}
					rest, rerr := io.ReadAll(br)
					_ = resp.Body.Close()
					if rerr != nil {
						t.Fatalf("read remaining SSE after DELETE failed: %v", rerr)
					}
					fullBody = prefixRead + string(rest)

				case "disconnect_after_error":
					_ = resp.Body.Close()
					fullBody = prefixRead

				case "delete_before_error":
					delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+reqID, nil)
					delResp, derr := client.Do(delReq)
					if derr != nil {
						_ = resp.Body.Close()
						t.Fatalf("DELETE failed: %v", derr)
					}
					delBody, _ := io.ReadAll(delResp.Body)
					_ = delResp.Body.Close()
					if delResp.StatusCode != tc.wantDeleteStatus {
						_ = resp.Body.Close()
						t.Fatalf("pre-error DELETE status=%d, want %d (body=%s)", delResp.StatusCode, tc.wantDeleteStatus, string(delBody))
					}
					// Wait for cancel frame to reach client, then let upstream emit its late error.
					cancelPart := readSSEUntil(t, br, "request_cancelled", true, 2*time.Second)
					releaseBefore()
					rest, rerr := io.ReadAll(br)
					_ = resp.Body.Close()
					if rerr != nil {
						t.Fatalf("read remaining SSE after pre-error DELETE failed: %v", rerr)
					}
					fullBody = prefixRead + cancelPart + string(rest)
				}
			}

			// Wait for gateway handler & all defers to complete WITHOUT releasing holdAfterError first
			// (for complete-error stall cases, the gateway MUST exit immediately without waiting for releaseHold!).
			waitWG(t, &handlerWG, 2*time.Second, tc.name+" gateway handler")
			elapsed := time.Since(startTime)
			if tc.wantMaxElapsed > 0 && elapsed > tc.wantMaxElapsed {
				t.Fatalf("expected immediate short-circuit exit <= %v, took %v", tc.wantMaxElapsed, elapsed)
			}
			releaseHoldFn()
			waitForCondition(t, 2*time.Second, tc.name+" backend & gateway drain", func() bool {
				st := gw.Scheduler().Stats()
				mt := scrapeMetrics(t, gwSrv.URL)
				return st.InFlight == 0 && st.Queued == 0 &&
					gw.Registry().ActiveCount() == 0 &&
					backendActive.Load() == 0 &&
					metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) == 0 &&
					metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) == 0
			})

			// Direct Body close assertion BEFORE any CloseIdleConnections cleanup.
			tracker.assertChatDrained(t, tc.name+" post-request", 1)

			if resp.StatusCode != tc.wantHTTPStatus {
				t.Fatalf("HTTP status=%d, want %d (body=%q)", resp.StatusCode, tc.wantHTTPStatus, fullBody)
			}
			if tc.wantExactBody != "" && fullBody != tc.wantExactBody {
				t.Fatalf("exact body mismatch:\n got: %q\nwant: %q", fullBody, tc.wantExactBody)
			}
			if tc.wantBodySubstr != "" && !strings.Contains(fullBody, tc.wantBodySubstr) {
				t.Fatalf("expected body to contain %q, got %q", tc.wantBodySubstr, fullBody)
			}
			if tc.wantForbidSubstr != "" && strings.Contains(fullBody, tc.wantForbidSubstr) {
				t.Fatalf("body must NOT contain %q, got %q", tc.wantForbidSubstr, fullBody)
			}
			if tc.wantCRLFError && !strings.Contains(fullBody, "event: error\r\ndata: ") {
				t.Fatalf("expected CRLF framing preserved in error block, got %q", fullBody)
			}

			if tc.wantHTTPStatus == http.StatusOK {
				sum := inspectSSEBlocks(fullBody)
				if sum.unterminatedTail != "" {
					t.Fatalf("incomplete/unterminated trailing SSE fragment %q in body %q", sum.unterminatedTail, fullBody)
				}
				if sum.malformedErrBlock {
					t.Fatalf("malformed event: error block without data payload in body %q", fullBody)
				}
				if tc.wantTotalBlocks > 0 && len(sum.blocks) != tc.wantTotalBlocks {
					t.Fatalf("total SSE blocks=%d, want %d (blocks=%q, body=%q)",
						len(sum.blocks), tc.wantTotalBlocks, sum.blocks, fullBody)
				}
				if sum.totalErrorBlocks != tc.wantErrorBlocks {
					t.Fatalf("total SSE error blocks=%d (event=%d json=%d), want %d; body=%q",
						sum.totalErrorBlocks, sum.eventErrorBlocks, sum.jsonErrorBlocks, tc.wantErrorBlocks, fullBody)
				}
				if sum.doneBlocks != tc.wantDoneBlocks {
					t.Fatalf("SSE [DONE] blocks=%d, want %d; body=%q", sum.doneBlocks, tc.wantDoneBlocks, fullBody)
				}
			}

			// Per-ID finalization uniqueness and exact terminal state.
			finMu.Lock()
			gotCount := finCounts[reqID]
			gotState := finStates[reqID]
			finMu.Unlock()
			if gotCount != 1 {
				t.Fatalf("per-ID finalize count for %q = %d, want strictly 1", reqID, gotCount)
			}
			if gotState != tc.wantState {
				t.Fatalf("per-ID terminal state for %q = %s, want %s (body=%q)", reqID, gotState, tc.wantState, fullBody)
			}

			if tc.wantBreakerFailed && gw.HealthState() != "open" {
				t.Fatalf("expected circuit breaker to record upstream failure (open), got %s", gw.HealthState())
			}

			// Restore healthy gate (if threshold=1 tripped on failure) and verify slot reuse!
			mustProbeHealthy(t, gw)
			reuseMode.Store(true)
			reuseID := "req_reuse_" + tc.name
			if len(reuseID) > 64 {
				reuseID = reuseID[:64]
			}
			r2, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"reuse"}]}`))
			if err != nil {
				t.Fatal(err)
			}
			r2.Header.Set("Content-Type", "application/json")
			r2.Header.Set("X-Request-ID", reuseID)
			resp2, err := client.Do(r2)
			if err != nil {
				t.Fatalf("slot reuse POST failed: %v", err)
			}
			b2, rerr := io.ReadAll(resp2.Body)
			_ = resp2.Body.Close()
			if rerr != nil || resp2.StatusCode != http.StatusOK || !strings.Contains(string(b2), "data: [DONE]") {
				t.Fatalf("slot reuse expected 200 + [DONE], got status=%d err=%v body=%q", resp2.StatusCode, rerr, string(b2))
			}
			waitWG(t, &handlerWG, 2*time.Second, tc.name+" reuse handler")
			tracker.assertChatDrained(t, tc.name+" post-reuse", 2)

			finMu.Lock()
			reuseCnt := finCounts[reuseID]
			reuseSt := finStates[reuseID]
			finMu.Unlock()
			if reuseCnt != 1 || reuseSt != lifecycle.StateCompleted {
				t.Fatalf("reuse per-ID expected count=1 completed, got count=%d state=%s", reuseCnt, reuseSt)
			}
		})
	}
}

// contextBoundNonUnblockingBody models a custom http.RoundTripper Body whose Close() does NOT
// unblock an in-progress Read(); only canceling the upstream request context (or closing releaseEOF)
// unblocks Read(). Used strictly for propagate_cancel=false compatibility hardening tests.
type contextBoundNonUnblockingBody struct {
	ctx        context.Context
	chunks     [][]byte
	idx        int
	releaseEOF <-chan struct{}
	onBlocked  func()
	blockOnce  sync.Once
	closed     atomic.Bool
}

func (b *contextBoundNonUnblockingBody) Read(p []byte) (int, error) {
	if b.idx < len(b.chunks) {
		n := copy(p, b.chunks[b.idx])
		if n < len(b.chunks[b.idx]) {
			b.chunks[b.idx] = b.chunks[b.idx][n:]
		} else {
			b.idx++
		}
		return n, nil
	}
	b.blockOnce.Do(func() {
		if b.onBlocked != nil {
			b.onBlocked()
		}
	})
	if b.releaseEOF != nil {
		select {
		case <-b.releaseEOF:
			return 0, io.EOF
		case <-b.ctx.Done():
			return 0, b.ctx.Err()
		}
	}
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *contextBoundNonUnblockingBody) Close() error {
	b.closed.Store(true)
	// Intentionally does NOT unblock Read().
	return nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// failingAfterNFlusherWriter fails Write after a target write count, letting us deterministically
// exercise writeClientLine's post-[DONE] write-error early exit (http_driver.go L1544).
type failingAfterNFlusherWriter struct {
	header      http.Header
	status      int
	failOnWrite int
	writes      int
	buf         bytes.Buffer
}

func (w *failingAfterNFlusherWriter) Header() http.Header {
	if w.header == nil {
		w.header = make(http.Header)
	}
	return w.header
}

func (w *failingAfterNFlusherWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
}

func (w *failingAfterNFlusherWriter) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == w.failOnWrite {
		return 0, errors.New("simulated client write error")
	}
	return w.buf.Write(p)
}

func (w *failingAfterNFlusherWriter) Flush() {}

// TestPropagateCancelFalseNonUnblockingBodyHardening verifies standalone compatibility hardening
// for propagate_cancel=false when a custom RoundTripper's resp.Body.Close() does not unblock Read().
// Covers L1618 (pre-header clientGone+error), L1622 (pre-header 502 error), L1544 (post-[DONE] write err),
// L1815 (post-[DONE] client disconnect), and the new post-header complete-error early exit, while proving
// normal mid-stream client cancellation still drains without canceling the upstream context.
func TestPropagateCancelFalseNonUnblockingBodyHardening(t *testing.T) {
	longMaxDur := config.TimeoutsConfig{
		QueueTimeoutMs:      1000,
		TTFTTimeoutMs:       1500,
		StreamIdleTimeoutMs: 1500,
		MaxRequestTimeoutMs: 3000,
	}

	t.Run("pre_header_error_502_unblocks_L1622", func(t *testing.T) {
		upCtxCh := make(chan context.Context, 1)
		customRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/health" {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
			}
			select {
			case upCtxCh <- req.Context():
			default:
			}
			body := &contextBoundNonUnblockingBody{
				ctx: req.Context(),
				chunks: [][]byte{
					[]byte("event: error\n"),
					[]byte("data: {\"error\":{\"message\":\"pre_boom\"}}\n"),
				},
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       body,
			}, nil
		})

		var finMu sync.Mutex
		var gotState lifecycle.State
		var gotCount int
		gw := NewHTTPDriver("http://mock.local", "/health", false,
			WithTimeouts(longMaxDur),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				gotCount++
				gotState = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		tracker := newBodyTrackingRoundTripper(customRT)
		gw.client.Transport = tracker
		mustProbeHealthy(t, gw)

		var handlerWG sync.WaitGroup
		gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
		defer gwSrv.Close()

		start := time.Now()
		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		elapsed := time.Since(start)

		waitWG(t, &handlerWG, 500*time.Millisecond, "L1622 handler exit")
		if elapsed > 800*time.Millisecond {
			t.Fatalf("L1622 hung on non-unblocking Body (elapsed=%v, want <800ms)", elapsed)
		}
		if resp.StatusCode != http.StatusBadGateway {
			t.Fatalf("expected 502, got %d", resp.StatusCode)
		}
		select {
		case upCtx := <-upCtxCh:
			if !errors.Is(upCtx.Err(), context.Canceled) {
				t.Fatalf("expected real upstream req.Context().Err() == context.Canceled, got %v", upCtx.Err())
			}
		default:
			t.Fatal("upstream context was never captured")
		}
		tracker.assertChatDrained(t, "L1622", 1)
		finMu.Lock()
		cnt, st := gotCount, gotState
		finMu.Unlock()
		if cnt != 1 || st != lifecycle.StateUpstreamError {
			t.Fatalf("expected count=1 upstream_error, got count=%d state=%s", cnt, st)
		}
	})

	t.Run("pre_header_client_gone_then_error_unblocks_L1618", func(t *testing.T) {
		releaseErrChunk := make(chan struct{})
		var releaseErrOnce sync.Once
		closeReleaseErr := func() { releaseErrOnce.Do(func() { close(releaseErrChunk) }) }

		testDone := make(chan struct{})
		var testDoneOnce sync.Once
		closeTestDone := func() { testDoneOnce.Do(func() { close(testDone) }) }

		sseReadStarted := make(chan struct{})
		var readStartOnce sync.Once
		markReadStarted := func() { readStartOnce.Do(func() { close(sseReadStarted) }) }

		var writerWG sync.WaitGroup
		customRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/health" {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
			}
			// Return 200 SSE immediately, then deliver error payload after client cancels pre-header,
			// then block Read() until req.Context().Done() (or testDone on failure teardown).
			pr, pw := io.Pipe()
			writerWG.Add(1)
			go func() {
				defer writerWG.Done()
				defer pw.Close()
				select {
				case <-releaseErrChunk:
				case <-req.Context().Done():
					_ = pw.CloseWithError(req.Context().Err())
					return
				case <-testDone:
					_ = pw.CloseWithError(context.Canceled)
					return
				}
				if _, err := pw.Write([]byte("event: error\n")); err != nil {
					return
				}
				if _, err := pw.Write([]byte("data: {\"error\":{\"message\":\"pre_after_cancel\"}}\n")); err != nil {
					return
				}
				// Keep pipe open until req.Context().Done() (Close on outer wrapper will NOT close pw).
				select {
				case <-req.Context().Done():
					_ = pw.CloseWithError(req.Context().Err())
				case <-testDone:
					_ = pw.CloseWithError(context.Canceled)
				}
			}()
			body := &firstReadSignalingReader{
				Reader:  pr,
				onFirst: markReadStarted,
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       nonUnblockingReaderCloser{Reader: body},
			}, nil
		})

		var finMu sync.Mutex
		var gotState lifecycle.State
		var gotCount int
		gw := NewHTTPDriver("http://mock.local", "/health", false,
			WithTimeouts(longMaxDur),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				gotCount++
				gotState = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		tracker := newBodyTrackingRoundTripper(customRT)
		gw.client.Transport = tracker
		mustProbeHealthy(t, gw)

		var handlerWG sync.WaitGroup
		postWroteStatus := make(chan int, 1)
		baseHandler := wrapChatHandler(gw.Handler(), &handlerWG)
		gwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/v1/chat/completions" {
				w = &statusSignalWriter{ResponseWriter: w, statusCh: postWroteStatus}
			}
			baseHandler.ServeHTTP(w, r)
		}))
		defer gwSrv.Close()

		postCtx, cancelPost := context.WithCancel(context.Background())
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		// LIFO: unlock pipe writer, cancel POST, and close idle connections BEFORE gwSrv.Close()
		// so any early assertion failure (e.g. unexpected DELETE status) never hangs teardown.
		defer func() {
			cancelPost()
			closeTestDone()
			closeReleaseErr()
			writerWG.Wait()
			client.CloseIdleConnections()
			gw.CloseIdleConnections()
		}()

		const reqID = "req_l1618_pre_cancel"
		postDone := make(chan int, 1)
		go func() {
			req, _ := http.NewRequestWithContext(postCtx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", reqID)
			r, err := client.Do(req)
			if err != nil {
				postDone <- 0
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			_ = r.Body.Close()
			postDone <- r.StatusCode
		}()

		// Deterministically wait until the SSE reader goroutine enters resp.Body.Read().
		select {
		case <-sseReadStarted:
		case <-time.After(500 * time.Millisecond):
			t.Fatal("SSE reader goroutine never entered Read()")
		}

		delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+reqID, nil)
		delResp, err := client.Do(delReq)
		if err != nil {
			t.Fatal(err)
		}
		_ = delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK {
			t.Fatalf("expected DELETE 200, got %d", delResp.StatusCode)
		}

		// Deterministically observe POST writing HTTP 499 before releasing the upstream error chunk.
		select {
		case wroteCode := <-postWroteStatus:
			if wroteCode != statusClientClosedRequest {
				t.Fatalf("expected POST to write 499 on explicit DELETE, got %d", wroteCode)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("timed out waiting for POST to write 499")
		}

		// Now let upstream emit pre-header error payload while clientGone==true (hits L1618!).
		start := time.Now()
		closeReleaseErr()

		select {
		case code := <-postDone:
			if code != statusClientClosedRequest {
				t.Fatalf("expected 499, got %d", code)
			}
		case <-time.After(800 * time.Millisecond):
			t.Fatal("L1618 hung waiting for non-unblocking Body after pre-header clientGone+error")
		}
		waitWG(t, &handlerWG, 500*time.Millisecond, "L1618 handler exit")
		if time.Since(start) > 800*time.Millisecond {
			t.Fatalf("L1618 took too long (%v)", time.Since(start))
		}
		tracker.assertChatDrained(t, "L1618", 1)
		finMu.Lock()
		cnt, st := gotCount, gotState
		finMu.Unlock()
		if cnt != 1 || st != lifecycle.StateCanceledStreaming {
			t.Fatalf("L1618 expected count=1 canceled_streaming, got count=%d state=%s", cnt, st)
		}
	})

	t.Run("post_header_complete_error_unblocks_new_early_exit", func(t *testing.T) {
		customRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/health" {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
			}
			body := &contextBoundNonUnblockingBody{
				ctx: req.Context(),
				chunks: [][]byte{
					[]byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n"),
					[]byte("event: error\ndata: {\"error\":{\"message\":\"post_err\"}}\n\n"),
				},
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       body,
			}, nil
		})

		var finMu sync.Mutex
		var gotState lifecycle.State
		var gotCount int
		gw := NewHTTPDriver("http://mock.local", "/health", false,
			WithTimeouts(longMaxDur),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				gotCount++
				gotState = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		tracker := newBodyTrackingRoundTripper(customRT)
		gw.client.Transport = tracker
		mustProbeHealthy(t, gw)

		var handlerWG sync.WaitGroup
		gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
		defer gwSrv.Close()

		start := time.Now()
		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		waitWG(t, &handlerWG, 500*time.Millisecond, "post-header complete error handler exit")
		if time.Since(start) > 800*time.Millisecond {
			t.Fatalf("post-header complete error hung on non-unblocking Body (%v)", time.Since(start))
		}
		sum := inspectSSEBlocks(string(b))
		if sum.totalErrorBlocks != 1 || sum.unterminatedTail != "" {
			t.Fatalf("expected 1 complete error block, got %+v body=%q", sum, string(b))
		}
		tracker.assertChatDrained(t, "post-header complete error", 1)
		finMu.Lock()
		cnt, st := gotCount, gotState
		finMu.Unlock()
		if cnt != 1 || st != lifecycle.StateUpstreamError {
			t.Fatalf("expected count=1 upstream_error, got count=%d state=%s", cnt, st)
		}
	})

	t.Run("client_disconnect_after_done_unblocks_L1815", func(t *testing.T) {
		customRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/health" {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
			}
			body := &contextBoundNonUnblockingBody{
				ctx: req.Context(),
				chunks: [][]byte{
					[]byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n"),
					[]byte("data: [DONE]\n\n"),
				},
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       body,
			}, nil
		})

		var finMu sync.Mutex
		var gotState lifecycle.State
		var gotCount int
		gw := NewHTTPDriver("http://mock.local", "/health", false,
			WithTimeouts(longMaxDur),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				gotCount++
				gotState = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		tracker := newBodyTrackingRoundTripper(customRT)
		gw.client.Transport = tracker
		mustProbeHealthy(t, gw)

		var handlerWG sync.WaitGroup
		gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
		defer gwSrv.Close()

		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		defer client.CloseIdleConnections()
		resp, err := client.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		br := bufio.NewReader(resp.Body)
		_ = readSSEUntil(t, br, "data: [DONE]", true, 1*time.Second)

		start := time.Now()
		_ = resp.Body.Close() // client disconnects after [DONE] -> hits L1815!
		waitWG(t, &handlerWG, 500*time.Millisecond, "L1815 handler exit")
		if time.Since(start) > 800*time.Millisecond {
			t.Fatalf("L1815 hung on non-unblocking Body (%v)", time.Since(start))
		}
		tracker.assertChatDrained(t, "L1815", 1)
		finMu.Lock()
		cnt, st := gotCount, gotState
		finMu.Unlock()
		if cnt != 1 || st != lifecycle.StateCompleted {
			t.Fatalf("L1815 expected count=1 completed, got count=%d state=%s", cnt, st)
		}
	})

	t.Run("write_error_after_done_unblocks_L1544", func(t *testing.T) {
		customRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/health" {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
			}
			body := &contextBoundNonUnblockingBody{
				ctx: req.Context(),
				chunks: [][]byte{
					[]byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n"),
					[]byte("data: [DONE]\n"),
					[]byte("\n"), // trailing blank line write fails -> hits L1544!
				},
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       body,
			}, nil
		})

		var finMu sync.Mutex
		var gotState lifecycle.State
		var gotCount int
		gw := NewHTTPDriver("http://mock.local", "/health", false,
			WithTimeouts(longMaxDur),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				gotCount++
				gotState = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		tracker := newBodyTrackingRoundTripper(customRT)
		gw.client.Transport = tracker
		mustProbeHealthy(t, gw)

		// Writes: 1=chunk1 line, 2=chunk1 blank line, 3="data: [DONE]\n", 4="\n" (fails -> L1544!).
		fw := &failingAfterNFlusherWriter{failOnWrite: 4}
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")

		done := make(chan struct{})
		start := time.Now()
		go func() {
			defer close(done)
			gw.Handler().ServeHTTP(fw, req)
		}()

		select {
		case <-done:
		case <-time.After(800 * time.Millisecond):
			t.Fatal("L1544 hung on non-unblocking Body after post-[DONE] write error")
		}
		if time.Since(start) > 800*time.Millisecond {
			t.Fatalf("L1544 took too long (%v)", time.Since(start))
		}
		tracker.assertChatDrained(t, "L1544", 1)
		finMu.Lock()
		cnt, st := gotCount, gotState
		finMu.Unlock()
		if cnt != 1 || st != lifecycle.StateCompleted {
			t.Fatalf("L1544 expected count=1 completed, got count=%d state=%s", cnt, st)
		}
	})

	t.Run("normal_mid_stream_cancel_still_drains_without_canceling_upstream", func(t *testing.T) {
		releaseRemaining := make(chan struct{})
		var upstreamSawCancel atomic.Bool
		var drainedChunks atomic.Int32
		customRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/health" {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
			}
			pr, pw := io.Pipe()
			go func() {
				defer pw.Close()
				_, _ = pw.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n"))
				select {
				case <-releaseRemaining:
				case <-req.Context().Done():
					upstreamSawCancel.Store(true)
					return
				}
				for i := 0; i < 3; i++ {
					if req.Context().Err() != nil {
						upstreamSawCancel.Store(true)
						return
					}
					_, _ = pw.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"drain\"}}]}\n\n"))
					drainedChunks.Add(1)
				}
				_, _ = pw.Write([]byte("data: [DONE]\n\n"))
			}()
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       pr,
			}, nil
		})

		fixedNow := time.Unix(1700000000, 0)
		limiter, err := ratelimit.New(10, 500, 100, ratelimit.WithClock(func() time.Time { return fixedNow }))
		if err != nil {
			t.Fatal(err)
		}
		var finMu sync.Mutex
		var gotState lifecycle.State
		var gotCount int
		gw := NewHTTPDriver("http://mock.local", "/health", false,
			WithRateLimiter(limiter),
			WithTimeouts(longMaxDur),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				gotCount++
				gotState = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		tracker := newBodyTrackingRoundTripper(customRT)
		gw.client.Transport = tracker
		mustProbeHealthy(t, gw)

		var handlerWG sync.WaitGroup
		gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
		defer gwSrv.Close()

		const reqID = "req_normal_drain_false"
		resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		br := bufio.NewReader(resp.Body)
		_ = readSSEUntil(t, br, `"tok1"`, true, 1*time.Second)

		// Disconnect client mid-stream; with propagate_cancel=false, upstream MUST NOT be canceled!
		_ = resp.Body.Close()
		time.Sleep(25 * time.Millisecond)
		if upstreamSawCancel.Load() {
			t.Fatal("normal mid-stream drain broke: upstream context was canceled despite propagate_cancel=false")
		}
		close(releaseRemaining)

		waitWG(t, &handlerWG, 2*time.Second, "normal drain handler")
		if upstreamSawCancel.Load() {
			t.Fatal("upstream context was unexpectedly canceled during normal drain")
		}
		if drainedChunks.Load() != 3 {
			t.Fatalf("expected all 3 remaining chunks drained, got %d", drainedChunks.Load())
		}
		tracker.assertChatDrained(t, "normal drain", 1)
		finMu.Lock()
		cnt, st := gotCount, gotState
		finMu.Unlock()
		if cnt != 1 || st != lifecycle.StateCanceledStreaming {
			t.Fatalf("expected count=1 canceled_streaming, got count=%d state=%s", cnt, st)
		}
		// 1 estPrompt ("hi") + 1 forwarded + 3 drained = 5 TPM consumed -> 495 remaining.
		snap := limiter.Snapshot()
		if math.Abs(snap.TPMTokens-495) > 1e-6 {
			t.Fatalf("expected TPM=495 after full normal drain, got %+v", snap)
		}
		_ = reqID
	})
}

type nonUnblockingReaderCloser struct {
	io.Reader
	onClose func()
}

func (n nonUnblockingReaderCloser) Close() error {
	if n.onClose != nil {
		n.onClose()
	}
	return nil
}

type firstReadSignalingReader struct {
	io.Reader
	once    sync.Once
	onFirst func()
}

func (r *firstReadSignalingReader) Read(p []byte) (int, error) {
	r.once.Do(func() {
		if r.onFirst != nil {
			r.onFirst()
		}
	})
	return r.Reader.Read(p)
}

type statusSignalWriter struct {
	http.ResponseWriter
	statusCh chan int
	once     sync.Once
}

func (w *statusSignalWriter) WriteHeader(code int) {
	w.ResponseWriter.WriteHeader(code)
	w.once.Do(func() {
		select {
		case w.statusCh <- code:
		default:
		}
	})
}

func (w *statusSignalWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

type firstFlushHoldWriter struct {
	http.ResponseWriter
	ctx     context.Context
	release <-chan struct{}
	once    sync.Once
}

func (w *firstFlushHoldWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
	w.once.Do(func() {
		select {
		case <-w.release:
		case <-w.ctx.Done():
		}
	})
}

// TestResourceReclamationDirectProofAndGoroutineRecovery directly proves:
//  1. Bounded concurrency & queue limits (C=2, Q=2 -> 429 queue_full with Retry-After)
//  2. Per-ID terminal state uniqueness and exact state classification
//  3. Per-instance upstream resp.Body open & close balance (opened == dispatched, open == 0)
//     verified BEFORE any CloseIdleConnections/server cleanup
//  4. Simultaneous zero across all 6 occupancy indicators + fixed-clock limiter balance
//  5. Concurrent post-drain slot reuse (C=2) with deterministic barrier observing
//     InFlight==2, Queued==0, mock.ActiveSlots==2 simultaneously before release
//  6. Goroutine recovery back to baseline (+3 tolerance) after server teardown
func TestResourceReclamationDirectProofAndGoroutineRecovery(t *testing.T) {
	baseG := runtime.NumGoroutine()

	mock := mockbackend.New(mockbackend.Options{
		MaxSlots:      2,
		TTFT:          5 * time.Millisecond,
		TokenInterval: 10 * time.Millisecond,
		TotalTokens:   5,
		RespectCancel: true,
	})
	var reuseGateArmed atomic.Bool
	releaseReuse := make(chan struct{})
	var releaseReuseOnce sync.Once
	unlockReuse := func() { releaseReuseOnce.Do(func() { close(releaseReuse) }) }

	mockBase := mock.Handler()
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reuseGateArmed.Load() && r.Method == http.MethodPost && r.URL.Path == "/v1/chat/completions" {
			w = &firstFlushHoldWriter{
				ResponseWriter: w,
				ctx:            r.Context(),
				release:        releaseReuse,
			}
		}
		mockBase.ServeHTTP(w, r)
	}))

	fixedNow := time.Unix(1700000000, 0)
	limiter, err := ratelimit.New(100, 10000, 200, ratelimit.WithClock(func() time.Time { return fixedNow }))
	if err != nil {
		unlockReuse()
		mockSrv.Close()
		t.Fatal(err)
	}

	type finRec struct {
		count      int
		state      lifecycle.State
		dispatched bool
		chunks     int64
	}
	var finMu sync.Mutex
	records := map[string]*finRec{}

	gw := NewHTTPDriver(mockSrv.URL, "/health", true,
		WithPolicy("virtual_deadline"),
		WithScheduler(scheduler.New(2, 2, scheduler.NewVirtualDeadlineQueue())),
		WithRateLimiter(limiter),
		WithForwardMockHeaders(true),
		WithTimeouts(config.TimeoutsConfig{
			QueueTimeoutMs:      3000,
			TTFTTimeoutMs:       3000,
			StreamIdleTimeoutMs: 3000,
			MaxRequestTimeoutMs: 8000,
		}),
		WithOnFinalize(func(rc *lifecycle.RequestContext) {
			finMu.Lock()
			defer finMu.Unlock()
			rec, ok := records[rc.ID]
			if !ok {
				rec = &finRec{}
				records[rc.ID] = rec
			}
			rec.count++
			rec.state = rc.TerminalState()
			rec.dispatched = !rc.DispatchedAt().IsZero()
			rec.chunks = rc.Chunks()
		}),
	)
	tracker := newBodyTrackingRoundTripper(gw.client.Transport)
	gw.client.Transport = tracker
	mustProbeHealthy(t, gw)

	var handlerWG sync.WaitGroup
	gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
	client := &http.Client{Transport: &http.Transport{MaxIdleConns: 16, MaxIdleConnsPerHost: 16}}

	var teardownOnce sync.Once
	teardownServers := func() {
		teardownOnce.Do(func() {
			unlockReuse()
			client.CloseIdleConnections()
			gw.CloseIdleConnections()
			gwSrv.Close()
			mockSrv.Close()
		})
	}
	// Ensure any early failure unlocks the reuse gate and tears down servers cleanly.
	defer teardownServers()

	assertSixAndBodiesZero := func(stage string, wantChatOpened int64) {
		t.Helper()
		waitWG(t, &handlerWG, 4*time.Second, stage+" handlers")
		waitForCondition(t, 3*time.Second, stage+" 6-indicator drain", func() bool {
			st := gw.Scheduler().Stats()
			mt := scrapeMetrics(t, gwSrv.URL)
			return st.InFlight == 0 && st.Queued == 0 &&
				gw.Registry().ActiveCount() == 0 &&
				mock.Stats().ActiveSlots == 0 &&
				metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) == 0 &&
				metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) == 0
		})
		// Simultaneous point-in-time assertion across all 6 indicators + direct body tracker
		// BEFORE any CloseIdleConnections or server close.
		st := gw.Scheduler().Stats()
		activeReg := gw.Registry().ActiveCount()
		mockSlots := mock.Stats().ActiveSlots
		mt := scrapeMetrics(t, gwSrv.URL)
		promRun := metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`)
		promQ := metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`)
		if st.InFlight != 0 || st.Queued != 0 || activeReg != 0 || mockSlots != 0 || promRun != 0 || promQ != 0 {
			t.Fatalf("%s non-zero occupancy: sched=%+v reg=%d mock=%d prom=(%v,%v)",
				stage, st, activeReg, mockSlots, promRun, promQ)
		}
		if tracker.chatOpened.Load() != wantChatOpened {
			t.Fatalf("%s chat bodies opened=%d, want exact %d", stage, tracker.chatOpened.Load(), wantChatOpened)
		}
		tracker.assertChatDrained(t, stage, wantChatOpened)
	}

	reqBody := `{"model":"mock","stream":true,"messages":[{"role":"user","content":"reclaim proof"}]}`
	estPrompt := scheduler.EstimatePromptTokens([]byte(reqBody))

	// 1. Saturate C=2 with 2 slow streams (recl_run_1 will be DELETEd mid-stream; recl_run_2 completes).
	type postRes struct {
		id     string
		status int
		body   string
		err    error
	}
	runResCh := make(chan postRes, 2)
	startStream := func(id string, tokens, intervalMs int) (*http.Response, *bufio.Reader) {
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(reqBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", id)
		req.Header.Set("X-Mock-TTFT-Ms", "5")
		req.Header.Set("X-Mock-Token-Interval-Ms", strconv.Itoa(intervalMs))
		req.Header.Set("X-Mock-Tokens", strconv.Itoa(tokens))
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s POST failed: %v", id, err)
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			t.Fatalf("%s expected 200, got %d", id, resp.StatusCode)
		}
		br := bufio.NewReader(resp.Body)
		_ = readSSEUntil(t, br, `"t0 "`, true, 2*time.Second)
		return resp, br
	}

	respRun1, brRun1 := startStream("recl_run_1", 100, 30)
	respRun2, brRun2 := startStream("recl_run_2", 12, 20)

	// 2. Fill Q=2 queue slots: recl_q_1 (will be DELETEd while queued) and recl_q_2 (will run & complete).
	qResCh := make(chan postRes, 2)
	for _, qid := range []string{"recl_q_1", "recl_q_2"} {
		qid := qid
		go func() {
			req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(reqBody))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", qid)
			req.Header.Set("X-Mock-TTFT-Ms", "5")
			req.Header.Set("X-Mock-Token-Interval-Ms", "5")
			req.Header.Set("X-Mock-Tokens", "4")
			resp, err := client.Do(req)
			if err != nil {
				qResCh <- postRes{id: qid, err: err}
				return
			}
			b, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			qResCh <- postRes{id: qid, status: resp.StatusCode, body: string(b), err: rerr}
		}()
	}

	waitForCondition(t, 2*time.Second, "C=2 and Q=2 saturated", func() bool {
		st := gw.Scheduler().Stats()
		return st.InFlight == 2 && st.Queued == 2 && mock.Stats().ActiveSlots == 2
	})

	// 3. Overflow request MUST fail-fast with 429 queue_full + Retry-After: 1 (opens 0 upstream bodies!).
	ovReq, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(reqBody))
	ovReq.Header.Set("Content-Type", "application/json")
	ovReq.Header.Set("X-Request-ID", "recl_ov_429")
	ovResp, err := client.Do(ovReq)
	if err != nil {
		t.Fatal(err)
	}
	ovBody, _ := io.ReadAll(ovResp.Body)
	_ = ovResp.Body.Close()
	if ovResp.StatusCode != http.StatusTooManyRequests || parseErrorCode(t, ovBody) != "queue_full" || ovResp.Header.Get("Retry-After") != "1" {
		t.Fatalf("overflow expected 429 queue_full + Retry-After=1, got status=%d ra=%q body=%s",
			ovResp.StatusCode, ovResp.Header.Get("Retry-After"), string(ovBody))
	}

	// 4. Explicit DELETE on queued recl_q_1: DELETE returns 200, original POST returns 499, 0 upstream bodies!
	delQReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/recl_q_1", nil)
	delQResp, err := client.Do(delQReq)
	if err != nil {
		t.Fatal(err)
	}
	var delQJSON map[string]any
	_ = json.NewDecoder(delQResp.Body).Decode(&delQJSON)
	_ = delQResp.Body.Close()
	if delQResp.StatusCode != http.StatusOK || delQJSON["previous_state"] != "queued" {
		t.Fatalf("queued DELETE expected 200 previous_state=queued, got %d %+v", delQResp.StatusCode, delQJSON)
	}

	// 5. Explicit DELETE on live streaming recl_run_1 -> releases slot so recl_q_2 runs and completes.
	delRReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/recl_run_1", nil)
	delRResp, err := client.Do(delRReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delRResp.Body.Close()
	if delRResp.StatusCode != http.StatusOK {
		t.Fatalf("streaming DELETE expected 200, got %d", delRResp.StatusCode)
	}

	go func() {
		b, rerr := io.ReadAll(brRun1)
		_ = respRun1.Body.Close()
		runResCh <- postRes{id: "recl_run_1", status: respRun1.StatusCode, body: string(b), err: rerr}
	}()
	go func() {
		b, rerr := io.ReadAll(brRun2)
		_ = respRun2.Body.Close()
		runResCh <- postRes{id: "recl_run_2", status: respRun2.StatusCode, body: string(b), err: rerr}
	}()

	for i := 0; i < 2; i++ {
		res := <-runResCh
		if res.err != nil {
			t.Fatalf("%s read error: %v", res.id, res.err)
		}
		if res.id == "recl_run_1" && !strings.Contains(res.body, "request_cancelled") {
			t.Fatalf("recl_run_1 expected request_cancelled frame, got %q", res.body)
		}
		if res.id == "recl_run_2" && !strings.Contains(res.body, "data: [DONE]") {
			t.Fatalf("recl_run_2 expected [DONE], got %q", res.body)
		}
	}
	for i := 0; i < 2; i++ {
		res := <-qResCh
		if res.err != nil {
			t.Fatalf("%s error: %v", res.id, res.err)
		}
		if res.id == "recl_q_1" && res.status != statusClientClosedRequest {
			t.Fatalf("recl_q_1 original POST expected 499, got %d body=%s", res.status, res.body)
		}
		if res.id == "recl_q_2" && (res.status != http.StatusOK || !strings.Contains(res.body, "data: [DONE]")) {
			t.Fatalf("recl_q_2 expected 200 [DONE], got %d body=%s", res.status, res.body)
		}
	}

	// Exactly 3 requests reached upstream: recl_run_1, recl_run_2, recl_q_2 (recl_ov_429 & recl_q_1 never dispatched!).
	assertSixAndBodiesZero("post-workload", 3)

	// Verify per-ID uniqueness, exact terminal states, and fixed-clock RPM/TPM balance.
	wantStates := map[string]lifecycle.State{
		"recl_run_1":  lifecycle.StateCanceledStreaming,
		"recl_run_2":  lifecycle.StateCompleted,
		"recl_q_1":    lifecycle.StateCanceledInQueue,
		"recl_q_2":    lifecycle.StateCompleted,
		"recl_ov_429": lifecycle.StateRejectedQueueFull,
	}
	finMu.Lock()
	if len(records) != len(wantStates) {
		t.Fatalf("finalized ID count=%d, want %d (%+v)", len(records), len(wantStates), records)
	}
	var expectedTPM int
	for id, wantSt := range wantStates {
		rec := records[id]
		if rec == nil || rec.count != 1 || rec.state != wantSt {
			t.Fatalf("ID %q: got %+v, want count=1 state=%s", id, rec, wantSt)
		}
		if rec.dispatched {
			expectedTPM += estPrompt + int(rec.chunks)
		}
	}
	finMu.Unlock()

	snap := limiter.Snapshot()
	if math.Abs(snap.RPMTokens-97) > 1e-6 || math.Abs(snap.TPMTokens-float64(10000-expectedTPM)) > 1e-6 {
		t.Fatalf("limiter balance mismatch: got %+v, want RPM=97 TPM=%d", snap, 10000-expectedTPM)
	}

	// 6. Concurrent post-drain slot reuse across full concurrency C=2!
	// Hold both reuse requests on first flush so we deterministically observe simultaneous
	// InFlight==2, Queued==0, mock.ActiveSlots==2 (would fail if downgraded to a 1-slot scheduler).
	reuseGateArmed.Store(true)
	reuseCtx, cancelReuse := context.WithCancel(context.Background())
	defer func() {
		cancelReuse()
		unlockReuse()
	}()

	var reuseWG sync.WaitGroup
	reuseResCh := make(chan postRes, 2)
	for i := 1; i <= 2; i++ {
		reuseID := fmt.Sprintf("recl_reuse_%d", i)
		reuseWG.Add(1)
		go func(id string) {
			defer reuseWG.Done()
			req, _ := http.NewRequestWithContext(reuseCtx, http.MethodPost, gwSrv.URL+"/v1/chat/completions", strings.NewReader(reqBody))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", id)
			req.Header.Set("X-Mock-TTFT-Ms", "5")
			req.Header.Set("X-Mock-Token-Interval-Ms", "5")
			req.Header.Set("X-Mock-Tokens", "3")
			resp, err := client.Do(req)
			if err != nil {
				reuseResCh <- postRes{id: id, err: err}
				return
			}
			b, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			reuseResCh <- postRes{id: id, status: resp.StatusCode, body: string(b), err: rerr}
		}(reuseID)
	}

	waitForCondition(t, 2*time.Second, "reuse batch concurrent C=2 occupancy (InFlight=2, Queued=0, mock.ActiveSlots=2)", func() bool {
		st := gw.Scheduler().Stats()
		return st.InFlight == 2 && st.Queued == 0 && mock.Stats().ActiveSlots == 2
	})
	unlockReuse()
	waitWG(t, &reuseWG, 3*time.Second, "concurrent reuse batch")
	close(reuseResCh)
	for res := range reuseResCh {
		if res.err != nil || res.status != http.StatusOK || !strings.Contains(res.body, "data: [DONE]") {
			t.Fatalf("%s expected 200 [DONE], got status=%d err=%v body=%q", res.id, res.status, res.err, res.body)
		}
	}

	// Total chat upstream bodies opened = 3 + 2 = 5, all closed, all 6 indicators simultaneously 0.
	assertSixAndBodiesZero("post-concurrent-reuse", 5)

	finMu.Lock()
	for _, id := range []string{"recl_reuse_1", "recl_reuse_2"} {
		rec := records[id]
		if rec == nil || rec.count != 1 || rec.state != lifecycle.StateCompleted || rec.chunks != 3 {
			t.Fatalf("reuse %q: got %+v, want count=1 completed chunks=3", id, rec)
		}
	}
	finMu.Unlock()

	// 7. Teardown servers & idle pools, then verify goroutine count returns within baseline + 3.
	teardownServers()

	waitForCondition(t, 2*time.Second, fmt.Sprintf("goroutine recovery <= %d (base=%d)", baseG+3, baseG), func() bool {
		return runtime.NumGoroutine() <= baseG+3
	})
}
