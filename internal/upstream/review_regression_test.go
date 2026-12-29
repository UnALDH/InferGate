package upstream

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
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
	"github.com/UnALDH/InferGate/internal/scheduler"
)

// observingResponseWriter transparently wraps a real net/http ResponseWriter (with
// Unwrap() so http.ResponseController reaches the real *http.response) and records
// when Write or Flush is currently blocked inside the kernel TCP stack.
type observingResponseWriter struct {
	http.ResponseWriter
	inCall    atomic.Bool
	enteredAt atomic.Int64
}

func (w *observingResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *observingResponseWriter) Write(p []byte) (int, error) {
	w.enteredAt.Store(time.Now().UnixNano())
	w.inCall.Store(true)
	defer w.inCall.Store(false)
	return w.ResponseWriter.Write(p)
}

func (w *observingResponseWriter) Flush() {
	_ = w.FlushError()
}

func (w *observingResponseWriter) FlushError() error {
	w.enteredAt.Store(time.Now().UnixNano())
	w.inCall.Store(true)
	defer w.inCall.Store(false)
	return http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *observingResponseWriter) isBlockedFor(d time.Duration) bool {
	if !w.inCall.Load() {
		return false
	}
	t := w.enteredAt.Load()
	return t > 0 && time.Since(time.Unix(0, t)) >= d
}

func truncLog(s string) string {
	if len(s) <= 512 {
		return s
	}
	return s[:256] + fmt.Sprintf("...(%d bytes)...", len(s)) + s[len(s)-128:]
}

// nonDeadlineBlockingWriter simulates a custom ResponseWriter without SetWriteDeadline
// support whose Write blocks until explicitly unblocked.
type nonDeadlineBlockingWriter struct {
	*httptest.ResponseRecorder
	entered    chan struct{}
	release    chan struct{}
	enterOnce  sync.Once
	afterExit  atomic.Bool
	handlerEnd atomic.Bool
}

func (w *nonDeadlineBlockingWriter) Write(p []byte) (int, error) {
	if w.handlerEnd.Load() {
		w.afterExit.Store(true)
	}
	w.enterOnce.Do(func() {
		close(w.entered)
		<-w.release
	})
	if w.handlerEnd.Load() {
		w.afterExit.Store(true)
	}
	return w.ResponseRecorder.Write(p)
}

func inspectMultiLineSSEBlocks(raw string) sseBlockSummary {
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
		var dataParts [][]byte
		for _, line := range lines {
			if strings.HasPrefix(line, "event:") {
				if strings.TrimSpace(line[len("event:"):]) == "error" {
					isEventErr = true
				}
			} else if p, ok := parseSSEDataPayload([]byte(line)); ok {
				dataParts = append(dataParts, p)
			}
		}
		joined := bytes.TrimSpace(bytes.Join(dataParts, []byte{'\n'}))
		if bytes.Equal(joined, []byte("[DONE]")) {
			sum.doneBlocks++
		}
		if isEventErr {
			sum.eventErrorBlocks++
			sum.totalErrorBlocks++
			if len(joined) == 0 {
				sum.malformedErrBlock = true
			}
		} else if isErrorJSONPayload(joined) {
			sum.jsonErrorBlocks++
			sum.totalErrorBlocks++
		}
	}
	return sum
}

// TestSSEBlockedDownstreamWriteCancelAndTimeout verifies Issue 1:
//   - On real net/http connections with a slow/stalled reader whose kernel TCP buffers fill up,
//     explicit DELETE, client disconnect, and max_duration_timeout promptly cancel upstream,
//     interrupt the blocked Write/Flush, release scheduler/registry/body resources, and keep slots reusable.
//   - propagate_cancel=false still drains upstream without canceling it when the slow writer unblocks.
//   - Healthy clients still receive the normal SSE request_cancelled frame on DELETE.
//   - On a custom non-deadline ResponseWriter (no SetWriteDeadline support), DELETE still cancels
//     upstream promptly while respecting Go's ResponseWriter boundary (no orphaned writer goroutine,
//     no post-return writes, and no faked zero metrics until ServeHTTP actually exits).
func TestSSEBlockedDownstreamWriteCancelAndTimeout(t *testing.T) {
	largePayload := "data: {\"choices\":[{\"delta\":{\"content\":\"" + strings.Repeat("x", 64*1024) + "\"}}]}\n\n"

	startBlockedSlowReader := func(
		t *testing.T,
		propagateCancel bool,
		maxDurMs int,
		reqID string,
	) (
		gw *HTTPDriver,
		gwSrv *httptest.Server,
		upSrv *httptest.Server,
		tracker *bodyTrackingRoundTripper,
		handlerWG *sync.WaitGroup,
		slowResp *http.Response,
		slowClient *http.Client,
		upstreamGone <-chan struct{},
		upstreamCanceled *atomic.Bool,
		finishUpstreamTail func(),
		finMu *sync.Mutex,
		finCounts map[string]int,
		finStates map[string]lifecycle.State,
		reuseMode *atomic.Bool,
	) {
		t.Helper()
		upGoneCh := make(chan struct{})
		var upGoneOnce sync.Once
		closeUpGone := func() { upGoneOnce.Do(func() { close(upGoneCh) }) }
		upCanceled := &atomic.Bool{}
		reuse := &atomic.Bool{}
		var writeProbe *observingResponseWriter
		var probeMu sync.Mutex
		releaseUpstreamTail := make(chan struct{})
		var relTailOnce sync.Once
		finishUpstreamTail = func() { relTailOnce.Do(func() { close(releaseUpstreamTail) }) }

		upSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)

			if reuse.Load() {
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"reused\"}}]}\n\n")
				flusher.Flush()
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
				return
			}

			defer closeUpGone()
			// Stream 32 KiB chunks continuously until downstream TCP backpressure genuinely blocks
			// the gateway's real net/http Write/Flush call in the kernel.
			for i := 0; i < 4000; i++ {
				select {
				case <-r.Context().Done():
					upCanceled.Store(true)
					return
				case <-releaseUpstreamTail:
					_, _ = io.WriteString(w, "data: [DONE]\n\n")
					flusher.Flush()
					return
				default:
				}
				if _, err := io.WriteString(w, largePayload); err != nil {
					if r.Context().Err() != nil {
						upCanceled.Store(true)
					}
					return
				}
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
				upCanceled.Store(true)
			case <-releaseUpstreamTail:
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
			case <-time.After(4 * time.Second):
			}
		}))

		finMu = &sync.Mutex{}
		finCounts = map[string]int{}
		finStates = map[string]lifecycle.State{}
		gw = NewHTTPDriver(upSrv.URL, "/health", propagateCancel,
			WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      1000,
				TTFTTimeoutMs:       1500,
				StreamIdleTimeoutMs: 2500,
				MaxRequestTimeoutMs: maxDurMs,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				finCounts[rc.ID]++
				finStates[rc.ID] = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		tracker = newBodyTrackingRoundTripper(gw.client.Transport)
		gw.client.Transport = tracker
		mustProbeHealthy(t, gw)

		handlerWG = &sync.WaitGroup{}
		baseHandler := wrapChatHandler(gw.Handler(), handlerWG)
		gwSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && r.URL.Path == "/v1/chat/completions" && r.Header.Get("X-Request-ID") == reqID {
				p := &observingResponseWriter{ResponseWriter: w}
				probeMu.Lock()
				writeProbe = p
				probeMu.Unlock()
				w = p
			}
			baseHandler.ServeHTTP(w, r)
		}))
		slowClient = &http.Client{Transport: &http.Transport{DisableKeepAlives: false}}

		req, err := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"slow"}]}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", reqID)

		resp, err := slowClient.Do(req)
		if err != nil {
			t.Fatalf("slow client POST failed: %v", err)
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			t.Fatalf("expected 200 SSE, got %d", resp.StatusCode)
		}
		// Do NOT read resp.Body; wait until the real net/http Write/Flush is genuinely blocked for >= 40ms.
		waitForCondition(t, 4*time.Second, "gateway blocked inside real net/http Write/Flush", func() bool {
			probeMu.Lock()
			p := writeProbe
			probeMu.Unlock()
			return p != nil && gw.Scheduler().Stats().InFlight == 1 && p.isBlockedFor(40*time.Millisecond)
		})

		return gw, gwSrv, upSrv, tracker, handlerWG, resp, slowClient, upGoneCh, upCanceled, finishUpstreamTail, finMu, finCounts, finStates, reuse
	}

	assertReuseOK := func(t *testing.T, gwSrv *httptest.Server, reuseMode *atomic.Bool, reqID string, finMu *sync.Mutex, finCounts map[string]int, finStates map[string]lifecycle.State) {
		t.Helper()
		reuseMode.Store(true)
		req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"reuse"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", reqID)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("reuse POST failed: %v", err)
		}
		b, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if rerr != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(b), "data: [DONE]") {
			t.Fatalf("reuse expected 200 [DONE], got status=%d err=%v body=%q", resp.StatusCode, rerr, string(b))
		}
		finMu.Lock()
		cnt, st := finCounts[reqID], finStates[reqID]
		finMu.Unlock()
		if cnt != 1 || st != lifecycle.StateCompleted {
			t.Fatalf("reuse %s expected count=1 completed, got count=%d state=%s", reqID, cnt, st)
		}
	}

	t.Run("real_net_http_slow_reader_delete_releases_upstream_and_slot", func(t *testing.T) {
		const reqID = "req_slow_del"
		gw, gwSrv, upSrv, tracker, handlerWG, slowResp, slowClient, upGone, upCanceled, _, finMu, finCounts, finStates, reuseMode :=
			startBlockedSlowReader(t, true, 1500, reqID)
		defer func() {
			_ = slowResp.Body.Close()
			slowClient.CloseIdleConnections()
			gw.CloseIdleConnections()
			gwSrv.Close()
			upSrv.Close()
		}()

		delClient := &http.Client{Timeout: 2 * time.Second}
		delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+reqID, nil)
		t0 := time.Now()
		delResp, err := delClient.Do(delReq)
		if err != nil {
			t.Fatalf("DELETE failed: %v", err)
		}
		delBody, _ := io.ReadAll(delResp.Body)
		_ = delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK {
			t.Fatalf("DELETE status=%d, want 200 (body=%s)", delResp.StatusCode, string(delBody))
		}

		// Upstream MUST cancel promptly (well below 1500ms max_duration) while slow client is still open!
		select {
		case <-upGone:
			if d := time.Since(t0); d > 300*time.Millisecond {
				t.Fatalf("upstream canceled too slowly after DELETE: %v", d)
			}
		case <-time.After(350 * time.Millisecond):
			t.Fatalf("upstream did not cancel within 350ms after DELETE (in_flight=%d reg=%d)",
				gw.Scheduler().Stats().InFlight, gw.Registry().ActiveCount())
		}
		if !upCanceled.Load() {
			t.Fatal("expected upstream request context to be canceled")
		}

		// Handler MUST exit and release all resources BEFORE slowResp.Body is closed!
		waitWG(t, handlerWG, 400*time.Millisecond, "slow-reader DELETE handler exit")
		if d := time.Since(t0); d > 500*time.Millisecond {
			t.Fatalf("handler took too long to release slow writer after DELETE: %v", d)
		}
		st := gw.Scheduler().Stats()
		mt := scrapeMetrics(t, gwSrv.URL)
		if st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 ||
			metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) != 0 ||
			metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) != 0 {
			t.Fatalf("non-zero post-DELETE drain: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
		}
		tracker.assertChatDrained(t, "slow-reader DELETE", 1)

		finMu.Lock()
		cnt, state := finCounts[reqID], finStates[reqID]
		finMu.Unlock()
		if cnt != 1 || state != lifecycle.StateCanceledStreaming {
			t.Fatalf("expected count=1 canceled_streaming, got count=%d state=%s", cnt, state)
		}

		assertReuseOK(t, gwSrv, reuseMode, "req_slow_del_reuse", finMu, finCounts, finStates)
		tracker.assertChatDrained(t, "slow-reader DELETE reuse", 2)
	})

	t.Run("real_net_http_slow_reader_client_disconnect_releases_immediately", func(t *testing.T) {
		const reqID = "req_slow_disc"
		gw, gwSrv, upSrv, tracker, handlerWG, slowResp, slowClient, upGone, upCanceled, _, finMu, finCounts, finStates, reuseMode :=
			startBlockedSlowReader(t, true, 1500, reqID)
		defer func() {
			_ = slowResp.Body.Close()
			slowClient.CloseIdleConnections()
			gw.CloseIdleConnections()
			gwSrv.Close()
			upSrv.Close()
		}()

		t0 := time.Now()
		_ = slowResp.Body.Close()
		slowClient.CloseIdleConnections()

		select {
		case <-upGone:
			if d := time.Since(t0); d > 300*time.Millisecond {
				t.Fatalf("upstream canceled too slowly after disconnect: %v", d)
			}
		case <-time.After(350 * time.Millisecond):
			t.Fatalf("upstream did not cancel within 350ms after disconnect (in_flight=%d reg=%d)",
				gw.Scheduler().Stats().InFlight, gw.Registry().ActiveCount())
		}
		if !upCanceled.Load() {
			t.Fatal("expected upstream context canceled on disconnect")
		}
		waitWG(t, handlerWG, 400*time.Millisecond, "slow-reader disconnect handler exit")
		if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 {
			t.Fatalf("non-zero post-disconnect drain: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
		}
		tracker.assertChatDrained(t, "slow-reader disconnect", 1)

		finMu.Lock()
		cnt, state := finCounts[reqID], finStates[reqID]
		finMu.Unlock()
		if cnt != 1 || state != lifecycle.StateCanceledStreaming {
			t.Fatalf("expected count=1 canceled_streaming, got count=%d state=%s", cnt, state)
		}

		assertReuseOK(t, gwSrv, reuseMode, "req_slow_disc_reuse", finMu, finCounts, finStates)
	})

	t.Run("real_net_http_slow_reader_max_duration_timeout_releases_slot", func(t *testing.T) {
		const reqID = "req_slow_maxdur"
		gw, gwSrv, upSrv, tracker, handlerWG, slowResp, slowClient, upGone, upCanceled, _, finMu, finCounts, finStates, reuseMode :=
			startBlockedSlowReader(t, true, 600, reqID)
		defer func() {
			_ = slowResp.Body.Close()
			slowClient.CloseIdleConnections()
			gw.CloseIdleConnections()
			gwSrv.Close()
			upSrv.Close()
		}()

		// Client stays open and unread; max_duration=600ms MUST cancel upstream AND exit handler!
		select {
		case <-upGone:
		case <-time.After(1200 * time.Millisecond):
			t.Fatal("upstream did not stop on max_duration_timeout")
		}
		if !upCanceled.Load() {
			t.Fatal("expected upstream context deadline exceeded / canceled")
		}
		waitWG(t, handlerWG, 600*time.Millisecond, "slow-reader max_duration handler exit")

		st := gw.Scheduler().Stats()
		mt := scrapeMetrics(t, gwSrv.URL)
		if st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 ||
			metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) != 0 ||
			metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) != 0 {
			t.Fatalf("non-zero post-max_duration drain while slow client still open: sched=%+v reg=%d",
				st, gw.Registry().ActiveCount())
		}
		tracker.assertChatDrained(t, "slow-reader max_duration", 1)

		finMu.Lock()
		cnt, state := finCounts[reqID], finStates[reqID]
		finMu.Unlock()
		if cnt != 1 || state != lifecycle.StateMaxDurationTimeout {
			t.Fatalf("expected count=1 max_duration_timeout, got count=%d state=%s", cnt, state)
		}

		assertReuseOK(t, gwSrv, reuseMode, "req_slow_maxdur_reuse", finMu, finCounts, finStates)
	})

	t.Run("real_net_http_slow_reader_propagate_cancel_false_drains_without_canceling_upstream", func(t *testing.T) {
		const reqID = "req_slow_propfalse"
		gw, gwSrv, upSrv, tracker, handlerWG, slowResp, slowClient, upGone, upCanceled, finishUpstreamTail, finMu, finCounts, finStates, reuseMode :=
			startBlockedSlowReader(t, false, 3000, reqID)
		defer func() {
			finishUpstreamTail()
			_ = slowResp.Body.Close()
			slowClient.CloseIdleConnections()
			gw.CloseIdleConnections()
			gwSrv.Close()
			upSrv.Close()
		}()

		delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/"+reqID, nil)
		delResp, err := http.DefaultClient.Do(delReq)
		if err != nil {
			t.Fatalf("DELETE failed: %v", err)
		}
		_ = delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK {
			t.Fatalf("DELETE status=%d, want 200", delResp.StatusCode)
		}

		// With propagate_cancel=false, upstream must NOT be canceled by DELETE; once we release
		// the upstream tail, the unblocked gateway drains remaining buffered chunks to EOF cleanly.
		time.Sleep(80 * time.Millisecond)
		if upCanceled.Load() {
			t.Fatal("propagate_cancel=false must NOT cancel upstream on DELETE")
		}
		finishUpstreamTail()
		select {
		case <-upGone:
		case <-time.After(2 * time.Second):
			t.Fatal("upstream drain did not complete with propagate_cancel=false")
		}
		if upCanceled.Load() {
			t.Fatal("propagate_cancel=false must NOT cancel upstream on DELETE")
		}
		waitWG(t, handlerWG, 2*time.Second, "slow-reader propagate_cancel=false handler exit")

		if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 {
			t.Fatalf("non-zero drain for propagate_cancel=false: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
		}
		tracker.assertChatDrained(t, "slow-reader propagate_cancel=false", 1)

		finMu.Lock()
		cnt, state := finCounts[reqID], finStates[reqID]
		finMu.Unlock()
		if cnt != 1 || state != lifecycle.StateCanceledStreaming {
			t.Fatalf("expected count=1 canceled_streaming, got count=%d state=%s", cnt, state)
		}

		assertReuseOK(t, gwSrv, reuseMode, "req_slow_propfalse_reuse", finMu, finCounts, finStates)
	})

	t.Run("real_net_http_normal_delete_still_delivers_sse_error_and_keepalive_works", func(t *testing.T) {
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
			flusher.Flush()
			if r.Header.Get("X-Request-ID") == "req_normal_keepalive_2" {
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				flusher.Flush()
				return
			}
			select {
			case <-r.Context().Done():
			case <-time.After(3 * time.Second):
			}
		}))
		defer upSrv.Close()

		var finMu sync.Mutex
		finCounts := map[string]int{}
		finStates := map[string]lifecycle.State{}
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      1000,
				TTFTTimeoutMs:       1500,
				StreamIdleTimeoutMs: 1500,
				MaxRequestTimeoutMs: 3000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				finCounts[rc.ID]++
				finStates[rc.ID] = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		defer gw.CloseIdleConnections()
		mustProbeHealthy(t, gw)
		gwSrv := httptest.NewServer(gw.Handler())
		defer gwSrv.Close()

		client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 2}}
		defer client.CloseIdleConnections()

		req1, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set("X-Request-ID", "req_normal_del_1")
		resp1, err := client.Do(req1)
		if err != nil {
			t.Fatal(err)
		}
		br := bufio.NewReader(resp1.Body)
		part1 := readSSEUntil(t, br, `"hi"`, true, 2*time.Second)

		delReq, _ := http.NewRequest(http.MethodDelete, gwSrv.URL+"/v1/requests/req_normal_del_1", nil)
		delResp, err := client.Do(delReq)
		if err != nil {
			_ = resp1.Body.Close()
			t.Fatal(err)
		}
		_ = delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK {
			_ = resp1.Body.Close()
			t.Fatalf("DELETE status=%d, want 200", delResp.StatusCode)
		}
		rest, err := io.ReadAll(br)
		_ = resp1.Body.Close()
		if err != nil {
			t.Fatalf("read after DELETE failed: %v", err)
		}
		full := part1 + string(rest)
		if !strings.Contains(full, "event: error") || !strings.Contains(full, "request_cancelled") || strings.Contains(full, "[DONE]") {
			t.Fatalf("healthy client did not receive clean request_cancelled SSE error: %q", full)
		}

		// Re-issue a second request over the same keep-alive client to verify write deadline was cleared.
		req2, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi2"}]}`))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set("X-Request-ID", "req_normal_keepalive_2")
		resp2, err := client.Do(req2)
		if err != nil {
			t.Fatalf("keep-alive follow-up failed: %v", err)
		}
		b2, err := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if err != nil || resp2.StatusCode != http.StatusOK || !strings.Contains(string(b2), "data: [DONE]") {
			t.Fatalf("keep-alive follow-up unexpected response: status=%d err=%v body=%q", resp2.StatusCode, err, string(b2))
		}
	})

	t.Run("non_deadline_blocking_writer_cancels_upstream_promptly_and_honors_handler_boundary", func(t *testing.T) {
		baseG := runtime.NumGoroutine()
		upstreamGone := make(chan struct{})
		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				close(upstreamGone)
			case <-time.After(3 * time.Second):
			}
		}))
		defer upSrv.Close()

		var finMu sync.Mutex
		finCounts := map[string]int{}
		finStates := map[string]lifecycle.State{}
		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      500,
				TTFTTimeoutMs:       500,
				StreamIdleTimeoutMs: 1200,
				MaxRequestTimeoutMs: 900,
			}),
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

		h := gw.Handler()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req_non_deadline_writer")

		bw := &nonDeadlineBlockingWriter{
			ResponseRecorder: httptest.NewRecorder(),
			entered:          make(chan struct{}),
			release:          make(chan struct{}),
		}
		var relOnce sync.Once
		releaseWriter := func() { relOnce.Do(func() { close(bw.release) }) }
		defer releaseWriter()

		done := make(chan struct{})
		go func() {
			defer func() {
				bw.handlerEnd.Store(true)
				close(done)
			}()
			h.ServeHTTP(bw, req)
		}()

		select {
		case <-bw.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("blocking writer was not entered")
		}

		del := httptest.NewRecorder()
		t0 := time.Now()
		h.ServeHTTP(del, httptest.NewRequest(http.MethodDelete, "/v1/requests/req_non_deadline_writer", nil))
		if del.Code != http.StatusOK {
			t.Fatalf("DELETE status=%d, want 200", del.Code)
		}

		// Even without SetWriteDeadline, DELETE MUST immediately cancel upstream (< 250ms, NOT 900ms max_duration)!
		select {
		case <-upstreamGone:
			if d := time.Since(t0); d > 250*time.Millisecond {
				t.Fatalf("upstream context closed too slowly (%v) after DELETE on non-deadline writer", d)
			}
		case <-time.After(300 * time.Millisecond):
			t.Fatal("upstream was NOT canceled promptly after DELETE on non-deadline writer")
		}

		// Capability boundary: while a non-deadline ResponseWriter blocks synchronously,
		// ServeHTTP must NOT return prematurely (no orphaned writer goroutine, no faked zero metrics).
		select {
		case <-done:
			t.Fatal("handler returned while non-deadline Write was still blocked")
		default:
		}
		if st := gw.Scheduler().Stats(); st.InFlight != 1 || gw.Registry().ActiveCount() != 1 {
			t.Fatalf("must not fake zero metrics while non-deadline Write holds handler: in_flight=%d reg=%d",
				st.InFlight, gw.Registry().ActiveCount())
		}

		releaseWriter()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("handler did not finish after unblocking non-deadline writer")
		}
		if bw.afterExit.Load() {
			t.Fatal("Write was called on ResponseWriter after ServeHTTP returned")
		}
		if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 {
			t.Fatalf("non-zero state after unblocking writer: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
		}
		tracker.assertChatDrained(t, "non-deadline writer", 1)

		finMu.Lock()
		cnt, state := finCounts["req_non_deadline_writer"], finStates["req_non_deadline_writer"]
		finMu.Unlock()
		if cnt != 1 || state != lifecycle.StateCanceledStreaming {
			t.Fatalf("expected count=1 canceled_streaming, got count=%d state=%s", cnt, state)
		}
		gw.CloseIdleConnections()
		upSrv.Close()
		waitForCondition(t, 2*time.Second, "goroutine recovery after non-deadline writer", func() bool {
			return runtime.NumGoroutine() <= baseG+3
		})
	})
}

// TestUpstreamErrorStatusBodyCancelAndPassthrough verifies Issue 2:
//   - When upstream flushes 4xx/5xx headers and stalls, client disconnect promptly cancels
//     upstream and releases scheduler/registry/body resources without waiting for max_duration.
//   - The original upstream_error terminal state is preserved uniquely (never overwritten).
//   - propagate_cancel=false continues draining without canceling upstream early.
//   - Normal 4xx/5xx status codes, Content-Type headers, and response bodies pass through verbatim.
func TestUpstreamErrorStatusBodyCancelAndPassthrough(t *testing.T) {
	t.Run("stalled_error_body_disconnect_cancels_immediately", func(t *testing.T) {
		for _, code := range []int{http.StatusOK, http.StatusBadRequest, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusServiceUnavailable} {
			code := code
			t.Run(strconv.Itoa(code), func(t *testing.T) {
				upstreamGone := make(chan struct{})
				headerSent := make(chan struct{})
				var reuseMode atomic.Bool

				upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/health" {
						w.WriteHeader(http.StatusOK)
						return
					}
					_, _ = io.Copy(io.Discard, r.Body)
					if reuseMode.Load() {
						w.Header().Set("Content-Type", "text/event-stream")
						w.WriteHeader(http.StatusOK)
						_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
						w.(http.Flusher).Flush()
						return
					}
					w.Header().Set("Content-Type", "application/json")
					if code == http.StatusOK {
						w.Header().Set("Content-Type", "text/event-stream")
					}
					w.WriteHeader(code)
					w.(http.Flusher).Flush()
					close(headerSent)
					select {
					case <-r.Context().Done():
						close(upstreamGone)
					case <-time.After(3 * time.Second):
					}
				}))
				defer upSrv.Close()

				var finMu sync.Mutex
				finCounts := map[string]int{}
				finStates := map[string]lifecycle.State{}
				finalCh := make(chan lifecycle.State, 2)

				gw := NewHTTPDriver(upSrv.URL, "/health", true,
					WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
					WithTimeouts(config.TimeoutsConfig{
						QueueTimeoutMs:      500,
						TTFTTimeoutMs:       1500,
						StreamIdleTimeoutMs: 1500,
						MaxRequestTimeoutMs: 1200,
					}),
					WithOnFinalize(func(rc *lifecycle.RequestContext) {
						finMu.Lock()
						finCounts[rc.ID]++
						finStates[rc.ID] = rc.TerminalState()
						finMu.Unlock()
						select {
						case finalCh <- rc.TerminalState():
						default:
						}
					}),
				)
				tracker := newBodyTrackingRoundTripper(gw.client.Transport)
				gw.client.Transport = tracker
				defer gw.CloseIdleConnections()
				mustProbeHealthy(t, gw)

				var handlerWG sync.WaitGroup
				gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
				defer gwSrv.Close()

				reqID := fmt.Sprintf("req_errbody_%d", code)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
				defer client.CloseIdleConnections()

				reqDone := make(chan struct{})
				go func() {
					defer close(reqDone)
					req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
						strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
					req.Header.Set("Content-Type", "application/json")
					req.Header.Set("X-Request-ID", reqID)
					resp, err := client.Do(req)
					if err == nil && resp != nil {
						_, _ = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
					}
				}()

				select {
				case <-headerSent:
				case <-time.After(time.Second):
					t.Fatal("upstream headers never sent")
				}
				if code >= 400 {
					select {
					case st := <-finalCh:
						if st != lifecycle.StateUpstreamError {
							t.Fatalf("expected upstream_error before disconnect, got %s", st)
						}
					case <-time.After(time.Second):
						t.Fatal("missing upstream_error finalization before disconnect")
					}
				}

				t0 := time.Now()
				cancel()

				select {
				case <-upstreamGone:
					if d := time.Since(t0); d > 300*time.Millisecond {
						t.Fatalf("code=%d: upstream closed too slowly after disconnect: %v", code, d)
					}
				case <-time.After(350 * time.Millisecond):
					t.Fatalf("code=%d: 350ms after client disconnect, upstream still active (in_flight=%d reg=%d)",
						code, gw.Scheduler().Stats().InFlight, gw.Registry().ActiveCount())
				}

				waitWG(t, &handlerWG, 500*time.Millisecond, "error-body disconnect handler exit")
				<-reqDone

				st := gw.Scheduler().Stats()
				mt := scrapeMetrics(t, gwSrv.URL)
				if st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 ||
					metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) != 0 ||
					metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) != 0 {
					t.Fatalf("non-zero drain after code=%d disconnect: sched=%+v reg=%d", code, st, gw.Registry().ActiveCount())
				}
				tracker.assertChatDrained(t, fmt.Sprintf("code=%d disconnect", code), 1)

				wantState := lifecycle.StateUpstreamError
				if code == http.StatusOK {
					wantState = lifecycle.StateCanceledStreaming
				}
				finMu.Lock()
				cnt, gotState := finCounts[reqID], finStates[reqID]
				finMu.Unlock()
				if cnt != 1 || gotState != wantState {
					t.Fatalf("code=%d expected count=1 state=%s, got count=%d state=%s", code, wantState, cnt, gotState)
				}

				// Verify slot reuse after disconnect.
				mustProbeHealthy(t, gw)
				reuseMode.Store(true)
				reuseReq, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
					strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"reuse"}]}`))
				reuseReq.Header.Set("Content-Type", "application/json")
				reuseReq.Header.Set("X-Request-ID", reqID+"_reuse")
				reuseResp, err := client.Do(reuseReq)
				if err != nil {
					t.Fatalf("reuse failed: %v", err)
				}
				rb, _ := io.ReadAll(reuseResp.Body)
				_ = reuseResp.Body.Close()
				if reuseResp.StatusCode != http.StatusOK || !strings.Contains(string(rb), "data: [DONE]") {
					t.Fatalf("reuse expected 200 [DONE], got %d %q", reuseResp.StatusCode, string(rb))
				}
				tracker.assertChatDrained(t, fmt.Sprintf("code=%d reuse", code), 2)
			})
		}
	})

	t.Run("stalled_error_body_propagate_cancel_false_drains_without_early_cancel", func(t *testing.T) {
		headerSent := make(chan struct{})
		releaseBody := make(chan struct{})
		var upstreamCanceled atomic.Bool

		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			w.(http.Flusher).Flush()
			close(headerSent)
			select {
			case <-releaseBody:
				_, _ = io.WriteString(w, `{"error":{"message":"slow 503"}}`)
			case <-r.Context().Done():
				upstreamCanceled.Store(true)
			}
		}))
		defer upSrv.Close()

		var finMu sync.Mutex
		var gotCount int
		var gotState lifecycle.State
		finalCh := make(chan lifecycle.State, 2)
		gw := NewHTTPDriver(upSrv.URL, "/health", false,
			WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      500,
				TTFTTimeoutMs:       1000,
				StreamIdleTimeoutMs: 1000,
				MaxRequestTimeoutMs: 2000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				gotCount++
				gotState = rc.TerminalState()
				finMu.Unlock()
				select {
				case finalCh <- rc.TerminalState():
				default:
				}
			}),
		)
		tracker := newBodyTrackingRoundTripper(gw.client.Transport)
		gw.client.Transport = tracker
		defer gw.CloseIdleConnections()
		mustProbeHealthy(t, gw)

		var handlerWG sync.WaitGroup
		gwSrv := httptest.NewServer(wrapChatHandler(gw.Handler(), &handlerWG))
		defer gwSrv.Close()

		ctx, cancel := context.WithCancel(context.Background())
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		defer client.CloseIdleConnections()

		go func() {
			req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gwSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", "req_503_propfalse")
			resp, err := client.Do(req)
			if err == nil && resp != nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}()

		select {
		case <-headerSent:
		case <-time.After(time.Second):
			t.Fatal("header not sent")
		}
		// Ensure the gateway has received the 503 status headers before simulating client disconnect.
		select {
		case st := <-finalCh:
			if st != lifecycle.StateUpstreamError {
				t.Fatalf("expected upstream_error on 503 header, got %s", st)
			}
		case <-time.After(time.Second):
			t.Fatal("gateway did not observe 503 header before disconnect")
		}
		cancel()
		time.Sleep(100 * time.Millisecond)
		if upstreamCanceled.Load() {
			t.Fatal("propagate_cancel=false must not cancel upstream early on 503 disconnect")
		}
		close(releaseBody)

		waitWG(t, &handlerWG, time.Second, "503 propagate_cancel=false handler exit")
		if upstreamCanceled.Load() {
			t.Fatal("upstream was unexpectedly canceled with propagate_cancel=false")
		}
		if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 {
			t.Fatalf("non-zero drain: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
		}
		tracker.assertChatDrained(t, "503 propagate_cancel=false", 1)
		finMu.Lock()
		cnt, st := gotCount, gotState
		finMu.Unlock()
		if cnt != 1 || st != lifecycle.StateUpstreamError {
			t.Fatalf("expected count=1 upstream_error, got count=%d state=%s", cnt, st)
		}
	})

	t.Run("normal_4xx_and_5xx_passthrough_status_content_type_and_body", func(t *testing.T) {
		cases := []struct {
			code         int
			contentType  string
			body         string
			tripsBreaker bool
		}{
			{http.StatusBadRequest, "application/json", `{"error":{"message":"bad request","code":"invalid_param"}}`, false},
			{http.StatusUnauthorized, "application/json", `{"error":{"message":"bad key"}}`, false},
			{http.StatusTooManyRequests, "application/json", `{"error":{"message":"upstream busy"}}`, false},
			{http.StatusInternalServerError, "text/plain; charset=utf-8", "internal failure body", true},
			{http.StatusBadGateway, "application/json", `{"error":{"message":"bad gateway"}}`, true},
			{http.StatusServiceUnavailable, "application/json", `{"error":{"message":"loading model"}}`, true},
		}

		for _, tc := range cases {
			tc := tc
			t.Run(strconv.Itoa(tc.code), func(t *testing.T) {
				upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/health" {
						w.WriteHeader(http.StatusOK)
						return
					}
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", tc.contentType)
					w.WriteHeader(tc.code)
					_, _ = io.WriteString(w, tc.body)
				}))
				defer upSrv.Close()

				var finMu sync.Mutex
				var gotCount int
				var gotState lifecycle.State
				gw := NewHTTPDriver(upSrv.URL, "/health", true,
					WithUnhealthyThreshold(1),
					WithOnFinalize(func(rc *lifecycle.RequestContext) {
						finMu.Lock()
						gotCount++
						gotState = rc.TerminalState()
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

				resp, err := http.Post(gwSrv.URL+"/v1/chat/completions", "application/json",
					strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
				if err != nil {
					t.Fatal(err)
				}
				b, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if rerr != nil {
					t.Fatal(rerr)
				}
				waitWG(t, &handlerWG, time.Second, "passthrough handler")

				if resp.StatusCode != tc.code {
					t.Fatalf("status=%d, want %d", resp.StatusCode, tc.code)
				}
				if gotCT := resp.Header.Get("Content-Type"); gotCT != tc.contentType {
					t.Fatalf("Content-Type=%q, want %q", gotCT, tc.contentType)
				}
				if string(b) != tc.body {
					t.Fatalf("body=%q, want %q", string(b), tc.body)
				}
				tracker.assertChatDrained(t, fmt.Sprintf("passthrough %d", tc.code), 1)
				if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 {
					t.Fatalf("non-zero drain: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
				}
				finMu.Lock()
				cnt, st := gotCount, gotState
				finMu.Unlock()
				if cnt != 1 || st != lifecycle.StateUpstreamError {
					t.Fatalf("expected count=1 upstream_error, got count=%d state=%s", cnt, st)
				}
				if tc.tripsBreaker && gw.HealthState() != "open" {
					t.Fatalf("expected 5xx %d to trip breaker, got %s", tc.code, gw.HealthState())
				}
				if !tc.tripsBreaker && gw.HealthState() != "closed" {
					t.Fatalf("expected 4xx %d to keep breaker closed, got %s", tc.code, gw.HealthState())
				}
			})
		}
	})
}

// TestMultiLineSSEDataJSONErrorAndFraming verifies Issue 3:
//   - A JSON error split across multiple `data:` lines within one SSE event (without `event: error`)
//     must return HTTP 502 pre-header and emit a single complete error block without forwarding
//     trailing `data: [DONE]` post-header, finalizing uniquely as `upstream_error`.
//   - Normal multi-line SSE JSON content events (LF and CRLF) remain intact, disarm TTFT,
//     and complete normally.
//   - Per-event 1 MiB size limit is enforced both pre-header and post-header.
func TestMultiLineSSEDataJSONErrorAndFraming(t *testing.T) {
	contentLF := "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n"
	contentCRLF := "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\r\n\r\n"

	type subcase struct {
		name             string
		timeouts         config.TimeoutsConfig
		writeChunks      []string
		pauseAfterChunk0 time.Duration
		holdAfterWrite   bool
		wantStatus       int
		wantState        lifecycle.State
		wantExactBody    string
		wantSubstr       string
		wantForbid       string
		wantTotalBlocks  int
		wantErrorBlocks  int
		wantDoneBlocks   int
		wantBreakerOpen  bool
		wantMinChunks    int64
	}

	fastTimeouts := config.TimeoutsConfig{
		QueueTimeoutMs:      1000,
		TTFTTimeoutMs:       120,
		StreamIdleTimeoutMs: 120,
		MaxRequestTimeoutMs: 2500,
	}

	cases := []subcase{
		{
			name:            "pre_header_split_json_error_lf_returns_502",
			timeouts:        fastTimeouts,
			writeChunks:     []string{"data: {\"error\":\ndata: {\"message\":\"test\"}}\n\ndata: [DONE]\n\n"},
			wantStatus:      http.StatusBadGateway,
			wantState:       lifecycle.StateUpstreamError,
			wantSubstr:      "upstream_stream_error",
			wantForbid:      "[DONE]",
			wantBreakerOpen: true,
		},
		{
			name:            "pre_header_split_json_error_crlf_returns_502",
			timeouts:        fastTimeouts,
			writeChunks:     []string{"data: {\"error\":\r\ndata: {\"message\":\"test_crlf\"}}\r\n\r\ndata: [DONE]\r\n\r\n"},
			wantStatus:      http.StatusBadGateway,
			wantState:       lifecycle.StateUpstreamError,
			wantSubstr:      "upstream_stream_error",
			wantForbid:      "[DONE]",
			wantBreakerOpen: true,
		},
		{
			name:            "pre_header_pretty_multiline_json_error_returns_502",
			timeouts:        fastTimeouts,
			writeChunks:     []string{"data: {\ndata:   \"error\": {\ndata:     \"message\": \"pretty\"\ndata:   }\ndata: }\n\ndata: [DONE]\n\n"},
			wantStatus:      http.StatusBadGateway,
			wantState:       lifecycle.StateUpstreamError,
			wantSubstr:      "upstream_stream_error",
			wantForbid:      "[DONE]",
			wantBreakerOpen: true,
		},
		{
			name:            "post_header_split_json_error_lf_suppresses_done",
			timeouts:        fastTimeouts,
			writeChunks:     []string{contentLF, "data: {\"error\":\ndata: {\"message\":\"test\"}}\n\ndata: [DONE]\n\n"},
			wantStatus:      http.StatusOK,
			wantState:       lifecycle.StateUpstreamError,
			wantExactBody:   contentLF + "data: {\"error\":\ndata: {\"message\":\"test\"}}\n\n",
			wantForbid:      "[DONE]",
			wantTotalBlocks: 2,
			wantErrorBlocks: 1,
			wantDoneBlocks:  0,
		},
		{
			name:            "post_header_split_json_error_crlf_stall_exits_without_idle_timeout",
			timeouts:        fastTimeouts,
			writeChunks:     []string{contentCRLF, "data: {\"error\":\r\ndata: {\"message\":\"test_crlf\"}}\r\n\r\n"},
			holdAfterWrite:  true,
			wantStatus:      http.StatusOK,
			wantState:       lifecycle.StateUpstreamError,
			wantExactBody:   contentCRLF + "data: {\"error\":\r\ndata: {\"message\":\"test_crlf\"}}\r\n\r\n",
			wantForbid:      "stream_idle_timeout",
			wantTotalBlocks: 2,
			wantErrorBlocks: 1,
			wantDoneBlocks:  0,
		},
		{
			name:            "post_header_split_json_error_no_blank_line_then_eof",
			timeouts:        fastTimeouts,
			writeChunks:     []string{contentLF, "data: {\"error\":\ndata: {\"message\":\"eof_split\"}}"},
			wantStatus:      http.StatusOK,
			wantState:       lifecycle.StateUpstreamError,
			wantSubstr:      "eof_split",
			wantForbid:      "upstream_truncated_stream",
			wantTotalBlocks: 2,
			wantErrorBlocks: 1,
			wantDoneBlocks:  0,
		},
		{
			name:             "normal_multiline_content_lf_disarms_ttft_and_completes",
			timeouts:         config.TimeoutsConfig{QueueTimeoutMs: 1000, TTFTTimeoutMs: 100, StreamIdleTimeoutMs: 500, MaxRequestTimeoutMs: 2500},
			writeChunks:      []string{"data: {\"choices\":[{\"delta\":\ndata: {\"content\":\"hello\"}}]}\n\n", "data: [DONE]\n\n"},
			pauseAfterChunk0: 140 * time.Millisecond,
			wantStatus:       http.StatusOK,
			wantState:        lifecycle.StateCompleted,
			wantExactBody:    "data: {\"choices\":[{\"delta\":\ndata: {\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n",
			wantTotalBlocks:  2,
			wantErrorBlocks:  0,
			wantDoneBlocks:   1,
			wantMinChunks:    1,
		},
		{
			name:            "normal_multiline_content_crlf_preserves_framing_and_completes",
			timeouts:        fastTimeouts,
			writeChunks:     []string{"id: 9\r\ndata: {\"choices\":[{\"delta\":\r\ndata: {\"content\":\"world\"}}]}\r\n\r\ndata: [DONE]\r\n\r\n"},
			wantStatus:      http.StatusOK,
			wantState:       lifecycle.StateCompleted,
			wantExactBody:   "id: 9\r\ndata: {\"choices\":[{\"delta\":\r\ndata: {\"content\":\"world\"}}]}\r\n\r\ndata: [DONE]\r\n\r\n",
			wantTotalBlocks: 2,
			wantErrorBlocks: 0,
			wantDoneBlocks:  1,
			wantMinChunks:   1,
		},
		{
			name:            "post_header_oversized_multiline_event_enforces_1mib_cap",
			timeouts:        config.TimeoutsConfig{QueueTimeoutMs: 1000, TTFTTimeoutMs: 1000, StreamIdleTimeoutMs: 1000, MaxRequestTimeoutMs: 3000},
			writeChunks:     []string{contentLF, "data: {\"partial\":\n" + strings.Repeat("data: "+strings.Repeat("a", maxSSELineBytes/2)+"\n", 2) + "\ndata: [DONE]\n\n"},
			wantStatus:      http.StatusOK,
			wantState:       lifecycle.StateUpstreamError,
			wantSubstr:      "upstream_stream_error",
			wantForbid:      "[DONE]",
			wantTotalBlocks: 2,
			wantErrorBlocks: 1,
			wantDoneBlocks:  0,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var reuseMode atomic.Bool
			releaseHold := make(chan struct{})
			var relOnce sync.Once
			unhold := func() { relOnce.Do(func() { close(releaseHold) }) }
			defer unhold()

			upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					w.WriteHeader(http.StatusOK)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				flusher := w.(http.Flusher)
				if reuseMode.Load() {
					_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"reused\"}}]}\n\ndata: [DONE]\n\n")
					flusher.Flush()
					return
				}
				for idx, chunk := range tc.writeChunks {
					_, _ = io.WriteString(w, chunk)
					flusher.Flush()
					if idx == 0 && tc.pauseAfterChunk0 > 0 {
						select {
						case <-r.Context().Done():
							return
						case <-time.After(tc.pauseAfterChunk0):
						}
					}
				}
				if tc.holdAfterWrite {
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
			finChunks := map[string]int64{}
			gw := NewHTTPDriver(upSrv.URL, "/health", true,
				WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
				WithUnhealthyThreshold(1),
				WithTimeouts(tc.timeouts),
				WithOnFinalize(func(rc *lifecycle.RequestContext) {
					finMu.Lock()
					finCounts[rc.ID]++
					finStates[rc.ID] = rc.TerminalState()
					finChunks[rc.ID] = rc.Chunks()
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

			reqID := "req_ml_" + tc.name
			if len(reqID) > 64 {
				reqID = reqID[:64]
			}
			req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", reqID)

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("POST failed: %v", err)
			}
			bodyBytes, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if rerr != nil {
				t.Fatalf("read response failed: %v", rerr)
			}
			body := string(bodyBytes)

			// Handler must finish BEFORE releasing holdAfterWrite (for stall case).
			waitWG(t, &handlerWG, 2*time.Second, tc.name+" handler")
			unhold()

			st := gw.Scheduler().Stats()
			mt := scrapeMetrics(t, gwSrv.URL)
			if st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 ||
				metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) != 0 ||
				metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) != 0 {
				t.Fatalf("non-zero post-request drain: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
			}
			tracker.assertChatDrained(t, tc.name, 1)

			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("HTTP status=%d, want %d (body=%q)", resp.StatusCode, tc.wantStatus, truncLog(body))
			}
			if tc.wantExactBody != "" && body != tc.wantExactBody {
				t.Fatalf("body mismatch:\n got: %q\nwant: %q", truncLog(body), truncLog(tc.wantExactBody))
			}
			if tc.wantSubstr != "" && !strings.Contains(body, tc.wantSubstr) {
				t.Fatalf("expected body to contain %q, got %q", tc.wantSubstr, truncLog(body))
			}
			if tc.wantForbid != "" && strings.Contains(body, tc.wantForbid) {
				t.Fatalf("body must NOT contain %q, got %q", tc.wantForbid, truncLog(body))
			}
			if tc.wantStatus == http.StatusOK {
				sum := inspectMultiLineSSEBlocks(body)
				if sum.unterminatedTail != "" {
					t.Fatalf("unterminated SSE tail %q in body %q", sum.unterminatedTail, body)
				}
				if sum.malformedErrBlock {
					t.Fatalf("malformed error block in body %q", body)
				}
				if tc.wantTotalBlocks > 0 && len(sum.blocks) != tc.wantTotalBlocks {
					t.Fatalf("total SSE blocks=%d, want %d (body=%q)", len(sum.blocks), tc.wantTotalBlocks, body)
				}
				if sum.totalErrorBlocks != tc.wantErrorBlocks {
					t.Fatalf("error blocks=%d, want %d (body=%q)", sum.totalErrorBlocks, tc.wantErrorBlocks, body)
				}
				if sum.doneBlocks != tc.wantDoneBlocks {
					t.Fatalf("done blocks=%d, want %d (body=%q)", sum.doneBlocks, tc.wantDoneBlocks, body)
				}
			}

			finMu.Lock()
			gotCount := finCounts[reqID]
			gotState := finStates[reqID]
			gotChunks := finChunks[reqID]
			finMu.Unlock()
			if gotCount != 1 || gotState != tc.wantState {
				t.Fatalf("per-ID finalize mismatch: count=%d state=%s, want count=1 state=%s", gotCount, gotState, tc.wantState)
			}
			if tc.wantMinChunks > 0 && gotChunks < tc.wantMinChunks {
				t.Fatalf("chunks=%d, want >= %d", gotChunks, tc.wantMinChunks)
			}
			if tc.wantBreakerOpen && gw.HealthState() != "open" {
				t.Fatalf("expected circuit breaker open, got %s", gw.HealthState())
			}

			// Verify slot reuse.
			mustProbeHealthy(t, gw)
			reuseMode.Store(true)
			reuseID := "req_ml_reuse"
			r2, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"reuse"}]}`))
			r2.Header.Set("Content-Type", "application/json")
			r2.Header.Set("X-Request-ID", reuseID)
			resp2, err := http.DefaultClient.Do(r2)
			if err != nil {
				t.Fatalf("reuse POST failed: %v", err)
			}
			b2, _ := io.ReadAll(resp2.Body)
			_ = resp2.Body.Close()
			if resp2.StatusCode != http.StatusOK || !strings.Contains(string(b2), "data: [DONE]") {
				t.Fatalf("reuse failed: status=%d body=%q", resp2.StatusCode, string(b2))
			}
			tracker.assertChatDrained(t, tc.name+" reuse", 2)
		})
	}
}

// TestSSEFollowUpConflictCombinedAndDensePreHeader verifies Follow-up Issues 1 & 2:
//   - Post-header explicit `event: error` or multi-line JSON error followed directly by
//     `data: [DONE]` without an intervening blank line must emit one parseable error event,
//     never leak `[DONE]`, and finalize uniquely as `upstream_error` (preserving LF/CRLF).
//   - Pre-header multi-line JSON errors with tens of thousands of blank or nested `data:` lines
//     must parse in linear time (no O(N^2) repeated join/unmarshal) and return HTTP 502 well
//     before max_duration_timeout while preserving the 1 MiB event cap and no-blank-line errors.
func TestSSEFollowUpConflictCombinedAndDensePreHeader(t *testing.T) {
	helloLF := "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n"
	helloCRLF := "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\r\n\r\n"
	doneLF := "data: [DONE]\n\n"
	doneCRLF := "data: [DONE]\r\n\r\n"
	errSplitLF := "data: {\"error\":\ndata: {\"message\":\"boundary_error\"}}\n"
	errSplitCRLF := "data: {\"error\":\r\ndata: {\"message\":\"boundary_error\"}}\r\n"

	type subcase struct {
		name           string
		payload        string
		holdAfterWrite bool
		wantStatus     int
		wantMaxElapsed time.Duration
		wantCRLF       bool
		wantPrefix     string
		wantExactBody  string
	}

	cases := []subcase{
		{
			name:          "post_header_explicit_event_error_no_blank_before_done_lf",
			payload:       helloLF + "event: error\ndata: {\"error\":{\"message\":\"bad\"}}\n" + doneLF,
			wantStatus:    http.StatusOK,
			wantPrefix:    helloLF,
			wantExactBody: helloLF + "event: error\ndata: {\"error\":{\"message\":\"bad\"}}\n\n",
		},
		{
			name:          "post_header_explicit_event_error_no_blank_before_done_crlf",
			payload:       helloCRLF + "event: error\r\ndata: {\"error\":{\"message\":\"bad_crlf\"}}\r\n" + doneCRLF,
			wantStatus:    http.StatusOK,
			wantCRLF:      true,
			wantPrefix:    helloCRLF,
			wantExactBody: helloCRLF + "event: error\r\ndata: {\"error\":{\"message\":\"bad_crlf\"}}\r\n\r\n",
		},
		{
			name:          "post_header_multiline_json_error_no_blank_before_done_then_done_lf",
			payload:       helloLF + errSplitLF + doneLF + doneLF,
			wantStatus:    http.StatusOK,
			wantPrefix:    helloLF,
			wantExactBody: helloLF + errSplitLF + "\n",
		},
		{
			name:          "post_header_multiline_json_error_no_blank_before_done_then_done_crlf",
			payload:       helloCRLF + errSplitCRLF + doneCRLF + doneCRLF,
			wantStatus:    http.StatusOK,
			wantCRLF:      true,
			wantPrefix:    helloCRLF,
			wantExactBody: helloCRLF + errSplitCRLF + "\r\n",
		},
		{
			name:       "post_header_multiline_json_error_no_blank_before_done_then_eof",
			payload:    helloLF + errSplitLF + "data: [DONE]",
			wantStatus: http.StatusOK,
			wantPrefix: helloLF,
		},
		{
			name:           "pre_header_dense_30k_blank_data_lines_returns_502_fast",
			payload:        "data: {\n" + strings.Repeat("data: \n", 30000) + "data: \"error\":{\"message\":\"bad\"}}\n\n" + doneLF,
			wantStatus:     http.StatusBadGateway,
			wantMaxElapsed: 600 * time.Millisecond,
		},
		{
			name:           "pre_header_dense_nested_json_no_blank_line_returns_502_fast",
			payload:        "data: {\n" + strings.Repeat("data: \"k\":{},\n", 10000) + "data: \"error\":{\"message\":\"nested\"}}\n",
			holdAfterWrite: true,
			wantStatus:     http.StatusBadGateway,
			wantMaxElapsed: 600 * time.Millisecond,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var reuseMode atomic.Bool
			releaseHold := make(chan struct{})
			var relOnce sync.Once
			unhold := func() { relOnce.Do(func() { close(releaseHold) }) }
			defer unhold()

			upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					w.WriteHeader(http.StatusOK)
					return
				}
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				flusher := w.(http.Flusher)
				if reuseMode.Load() {
					_, _ = io.WriteString(w, helloLF+doneLF)
					flusher.Flush()
					return
				}
				_, _ = io.WriteString(w, tc.payload)
				flusher.Flush()
				if tc.holdAfterWrite {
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
			gw := NewHTTPDriver(upSrv.URL, "/health", true,
				WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
				WithUnhealthyThreshold(50),
				WithTimeouts(config.TimeoutsConfig{
					QueueTimeoutMs:      500,
					TTFTTimeoutMs:       1800,
					StreamIdleTimeoutMs: 1800,
					MaxRequestTimeoutMs: 1800,
				}),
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

			reqID := "req_fu_" + tc.name
			if len(reqID) > 64 {
				reqID = reqID[:64]
			}
			req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hello"}]}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", reqID)

			start := time.Now()
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("POST failed: %v", err)
			}
			bodyBytes, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			elapsed := time.Since(start)
			if rerr != nil {
				t.Fatalf("read response failed: %v", rerr)
			}
			body := string(bodyBytes)

			waitWG(t, &handlerWG, 2*time.Second, tc.name+" handler")
			unhold()

			if tc.wantMaxElapsed > 0 && elapsed > tc.wantMaxElapsed {
				t.Fatalf("elapsed=%v exceeded %v (status=%d body=%q)", elapsed, tc.wantMaxElapsed, resp.StatusCode, truncLog(body))
			}
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("HTTP status=%d, want %d (elapsed=%v body=%q)", resp.StatusCode, tc.wantStatus, elapsed, truncLog(body))
			}
			if strings.Contains(body, "[DONE]") {
				t.Fatalf("body leaked [DONE]: %q", truncLog(body))
			}
			if tc.wantStatus == http.StatusBadGateway {
				if !strings.Contains(body, "upstream_stream_error") {
					t.Fatalf("expected upstream_stream_error in 502 body, got %q", truncLog(body))
				}
			} else {
				if !strings.HasPrefix(body, tc.wantPrefix) {
					t.Fatalf("expected prefix %q, got %q", tc.wantPrefix, truncLog(body))
				}
				if tc.wantExactBody != "" && body != tc.wantExactBody {
					t.Fatalf("body mismatch:\n got: %q\nwant: %q", body, tc.wantExactBody)
				}
				if tc.wantCRLF && !strings.Contains(body, "\r\n\r\n") {
					t.Fatalf("expected CRLF preserved, got %q", body)
				}
				if strings.Contains(body, "upstream_truncated_stream") {
					t.Fatalf("unexpected upstream_truncated_stream in %q", body)
				}
				sum := inspectMultiLineSSEBlocks(body)
				if sum.unterminatedTail != "" {
					t.Fatalf("unterminated SSE tail %q in %q", sum.unterminatedTail, body)
				}
				if len(sum.blocks) != 2 || sum.totalErrorBlocks != 1 || sum.doneBlocks != 0 {
					t.Fatalf("unexpected SSE summary blocks=%d errors=%d done=%d body=%q",
						len(sum.blocks), sum.totalErrorBlocks, sum.doneBlocks, body)
				}
			}

			st := gw.Scheduler().Stats()
			mt := scrapeMetrics(t, gwSrv.URL)
			if st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 ||
				metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) != 0 ||
				metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) != 0 {
				t.Fatalf("non-zero drain: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
			}
			tracker.assertChatDrained(t, tc.name, 1)

			finMu.Lock()
			cnt, state := finCounts[reqID], finStates[reqID]
			finMu.Unlock()
			if cnt != 1 || state != lifecycle.StateUpstreamError {
				t.Fatalf("expected count=1 upstream_error, got count=%d state=%s", cnt, state)
			}

			// Verify slot reuse after error.
			reuseMode.Store(true)
			r2, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"reuse"}]}`))
			r2.Header.Set("Content-Type", "application/json")
			r2.Header.Set("X-Request-ID", reqID+"_reuse")
			resp2, err := http.DefaultClient.Do(r2)
			if err != nil {
				t.Fatalf("reuse POST failed: %v", err)
			}
			b2, _ := io.ReadAll(resp2.Body)
			_ = resp2.Body.Close()
			if resp2.StatusCode != http.StatusOK || string(b2) != helloLF+doneLF {
				t.Fatalf("reuse failed: status=%d body=%q", resp2.StatusCode, string(b2))
			}
			tracker.assertChatDrained(t, tc.name+" reuse", 2)
		})
	}
}

// tailBlockingConn wraps a real net.Conn served by http.Server. After forwarding the
// `data: [DONE]\n` chunk to the client, the next Write (the trailing blank line `\n`)
// blocks inside net.Conn.Write until SetWriteDeadline expires or Close is called.
type tailBlockingConn struct {
	net.Conn
	mu             sync.Mutex
	sawDoneWire    bool
	writeDeadline  time.Time
	deadlineWake   chan struct{}
	closed         chan struct{}
	tailEntered    chan struct{}
	tailEnterOnce  sync.Once
	closeOnce      sync.Once
	deadlinePassed bool
}

func newTailBlockingConn(c net.Conn) *tailBlockingConn {
	return &tailBlockingConn{
		Conn:         c,
		deadlineWake: make(chan struct{}, 4),
		closed:       make(chan struct{}),
		tailEntered:  make(chan struct{}),
	}
}

func (c *tailBlockingConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	c.writeDeadline = t
	select {
	case c.deadlineWake <- struct{}{}:
	default:
	}
	c.mu.Unlock()
	return c.Conn.SetWriteDeadline(t)
}

func (c *tailBlockingConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func (c *tailBlockingConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	blockNow := c.sawDoneWire
	c.mu.Unlock()

	if blockNow {
		c.tailEnterOnce.Do(func() { close(c.tailEntered) })
		for {
			c.mu.Lock()
			dl := c.writeDeadline
			c.mu.Unlock()
			if !dl.IsZero() {
				rem := time.Until(dl)
				if rem <= 0 {
					c.mu.Lock()
					c.deadlinePassed = true
					c.mu.Unlock()
					return 0, &net.OpError{Op: "write", Net: "tcp", Err: context.DeadlineExceeded}
				}
				timer := time.NewTimer(rem)
				select {
				case <-timer.C:
					c.mu.Lock()
					c.deadlinePassed = true
					c.mu.Unlock()
					return 0, &net.OpError{Op: "write", Net: "tcp", Err: context.DeadlineExceeded}
				case <-c.deadlineWake:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
				case <-c.closed:
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return 0, net.ErrClosed
				}
			} else {
				select {
				case <-c.deadlineWake:
				case <-c.closed:
					return 0, net.ErrClosed
				}
			}
		}
	}

	n, err := c.Conn.Write(p)
	if bytes.Contains(p, []byte("data: [DONE]\n")) {
		c.mu.Lock()
		c.sawDoneWire = true
		c.mu.Unlock()
	}
	return n, err
}

type tailBlockingListener struct {
	net.Listener
	mu          sync.Mutex
	armBlock    atomic.Bool
	blockedConn *tailBlockingConn
}

func (l *tailBlockingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if l.armBlock.CompareAndSwap(true, false) {
		bc := newTailBlockingConn(conn)
		l.mu.Lock()
		l.blockedConn = bc
		l.mu.Unlock()
		return bc, nil
	}
	return conn, nil
}

func (l *tailBlockingListener) getBlockedConn() *tailBlockingConn {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.blockedConn
}

// TestSSEFollowUpDoneWriteFailureAndTrailingBlankBlocked verifies Follow-up Issue 3:
//   - Under propagate_cancel=false, if writing `data: [DONE]\n` itself fails (failOnWrite: 3),
//     the gateway must stop further client writes, silently drain upstream to EOF without
//     canceling it, and finalize uniquely as `canceled_streaming` (never `completed`).
//   - If `data: [DONE]\n` succeeds and only the trailing blank line fails (failOnWrite: 4),
//     terminal state remains `completed`.
//   - After confirmed `data: [DONE]\n`, if the trailing blank-line Write blocks on a real
//     net/http connection, max_duration_timeout still interrupts the write via SetWriteDeadline,
//     drains all resources, preserves `completed` uniquely, and leaves the slot reusable.
func TestSSEFollowUpDoneWriteFailureAndTrailingBlankBlocked(t *testing.T) {
	t.Run("propagate_cancel_false_fail_on_done_line_write_3_drains_and_finalizes_canceled", func(t *testing.T) {
		var upstreamCanceled atomic.Bool
		var upstreamReadAll atomic.Bool
		customRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/health" {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
			}
			pr, pw := io.Pipe()
			go func() {
				defer pw.Close()
				_, _ = io.WriteString(pw, "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n")
				_, _ = io.WriteString(pw, "data: [DONE]\n\n")
				// Verify upstream context is NOT canceled by propagate_cancel=false write error.
				if req.Context().Err() != nil {
					upstreamCanceled.Store(true)
					return
				}
				upstreamReadAll.Store(true)
			}()
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
				Body:       pr,
			}, nil
		})

		var finMu sync.Mutex
		var gotCount int
		var gotState lifecycle.State
		gw := NewHTTPDriver("http://mock.local", "/health", false,
			WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      1000,
				TTFTTimeoutMs:       1500,
				StreamIdleTimeoutMs: 1500,
				MaxRequestTimeoutMs: 3000,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				gotCount++
				gotState = rc.TerminalState()
				finMu.Unlock()
			}),
		)
		tracker := newBodyTrackingRoundTripper(customRT)
		gw.client.Transport = tracker
		defer gw.CloseIdleConnections()
		mustProbeHealthy(t, gw)

		// Writes: 1=chunk1 line, 2=chunk1 blank, 3="data: [DONE]\n" (FAILS!).
		fw := &failingAfterNFlusherWriter{failOnWrite: 3}
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Request-ID", "req_fu_done_fail3")

		done := make(chan struct{})
		go func() {
			defer close(done)
			gw.Handler().ServeHTTP(fw, req)
		}()

		select {
		case <-done:
		case <-time.After(1 * time.Second):
			t.Fatal("handler hung on failOnWrite:3")
		}

		if fw.writes != 3 {
			t.Fatalf("expected exactly 3 Write attempts (stop writing after DONE write fails), got %d", fw.writes)
		}
		if upstreamCanceled.Load() {
			t.Fatal("propagate_cancel=false must not cancel upstream when DONE write fails")
		}
		if !upstreamReadAll.Load() {
			t.Fatal("expected upstream body to be silently drained to EOF")
		}
		if st := gw.Scheduler().Stats(); st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 {
			t.Fatalf("non-zero drain after failOnWrite:3: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
		}
		tracker.assertChatDrained(t, "failOnWrite:3", 1)

		finMu.Lock()
		cnt, st := gotCount, gotState
		finMu.Unlock()
		if cnt != 1 || st != lifecycle.StateCanceledStreaming {
			t.Fatalf("expected count=1 canceled_streaming when DONE write fails, got count=%d state=%s", cnt, st)
		}
	})

	t.Run("confirmed_done_trailing_blank_write_blocked_unblocks_on_max_duration_preserving_completed", func(t *testing.T) {
		var reuseMode atomic.Bool
		releaseUpstream := make(chan struct{})
		var relUpOnce sync.Once
		unholdUpstream := func() { relUpOnce.Do(func() { close(releaseUpstream) }) }
		defer unholdUpstream()

		upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			if reuseMode.Load() {
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"reused\"}}]}\n\ndata: [DONE]\n\n")
				flusher.Flush()
				return
			}
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"tok1\"}}]}\n\n")
			flusher.Flush()
			_, _ = io.WriteString(w, "data: [DONE]\n\n")
			flusher.Flush()
			select {
			case <-releaseUpstream:
			case <-r.Context().Done():
			}
		}))
		defer upSrv.Close()

		var finMu sync.Mutex
		finCounts := map[string]int{}
		finStates := map[string]lifecycle.State{}
		finalCh := make(chan lifecycle.State, 4)

		gw := NewHTTPDriver(upSrv.URL, "/health", true,
			WithScheduler(scheduler.New(1, 2, scheduler.NewFIFOQueue())),
			WithTimeouts(config.TimeoutsConfig{
				QueueTimeoutMs:      500,
				TTFTTimeoutMs:       1500,
				StreamIdleTimeoutMs: 2500,
				MaxRequestTimeoutMs: 250,
			}),
			WithOnFinalize(func(rc *lifecycle.RequestContext) {
				finMu.Lock()
				finCounts[rc.ID]++
				finStates[rc.ID] = rc.TerminalState()
				finMu.Unlock()
				select {
				case finalCh <- rc.TerminalState():
				default:
				}
			}),
		)
		tracker := newBodyTrackingRoundTripper(gw.client.Transport)
		gw.client.Transport = tracker
		defer gw.CloseIdleConnections()
		mustProbeHealthy(t, gw)

		var handlerWG sync.WaitGroup
		gwSrv := httptest.NewUnstartedServer(wrapChatHandler(gw.Handler(), &handlerWG))
		tbl := &tailBlockingListener{Listener: gwSrv.Listener}
		gwSrv.Listener = tbl
		gwSrv.Start()
		defer gwSrv.Close()

		tbl.armBlock.Store(true)
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
		defer client.CloseIdleConnections()

		const reqID = "req_fu_done_tail_blocked"
		clientDone := make(chan struct{})
		go func() {
			defer close(clientDone)
			req, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Request-ID", reqID)
			resp, err := client.Do(req)
			if err == nil && resp != nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}()

		// Confirm trailing blank-line write actually blocked on the real net/http connection.
		waitForCondition(t, 2*time.Second, "tailBlockingConn accepted", func() bool {
			return tbl.getBlockedConn() != nil
		})
		bc := tbl.getBlockedConn()
		defer bc.Close()

		select {
		case <-bc.tailEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("trailing blank-line write never entered blocked net.Conn.Write")
		}

		// Confirm DONE already finalized as completed BEFORE max_duration unblocks the tail write.
		select {
		case st := <-finalCh:
			if st != lifecycle.StateCompleted {
				t.Fatalf("expected completed once DONE line written, got %s", st)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("missing completed finalization before tail block")
		}

		// max_duration=250ms + 50ms grace MUST unblock the blocked trailing blank-line write!
		waitWG(t, &handlerWG, 900*time.Millisecond, "confirmed DONE blocked trailing-blank handler exit")
		unholdUpstream()
		<-clientDone

		st := gw.Scheduler().Stats()
		mt := scrapeMetrics(t, gwSrv.URL)
		if st.InFlight != 0 || st.Queued != 0 || gw.Registry().ActiveCount() != 0 ||
			metricFloat(t, mt, `infergate_inflight_requests{stage="running"}`) != 0 ||
			metricFloat(t, mt, `infergate_inflight_requests{stage="queued"}`) != 0 {
			t.Fatalf("non-zero drain after blocked tail blank line: sched=%+v reg=%d", st, gw.Registry().ActiveCount())
		}
		tracker.assertChatDrained(t, "blocked tail blank line", 1)

		finMu.Lock()
		cnt, state := finCounts[reqID], finStates[reqID]
		finMu.Unlock()
		if cnt != 1 || state != lifecycle.StateCompleted {
			t.Fatalf("terminal state overwritten after blocked tail blank line: count=%d state=%s, want count=1 completed", cnt, state)
		}

		// Verify slot reuse after blocked tail blank line is unblocked.
		reuseMode.Store(true)
		r2, _ := http.NewRequest(http.MethodPost, gwSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"model":"mock","stream":true,"messages":[{"role":"user","content":"reuse"}]}`))
		r2.Header.Set("Content-Type", "application/json")
		r2.Header.Set("X-Request-ID", reqID+"_reuse")
		resp2, err := client.Do(r2)
		if err != nil {
			t.Fatalf("reuse POST failed: %v", err)
		}
		b2, _ := io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if resp2.StatusCode != http.StatusOK || !strings.Contains(string(b2), "data: [DONE]") {
			t.Fatalf("reuse failed: status=%d body=%q", resp2.StatusCode, string(b2))
		}
		tracker.assertChatDrained(t, "blocked tail blank line reuse", 2)
	})
}
